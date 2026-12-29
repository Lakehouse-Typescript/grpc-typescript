import {
  createServer as plainServer,
  createSecureServer,
  type ServerHttp2Stream,
  type IncomingHttpHeaders,
  type ServerHttp2Session,
  type SecureServerOptions,
} from "node:http2";
import { TLSSocket } from "node:tls";
import type { Socket } from "node:net";
import { Metadata, fromHeaders, toHeaders } from "./metadata.js";
import { GrpcError, Status, statusHeaders } from "./status.js";
import {
  cancelled,
  cancellable,
  interruptible,
  Lifetime,
  parseTimeout,
} from "./lifetime.js";
import {
  streamsIn,
  streamsOut,
  type Compression,
  type Handlers,
  type MessageLimits,
  type Method,
  type ServerContext,
  type Service,
  type Source,
} from "./service.js";
import {
  accepted,
  encoding,
  frame,
  limits,
  messages,
  one,
  validContentType,
  writeFrame,
} from "./wire.js";

export type ServerInterceptor = (
  context: ServerContext,
  next: () => Promise<void>,
) => Promise<void>;
export interface ServerOptions extends MessageLimits {
  tls?: SecureServerOptions;
  compression?: Compression;
  interceptors?: readonly ServerInterceptor[];
  /** Receives unexpected handler failures locally. Clients receive a generic UNKNOWN status. */
  onError?: (cause: unknown, path: string) => void;
}
export interface ListenOptions {
  host?: string;
  port?: number;
}

interface Route {
  method: Method;
  handle: (request: unknown, context: ServerContext) => unknown;
}

function responseHeaders(mode: Compression) {
  return {
    ":status": 200,
    "content-type": "application/grpc+proto",
    "grpc-accept-encoding": accepted,
    ...(mode === "identity" ? {} : { "grpc-encoding": mode }),
  };
}

function finish(
  stream: ServerHttp2Stream,
  error?: GrpcError,
  trailers?: Metadata,
) {
  if (stream.destroyed || stream.closed || stream.writableEnded) return;
  // A streaming handler may finish before consuming the client's whole request.
  stream.resume();
  const status = statusHeaders(error, trailers);
  if (!stream.headersSent) {
    stream.respond(
      { ...responseHeaders("identity"), ...status },
      { endStream: true },
    );
    return;
  }
  stream.once("wantTrailers", () => {
    if (!stream.destroyed && !stream.closed) stream.sendTrailers(status);
  });
  stream.end();
}

async function dispatch(
  route: Route,
  stream: ServerHttp2Stream,
  context: ServerContext,
  input: Compression,
  output: Compression,
  sizes: Required<MessageLimits>,
  interceptors: readonly ServerInterceptor[],
) {
  const { method, handle } = route;
  const { signal } = context;
  const send = async (value: unknown) => {
    signal.throwIfAborted();
    const data = await frame(value, method.output, output, sizes.maxSendBytes);
    signal.throwIfAborted();
    if (!stream.headersSent) context.sendHeaders();
    await writeFrame(stream, data, signal);
  };
  let invoked = false;
  async function next(i: number): Promise<void> {
    signal.throwIfAborted();
    const intercept = interceptors[i];
    if (intercept) {
      let called = false;
      return intercept(context, () => {
        if (called) throw new Error("Interceptor called next twice");
        called = true;
        return next(i + 1);
      });
    }
    invoked = true;
    const requests = messages(
      stream.iterator({ destroyOnReturn: false }),
      method.input,
      input,
      sizes.maxReceiveBytes,
    );
    const request = streamsIn(method)
      ? requests
      : await one(requests, "request");
    signal.throwIfAborted();
    const response = await handle(request, context);
    if (streamsOut(method)) {
      for await (const value of cancellable(
        response as Source<unknown>,
        signal,
      ))
        await send(value);
    } else await send(response);
  }
  await next(0);
  if (!invoked)
    throw new Error(
      "Interceptor returned without calling next or throwing a status",
    );
}

export class Server {
  readonly #options: ServerOptions;
  readonly #limits: Required<MessageLimits>;
  readonly #routes = new Map<string, Route>();
  readonly #sessions = new Set<ServerHttp2Session>();
  readonly #sockets = new Set<Socket>();
  readonly #server;
  #starting: Promise<string> | undefined;
  #closing: Promise<void> | undefined;

  constructor(options: ServerOptions = {}) {
    this.#options = { ...options };
    this.#limits = limits(options);
    encoding(options.compression);
    const server = (this.#server = options.tls
      ? createSecureServer(options.tls)
      : plainServer());
    server.on("connection", (socket: Socket) => {
      this.#sockets.add(socket);
      socket.once("close", () => this.#sockets.delete(socket));
    });
    server.on("session", (session: ServerHttp2Session) => {
      this.#sessions.add(session);
      session.once("close", () => this.#sessions.delete(session));
      if (this.#closing) session.close();
    });
    server.on(
      "stream",
      (
        stream: ServerHttp2Stream,
        headers: IncomingHttpHeaders,
        _flags: number,
        raw: string[],
      ) => {
        void this.#serve(stream, headers, raw).catch((cause: unknown) => {
          stream.destroy();
          this.#report(cause, headers[":path"] ?? "");
        });
      },
    );
  }

  get serviceNames(): readonly string[] {
    return [
      ...new Set(
        Array.from(this.#routes.keys(), (path) => path.split("/")[1]!),
      ),
    ].sort();
  }

  addService<S extends Service>(
    service: S,
    handlers: Handlers<NoInfer<S>>,
  ): this {
    if (this.#starting || this.#closing)
      throw new Error("Register services before listening");
    const routes: [string, Route][] = [];
    for (const [key, method] of Object.entries(service.methods)) {
      const path = "/" + service.name + "/" + (method.name ?? key);
      if (this.#routes.has(path))
        throw new TypeError("Duplicate gRPC path: " + path);
      const handle = handlers[key];
      if (
        typeof handle !== "function" ||
        handle === Reflect.get(Object.prototype, key)
      )
        throw new TypeError("Missing handler for " + path);
      routes.push([
        path,
        { method, handle: handle.bind(handlers) as Route["handle"] },
      ]);
    }
    for (const [path, route] of routes) this.#routes.set(path, route);
    return this;
  }

  #report(cause: unknown, path: string) {
    try {
      this.#options.onError?.(cause, path);
    } catch {
      /* Keep failures in diagnostics local. */
    }
  }

  async #serve(
    stream: ServerHttp2Stream,
    headers: IncomingHttpHeaders,
    raw: string[],
  ) {
    let life: Lifetime | undefined;
    const abort = () => life?.stop(cancelled());
    stream.on("error", abort);
    stream.once("aborted", abort);
    stream.once("close", abort);
    if (
      headers[":method"] !== "POST" ||
      !validContentType(headers["content-type"])
    ) {
      stream.respond(
        { ":status": headers[":method"] !== "POST" ? 405 : 415 },
        { endStream: true },
      );
      stream.resume();
      return;
    }
    const path = headers[":path"] ?? "";
    let context: ServerContext | undefined;
    let failure: GrpcError | undefined;
    try {
      const route = this.#routes.get(path);
      if (!route)
        throw new GrpcError(Status.UNIMPLEMENTED, "Unknown RPC " + path);
      const input = encoding(headers["grpc-encoding"]);
      const available = String(headers["grpc-accept-encoding"] ?? "")
        .split(",")
        .map((x) => x.trim());
      const preferred = this.#options.compression ?? "identity";
      const output = available.includes(preferred) ? preferred : "identity";
      const timeout = headers["grpc-timeout"];
      const deadline =
        Date.now() +
        parseTimeout(timeout === undefined ? undefined : String(timeout));
      life = new Lifetime(deadline);
      const { signal } = life;
      signal.throwIfAborted();
      const socket = stream.session!.socket;
      const initial = new Metadata();
      let metadata: Metadata;
      try {
        metadata = fromHeaders(headers, raw);
      } catch (cause) {
        throw new GrpcError(
          Status.INVALID_ARGUMENT,
          "Invalid request metadata",
          { cause },
        );
      }
      context = {
        path,
        metadata,
        signal,
        deadline,
        peer: socket.remoteAddress + ":" + socket.remotePort,
        ...(socket instanceof TLSSocket && socket.authorized
          ? { peerCertificate: socket.getPeerCertificate() }
          : {}),
        headers: initial,
        trailers: new Metadata(),
        sendHeaders() {
          signal.throwIfAborted();
          if (stream.headersSent)
            throw new Error("Initial metadata already sent");
          stream.respond(
            { ...responseHeaders(output), ...toHeaders(initial) },
            { waitForTrailers: true },
          );
        },
      };
      await interruptible(
        dispatch(
          route,
          stream,
          context,
          input,
          output,
          this.#limits,
          this.#options.interceptors ?? [],
        ),
        life.signal,
      );
    } catch (cause) {
      const error = life?.signal.aborted ? life.signal.reason : cause;
      if (error instanceof GrpcError) failure = error;
      else {
        this.#report(error, path);
        failure = new GrpcError(Status.UNKNOWN, "Unhandled server error");
      }
    } finally {
      if (
        context &&
        !stream.headersSent &&
        !stream.closed &&
        !stream.destroyed &&
        !life?.signal.aborted &&
        (!failure || context.headers.size > 0)
      )
        context.sendHeaders();
      life?.dispose();
      life = undefined;
    }
    finish(stream, failure, context?.trailers);
  }

  listen({
    host = "127.0.0.1",
    port = 0,
  }: ListenOptions = {}): Promise<string> {
    if (this.#starting || this.#closing)
      return Promise.reject(new Error("Server already started or closed"));
    const server = this.#server;
    this.#starting = new Promise<string>((resolve, reject) => {
      const fail = (error: Error) => {
        server.off("listening", ready);
        reject(error);
      };
      const ready = () => {
        server.off("error", fail);
        const address = server.address();
        if (!address || typeof address === "string")
          return reject(new Error("Expected a TCP address"));
        const name =
          address.family === "IPv6"
            ? "[" + address.address + "]"
            : address.address;
        resolve(
          (this.#options.tls ? "https://" : "http://") +
            name +
            ":" +
            address.port,
        );
      };
      server.once("error", fail);
      server.once("listening", ready);
      server.listen({ host, port });
    });
    return this.#starting;
  }

  /** Drain accepted streams, then release lingering sockets when the grace period ends. */
  close(graceMs = 5000): Promise<void> {
    if (!Number.isFinite(graceMs) || graceMs < 0 || graceMs > 2147483647)
      throw new RangeError("Invalid shutdown grace period");
    return (this.#closing ??= this.#drain(graceMs));
  }

  async #drain(graceMs: number) {
    if (!this.#starting) return;
    try {
      await this.#starting;
    } catch {
      return;
    }
    const stopped = new Promise<void>((resolve) =>
      this.#server.close(() => resolve()),
    );
    for (const session of this.#sessions) session.close();
    const force = () => {
      for (const session of this.#sessions) session.destroy();
      for (const socket of this.#sockets) socket.destroy();
    };
    const timer = setTimeout(force, graceMs);
    if (!graceMs) force();
    try {
      await stopped;
    } finally {
      clearTimeout(timer);
    }
  }

  [Symbol.asyncDispose]() {
    return this.close();
  }
}

export function createServer(options?: ServerOptions): Server {
  return new Server(options);
}
