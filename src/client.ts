import {
  connect,
  constants,
  type ClientHttp2Session,
  type ClientHttp2Stream,
  type IncomingHttpHeaders,
  type OutgoingHttpHeaders,
  type SecureClientSessionOptions,
} from "node:http2";
import {
  Metadata,
  fromHeaders,
  toHeaders,
  type MetadataInit,
} from "./metadata.js";
import {
  GrpcError,
  Status,
  httpStatus,
  readStatus,
  transportError,
} from "./status.js";
import {
  Lifetime,
  cancellable,
  deadlineOf,
  formatTimeout,
  interruptible,
  cancelled,
} from "./lifetime.js";
import {
  streamsIn,
  streamsOut,
  type CallContext,
  type CallOptions,
  type Client,
  type Compression,
  type MessageLimits,
  type Method,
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

export interface ClientOptions extends MessageLimits {
  tls?: SecureClientSessionOptions;
  compression?: Compression;
  timeoutMs?: number;
  /** Called once for each RPC. Modify context.metadata to attach credentials. */
  prepare?: (context: CallContext) => void | Promise<void>;
  metadata?: MetadataInit;
}

interface HeaderBlock {
  headers: IncomingHttpHeaders;
  raw: readonly string[];
}

async function upload(
  stream: ClientHttp2Stream,
  method: Method,
  request: unknown,
  mode: Compression,
  max: number,
  signal: AbortSignal,
) {
  if (streamsIn(method)) {
    for await (const value of cancellable(request as Source<unknown>, signal)) {
      await writeFrame(
        stream,
        await frame(value, method.input, mode, max),
        signal,
      );
    }
    if (!signal.aborted) stream.end();
  } else {
    const data = await frame(request, method.input, mode, max);
    if (!signal.aborted) stream.end(data);
  }
}

async function* exchange(
  stream: ClientHttp2Stream,
  method: Method,
  request: unknown,
  options: CallOptions,
  life: Lifetime,
  mode: Compression,
  sizes: Required<MessageLimits>,
) {
  let trailers: HeaderBlock | undefined;
  const writer = new AbortController();
  const stopUpload = () => {
    if (!stream.writableEnded && !writer.signal.aborted)
      writer.abort(cancelled());
    if (!stream.writableEnded && !stream.destroyed && !stream.closed)
      stream.end();
  };
  const cancelStream = () => {
    writer.abort(life.signal.reason);
    if (!stream.closed && !stream.destroyed)
      stream.close(constants.NGHTTP2_CANCEL);
  };
  life.signal.addEventListener("abort", cancelStream, { once: true });
  const response = new Promise<HeaderBlock>((resolve, reject) => {
    const closedBeforeHeaders = () =>
      reject(transportError(undefined, stream.rstCode));
    stream.once("close", closedBeforeHeaders);
    stream.once("response", (headers, flags, raw) => {
      stream.off("close", closedBeforeHeaders);
      if (headers["grpc-status"] !== undefined) {
        if (!(flags & constants.NGHTTP2_FLAG_END_STREAM)) {
          reject(
            new GrpcError(
              Status.INTERNAL,
              "grpc-status arrived before end of stream",
            ),
          );
          return;
        }
        stopUpload();
      }
      resolve({ headers, raw });
    });
    stream.on("error", (cause) =>
      reject(transportError(cause, stream.rstCode)),
    );
    stream.once("trailers", (headers, _flags, raw) => {
      trailers = { headers, raw };
      stopUpload();
    });
  });
  void upload(
    stream,
    method,
    request,
    mode,
    sizes.maxSendBytes,
    writer.signal,
  ).catch((cause: unknown) => {
    if (!writer.signal.aborted)
      life.stop(
        cause instanceof GrpcError
          ? cause
          : new GrpcError(Status.INTERNAL, "Request source failed", { cause }),
      );
  });

  let completed = false;
  try {
    const initial = await interruptible(response, life.signal);
    const headers = initial.headers;
    const status = Number(headers[":status"]);
    const trailersOnly = headers["grpc-status"] !== undefined;
    if (
      !trailersOnly &&
      (status !== 200 || !validContentType(headers["content-type"]))
    ) {
      // Intermediaries may send a non-gRPC error body. Discard it without decoding.
      for await (const _ of stream.iterator({ destroyOnReturn: false }))
        life.signal.throwIfAborted();
      if (!trailers)
        throw new GrpcError(
          httpStatus(status),
          "Expected a gRPC response, received HTTP " + status,
        );
    } else if (!trailersOnly) {
      options.onHeaders?.(fromHeaders(headers, initial.raw));
      const reader = stream.iterator({ destroyOnReturn: false });
      for await (const item of messages(
        reader,
        method.output,
        encoding(headers["grpc-encoding"]),
        sizes.maxReceiveBytes,
      )) {
        life.signal.throwIfAborted();
        yield item;
      }
    }
    life.signal.throwIfAborted();
    if (stream.rstCode) throw transportError(undefined, stream.rstCode);
    const final = trailersOnly ? initial : trailers;
    if (!final) throw new GrpcError(Status.UNKNOWN, "Missing grpc-status");
    const metadata = fromHeaders(final.headers, final.raw);
    options.onTrailers?.(metadata);
    const error = readStatus(final.headers, metadata);
    completed = true;
    if (error) throw error;
    if (status !== 200 || !validContentType(headers["content-type"]))
      throw new GrpcError(Status.UNKNOWN, "Invalid gRPC response headers");
  } catch (cause) {
    // A peer enforcing grpc-timeout can reset the stream during the same turn
    // in which the local deadline timer becomes due.
    if (
      !completed &&
      stream.rstCode === constants.NGHTTP2_CANCEL &&
      Date.now() >= life.deadline
    )
      life.stop(new GrpcError(Status.DEADLINE_EXCEEDED, "Deadline exceeded"));
    life.signal.throwIfAborted();
    if (cause instanceof TypeError)
      throw new GrpcError(Status.INTERNAL, "Invalid response metadata", {
        cause,
      });
    throw transportError(cause, stream.rstCode);
  } finally {
    life.signal.removeEventListener("abort", cancelStream);
    if (!completed) cancelStream();
    else stopUpload();
  }
}

export class Channel {
  readonly #origin: URL;
  readonly #options: ClientOptions;
  readonly #limits: Required<MessageLimits>;
  readonly #sessions = new Set<ClientHttp2Session>();
  readonly #calls = new Set<Lifetime>();
  #current: ClientHttp2Session | undefined;
  #closed = false;

  constructor(target: string | URL, options: ClientOptions = {}) {
    const address = String(target);
    const origin = new URL(
      address.includes("://")
        ? address
        : (options.tls ? "https://" : "http://") + address,
    );
    if (
      !["http:", "https:"].includes(origin.protocol) ||
      origin.pathname !== "/" ||
      origin.search ||
      origin.hash ||
      origin.username ||
      origin.password
    )
      throw new TypeError("Expected an HTTP/2 origin or host:port");
    if (options.tls && origin.protocol !== "https:")
      throw new TypeError("TLS requires an HTTPS origin");
    this.#origin = origin;
    this.#options = { ...options };
    this.#limits = limits(options);
  }

  #session() {
    if (this.#closed) throw new GrpcError(Status.UNAVAILABLE, "Channel closed");
    if (this.#current && !this.#current.destroyed && !this.#current.closed)
      return this.#current;
    // Go peers can send literal spaces at the edges of grpc-message.
    const session = connect(this.#origin, {
      strictFieldWhitespaceValidation: false,
      ...this.#options.tls,
    });
    this.#current = session;
    this.#sessions.add(session);
    const retire = () => {
      if (session === this.#current) this.#current = undefined;
    };
    session.on("error", retire);
    session.once("goaway", () => {
      retire();
      session.close();
    });
    session.once("close", () => {
      retire();
      this.#sessions.delete(session);
    });
    return session;
  }

  /** Bind any number of services to the same multiplexed connection. */
  bind<S extends Service>(service: S): Client<S> {
    const api = Object.create(null);
    for (const [key, method] of Object.entries(service.methods)) {
      const path = "/" + service.name + "/" + (method.name ?? key);
      api[key] = (request: unknown, options: CallOptions = {}) => {
        const responses = this.#call(path, method, request, options);
        return streamsOut(method) ? responses : one(responses, "response");
      };
    }
    return Object.freeze(api);
  }

  async *#call(
    path: string,
    method: Method,
    request: unknown,
    options: CallOptions,
  ) {
    if (this.#closed) throw new GrpcError(Status.UNAVAILABLE, "Channel closed");
    const deadline = deadlineOf(options, this.#options.timeoutMs);
    const life = new Lifetime(deadline, options.signal);
    const { signal } = life;
    this.#calls.add(life);
    try {
      signal.throwIfAborted();
      const mode = encoding(options.compression ?? this.#options.compression);
      const metadata = new Metadata(this.#options.metadata);
      for (const [key, value] of new Metadata(options.metadata))
        metadata.add(key, value);
      if (this.#options.prepare)
        await interruptible(
          this.#options.prepare({ path, metadata, deadline, signal }),
          signal,
        );
      signal.throwIfAborted();
      const headers: OutgoingHttpHeaders = {
        ":method": "POST",
        ":path": path,
        "content-type": "application/grpc+proto",
        te: "trailers",
        "grpc-accept-encoding": accepted,
        "user-agent": "grpc-typescript/0.1",
        ...toHeaders(metadata),
      };
      if (mode !== "identity") headers["grpc-encoding"] = mode;
      if (deadline !== Infinity) {
        const left = deadline - Date.now();
        if (left <= 0)
          throw new GrpcError(Status.DEADLINE_EXCEEDED, "Deadline exceeded");
        headers["grpc-timeout"] = formatTimeout(left);
      }
      let stream: ClientHttp2Stream;
      try {
        stream = this.#session().request(headers, { endStream: false });
      } catch (cause) {
        throw transportError(cause);
      }
      yield* exchange(
        stream,
        method,
        request,
        options,
        life,
        mode,
        this.#limits,
      );
    } finally {
      this.#calls.delete(life);
      life.dispose();
    }
  }

  close() {
    this.#closed = true;
    for (const life of this.#calls) life.stop(cancelled());
    for (const session of this.#sessions) session.destroy();
  }

  [Symbol.dispose]() {
    this.close();
  }
}

export function createClient(
  target: string | URL,
  options?: ClientOptions,
): Channel {
  return new Channel(target, options);
}
