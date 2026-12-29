import type { PeerCertificate } from "node:tls";
import type { Metadata, MetadataInit } from "./metadata.js";

export interface Codec<T> {
  encode(value: T): Uint8Array;
  decode(bytes: Uint8Array): T;
}

export const bytes: Codec<Uint8Array> = {
  encode: (value) => value,
  decode: (value) => value,
};

export type Kind = "unary" | "clientStream" | "serverStream" | "bidi";
export interface Method<I = unknown, O = unknown, K extends Kind = Kind> {
  readonly kind: K;
  readonly input: Codec<I>;
  readonly output: Codec<O>;
  readonly name?: string;
}

function factory<K extends Kind>(kind: K) {
  return <I, O>(
    input: Codec<I>,
    output: Codec<O>,
    name?: string,
  ): Method<I, O, K> =>
    Object.freeze({
      kind,
      input,
      output,
      ...(name === undefined ? {} : { name }),
    });
}

export const unary = factory("unary");
export const clientStream = factory("clientStream");
export const serverStream = factory("serverStream");
export const bidi = factory("bidi");

export interface Service<
  M extends Readonly<Record<string, Method>> = Readonly<Record<string, Method>>,
> {
  readonly name: string;
  readonly methods: M;
}

const identifier = /^[a-zA-Z_][a-zA-Z0-9_]*$/;
export function defineService<const M extends Service["methods"]>(
  name: string,
  methods: M,
): Service<M> {
  if (!name.split(".").every((part) => identifier.test(part)))
    throw new TypeError("Invalid service name: " + name);
  const used = new Set<string>();
  for (const [key, method] of Object.entries(methods)) {
    const wire = method.name ?? key;
    if (!identifier.test(wire) || used.has(wire))
      throw new TypeError("Invalid or duplicate RPC name: " + wire);
    if (key === "then" || key === "__proto__" || !identifier.test(key))
      throw new TypeError("Invalid local method name: " + key);
    if (
      !["unary", "clientStream", "serverStream", "bidi"].includes(method.kind)
    )
      throw new TypeError("Invalid RPC kind: " + method.kind);
    for (const codec of [method.input, method.output]) {
      if (
        typeof codec?.encode !== "function" ||
        typeof codec.decode !== "function"
      )
        throw new TypeError("Invalid codec for " + key);
    }
    used.add(wire);
  }
  if (used.size === 0) throw new TypeError("A service needs at least one RPC");
  return Object.freeze({ name, methods: Object.freeze({ ...methods }) });
}

export type Compression = "identity" | "gzip" | "deflate";

export interface MessageLimits {
  maxReceiveBytes?: number;
  maxSendBytes?: number;
}
export interface CallOptions {
  metadata?: MetadataInit;
  compression?: Compression;
  timeoutMs?: number;
  deadline?: Date | number;
  signal?: AbortSignal;
  onHeaders?: (headers: Metadata) => void;
  onTrailers?: (trailers: Metadata) => void;
}
export interface CallContext {
  readonly path: string;
  readonly signal: AbortSignal;
  /** Unix time in milliseconds, or Infinity. */
  readonly deadline: number;
  readonly metadata: Metadata;
}
export interface ServerContext extends CallContext {
  readonly peer: string;
  readonly peerCertificate?: PeerCertificate;
  readonly headers: Metadata;
  readonly trailers: Metadata;
  /** Flush initial metadata immediately, before the first response message. */
  sendHeaders(): void;
}

export type Source<T> = AsyncIterable<T> | Iterable<T>;
type Awaitable<T> = T | PromiseLike<T>;
type Input<M extends Method> = ReturnType<M["input"]["decode"]>;
type Output<M extends Method> = ReturnType<M["output"]["decode"]>;
type Request<
  M extends Method,
  ClientSide extends boolean,
  K extends Kind = M["kind"],
> = K extends "clientStream" | "bidi"
  ? ClientSide extends true
    ? Source<Input<M>>
    : AsyncIterable<Input<M>>
  : Input<M>;
type Response<
  M extends Method,
  ClientSide extends boolean,
  K extends Kind = M["kind"],
> = K extends "serverStream" | "bidi"
  ? ClientSide extends true
    ? AsyncIterableIterator<Output<M>>
    : Awaitable<Source<Output<M>>>
  : ClientSide extends true
    ? Promise<Output<M>>
    : Awaitable<Output<M>>;

export type Client<S extends Service> = {
  readonly [P in keyof S["methods"]]: (
    request: Request<S["methods"][P], true>,
    options?: CallOptions,
  ) => Response<S["methods"][P], true>;
};
export type Handlers<S extends Service> = {
  [P in keyof S["methods"]]: (
    request: Request<S["methods"][P], false>,
    context: ServerContext,
  ) => Response<S["methods"][P], false>;
};

export function streamsIn(method: Method) {
  return method.kind === "clientStream" || method.kind === "bidi";
}
export function streamsOut(method: Method) {
  return method.kind === "serverStream" || method.kind === "bidi";
}
