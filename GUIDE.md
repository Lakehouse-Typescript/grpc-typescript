# Working with gRPC in TypeScript

[Project overview](README.md) · [Quick start](README.md#try-it-locally) · [CLI](README.md#command-line)

[Bindings](#bindings) · [Calls and streams](#calls-and-streams) · [Metadata, deadlines and errors](#metadata-deadlines-and-errors) · [Transport options](#transport-options)

## Bindings

Generate both sides from the same source schema. The standalone generator accepts several input files and repeatable import roots.

```sh
./node_modules/.bin/grpc-typescript generate -I proto -I shared -o generated shop/v1/orders.proto
```

For each input service, the generator writes a `_grpc.ts` module. The matching `_pb.ts` modules contain message codecs for that file and its imports. Compile these together using TypeScript's NodeNext module settings. A method named `GetOrder` becomes `getOrder` in TypeScript and retains its case on the wire. Numeric suffixes distinguish local names that coincide.

To use the installed plugin in a `protoc` build, create the destination directory first.

```sh
mkdir -p generated
protoc -I proto --plugin=protoc-gen-grpc-ts=./node_modules/.bin/protoc-gen-grpc-ts \
  --grpc-ts_out=generated shop/v1/orders.proto
```

For runtime loading, use the linked schema to bind a service by its fully qualified name.

```ts
import { loadSchema, serviceFromSchema } from "grpc-protocol/protobuf";

const { schema } = await loadSchema(["shop/v1/orders.proto"], ["proto", "shared"]);
const orders = serviceFromSchema(schema, "shop.v1.Orders");
```

Use `generateBindings(schema, entries)` for in-memory generation. `messageCodec(schema, fullName)` selects one message. Existing codecs can also be used directly. Each codec provides `encode(value)` and `decode(bytes)`.

```ts
import { defineService, unary, bidi } from "grpc-protocol";
import { Request, Reply } from "./generated/hello_pb.js";

const Greeter = defineService("hello.v1.Greeter", {
  sayHello: unary(Request, Reply, "SayHello"),
  chat: bidi(Request, Reply, "Chat"),
});
```

The last argument is the RPC name on the wire. It defaults to the local property name. Use `serverStream` and `clientStream` for one-way streams. The built-in `bytes` codec passes through serialized messages.

## Calls and streams

Create one channel per target and bind multiple services to it. An HTTP or HTTPS origin selects the transport explicitly. A bare `host:port` selects plaintext by default and HTTPS with a `tls` option. The first call opens the connection. A peer's GOAWAY lets accepted calls finish while later calls use a fresh session. Each invocation makes one attempt.

Streaming calls start on the first read. Supply an iterable or async iterable for a stream of requests. The sender observes HTTP/2 backpressure. The receiver can read each response as soon as it arrives. In a bidirectional handler, yield a response inside the request loop.

```ts
async function* chat(requests: AsyncIterable<{ name: string }>) {
  for await (const { name } of requests) {
    yield { message: "Hi, " + name + "!" };
  }
}
```

Use `for await` or `iterator.return()` to release a response stream when finished. An early `break` cancels the RPC. A server that replies before the upload finishes also ends the upload. A producer waiting on external work can use the caller's abort signal to interrupt that work.

## Metadata, deadlines and errors

Set `timeoutMs` on the channel or the call. A call can also supply a `deadline` as a Date or Unix milliseconds. The earlier limit wins. By default, the deadline is infinite. A deadline covers client preparation, transfer and application work. On the server, forward `context.deadline` and `context.signal` to downstream RPCs.

```ts
import { GrpcError, Status } from "grpc-protocol";

const greeter = channel.bind(Greeter);
const controller = new AbortController();
try {
  const reply = await greeter.sayHello({ name: "Ada" }, {
    timeoutMs: 1500,
    signal: controller.signal,
    metadata: { "request-id": "order-17", "trace-bin": Uint8Array.of(7, 9) },
    onHeaders: headers => console.log(headers.get("region")),
    onTrailers: trailers => console.log(trailers.get("request-id")),
  });
  console.log(reply.message);
} catch (error) {
  if (error instanceof GrpcError && error.code === Status.DEADLINE_EXCEEDED) {
    console.log("The call reached its deadline.");
  } else throw error;
}
```

The server receives `context.metadata` and can set `context.headers` and `context.trailers`. Call `context.sendHeaders()` to flush initial metadata early. Otherwise the first response flushes it. The `Metadata` class offers `get`, `getAll`, `has`, `set`, `add`, `delete` and iteration. Use printable ASCII for text and a `-bin` suffix with Uint8Array values for binary data. Repeated values retain order.

Throw `new GrpcError(Status.NOT_FOUND, "Order 17", { metadata: { "request-id": "order-17" } })` for an application status. A serialized `google.rpc.Status` can travel in `details`. Its code must agree with the transport status. Clients receive trailing metadata on `error.metadata` and the serialized bytes on `error.details`. A stream may deliver several messages before its final status, so handle exceptions around the whole loop.

Use the server's `onError(cause, path)` callback for local diagnostics. Unexpected handler exceptions reach callers as a generic `UNKNOWN` status.

## Transport options

Both sides accept `compression`, `maxSendBytes` and `maxReceiveBytes`. Choose `identity` (the default), `gzip` or `deflate`. The server chooses its configured encoding when the peer advertises support. The default receive limit is 4 MiB per message and covers both the framed payload and its decompressed size. The send limit defaults to 4,294,967,295 bytes and applies to the serialized message. Choose smaller limits for services with predictable payload sizes.

The client accepts literal spaces at the edges of status messages for compatibility with Go peers. Use Node.js 22.17+ on the 22.x line or 24.2+ for this behavior.

Compression is adaptive within each stream. Each message uses the negotiated compressor when it saves bytes and identity otherwise. This keeps small messages within matching send and receive limits on both peers.

### TLS and request preparation

Pass Node HTTP/2 TLS options to configure certificates. Use the certificate's DNS name in the client target. For mutual TLS, set `requestCert: true`, `rejectUnauthorized: true` and the client CA on the server. Supply the client's `key` and `cert` in the channel's `tls` object. The handler receives the verified identity in `context.peerCertificate`.

```ts
import { readFileSync } from "node:fs";
import { createClient, createServer } from "grpc-protocol";

const server = createServer({
  tls: { key: readFileSync("server.key"), cert: readFileSync("server.crt") },
  interceptors: [async (context, next) => {
    context.headers.set("region", "eu");
    await next();
    context.trailers.set("request-id", context.metadata.get("request-id") ?? "local");
  }],
});
const channel = createClient("https://orders.example.com:443", {
  tls: { ca: readFileSync("ca.crt") },
  timeoutMs: 2000,
  prepare({ metadata }) {
    metadata.set("request-id", crypto.randomUUID());
  },
});
```

A channel's `prepare` callback can be asynchronous. Each call receives its own metadata, signal, deadline and path. Server interceptors wrap the handler in registration order. Each interceptor awaits `next()` once or throws a `GrpcError`. Code after `await next()` runs after response writes and before final trailers.

### Health and reflection

Register the [standard health service](https://github.com/grpc/grpc-proto/blob/master/grpc/health/v1/health.proto) before listening. The empty name represents overall health and starts as `SERVING`.

```ts
import { Health, HealthRegistry, ServingStatus } from "grpc-protocol/health";

const health = new HealthRegistry();
health.set("demo.v1.Greeter", ServingStatus.SERVING);
server.addService(Health, health);
```

`Check` returns the named state, `List` takes a snapshot, and `Watch` follows changes. An unregistered name produces `NOT_FOUND` for Check. Watch starts with `SERVICE_UNKNOWN` and stays open for registration. A slow watcher receives the latest state when it resumes.

Enable [server reflection](https://grpc.io/docs/guides/reflection/) by supplying a descriptor set for the APIs you want to expose. Include imports so clients can resolve related messages.

```sh
protoc -I examples --include_imports --descriptor_set_out=greeter.pb greeter.proto
```

```ts
import { readFileSync } from "node:fs";
import { addReflection } from "grpc-protocol/reflection";

addReflection(server, readFileSync("greeter.pb"));
```

Both v1 and v1alpha list the registered services. File, symbol and extension lookups use the descriptors in the supplied set. Enable reflection on listeners where callers may inspect those schemas.

### Shutdown

Mark a service as `NOT_SERVING` before draining. End long-lived watches and streams with their call signals as needed. `await server.close()` waits up to five seconds for active calls. Supply a grace period in milliseconds, or use `server.close(0)` for immediate shutdown. `channel.close()` cancels outstanding requests and closes pooled sessions. The channel also supports `using` and the server supports `await using`.

