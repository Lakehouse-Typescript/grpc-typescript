# gRPC TypeScript - Build streaming clients and servers from Protobuf

Build a Node.js gRPC server and a typed client from one Protobuf service. Unary calls return promises. Streams use `for await` in both directions. The transport runs on Node's HTTP/2 implementation and shares connections across services.

**grpc-protocol** · ESM · Node.js 22.17+ on the 22.x line or 24.2+ · [Quick start](#try-it-locally) · [Install from source](#install-from-source) · [CLI](#command-line) · [Guide](https://github.com/Lakehouse-Typescript/grpc-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Try it locally

Run these commands from the repository root.

```sh
npm ci
npm run demo
```

The demo generates TypeScript from [greeter.proto](examples/greeter.proto), compiles [greeter.mts](examples/greeter.mts), starts a server on a free loopback port, and exercises all four RPC modes. The first reply is `Hello, Ada!`. Both sides close when the demo finishes.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `grpc-typescript`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

Run `npm run` to list the other tools. For example, `npm run --silent cli:protoc-gen-grpc-ts -- --help` shows the options for `protoc-gen-grpc-ts`.

### Test the npm archive

From the repository root, install the local build and the Protobuf runtime in a temporary app. Use the installed CLI to generate bindings for the bundled greeter.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz buffers-protocol
(cd "$app" && ./node_modules/.bin/grpc-typescript generate \
  -I node_modules/grpc-protocol/examples -o generated greeter.proto \
  && ls generated)
```

The listing shows `greeter_pb.ts` for the messages and `greeter_grpc.ts` for the service. Run the generator again for existing schemas to refresh the imports from `grpc-protocol`.

## Share a service

In an ESM TypeScript app with both packages installed, use NodeNext module resolution. Save this as `proto/hello.proto`.

```proto
syntax = "proto3";
package hello.v1;

message Request { string name = 1; }
message Reply { string message = 1; }

service Greeter {
  rpc SayHello(Request) returns (Reply);
}
```

Generate the message codecs and service definition.

```sh
./node_modules/.bin/grpc-typescript generate -I proto -o generated hello.proto
```

Use the same `Greeter` definition in the server and client. This example runs both in one process.

```ts
import { createClient, createServer } from "grpc-protocol";
import { Greeter } from "./generated/hello_grpc.js";

const server = createServer().addService(Greeter, {
  sayHello: ({ name }) => ({ message: "Hello, " + name + "!" }),
});

const channel = createClient(await server.listen(), { timeoutMs: 2000 });
try {
  const greeter = channel.bind(Greeter);
  const reply = await greeter.sayHello({ name: "Ada" });
  console.log(reply.message);
} finally {
  channel.close();
  await server.close();
}
```

## Calling conventions

| RPC | Client input | Client result | Server handler receives |
| --- | --- | --- | --- |
| Unary | One request | Promise of one reply | One request |
| Server streaming | One request | Async iterator of replies | One request |
| Client streaming | Iterable or async iterable | Promise of one reply | Async iterable of requests |
| Bidirectional | Iterable or async iterable | Async iterator of replies | Async iterable of requests |

The [guide](GUIDE.md) covers generated and runtime schemas, call metadata, error details, deadlines, cancellation, compression, TLS, health checks, reflection and graceful shutdown.

## Local checks

| Command | Coverage |
| --- | --- |
| `npm run build` | ESM JavaScript and TypeScript declarations |
| `npm test` | Strict types, streaming, HTTP/2 framing, TLS with OpenSSL, health, reflection, generators and interoperability with `@grpc/grpc-js` |
| `npm run coverage` | Local line, branch and function coverage |
| `npm run test:package` | Pack, install, generate, type-check and run in a fresh project. Set `PROTOC` to an executable path to include the plugin. |
| `npm run test:go` | Upstream grpc-go client cases and calls against the Go interop service. Uses the Go toolchain and module cache. |
| `npm run test:reflection` | Discover, describe and call the example through `grpcurl`. Uses `protoc` and `grpcurl` on PATH or the `PROTOC` and `GRPCURL` environment variables. |

The implementation follows the [gRPC HTTP/2 protocol](https://github.com/grpc/grpc/blob/master/doc/PROTOCOL-HTTP2.md) and the [interoperability test descriptions](https://github.com/grpc/grpc/blob/master/doc/interop-test-descriptions.md).

## Command line

After `npm run build`, use `node dist/cli.js --help` for options or `node dist/cli.js --version` to check the version. The installed command is `grpc-typescript`.

Run `node dist/cli.js generate -I examples -o generated greeter.proto` to generate the bundled service in `generated/`. With the package on your path, `protoc-gen-grpc-ts --help` shows how to use the compiler plugin instead.
