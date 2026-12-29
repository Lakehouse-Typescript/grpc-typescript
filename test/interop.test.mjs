import assert from "node:assert/strict";
import { test } from "node:test";
import { once } from "node:events";
import { promisify } from "node:util";
import * as grpc from "@grpc/grpc-js";
import { loadSync } from "@grpc/proto-loader";
import {
  createClient,
  createServer,
  GrpcError,
  Status,
} from "../dist/index.js";
import { loadSchema, serviceFromSchema } from "../dist/protobuf.js";

const path = "examples/greeter.proto";
const { schema } = await loadSchema([path]);
const greeter = serviceFromSchema(schema, "demo.v1.Greeter");
const OtherGreeter = grpc.loadPackageDefinition(loadSync(path)).demo.v1.Greeter;
const binary = Buffer.from([0, 128, 250, 255]);
const failure = "invalid %20 + 🍎\nsecond line";

test("grpc-js calls the TypeScript server using its own Protobuf loader", async (t) => {
  const server = createServer({ compression: "gzip" }).addService(greeter, {
    sayHello({ name }, ctx) {
      if (!name)
        throw new GrpcError(Status.INVALID_ARGUMENT, failure, {
          metadata: { "why-bin": binary },
        });
      ctx.headers.set("reply", ctx.metadata.get("question"));
      ctx.trailers.set("end-bin", ctx.metadata.get("start-bin"));
      return { message: "Hi " + name };
    },
    countDown: ({ name }) => [3, 2, 1].map((n) => ({ message: name + n })),
    async welcomeAll(requests) {
      return {
        message: (await Array.fromAsync(requests, (x) => x.name)).join(","),
      };
    },
    async *chat(requests) {
      for await (const { name } of requests) yield { message: name };
    },
  });
  const url = new URL(await server.listen());
  const client = new OtherGreeter(url.host, grpc.credentials.createInsecure(), {
    "grpc.default_compression_algorithm": grpc.compressionAlgorithms.gzip,
  });
  t.after(async () => {
    client.close();
    await server.close(0);
  });
  const metadata = new grpc.Metadata();
  metadata.set("question", "hi");
  metadata.set("start-bin", binary);
  const result = Promise.withResolvers();
  const call = client.sayHello({ name: "Ada" }, metadata, (err, value) =>
    err ? result.reject(err) : result.resolve(value),
  );
  const headers = once(call, "metadata");
  const status = once(call, "status");
  assert.equal((await result.promise).message, "Hi Ada");
  assert.deepEqual((await headers)[0].get("reply"), ["hi"]);
  assert.deepEqual((await status)[0].metadata.get("end-bin"), [binary]);
  const unary = promisify(client.sayHello.bind(client));
  await assert.rejects(
    unary({ name: "" }),
    (e) =>
      e.code === Status.INVALID_ARGUMENT &&
      e.details === failure &&
      binary.equals(e.metadata.get("why-bin")[0]),
  );
  assert.deepEqual(
    await Array.fromAsync(client.countDown({ name: "a" }), (r) => r.message),
    ["a3", "a2", "a1"],
  );
  const response = new Promise((resolve, reject) => {
    const upload = client.welcomeAll((err, value) =>
      err ? reject(err) : resolve(value),
    );
    upload.write({ name: "one" });
    upload.end({ name: "two" });
  });
  assert.deepEqual(await response, { message: "one,two" });
  const chat = client.chat();
  const replies = chat[Symbol.asyncIterator]();
  for (const name of ["one", "two", "three"]) {
    chat.write({ name });
    assert.deepEqual((await replies.next()).value, { message: name });
  }
  chat.end();
  assert.equal((await replies.next()).done, true);
});

test("TypeScript client calls grpc-js over a shared connection in all four modes", async (t) => {
  const server = new grpc.Server({
    "grpc.default_compression_algorithm": grpc.compressionAlgorithms.gzip,
  });
  server.addService(OtherGreeter.service, {
    sayHello(call, callback) {
      const metadata = new grpc.Metadata();
      metadata.set("trace-bin", binary);
      if (!call.request.name)
        return callback({
          code: grpc.status.NOT_FOUND,
          details: failure,
          metadata,
        });
      call.sendMetadata(call.metadata);
      callback(null, { message: call.request.name }, metadata);
    },
    countDown(call) {
      for (let i = 3; i > 0; i--) call.write({ message: String(i) });
      call.end();
    },
    welcomeAll(call, callback) {
      const names = [];
      call.on("data", ({ name }) => names.push(name));
      call.on("end", () => callback(null, { message: names.join(",") }));
    },
    chat(call) {
      call.on("data", ({ name }) => call.write({ message: "echo " + name }));
      call.on("end", () => call.end());
    },
  });
  const port = await promisify(server.bindAsync.bind(server))(
    "127.0.0.1:0",
    grpc.ServerCredentials.createInsecure(),
  );
  const client = createClient("127.0.0.1:" + port, {
    compression: "gzip",
    timeoutMs: 5000,
  });
  t.after(() => {
    client.close();
    server.forceShutdown();
  });
  const api = client.bind(greeter);
  let head, tail;
  const large = "hello".repeat(65536);
  const response = await api.sayHello(
    { name: large },
    {
      metadata: { "request-bin": binary },
      onHeaders: (m) => {
        head = m.get("request-bin");
      },
      onTrailers: (m) => {
        tail = m.get("trace-bin");
      },
    },
  );
  assert.equal(response.message, large);
  assert.deepEqual(head, binary);
  assert.deepEqual(tail, binary);
  await assert.rejects(
    api.sayHello({}),
    (e) =>
      e instanceof GrpcError &&
      e.code === Status.NOT_FOUND &&
      e.message === failure &&
      binary.equals(e.metadata.get("trace-bin")),
  );
  assert.deepEqual(await Array.fromAsync(api.countDown({}), (r) => r.message), [
    "3",
    "2",
    "1",
  ]);
  const names = [{ name: "one" }, { name: "two" }];
  assert.equal((await api.welcomeAll(names)).message, "one,two");
  assert.equal((await api.welcomeAll([])).message, "");
  assert.deepEqual(await Array.fromAsync(api.chat(names), (r) => r.message), [
    "echo one",
    "echo two",
  ]);
  assert.deepEqual(await Array.fromAsync(api.chat([])), []);
});
