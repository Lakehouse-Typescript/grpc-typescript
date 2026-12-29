import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import assert from "node:assert/strict";
import { createServer } from "../dist/index.js";
import { loadSchema, serviceFromSchema } from "../dist/protobuf.js";
import { addReflection } from "../dist/reflection.js";

const exec = promisify(execFile);
const work = await mkdtemp(join(tmpdir(), "grpc-reflection-"));
const server = createServer({ onError: console.error });
try {
  const descriptor = join(work, "demo.pb");
  await exec(process.env.PROTOC ?? "protoc", [
    "-I",
    "examples",
    "--include_imports",
    "--descriptor_set_out=" + descriptor,
    "greeter.proto",
  ]);
  const { schema } = await loadSchema(["examples/greeter.proto"]);
  const service = serviceFromSchema(schema, "demo.v1.Greeter");
  server.addService(service, {
    sayHello: ({ name }) => ({ message: "Hello, " + name + "!" }),
    countDown: () => [3, 2, 1].map((i) => ({ message: String(i) })),
    welcomeAll: async (requests) => ({
      message: (await Array.fromAsync(requests, (r) => r.name)).join(","),
    }),
    async *chat(requests) {
      for await (const { name } of requests) yield { message: name };
    },
  });
  addReflection(server, await readFile(descriptor));
  const { host } = new URL(await server.listen());
  const call = async (...args) =>
    (
      await exec(
        process.env.GRPCURL ?? "grpcurl",
        ["-plaintext", "-max-time", "5", ...args],
        { timeout: 10000 },
      )
    ).stdout;
  assert.match(await call(host, "list"), /demo\.v1\.Greeter/);
  assert.match(await call(host, "describe", "demo.v1.Greeter"), /rpc SayHello/);
  const result = await call(
    "-d",
    '{"name":"Ada"}',
    host,
    "demo.v1.Greeter/SayHello",
  );
  assert.equal(JSON.parse(result).message, "Hello, Ada!");
  console.log("grpcurl discovered, described and invoked demo.v1.Greeter");
} finally {
  await server.close(0);
  await rm(work, { recursive: true, force: true });
}
