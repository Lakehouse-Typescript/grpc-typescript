import assert from "node:assert/strict";
import { test } from "node:test";
import { execFileSync } from "node:child_process";
import { mkdtemp, mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { pathToFileURL } from "node:url";
import {
  parseProto,
  compileProtoFiles,
  encodeMessage,
  decodeMessage,
  getWellKnownProtoSource,
} from "buffers-protocol";
import { createClient, createServer } from "../dist/index.js";
import {
  generateBindings,
  loadSchema,
  messageCodec,
  serviceFromSchema,
} from "../dist/protobuf.js";

const cli = resolve("dist/cli.js");

async function project(t) {
  const work = await mkdtemp(resolve(".bindings-"));
  t.after(() => rm(work, { recursive: true, force: true }));
  await mkdir(join(work, "messages"));
  await mkdir(join(work, "app/v1"), { recursive: true });
  return work;
}

test("generated modules handle imports, nested symbol collisions, reserved names, well-known messages and bigint", async (t) => {
  const dir = await project(t);
  await writeFile(
    join(dir, "messages/types.proto"),
    [
      'syntax = "proto3"; package pkg;',
      "message Box { message Row { uint64 id = 1; } }",
      "message Box_Row { string text = 1; }",
      "message class { string label = 1; }",
    ].join("\n"),
  );
  await writeFile(
    join(dir, "app/v1/api.proto"),
    [
      'syntax = "proto3"; package pkg;',
      'import "messages/types.proto"; import "google/protobuf/empty.proto";',
      "service Store {",
      "  rpc Get(Box.Row) returns (Box_Row);",
      "  rpc Then(class) returns (google.protobuf.Empty);",
      "}",
      "service Second { rpc List(google.protobuf.Empty) returns (stream Box.Row); }",
    ].join("\n"),
  );
  const { schema, entries } = await loadSchema(["app/v1/api.proto"], [dir]);
  const files = generateBindings(schema, entries);
  assert.deepEqual(
    files.map((f) => f.name),
    [
      "app/v1/api_grpc.ts",
      "app/v1/api_pb.ts",
      "google/protobuf/empty_pb.ts",
      "messages/types_pb.ts",
    ],
  );
  assert.deepEqual(generateBindings(schema, entries), files);
  execFileSync(
    process.execPath,
    [cli, "generate", "-I", dir, "-o", "gen", join(dir, "app/v1/api.proto")],
    { cwd: dir },
  );
  for (const file of files)
    assert.equal(
      await readFile(join(dir, "gen", file.name), "utf8"),
      file.content,
    );
  await writeFile(
    join(dir, "tsconfig.json"),
    JSON.stringify({
      compilerOptions: {
        module: "NodeNext",
        target: "ES2023",
        strict: true,
        skipLibCheck: true,
        outDir: "out",
        rootDir: "gen",
        noEmitOnError: true,
      },
      include: ["gen/**/*.ts"],
    }),
  );
  execFileSync(resolve("node_modules/.bin/tsc"), ["-p", dir], {
    stdio: "inherit",
  });
  const { Store, Second } = await import(
    pathToFileURL(join(dir, "out/app/v1/api_grpc.js"))
  );
  assert.equal(Store.methods.then_2.name, "Then");
  const value = 18446744073709551615n;
  const server = createServer()
    .addService(Store, {
      get: ({ id }) => ({ text: String(id) }),
      then_2: () => ({}),
    })
    .addService(Second, { list: () => [{ id: value }] });
  const channel = createClient(await server.listen(), { timeoutMs: 3000 });
  try {
    const dynamic = channel.bind(serviceFromSchema(schema, "pkg.Store"));
    assert.equal((await dynamic.get({ id: value })).text, String(value));
    await channel.bind(Store).then_2({ label: "test" });
    assert.deepEqual(
      await Array.fromAsync(channel.bind(Second).list({}), (x) => x.id),
      [value],
    );
  } finally {
    channel.close();
    await server.close(0);
  }
});

test("compiler diagnoses unsupported paths and unresolved symbols before writing", async (t) => {
  const dir = await project(t);
  const input = join(dir, "test.proto");
  await assert.rejects(loadSchema([]), /input/);
  await assert.rejects(loadSchema(["missing.proto"], [dir]), /Missing input/);
  await writeFile(input, 'syntax="proto3"; import "../other.proto";');
  await assert.rejects(loadSchema([input], [dir]), /relative/);
  await writeFile(input, 'syntax="proto3"; import "other.proto";');
  await assert.rejects(loadSchema([input], [dir]), /Missing import/);
  await writeFile(
    input,
    'syntax="proto3"; service Broken { rpc Broken(Missing) returns (Missing); }',
  );
  await assert.rejects(loadSchema([input], [dir]));
  const schema = compileProtoFiles([
    parseProto('syntax="proto3"; message A {}', "a.proto"),
  ]);
  assert.equal(generateBindings(schema).length, 1);
  assert.throws(
    () => generateBindings(schema, ["../escape.proto"]),
    /relative/,
  );
  assert.throws(() => generateBindings(schema, ["missing.proto"]), /Unknown/);
  assert.throws(() => messageCodec(schema, "Missing"), /Unknown/);
  assert.throws(() => serviceFromSchema(schema, "Missing"), /Unknown/);
  assert.match(
    execFileSync(process.execPath, [cli, "--help"], { encoding: "utf8" }),
    /grpc-typescript generate/,
  );
  assert.throws(
    () => execFileSync(process.execPath, [cli, "generate"], { stdio: "pipe" }),
    /Usage/,
  );
  assert.throws(
    () =>
      execFileSync(process.execPath, [cli, "generate", input], {
        stdio: "pipe",
      }),
    /Missing/,
  );
});

test("protoc plugin handles help and version before decoding stdin", () => {
  const run = (flag) =>
    execFileSync(process.execPath, ["dist/protoc.js", flag], {
      encoding: "utf8",
      input: Buffer.from([0xff]),
    });
  const help = run("--help");
  assert.match(help, /^Usage: protoc-gen-grpc-ts /);
  assert.equal(run("-h"), help);
  assert.match(run("--version").trim(), /^\d+\.\d+\.\d+/);
});

test("protoc plugin returns generated modules and reports errors on its binary response channel", () => {
  const path = "google/protobuf/compiler/plugin.proto";
  const schema = compileProtoFiles([
    parseProto(getWellKnownProtoSource(path), path),
  ]);
  const generate = (request) => {
    const input = encodeMessage(
      schema,
      "google.protobuf.compiler.CodeGeneratorRequest",
      request,
    );
    const response = execFileSync(process.execPath, ["dist/protoc.js"], {
      input,
    });
    return decodeMessage(
      schema,
      "google.protobuf.compiler.CodeGeneratorResponse",
      response,
    );
  };
  const descriptor = {
    name: "request.proto",
    syntax: "proto3",
    messageType: [{ name: "Packet" }],
    service: [
      {
        name: "Echo",
        method: [{ name: "Call", inputType: ".Packet", outputType: ".Packet" }],
      },
    ],
  };
  const { file, error } = generate({
    fileToGenerate: [descriptor.name],
    protoFile: [descriptor],
  });
  assert.equal(error, undefined);
  assert.deepEqual(
    file.map((entry) => entry.name),
    ["request_grpc.ts", "request_pb.ts"],
  );
  assert.match(file[0].content, /defineService\("Echo"/);
  assert.match(generate({}).error, /Expected/);
  assert.match(generate({ parameter: "unknown" }).error, /Unknown/);
});
