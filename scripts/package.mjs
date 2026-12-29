import { execFileSync } from "node:child_process";
import {
  mkdtempSync,
  writeFileSync,
  readFileSync,
  mkdirSync,
  rmSync,
} from "node:fs";
import assert from "node:assert/strict";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

const work = mkdtempSync(join(tmpdir(), "grpc-consumer-"));
const tsc = resolve("node_modules/.bin/tsc");
function run(file, args, cwd = work) {
  return execFileSync(file, args, {
    cwd,
    encoding: "utf8",
    stdio: ["ignore", "pipe", "inherit"],
  });
}

try {
  const [pkg] = JSON.parse(
    run("npm", ["pack", "--json", "--pack-destination", work], process.cwd()),
  );
  assert.equal(pkg.name, "@lakehouse-typescript/grpc");
  assert.ok(
    pkg.files.every(
      ({ path }) => !path.startsWith("test/") && !path.startsWith("scripts/"),
    ),
  );
  writeFileSync(
    join(work, "package.json"),
    JSON.stringify({ type: "module", private: true }),
  );
  run("npm", [
    "install",
    "--no-save",
    "--ignore-scripts",
    "--no-fund",
    "--no-audit",
    join(work, pkg.filename),
    "@types/node@>=22.15",
  ]);
  const dir = join(work, "node_modules", pkg.name);
  const read = (file) => readFileSync(join(dir, file), "utf8");
  for (const name of ["greeter.mts", "greeter.proto"])
    writeFileSync(join(work, name), read("examples/" + name));
  const bin = join(work, "node_modules/.bin");
  run(join(bin, "grpc-typescript"), [
    "generate",
    "-o",
    "generated",
    "greeter.proto",
  ]);
  if (process.env.PROTOC) {
    mkdirSync(join(work, "plugin"));
    run(process.env.PROTOC, [
      "--plugin=protoc-gen-grpc-ts=" + join(bin, "protoc-gen-grpc-ts"),
      "--grpc-ts_out=plugin",
      "greeter.proto",
    ]);
    for (const kind of ["plugin", "generated"]) {
      assert.ok(
        readFileSync(join(work, kind, "greeter_pb.ts"), "utf8").includes(
          "HelloRequest",
        ),
      );
    }
    assert.equal(
      readFileSync(join(work, "plugin/greeter_grpc.ts"), "utf8"),
      readFileSync(join(work, "generated/greeter_grpc.ts"), "utf8"),
    );
    console.log("protoc plugin matched standalone generation");
  }
  writeFileSync(
    join(work, "consumer.mts"),
    [
      'import { createClient, createServer } from "@lakehouse-typescript/grpc";',
      'import { Health, HealthRegistry } from "@lakehouse-typescript/grpc/health";',
      'import { loadSchema } from "@lakehouse-typescript/grpc/protobuf";',
      'import { Greeter } from "./generated/greeter_grpc.js";',
      'const client = createClient("127.0.0.1:1");',
      "const api = client.bind(Greeter);",
      "if (false) {",
      "  // @ts-expect-error The request requires a string name.",
      "  await api.sayHello({name: 4});",
      "  // @ts-expect-error The server-streaming response is an iterator.",
      '  await api.countDown({name:"test"}).then(() => {});',
      "}",
      "const server = createServer().addService(Health, new HealthRegistry());",
      'await loadSchema(["greeter.proto"]);',
      "client.close(); await server.close();",
    ].join("\n"),
  );
  writeFileSync(
    join(work, "tsconfig.json"),
    JSON.stringify({
      compilerOptions: {
        module: "NodeNext",
        target: "ES2023",
        strict: true,
        noEmitOnError: true,
        outDir: "out",
        rootDir: ".",
        types: ["node"],
      },
      include: ["*.mts", "generated/*.ts", "plugin/*.ts"],
    }),
  );
  execFileSync(tsc, ["-p", "."], { cwd: work, stdio: "inherit" });
  run(process.execPath, ["out/consumer.mjs"]);
  const output = run(process.execPath, ["out/greeter.mjs"]);
  assert.match(
    output,
    /Hello, Ada![\s\S]+Ada, 1[\s\S]+Welcome, Ada and Lin![\s\S]+Hi, Lin!/,
  );
  console.log("Installed and ran", pkg.filename, "(" + pkg.size + " bytes)");
} finally {
  rmSync(work, { recursive: true, force: true });
}
