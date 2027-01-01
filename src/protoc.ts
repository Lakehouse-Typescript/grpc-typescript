#!/usr/bin/env node
import { createRequire } from "node:module";
import { buffer } from "node:stream/consumers";

const args = process.argv.slice(2);
if (args.length === 0) {
  await generate();
} else if (args.length === 1 && (args[0] === "--help" || args[0] === "-h")) {
  console.log(`Usage: protoc-gen-grpc-ts [--help | --version]

Read a binary CodeGeneratorRequest from stdin and write a CodeGeneratorResponse to stdout.

Options:
  -h, --help  Show this help
  --version   Print the installed version

Example:
  protoc --grpc-ts_out=generated orders.proto`);
} else if (args.length === 1 && args[0] === "--version") {
  const { version } = createRequire(import.meta.url)("../package.json") as {
    version: string;
  };
  console.log(version);
} else {
  console.error(
    "Unexpected arguments. Run protoc-gen-grpc-ts --help for usage.",
  );
  process.exitCode = 1;
}

async function generate() {
  const { compileProtoFiles } = await import("buffers-protocol");
  const {
    decodeCodeGeneratorRequest,
    encodeCodeGeneratorResponse,
    fileDescriptorToProto,
  } = await import("buffers-protocol/plugin");
  const { generateBindings } = await import("./protobuf.js");
  try {
    const request = decodeCodeGeneratorRequest(await buffer(process.stdin));
    if (request.parameter) {
      throw new Error("Unknown grpc-ts option " + request.parameter);
    }
    if (!request.filesToGenerate.length) {
      throw new Error("Expected a .proto file");
    }
    const descriptors = new Map(
      [...request.protoFiles, ...request.sourceFileDescriptors].map((file) => [
        file.name,
        file,
      ]),
    );
    const schema = compileProtoFiles(
      Array.from(descriptors.values(), fileDescriptorToProto),
    );
    process.stdout.write(
      encodeCodeGeneratorResponse(
        generateBindings(schema, request.filesToGenerate),
      ),
    );
  } catch (cause) {
    process.stdout.write(
      encodeCodeGeneratorResponse(
        [],
        cause instanceof Error ? cause.message : String(cause),
      ),
    );
  }
}
