#!/usr/bin/env node
import { buffer } from "node:stream/consumers";
import { compileProtoFiles } from "buffers-protocol";
import {
  decodeCodeGeneratorRequest,
  encodeCodeGeneratorResponse,
  fileDescriptorToProto,
} from "buffers-protocol/plugin";
import { generateBindings } from "./protobuf.js";

try {
  const request = decodeCodeGeneratorRequest(await buffer(process.stdin));
  if (request.parameter)
    throw new Error("Unknown grpc-ts option " + request.parameter);
  if (!request.filesToGenerate.length)
    throw new Error("Expected a .proto file");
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
