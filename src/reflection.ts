import {
  compileProtoFiles,
  decodeMessage,
  parseProto,
  type FileDescriptor,
} from "buffers-protocol";
import { fileDescriptorToProto } from "buffers-protocol/plugin";
import { messageCodec } from "./protobuf.js";
import { bidi, defineService } from "./service.js";
import type { Server } from "./server.js";
import { Status } from "./status.js";

// Both reflection versions share the same message layout.
const schema = compileProtoFiles([
  parseProto(
    `
  syntax = "proto3";
  package reflection;
  message Set { repeated bytes file = 1; }
  message Header { string name = 1; }
  message Extension { string containing_type = 1; int32 extension_number = 2; }
  message Request {
    string host = 1;
    oneof query {
      string file_by_filename = 3;
      string file_containing_symbol = 4;
      Extension file_containing_extension = 5;
      string all_extension_numbers_of_type = 6;
      string list_services = 7;
    }
  }
  message Files { repeated bytes file_descriptor_proto = 1; }
  message Numbers { string base_type_name = 1; repeated int32 extension_number = 2; }
  message Service { string name = 1; }
  message Services { repeated Service service = 1; }
  message Failure { int32 error_code = 1; string error_message = 2; }
  message Response {
    string valid_host = 1;
    Request original_request = 2;
    oneof result {
      Files file_descriptor_response = 4;
      Numbers all_extension_numbers_response = 5;
      Services list_services_response = 6;
      Failure error_response = 7;
    }
  }
`,
    "reflection.proto",
  ),
]);

export interface ReflectionRequest {
  host?: string;
  query?:
    | {
        case:
          | "fileByFilename"
          | "fileContainingSymbol"
          | "allExtensionNumbersOfType"
          | "listServices";
        value: string;
      }
    | {
        case: "fileContainingExtension";
        value: { containingType: string; extensionNumber: number };
      };
}

export type ReflectionResult =
  | { case: "listServicesResponse"; value: { service: { name: string }[] } }
  | {
      case: "fileDescriptorResponse";
      value: { fileDescriptorProto: Uint8Array[] };
    }
  | {
      case: "allExtensionNumbersResponse";
      value: { baseTypeName: string; extensionNumber: number[] };
    }
  | {
      case: "errorResponse";
      value: { errorCode: Status; errorMessage: string };
    };

export interface ReflectionResponse {
  validHost?: string;
  originalRequest: ReflectionRequest;
  result: ReflectionResult;
}

const info = bidi(
  messageCodec<ReflectionRequest>(schema, "reflection.Request"),
  messageCodec<ReflectionResponse>(schema, "reflection.Response"),
  "ServerReflectionInfo",
);
export const ServerReflection = defineService(
  "grpc.reflection.v1.ServerReflection",
  { serverReflectionInfo: info },
);
export const ServerReflectionAlpha = defineService(
  "grpc.reflection.v1alpha.ServerReflection",
  { serverReflectionInfo: info },
);

function index(set: Uint8Array) {
  // Keep the original serialized descriptors, including options and source locations.
  const raw = new Map<string, Uint8Array>();
  const { file } = decodeMessage<{ file: Uint8Array[] }>(
    schema,
    "reflection.Set",
    set,
  );
  if (!file.length)
    throw new Error("Provide a FileDescriptorSet with at least one file");
  const input = file.map((bytes) => {
    const { name } = decodeMessage<{ name: string }>(
      schema,
      "reflection.Header",
      bytes,
    );
    if (!name || raw.has(name))
      throw new Error("Missing or duplicate descriptor name: " + name);
    raw.set(name, bytes);
    return fileDescriptorToProto({ name, bytes });
  });
  const linked = compileProtoFiles(input);
  const symbols = new Map<string, FileDescriptor>();
  const extensions = new Map<string, Map<number, FileDescriptor>>();
  for (const f of linked.files.values()) {
    if (!raw.has(f.name))
      throw new Error("Include " + f.name + " with protoc --include_imports");
    for (const msg of f.messages.values()) {
      symbols.set(msg.fullName, f);
      for (const field of msg.fields)
        symbols.set(msg.fullName + "." + field.name, f);
      for (const key of msg.oneofs.keys())
        symbols.set(msg.fullName + "." + key, f);
    }
    for (const e of f.enums.values()) {
      symbols.set(e.fullName, f);
      const scope = e.fullName.slice(0, e.fullName.lastIndexOf(".") + 1);
      for (const key of e.values.keys()) symbols.set(scope + key, f);
    }
    for (const service of f.services.values()) {
      symbols.set(service.fullName, f);
      for (const method of service.methods)
        symbols.set(service.fullName + "." + method.name, f);
    }
    for (const ext of f.extensions.values()) {
      symbols.set(ext.fullName, f);
      const numbers =
        extensions.get(ext.extendee) ?? new Map<number, FileDescriptor>();
      numbers.set(ext.field.number, f);
      extensions.set(ext.extendee, numbers);
    }
  }
  function filesFor(root: FileDescriptor) {
    const names = new Set([root.name]);
    for (const name of names) {
      for (const dep of linked.files.get(name)!.imports) {
        if (raw.has(dep.path)) names.add(dep.path);
      }
    }
    return Array.from(names, (name) => raw.get(name)!);
  }
  return function lookup(
    query: ReflectionRequest["query"],
    server: Server,
  ): ReflectionResult {
    if (!query)
      return {
        case: "errorResponse",
        value: {
          errorCode: Status.INVALID_ARGUMENT,
          errorMessage: "Missing reflection query",
        },
      };
    let found: FileDescriptor | undefined;
    switch (query.case) {
      case "listServices":
        return {
          case: "listServicesResponse",
          value: { service: server.serviceNames.map((name) => ({ name })) },
        };
      case "fileByFilename":
        found = linked.files.get(query.value);
        break;
      case "fileContainingSymbol":
        found = symbols.get(query.value);
        break;
      case "fileContainingExtension":
        found = extensions
          .get(query.value.containingType)
          ?.get(query.value.extensionNumber);
        break;
      case "allExtensionNumbersOfType":
        if (linked.messages.has(query.value)) {
          const extensionNumber = Array.from(
            extensions.get(query.value)?.keys() ?? [],
          ).sort((a, b) => a - b);
          return {
            case: "allExtensionNumbersResponse",
            value: { baseTypeName: query.value, extensionNumber },
          };
        }
    }
    return found
      ? {
          case: "fileDescriptorResponse",
          value: { fileDescriptorProto: filesFor(found) },
        }
      : {
          case: "errorResponse",
          value: {
            errorCode: Status.NOT_FOUND,
            errorMessage: "Descriptor not found",
          },
        };
  };
}

/** Expose the supplied protoc FileDescriptorSet on both reflection service paths. */
export function addReflection(
  server: Server,
  descriptorSet: Uint8Array,
): Server {
  const lookup = index(descriptorSet);
  const handlers = {
    async *serverReflectionInfo(requests: AsyncIterable<ReflectionRequest>) {
      for await (const request of requests) {
        yield {
          validHost: request.host ?? "",
          originalRequest: request,
          result: lookup(request.query, server),
        };
      }
    },
  };
  return server
    .addService(ServerReflection, handlers)
    .addService(ServerReflectionAlpha, handlers);
}
