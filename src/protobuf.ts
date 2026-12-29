import { readFile, stat } from "node:fs/promises";
import { dirname, isAbsolute, posix, relative, resolve, sep } from "node:path";
import {
  compileProtoFilesWithDiagnostics,
  decodeMessage,
  encodeMessage,
  generateTypeScript,
  getWellKnownProtoSource,
  parseProto,
  type FileDescriptor,
  type GeneratedTypeScriptFile,
  type ProtoFile,
  type SchemaDescriptor,
  type ServiceDescriptor,
} from "buffers-protocol";
import {
  defineService,
  type Codec,
  type Kind,
  type Method,
} from "./service.js";

export function messageCodec<T extends object = Record<string, unknown>>(
  schema: SchemaDescriptor,
  type: string,
): Codec<T> {
  const message = schema.messages.get(type);
  if (!message) throw new TypeError("Unknown message " + type);
  return {
    encode: (value) => encodeMessage(schema, message, value),
    decode: (data) => decodeMessage<T>(schema, message, data),
  };
}

function claim(used: Set<string>, name: string) {
  let candidate = name;
  for (let n = 2; used.has(candidate); n++) candidate = name + "_" + n;
  used.add(candidate);
  return candidate;
}

function rpcMethods(service: ServiceDescriptor) {
  const used = new Set(["then", "__proto__"]);
  return service.methods.map((method) => {
    const local = claim(
      used,
      method.name[0]!.toLowerCase() + method.name.slice(1),
    );
    const kind: Kind = method.clientStreaming
      ? method.serverStreaming
        ? "bidi"
        : "clientStream"
      : method.serverStreaming
        ? "serverStream"
        : "unary";
    return { local, kind, ...method };
  });
}

/** Bind a runtime schema directly. Use generateBindings for compile-time message types. */
export function serviceFromSchema(schema: SchemaDescriptor, name: string) {
  const service = schema.services.get(name);
  if (!service) throw new TypeError("Unknown service " + name);
  const methods: Record<
    string,
    Method<Record<string, unknown>, Record<string, unknown>>
  > = Object.create(null);
  for (const method of rpcMethods(service)) {
    methods[method.local] = Object.freeze({
      name: method.name,
      kind: method.kind,
      input: messageCodec(schema, method.inputType),
      output: messageCodec(schema, method.outputType),
    });
  }
  return defineService(name, methods);
}

function validateName(name: string) {
  if (
    !name.endsWith(".proto") ||
    /[\\:\x00-\x1f]/.test(name) ||
    name.split("/").some((p) => !p || p === ".." || p === ".")
  )
    throw new TypeError("Expected a relative .proto path: " + name);
}

function inside(root: string, path: string) {
  const name = relative(root, path);
  return !isAbsolute(name) && name !== ".." && !name.startsWith(".." + sep);
}

async function locate(file: string, roots: string[]) {
  for (const root of roots) {
    const filename = resolve(root, file);
    if (!inside(root, filename)) continue;
    try {
      if ((await stat(filename)).isFile()) return filename;
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code !== "ENOENT") throw cause;
    }
  }
  return undefined;
}

export async function loadSchema(
  inputs: readonly string[],
  protoPaths: readonly string[] = [],
) {
  if (!inputs.length) throw new TypeError("Provide a .proto input file");
  const roots = [...protoPaths, process.cwd()].map((root) => resolve(root));
  const paths = new Map<string, string>();
  const files: ProtoFile[] = [];
  function include(name: string, path: string) {
    validateName(name);
    if (paths.has(name) && paths.get(name) !== path)
      throw new Error("Conflicting paths for " + name);
    paths.set(name, path);
  }
  for (const input of inputs) {
    const filename = await locate(input, [...roots, dirname(resolve(input))]);
    if (!filename) throw new Error("Missing input file " + input);
    const root =
      roots.find((dir) => inside(dir, filename)) ?? dirname(filename);
    if (!roots.includes(root)) roots.push(root);
    include(relative(root, filename).split(sep).join("/"), filename);
  }
  const entries = [...paths.keys()];
  // Iterating the map also visits imports discovered while reading earlier files.
  for (const [name, filename] of paths) {
    const file = parseProto(await readFile(filename, "utf8"), name);
    files.push(file);
    for (const dep of file.imports) {
      validateName(dep.path);
      if (getWellKnownProtoSource(dep.path) !== undefined) continue;
      const imported = await locate(dep.path, [...roots, dirname(filename)]);
      if (imported) include(dep.path, imported);
      else if (dep.modifier !== "weak")
        throw new Error("Missing import " + dep.path + " in " + name);
    }
  }
  return { ...compileProtoFilesWithDiagnostics(files), entries };
}

// Match the public names assigned by buffers-protocol to nested types and keywords.
const keywords = new Set(
  "abstract accessor any assert asserts async await bigint boolean break case catch class const constructor continue debugger declare default delete do else enum export extends false finally for from function get global globalThis if implements import in infer instanceof interface is keyof let module namespace never new null number object of out package private protected public readonly require return satisfies set static string super switch symbol this throw true try type typeof undefined unique unknown using var void while with yield".split(
    " ",
  ),
);
function identifier(name: string) {
  return name
    .split(".")
    .map((part) => (keywords.has(part) ? "$" + part : part))
    .join("_");
}

function references(schema: SchemaDescriptor) {
  const result = new Map<string, { file: string; symbol: string }>();
  const reserved = new Set<string>();
  const types = (file: FileDescriptor) =>
    [...file.messages.keys(), ...file.enums.keys()].sort();
  for (const file of schema.files.values()) {
    if (file.name.startsWith("google/protobuf/")) {
      for (const type of types(file))
        claim(reserved, "_wkt_" + identifier(type));
    }
  }
  for (const file of schema.files.values()) {
    const used = new Set(reserved);
    for (const type of types(file)) {
      const name = file.packageName
        ? type.slice(file.packageName.length + 1)
        : type;
      const symbol = claim(used, identifier(name));
      if (file.messages.has(type))
        result.set(type, { file: file.name, symbol });
    }
  }
  return result;
}

export function generateBindings(
  schema: SchemaDescriptor,
  entries: readonly string[] = [...schema.files.keys()].filter(
    (name) => !name.startsWith("google/protobuf/"),
  ),
): GeneratedTypeScriptFile[] {
  const refs = references(schema);
  const selected = new Set<string>();
  const services: GeneratedTypeScriptFile[] = [];
  function include(name: string): FileDescriptor {
    validateName(name);
    const file = schema.files.get(name);
    if (!file) throw new Error("Unknown schema file " + name);
    if (selected.has(name)) return file;
    selected.add(name);
    for (const dep of file.imports) {
      if (
        dep.modifier === "option" ||
        getWellKnownProtoSource(dep.path) !== undefined
      )
        continue;
      if (dep.modifier !== "weak" || schema.files.has(dep.path))
        include(dep.path);
    }
    return file;
  }
  for (const entry of new Set(entries)) {
    const file = include(entry);
    const imports = new Map<string, string>();
    const lines: string[] = [];
    function codec(type: string) {
      const ref = refs.get(type);
      if (!ref) throw new Error("Unknown RPC message " + type);
      include(ref.file);
      const path = posix.relative(
        posix.dirname(entry),
        ref.file.replace(/\.proto$/, "_pb.js"),
      );
      const specifier = path.startsWith("../") ? path : "./" + path;
      const alias = imports.get(specifier) ?? "$pb" + imports.size;
      imports.set(specifier, alias);
      return alias + "." + ref.symbol;
    }
    for (const service of file.services.values()) {
      if (!service.methods.length) continue;
      const symbol = identifier(service.fullName.split(".").at(-1)!);
      lines.push(
        "",
        "export const " +
          symbol +
          " = $grpc.defineService(" +
          JSON.stringify(service.fullName) +
          ", {",
      );
      for (const rpc of rpcMethods(service)) {
        lines.push(
          "  " +
            JSON.stringify(rpc.local) +
            ": $grpc." +
            rpc.kind +
            "(" +
            [
              codec(rpc.inputType),
              codec(rpc.outputType),
              JSON.stringify(rpc.name),
            ].join(", ") +
            "),",
        );
      }
      lines.push("});");
    }
    if (lines.length) {
      services.push({
        name: entry.replace(/\.proto$/, "_grpc.ts"),
        content: [
          "// Generated by grpc-typescript. Edit the source schema to regenerate.",
          'import * as $grpc from "@lakehouse-typescript/grpc";',
          ...Array.from(
            imports,
            ([path, alias]) =>
              "import * as " + alias + " from " + JSON.stringify(path) + ";",
          ),
          ...lines,
          "",
        ].join("\n"),
      });
    }
  }
  const codecs = generateTypeScript(schema, { files: [...selected].sort() });
  return [...codecs, ...services].sort((a, b) =>
    a.name < b.name ? -1 : a.name > b.name ? 1 : 0,
  );
}
