#!/usr/bin/env node
import { mkdir, writeFile } from "node:fs/promises";
import { dirname, resolve } from "node:path";
import { parseArgs } from "node:util";
import { loadSchema, generateBindings } from "./protobuf.js";

const help = [
  "Usage: grpc-typescript generate [-I proto-root] [-o output-dir] service.proto ...",
  "",
  "Generate TypeScript message codecs and gRPC service definitions.",
  "  -I, --proto-path    Directory for imports (repeatable)",
  "  -o, --out-dir       Output directory (default: current directory)",
  "  -h, --help          Display usage",
].join("\n");

async function main() {
  const { values, positionals } = parseArgs({
    allowPositionals: true,
    options: {
      help: { type: "boolean", short: "h" },
      "proto-path": { type: "string", multiple: true, short: "I" },
      "out-dir": { type: "string", short: "o", default: "." },
    },
  });
  if (values.help) return console.log(help);
  if (positionals.shift() !== "generate" || !positionals.length)
    throw new Error(help);
  const { schema, entries, warnings } = await loadSchema(
    positionals,
    values["proto-path"],
  );
  for (const warning of warnings) console.error(warning.message);
  for (const file of generateBindings(schema, entries)) {
    const target = resolve(values["out-dir"], file.name);
    await mkdir(dirname(target), { recursive: true });
    await writeFile(target, file.content);
  }
}

main().catch((cause: unknown) => {
  console.error(cause instanceof Error ? cause.message : String(cause));
  process.exitCode = 1;
});
