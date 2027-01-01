#!/usr/bin/env node
import { createRequire } from "node:module";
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
  "  --version           Print the installed version",
  "",
  "Example:",
  "  grpc-typescript generate -I proto -o generated hello.proto",
].join("\n");

async function main() {
  if (process.argv.length === 3 && process.argv[2] === "--version") {
    const { version } = createRequire(import.meta.url)("../package.json") as {
      version: string;
    };
    console.log(version);
    return;
  }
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
  if (
    cause instanceof Error &&
    "code" in cause &&
    cause.code === "ERR_PARSE_ARGS_UNKNOWN_OPTION"
  ) {
    console.error("Run grpc-typescript --help for usage.");
  }
  process.exitCode = 1;
});
