import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { promisify } from "node:util";
import {
  createClient,
  createServer,
  GrpcError,
  Status,
} from "../dist/index.js";
import { loadSchema, serviceFromSchema } from "../dist/protobuf.js";

const exec = promisify(execFile);
const { schema } = await loadSchema(["scripts/interop.proto"]);
const service = serviceFromSchema(schema, "grpc.testing.TestService");
const initial = "x-grpc-test-echo-initial";
const trailing = "x-grpc-test-echo-trailing-bin";

function echoMetadata(context) {
  const head = context.metadata.get(initial);
  const tail = context.metadata.get(trailing);
  if (head) context.headers.set(initial, head);
  if (tail) context.trailers.set(trailing, tail);
}

function checkStatus({ responseStatus }) {
  if (responseStatus?.code)
    throw new GrpcError(responseStatus.code, responseStatus.message);
}

function payload(size) {
  if (size < 0 || size > 4 * 1024 * 1024)
    throw new GrpcError(Status.INVALID_ARGUMENT, "Invalid response size");
  return { payload: { body: Buffer.alloc(size) } };
}

const handlers = {
  emptyCall: () => ({}),
  unaryCall(request, context) {
    echoMetadata(context);
    checkStatus(request);
    return payload(request.responseSize);
  },
  async streamingInputCall(requests) {
    let aggregatedPayloadSize = 0;
    for await (const req of requests)
      aggregatedPayloadSize += req.payload?.body.length ?? 0;
    return { aggregatedPayloadSize };
  },
  async *streamingOutputCall(request, { signal }) {
    checkStatus(request);
    for (const { size, intervalUs } of request.responseParameters) {
      if (intervalUs) await sleep(intervalUs / 1000, undefined, { signal });
      yield payload(size);
    }
  },
  async *fullDuplexCall(requests, context) {
    echoMetadata(context);
    for await (const req of requests)
      yield* this.streamingOutputCall(req, context);
  },
};

async function testServer(executable) {
  const server = createServer({ onError: console.error }).addService(
    service,
    handlers,
  );
  const target = new URL(await server.listen());
  try {
    const cases = [
      "empty_unary",
      "large_unary",
      "client_streaming",
      "server_streaming",
      "ping_pong",
      "empty_stream",
      "timeout_on_sleeping_server",
      "cancel_after_begin",
      "cancel_after_first_response",
      "status_code_and_message",
      "special_status_message",
      "custom_metadata",
      "unimplemented_method",
      "unimplemented_service",
      "rpc_soak",
      "channel_soak",
    ];
    for (const name of cases) {
      await exec(
        executable,
        [
          "--server_host=" + target.hostname,
          "--server_port=" + target.port,
          "--test_case=" + name,
        ],
        { timeout: 20000 },
      );
      console.log("Go client passed", name);
    }
  } finally {
    await server.close(0);
  }
}

async function testClient(executable) {
  const child = spawn(executable, [], { stdio: ["ignore", "pipe", "inherit"] });
  const exited = once(child, "exit");
  try {
    const [data] = await Promise.race([
      once(child.stdout, "data", { signal: AbortSignal.timeout(10000) }),
      exited.then(() => {
        throw new Error("Go server exited before startup");
      }),
    ]);
    const client = createClient(data.toString().trim(), { timeoutMs: 3000 });
    try {
      const api = client.bind(service);
      await api.emptyCall({});
      const message = { responseSize: 314159, ...payload(271828) };
      const result = await api.unaryCall(message, { compression: "gzip" });
      assert.equal(result.payload.body.length, 314159);
      const lengths = [27182, 8, 1828, 45904];
      assert.equal(
        (await api.streamingInputCall(lengths.map(payload)))
          .aggregatedPayloadSize,
        74922,
      );
      const sizes = [31415, 9, 2653, 58979];
      const responseParameters = sizes.map((size) => ({ size }));
      const lengthsOf = (source) =>
        Array.fromAsync(source, (r) => r.payload.body.length);
      assert.deepEqual(
        await lengthsOf(api.streamingOutputCall({ responseParameters })),
        sizes,
      );
      assert.deepEqual(
        await lengthsOf(
          api.fullDuplexCall(
            responseParameters.map((p) => ({ responseParameters: [p] })),
          ),
        ),
        sizes,
      );
      assert.deepEqual(await Array.fromAsync(api.fullDuplexCall([])), []);
      const text = "  valid % + こんにちは\n";
      await assert.rejects(
        api.unaryCall({
          responseStatus: { code: Status.INVALID_ARGUMENT, message: text },
        }),
        { code: Status.INVALID_ARGUMENT, message: text },
      );
      let head, tail;
      const binary = Buffer.from([0, 128, 255]);
      await api.unaryCall(
        { responseSize: 1 },
        {
          metadata: { [initial]: "sample", [trailing]: binary },
          onHeaders: (m) => {
            head = m.get(initial);
          },
          onTrailers: (m) => {
            tail = m.get(trailing);
          },
        },
      );
      assert.equal(head, "sample");
      assert.deepEqual(tail, binary);
      await assert.rejects(
        Array.fromAsync(
          api.streamingOutputCall(
            { responseParameters: [{ size: 1, intervalUs: 500000 }] },
            { timeoutMs: 50 },
          ),
        ),
        { code: Status.DEADLINE_EXCEEDED },
      );
      console.log(
        "TypeScript client passed unary, streams, gzip, errors, metadata and deadline checks against Go",
      );
    } finally {
      client.close();
    }
  } finally {
    child.kill();
    await exited;
  }
}

const work = await mkdtemp(join(tmpdir(), "grpc-interop-"));
try {
  const version = process.env.GRPC_GO_VERSION ?? "latest";
  const { stdout } = await exec("go", [
    "mod",
    "download",
    "-json",
    "google.golang.org/grpc@" + version,
  ]);
  const { Dir: cwd, Version } = JSON.parse(stdout);
  console.log("Testing against grpc-go", Version);
  const client = join(work, "client");
  const server = join(work, "server");
  await exec("go", ["build", "-p", "4", "-o", client, "./interop/client"], {
    cwd,
  });
  await exec(
    "go",
    ["build", "-p", "4", "-o", server, resolve("scripts/interop-server.go")],
    { cwd },
  );
  await testServer(client);
  await testClient(server);
} finally {
  await rm(work, { recursive: true, force: true });
}
