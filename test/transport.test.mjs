import test from "node:test";
import assert from "node:assert/strict";
import { once } from "node:events";
import { execFileSync } from "node:child_process";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { connect, createServer as http2, constants } from "node:http2";
import {
  createServer,
  createClient,
  bytes,
  defineService,
  unary,
  GrpcError,
  Status,
} from "../dist/index.js";

const service = defineService("wire.Test", {
  echo: unary(bytes, bytes, "Echo"),
});
const packet = Buffer.from([0, 0, 0, 0, 1, 42]);
const input = Buffer.from([42]);
const ok = { "content-type": "application/grpc" };
const headers = {
  ":method": "POST",
  ":path": "/wire.Test/Echo",
  te: "trailers",
  ...ok,
};

async function rawServer(t, respond) {
  const server = http2();
  const sessions = new Set();
  server.on("session", (s) => {
    sessions.add(s);
    s.on("close", () => sessions.delete(s));
  });
  server.on("stream", (stream, h) => {
    stream.on("error", () => {});
    stream.on("end", () => respond(stream, h));
    stream.resume();
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const client = createClient("127.0.0.1:" + server.address().port, {
    timeoutMs: 3000,
  });
  t.after(async () => {
    client.close();
    for (const session of sessions) session.destroy();
    await new Promise((resolve) => server.close(resolve));
  });
  return client.bind(service);
}

function reply(stream, data, trailers = { "grpc-status": "0" }, head = ok) {
  stream.respond(head, { waitForTrailers: true });
  stream.once("wantTrailers", () => stream.sendTrailers(trailers));
  stream.end(data);
}

test("a peer CANCEL at the deadline keeps the local timeout status", async (t) => {
  let now = Date.now();
  t.mock.method(Date, "now", () => now);
  const api = await rawServer(t, (stream, h) => {
    // The reset can arrive before Node runs the scheduled deadline callback.
    now += Number(h.elapsed);
    stream.close(constants.NGHTTP2_CANCEL);
  });
  for (const [elapsed, code] of [
    [2999, Status.CANCELLED],
    [3000, Status.DEADLINE_EXCEEDED],
    [3001, Status.DEADLINE_EXCEEDED],
  ]) {
    await assert.rejects(
      api.echo(input, { metadata: { elapsed: String(elapsed) } }),
      { code },
    );
  }
});

test("peer trailers, missing status, resets, unsupported compression and HTTP failures remain distinct", async (t) => {
  const api = await rawServer(t, (stream, h) => {
    switch (h.case) {
      case "status":
        return stream.respond(
          {
            ...ok,
            "grpc-status": "5",
            "grpc-message": "gone%20%2F%2B",
            "echo-bin": "AQ==, Ag",
          },
          { endStream: true },
        );
      case "premature":
        stream.respond({ ...ok, "grpc-status": "0" });
        return stream.end(packet);
      case "missing":
        stream.respond(ok);
        return stream.end(packet);
      case "reset":
        return stream.close(constants.NGHTTP2_CANCEL);
      case "refused":
        return stream.close(constants.NGHTTP2_REFUSED_STREAM);
      case "fallback":
        stream.respond({ ":status": 503 });
        return stream.end("busy");
      case "wrong":
        stream.respond({ "content-type": "application/grpc-web" });
        return stream.end();
      case "override":
        return reply(stream, "", { "grpc-status": "16" }, { ":status": 401 });
      case "badbinary":
        return reply(stream, packet, {
          "grpc-status": "0",
          "data-bin": "broken?",
        });
      case "duplicate":
        return reply(stream, Buffer.concat([packet, packet]));
      case "empty":
        return reply(stream, "");
      case "truncated":
        return reply(stream, packet.subarray(0, 5));
      case "encoding":
        return reply(stream, packet, undefined, {
          ...ok,
          "grpc-encoding": "bogus",
        });
      default:
        return reply(stream, packet);
    }
  });
  let metadata;
  await assert.rejects(
    api.echo(input, {
      metadata: { case: "status" },
      onTrailers: (m) => {
        metadata = m;
      },
    }),
    { code: 5, message: "gone /+" },
  );
  assert.deepEqual(metadata.getAll("echo-bin"), [
    Buffer.from([1]),
    Buffer.from([2]),
  ]);
  for (const [name, code] of Object.entries({
    missing: 2,
    premature: 13,
    reset: 1,
    refused: 14,
    fallback: 14,
    wrong: 2,
    override: 16,
    badbinary: 13,
    duplicate: 13,
    empty: 13,
    truncated: 13,
    encoding: 12,
  })) {
    await assert.rejects(
      api.echo(input, { metadata: { case: name } }),
      { code },
      name,
    );
  }
  assert.deepEqual(await api.echo(input), input);
});

test("a GOAWAY retires the old session and new calls connect again", async (t) => {
  const seen = new Set();
  const api = await rawServer(t, (stream) => {
    seen.add(stream.session);
    if (seen.size === 1) stream.session.goaway();
    reply(stream, packet);
  });
  assert.deepEqual(await api.echo(input), input);
  assert.deepEqual(await api.echo(input), input);
  assert.equal(seen.size, 2);
});

test("server rejects malformed requests, enforces deadlines and stays usable", async (t) => {
  const server = createServer().addService(service, {
    echo: (v, ctx) => (ctx.metadata.has("stall") ? new Promise(() => {}) : v),
  });
  const session = connect(await server.listen());
  t.after(async () => {
    session.destroy();
    await server.close(0);
  });
  async function send(extra = {}, body = packet) {
    const request = session.request(
      { ...headers, ...extra },
      { endStream: false },
    );
    const response = once(request, "response");
    let trailers;
    request.on("trailers", (m) => {
      trailers = m;
    });
    request.end(body);
    const [head] = await response;
    const data = Buffer.concat(await Array.fromAsync(request));
    return {
      http: head[":status"],
      status: Number((trailers ?? head)["grpc-status"]),
      data,
      head,
    };
  }
  assert.equal((await send({ ":method": "GET" })).http, 405);
  assert.equal((await send({ "content-type": "text/plain" })).http, 415);
  assert.equal((await send({ ":path": "/wire.Test/echo" })).status, 12);
  const bad = await send({ "grpc-encoding": "zstd" });
  assert.equal(bad.status, 12);
  assert.match(bad.head["grpc-accept-encoding"], /gzip/);
  assert.equal((await send({ "grpc-timeout": "123456789m" })).status, 3);
  assert.equal((await send({ "grpc-timeout": "0S" })).status, 4);
  assert.equal((await send({ "grpc-timeout": "20m", stall: "yes" })).status, 4);
  assert.equal((await send({ "data-bin": "??" })).status, 3);
  for (const body of [
    Buffer.alloc(0),
    packet.subarray(0, 2),
    Buffer.concat([packet, packet]),
    Buffer.from([2, 0, 0, 0, 0]),
  ]) {
    assert.equal((await send({}, body)).status, 13);
  }
  const response = await send({
    "content-type": "application/grpc+proto; charset=utf-8",
  });
  assert.equal(response.status, 0);
  assert.deepEqual(response.data, packet);
});

test("TLS authenticates servers and mutual TLS exposes the verified client certificate", async (t) => {
  const work = await mkdtemp(join(tmpdir(), "grpc-tls-"));
  t.after(() => rm(work, { recursive: true, force: true }));
  execFileSync(
    "openssl",
    [
      "req",
      "-x509",
      "-newkey",
      "rsa:2048",
      "-nodes",
      "-days",
      "1",
      "-subj",
      "/CN=localhost",
      "-addext",
      "subjectAltName=DNS:localhost,IP:127.0.0.1",
      "-keyout",
      "key.pem",
      "-out",
      "cert.pem",
    ],
    { cwd: work, stdio: "ignore" },
  );
  const key = await readFile(join(work, "key.pem"));
  const cert = await readFile(join(work, "cert.pem"));
  for (const mutual of [false, true]) {
    let peer;
    const server = createServer({
      tls: {
        key,
        cert,
        ca: cert,
        requestCert: mutual,
        rejectUnauthorized: true,
      },
    }).addService(service, {
      echo: (value, ctx) => {
        peer = ctx.peerCertificate;
        return value;
      },
    });
    const target = await server.listen();
    const client = createClient(target, {
      tls: {
        ca: cert,
        servername: "localhost",
        ...(mutual ? { key, cert } : {}),
      },
      timeoutMs: 3000,
    });
    const invalid = createClient(target, {
      tls: { servername: "localhost", ...(mutual ? { ca: cert } : {}) },
      timeoutMs: 3000,
    });
    try {
      assert.deepEqual(await client.bind(service).echo(input), input);
      assert.equal(peer?.subject.CN, mutual ? "localhost" : undefined);
      await assert.rejects(
        invalid.bind(service).echo(input),
        (e) => e instanceof GrpcError && e.code === Status.UNAVAILABLE,
      );
    } finally {
      client.close();
      invalid.close();
      await server.close(0);
    }
  }
});

test("listen conflicts and connection failures reject with useful errors", async (t) => {
  const server = createServer();
  const url = new URL(await server.listen());
  t.after(() => server.close(0));
  const other = createServer();
  await assert.rejects(other.listen({ port: Number(url.port) }), {
    code: "EADDRINUSE",
  });
  await other.close();
  await assert.rejects(server.listen());
  assert.throws(() => server.addService(service, { echo: (x) => x }));
  await server.close();
  const client = createClient(url, { timeoutMs: 1000 });
  try {
    await assert.rejects(client.bind(service).echo(input), {
      code: Status.UNAVAILABLE,
    });
  } finally {
    client.close();
  }
});
