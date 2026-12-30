import assert from "node:assert/strict";
import { test } from "node:test";
import { once, getEventListeners } from "node:events";
import { setTimeout as sleep } from "node:timers/promises";
import {
  createClient,
  createServer,
  defineService,
  bytes,
  unary,
  clientStream,
  serverStream,
  bidi,
  GrpcError,
  Status,
} from "../dist/index.js";
import { Health, HealthRegistry, ServingStatus } from "../dist/health.js";

const service = defineService("test.v1.Binary", {
  echo: unary(bytes, bytes, "Echo"),
  collect: clientStream(bytes, bytes, "Collect"),
  expand: serverStream(bytes, bytes, "Expand"),
  chat: bidi(bytes, bytes, "Chat"),
});
const handlers = {
  echo: (x) => x,
  collect: async (requests) => Buffer.concat(await Array.fromAsync(requests)),
  expand: (x) => [x, x],
  chat: (requests) => requests,
};
const sample = Buffer.from("sample");
const never = new Promise(() => {});

async function setup(t, methods = {}, options = {}, defaults = {}) {
  const server = createServer(options).addService(service, {
    ...handlers,
    ...methods,
  });
  const target = await server.listen();
  const client = createClient(target, { timeoutMs: 5000, ...defaults });
  t.after(async () => {
    client.close();
    await server.close(0);
  });
  return { server, client, api: client.bind(service), target };
}

test("multiplexed calls isolate metadata, interceptors and compression", async (t) => {
  const { api } = await setup(
    t,
    {
      echo: async (input, ctx) => {
        assert.equal(ctx.path, "/test.v1.Binary/Echo");
        assert.ok(ctx.deadline >= Date.now());
        assert.match(ctx.peer, /^127\.0\.0\.1:\d+$/);
        assert.equal(ctx.metadata.get("x-global"), "common");
        ctx.headers.set("x-id", ctx.metadata.get("request-id"));
        ctx.trailers.set("x-copy-bin", ctx.metadata.get("data-bin"));
        await sleep(input[0] % 3);
        return input;
      },
    },
    {
      compression: "deflate",
      interceptors: [
        async (context, next) => {
          if (!context.metadata.has("auth"))
            throw new GrpcError(Status.UNAUTHENTICATED, "Sign in");
          await next();
          context.trailers.set("finish", "yes");
        },
      ],
    },
    {
      metadata: { "x-global": "common" },
      prepare: async ({ metadata }) => {
        if (!metadata.has("skip")) metadata.set("auth", "present");
      },
    },
  );
  await Promise.all(
    Array.from({ length: 80 }, async (_, i) => {
      const input = Buffer.alloc(10000 + i, i);
      let headers, trailers;
      const result = await api.echo(input, {
        compression: i % 2 ? "gzip" : "identity",
        metadata: { "request-id": String(i), "data-bin": input.subarray(0, 4) },
        onHeaders: (m) => {
          headers = m;
        },
        onTrailers: (m) => {
          trailers = m;
        },
      });
      assert.deepEqual(result, input);
      assert.equal(headers.get("x-id"), String(i));
      assert.deepEqual(trailers.get("x-copy-bin"), input.subarray(0, 4));
      assert.equal(trailers.get("finish"), "yes");
    }),
  );
  await assert.rejects(api.echo(sample, { metadata: { skip: "1" } }), {
    code: Status.UNAUTHENTICATED,
  });
});

test("a duplex reply arrives before its next request and large responses honor backpressure", async (t) => {
  const { api } = await setup(t, {
    expand: async function* () {
      for (let i = 0; i < 30; i++) yield Buffer.alloc(128 * 1024, i);
    },
  });
  const next = Promise.withResolvers();
  const responses = api.chat(
    (async function* () {
      yield sample;
      await next.promise;
      yield Buffer.alloc(0);
    })(),
  );
  assert.deepEqual((await responses.next()).value, sample);
  next.resolve();
  assert.deepEqual(await Array.fromAsync(responses), [Buffer.alloc(0)]);
  let count = 0;
  for await (const item of api.expand(sample)) {
    assert.equal(item.length, 128 * 1024);
    assert.equal(item[0], count++);
    if (count % 10 === 1) await sleep(5);
  }
  assert.equal(count, 30);
});

test("server can send headers before receiving any request body", async (t) => {
  const ready = Promise.withResolvers();
  const { api } = await setup(t, {
    async collect(requests, ctx) {
      ctx.headers.set("ready", "true");
      ctx.sendHeaders();
      return handlers.collect(requests);
    },
  });
  const result = await api.collect(
    (async function* () {
      await ready.promise;
      yield sample;
    })(),
    { onHeaders: (m) => ready.resolve(m.get("ready")) },
  );
  assert.equal(await ready.promise, "true");
  assert.deepEqual(result, sample);
});

test("a terminal response releases a stalled producer and a failing producer cancels its call", async (t) => {
  const stopped = Promise.withResolvers();
  const { api } = await setup(t, { collect: () => sample });
  const stalled = {
    [Symbol.asyncIterator]() {
      return this;
    },
    next: () => never,
    return() {
      stopped.resolve();
      return { done: true };
    },
  };
  assert.deepEqual(await api.collect(stalled), sample);
  await stopped.promise;
  const source = (async function* () {
    yield sample;
    throw new Error("producer failed");
  })();
  await assert.rejects(
    Array.fromAsync(api.chat(source)),
    (e) => e.code === Status.INTERNAL && e.cause.message === "producer failed",
  );
  assert.deepEqual(await api.echo(sample), sample);
});

test("status and rich error details follow streamed data, unknown exceptions stay local", async (t) => {
  const failures = [];
  const details = Uint8Array.from([8, 7, 18, 2, 110, 111]);
  const { api } = await setup(
    t,
    {
      async *expand(request, ctx) {
        ctx.trailers.set("x-trace", "trace");
        yield request;
        throw new GrpcError(Status.PERMISSION_DENIED, "no", {
          details,
          metadata: { reason: "policy" },
        });
      },
      echo() {
        throw new Error("private diagnostic");
      },
    },
    { onError: (error, path) => failures.push([error.message, path]) },
  );
  const stream = api.expand(sample);
  assert.deepEqual((await stream.next()).value, sample);
  await assert.rejects(stream.next(), (e) => {
    assert.equal(e.code, Status.PERMISSION_DENIED);
    assert.equal(e.metadata.get("x-trace"), "trace");
    assert.equal(e.metadata.get("reason"), "policy");
    assert.deepEqual(e.details, details);
    return true;
  });
  await assert.rejects(api.echo(sample), {
    code: Status.UNKNOWN,
    message: "Unhandled server error",
  });
  assert.deepEqual(failures, [["private diagnostic", "/test.v1.Binary/Echo"]]);
});

test("abort, early break and deadlines stop the remote handler and release listeners", async (t) => {
  const events = [];
  const { api, client } = await setup(t, {
    async *expand(value, ctx) {
      const done = once(ctx.signal, "abort");
      events.push(done);
      yield value;
      await done;
    },
    echo: () => never,
  });
  const controller = new AbortController();
  const first = api.expand(sample, { signal: controller.signal });
  await first.next();
  const reading = first.next();
  controller.abort();
  await assert.rejects(reading, { code: Status.CANCELLED });
  await events[0];
  assert.equal(getEventListeners(controller.signal, "abort").length, 0);
  for await (const value of api.expand(sample)) {
    assert.deepEqual(value, sample);
    break;
  }
  await events[1];
  await assert.rejects(api.echo(sample, { timeoutMs: 40 }), {
    code: Status.DEADLINE_EXCEEDED,
  });
  await assert.rejects(api.echo(sample, { deadline: new Date(0) }), {
    code: Status.DEADLINE_EXCEEDED,
  });
  await assert.rejects(api.echo(sample, { signal: controller.signal }), {
    code: Status.CANCELLED,
  });
  const outstanding = api.expand(sample);
  await outstanding.next();
  client.close();
  await assert.rejects(outstanding.next(), { code: Status.CANCELLED });
  await events[2];
  await assert.rejects(api.echo(sample), { code: Status.UNAVAILABLE });
});

test("deadline covers asynchronous call preparation", async (t) => {
  const { api } = await setup(t, {}, {}, { prepare: () => never });
  await assert.rejects(api.echo(sample, { timeoutMs: 15 }), {
    code: Status.DEADLINE_EXCEEDED,
  });
});

test("negotiated compression keeps exact-limit messages readable in both directions", async (t) => {
  const payload = Buffer.from(Array.from({ length: 27 }, (_, i) => i));
  for (const compression of ["gzip", "deflate"]) {
    const options = {
      compression,
      maxSendBytes: payload.length,
      maxReceiveBytes: payload.length,
    };
    const { api } = await setup(t, {}, options, options);
    const values = [sample, payload, Buffer.alloc(payload.length)];
    assert.deepEqual(await Array.fromAsync(api.chat(values)), values);
  }
});

test("size limits apply to both peers in each direction including decompression", async (t) => {
  const large = Buffer.alloc(32768);
  const exhausted = { code: Status.RESOURCE_EXHAUSTED };
  const { api } = await setup(
    t,
    { echo: () => large },
    { maxReceiveBytes: 256, compression: "gzip" },
    { maxReceiveBytes: 256, compression: "gzip" },
  );
  await assert.rejects(api.echo(large), exhausted);
  await assert.rejects(api.echo(sample), exhausted);
  const second = await setup(
    t,
    { echo: () => large },
    { maxSendBytes: 32 },
    { maxSendBytes: 32 },
  );
  await assert.rejects(second.api.echo(large), exhausted);
  await assert.rejects(second.api.echo(sample), exhausted);
  assert.deepEqual(await second.api.collect([sample]), sample);
});

test("health Check, Watch and List reflect changes including unknown services", async (t) => {
  const registry = new HealthRegistry();
  const server = createServer().addService(Health, registry);
  const client = createClient(await server.listen(), { timeoutMs: 3000 });
  t.after(async () => {
    client.close();
    await server.close(0);
  });
  const health = client.bind(Health);
  const query = { service: "demo.Greeter" };
  assert.equal((await health.check({})).status, ServingStatus.SERVING);
  await assert.rejects(health.check(query), { code: Status.NOT_FOUND });
  const watch = health.watch(query);
  assert.equal(
    (await watch.next()).value.status,
    ServingStatus.SERVICE_UNKNOWN,
  );
  for (const value of [0, 1, 2]) {
    registry.set(query.service, value);
    registry.set(query.service, value);
    assert.equal((await watch.next()).value.status, value);
    assert.equal((await health.check(query)).status, value);
    assert.equal((await health.list({})).statuses[query.service].status, value);
  }
  registry.delete(query.service);
  assert.equal(
    (await watch.next()).value.status,
    ServingStatus.SERVICE_UNKNOWN,
  );
  assert.throws(() => registry.set("test", 3));
  await watch.return();
});

test("graceful shutdown waits for accepted work and a grace limit ends stalled calls", async (t) => {
  const ready = Promise.withResolvers(),
    finish = Promise.withResolvers();
  const { api, server } = await setup(t, {
    echo: () => {
      ready.resolve();
      return finish.promise;
    },
  });
  const reply = api.echo(sample);
  await ready.promise;
  const closing = server.close(2000);
  assert.equal(server.close(), closing);
  finish.resolve(sample);
  assert.deepEqual(await reply, sample);
  await closing;
  const second = await setup(t, {
    async *expand() {
      yield sample;
      await never;
    },
  });
  const stream = second.api.expand(sample);
  await stream.next();
  const failure = assert.rejects(stream.next(), GrpcError);
  await second.server.close(15);
  await failure;
});

test("invalid contracts, missing handlers and shutdown state fail before starting work", async () => {
  assert.throws(() => defineService("bad/name", service.methods));
  assert.throws(() => defineService("ok", {}));
  assert.throws(() => defineService("ok", { then: unary(bytes, bytes) }));
  assert.throws(() =>
    defineService("ok", {
      one: unary(bytes, bytes, "Echo"),
      two: unary(bytes, bytes, "Echo"),
    }),
  );
  assert.throws(() => defineService("ok", { one: unary({}, bytes) }));
  const server = createServer();
  assert.throws(() => server.addService(service, { echo: handlers.echo }));
  server.addService(service, handlers);
  assert.throws(() => server.addService(service, handlers));
  assert.throws(() => server.close(-1));
  await server.close();
  await assert.rejects(server.listen());
  assert.throws(() => createClient("http://localhost/x"));
  assert.throws(() => createClient("http://localhost", { tls: {} }));
  assert.throws(() => createServer({ compression: "brotli" }));
});

test("disposal closes both endpoints and a failing diagnostic callback stays local", async () => {
  const server = createServer({
    onError() {
      throw new Error("diagnostics");
    },
  }).addService(service, {
    ...handlers,
    echo() {
      throw new Error("handler");
    },
  });
  const channel = createClient(await server.listen(), { timeoutMs: 3000 });
  const api = channel.bind(service);
  try {
    await assert.rejects(api.echo(sample), {
      code: Status.UNKNOWN,
      message: "Unhandled server error",
    });
    assert.deepEqual(await api.collect([sample]), sample);
  } finally {
    channel[Symbol.dispose]();
    await server[Symbol.asyncDispose]();
  }
  await assert.rejects(api.echo(sample), { code: Status.UNAVAILABLE });
});
