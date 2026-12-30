import assert from "node:assert/strict";
import { test } from "node:test";
import { gzipSync } from "node:zlib";
import { constants } from "node:http2";
import { bytes, Metadata, GrpcError, Status } from "../dist/index.js";
import { frame, messages, one, limits } from "../dist/wire.js";
import { fromHeaders, toHeaders } from "../dist/metadata.js";
import { parseTimeout, formatTimeout, deadlineOf } from "../dist/lifetime.js";
import {
  readStatus,
  statusHeaders,
  transportError,
  httpStatus,
} from "../dist/status.js";

async function* source(data) {
  yield* data;
}
const decode = (chunks, encoding = "identity", max = 1024, codec = bytes) =>
  Array.fromAsync(messages(source(chunks), codec, encoding, max));
const prefix = (size, flag = 0) => {
  const b = Buffer.alloc(5);
  b[0] = flag;
  b.writeUInt32BE(size, 1);
  return b;
};

for (const mode of ["identity", "gzip", "deflate"]) {
  test(
    mode +
      " frames survive every possible two-way split, bytewise fragmentation and concatenation",
    async () => {
      const input = [
        Buffer.alloc(0),
        Buffer.from("coffee ☕"),
        Buffer.alloc(0),
        Buffer.alloc(256, 42),
        Buffer.from([0]),
      ];
      const data = Buffer.concat(
        await Promise.all(input.map((v) => frame(v, bytes, mode, 256))),
      );
      assert.deepEqual(await decode([data], mode), input);
      for (let i = 0; i <= data.length; i++) {
        assert.deepEqual(
          await decode([data.subarray(0, i), data.subarray(i)], mode),
          input,
        );
      }
      assert.deepEqual(
        await decode(
          Array.from(data, (byte) => Buffer.from([byte])),
          mode,
        ),
        input,
      );
      assert.deepEqual(await decode([], mode), []);
    },
  );
}

for (const mode of ["gzip", "deflate"]) {
  test(
    mode + " uses identity for expanding frames within a compressed stream",
    async () => {
      const input = [
        Buffer.from([1, 2, 3, 4]),
        Buffer.alloc(1024, 42),
        Buffer.from(Array.from({ length: 64 }, (_, i) => i)),
      ];
      const output = await Promise.all(
        input.map((value) => frame(value, bytes, mode, value.length)),
      );
      assert.deepEqual(
        output.map((part) => part[0]),
        [0, 1, 0],
      );
      for (const [i, part] of output.entries()) {
        assert.ok(part.readUInt32BE(1) <= input[i].length);
      }
      assert.deepEqual(await decode([Buffer.concat(output)], mode), input);
    },
  );
}

test("malformed, partial and oversized payloads are rejected at a message boundary", async () => {
  const internal = { code: Status.INTERNAL };
  const resource = { code: Status.RESOURCE_EXHAUSTED };
  await assert.rejects(decode([prefix(0, 2)]), internal);
  await assert.rejects(decode([prefix(0, 1)]), internal);
  await assert.rejects(
    decode([prefix(2, 1), Buffer.from("ab")], "gzip"),
    internal,
  );
  await assert.rejects(decode([prefix(2).subarray(0, 4)]), internal);
  await assert.rejects(decode([prefix(2), Buffer.alloc(1)]), internal);
  await assert.rejects(decode([prefix(0xffffffff)]), resource);
  await assert.rejects(
    decode([prefix(0)], "identity", 5, {
      decode() {
        throw new Error("bad");
      },
    }),
    internal,
  );
  await assert.rejects(frame("wrong", bytes, "identity", 1024), internal);
  await assert.rejects(frame(Buffer.alloc(33), bytes, "gzip", 32), resource);
  const zipped = gzipSync(Buffer.alloc(100000));
  await assert.rejects(
    decode([prefix(zipped.length, 1), zipped], "gzip", 500),
    resource,
  );
  await assert.rejects(one(source([]), "response"), internal);
  await assert.rejects(one(source([1, 2]), "request"), internal);
  assert.equal(await one(source([undefined]), "item"), undefined);
  for (const limit of [-1, 0.25, NaN, 2 ** 32])
    assert.throws(() => limits({ maxReceiveBytes: limit }), RangeError);
});

test("metadata preserves repeated and coalesced binary fields and normalizes keys", () => {
  const m = new Metadata({
    "X-A": ["one", "two"],
    "bytes-bin": [Buffer.from([1]), Buffer.from([254, 255])],
  });
  assert.equal(m.get("X-A"), "one");
  assert.deepEqual(m.getAll("x-a"), ["one", "two"]);
  const copy = new Metadata(m);
  assert.deepEqual([...fromHeaders(toHeaders(copy))], [...m]);
  assert.deepEqual(toHeaders(m)["bytes-bin"], ["AQ", "/v8"]);
  assert.deepEqual(
    fromHeaders({ "bytes-bin": "AQ==, /v8" }).getAll("bytes-bin"),
    m.getAll("bytes-bin"),
  );
  assert.deepEqual(
    fromHeaders({}, ["a", "one,two", "a", "three", "te", "trailers"]).getAll(
      "a",
    ),
    ["one,two", "three"],
  );
  assert.equal(copy.delete("X-a"), true);
  assert.ok(!copy.has("x-a") && m.has("x-a"));
  assert.deepEqual(copy.getAll("absent"), []);
  assert.equal(m.set("X-A", "last").get("x-a"), "last");
  assert.equal(fromHeaders({ "x-bin": "" }).get("x-bin").length, 0);
  for (const key of [
    ":path",
    "grpc-status",
    "Grpc-Timeout",
    "content-type",
    "te",
    "bad key",
    "",
    "connection",
    "x\n",
  ]) {
    assert.throws(() => m.set(key, "bad"), TypeError);
  }
  assert.throws(() => m.add("x-a", Buffer.alloc(1)), TypeError);
  assert.throws(() => m.add("bytes-bin", "plain"), TypeError);
  assert.throws(() => m.set("a", "one\ntwo"), TypeError);
  assert.throws(() => m.set("a", "🦖"), TypeError);
  for (const value of ["A", "A===", "a-b=", "abcde", "AA=", "AA==AA=="])
    assert.throws(() => fromHeaders({ "x-bin": value }));
});

test("timeouts round up to a supported unit and fit eight digits", () => {
  assert.equal(parseTimeout(undefined), Infinity);
  assert.equal(formatTimeout(Number.MAX_SAFE_INTEGER), "99999999H");
  for (const [raw, ms] of [
    ["2H", 7200000],
    ["2M", 120000],
    ["2S", 2000],
    ["34m", 34],
    ["2700u", 3],
    ["1n", 1],
    ["0S", 0],
  ]) {
    assert.equal(parseTimeout(raw), ms);
  }
  for (const n of [1, 1.1, 99999999, 100000000, 100000000000, 7000000000000]) {
    const wire = formatTimeout(n);
    assert.match(wire, /^\d{1,8}[mSMH]$/);
    assert.ok(parseTimeout(wire) >= n);
  }
  for (const raw of ["1", "9s", "-2m", "1.2H", "123456789n", "1m ", ""]) {
    assert.throws(() => parseTimeout(raw), { code: Status.INVALID_ARGUMENT });
  }
  assert.equal(deadlineOf({ deadline: new Date(1), timeoutMs: 100 }), 1);
  assert.throws(() => deadlineOf({ deadline: new Date(NaN) }));
  assert.throws(() => deadlineOf({ timeoutMs: -1 }));
});

test("status parsing covers Unicode, malformed escapes and serialized google.rpc.Status", () => {
  const meta = new Metadata();
  const details = Buffer.from([8, 3, 18, 2, 104, 105]);
  const error = new GrpcError(Status.INVALID_ARGUMENT, " \t%+?: /中\n", {
    details,
  });
  const wire = statusHeaders(error);
  const parsed = readStatus(wire, meta);
  assert.equal(parsed.code, 3);
  assert.equal(parsed.message, error.message);
  assert.deepEqual(parsed.details, Uint8Array.from(details));
  assert.equal(
    readStatus({ "grpc-status": "2", "grpc-message": "%ZZ" }, meta).message,
    "%ZZ",
  );
  assert.equal(readStatus(statusHeaders(), meta), undefined);
  // Future fields can use varint, fixed64 and fixed32 wire types.
  const extended = Uint8Array.from([
    ...details,
    32,
    7,
    41,
    1,
    2,
    3,
    4,
    5,
    6,
    7,
    8,
    53,
    1,
    2,
    3,
    4,
  ]);
  const rich = new GrpcError(3, "hi", { details: extended });
  assert.deepEqual(readStatus(statusHeaders(rich), meta).details, extended);
  assert.throws(
    () => new GrpcError(3, "bad wire type", { details: Uint8Array.of(39) }),
  );
  for (const status of [undefined, "00", "-1", "17", "0.5"])
    assert.throws(() => readStatus({ "grpc-status": status }, meta), {
      code: Status.UNKNOWN,
    });
  for (const code of ["0", "2"])
    assert.throws(() => readStatus({ ...wire, "grpc-status": code }, meta), {
      code: Status.INTERNAL,
    });
  for (const code of [0, 1.2, 17])
    assert.throws(() => new GrpcError(code, "invalid"), RangeError);
  assert.throws(() => new GrpcError(4, "conflict", { details }), TypeError);
  assert.throws(
    () =>
      readStatus({ "grpc-status": "3", "grpc-status-details-bin": "!" }, meta),
    { code: Status.INTERNAL },
  );
});

test("HTTP and stream errors map to the gRPC fallback codes", () => {
  for (const [http, code] of [
    [400, 13],
    [401, 16],
    [403, 7],
    [404, 12],
    [429, 14],
    [502, 14],
    [503, 14],
    [504, 14],
    [200, 2],
    [500, 2],
  ])
    assert.equal(httpStatus(http), code);
  for (const [key, code] of [
    ["REFUSED_STREAM", 14],
    ["CANCEL", 1],
    ["ENHANCE_YOUR_CALM", 8],
    ["INADEQUATE_SECURITY", 7],
    ["INTERNAL_ERROR", 13],
  ]) {
    assert.equal(
      transportError(undefined, constants["NGHTTP2_" + key]).code,
      code,
    );
  }
});
