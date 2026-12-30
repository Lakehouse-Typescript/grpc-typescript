import { once } from "node:events";
import type { Http2Stream } from "node:http2";
import { promisify } from "node:util";
import { deflate, gzip, inflate, gunzip } from "node:zlib";
import { GrpcError, Status } from "./status.js";
import type { Codec, Compression, MessageLimits } from "./service.js";

const compress = { gzip: promisify(gzip), deflate: promisify(deflate) };
const expand = { gzip: promisify(gunzip), deflate: promisify(inflate) };

export const accepted = "identity,gzip,deflate";

export function encoding(value: unknown): Compression {
  if (value === undefined || value === "identity") return "identity";
  if (value === "gzip" || value === "deflate") return value;
  throw new GrpcError(
    Status.UNIMPLEMENTED,
    "Unsupported grpc-encoding: " + String(value),
  );
}

export function validContentType(value: string | undefined) {
  return /^application\/grpc(?:\+proto)?(?:\s*;.*)?$/i.test(value ?? "");
}

export function limits(options: MessageLimits) {
  const result = {
    maxReceiveBytes: options.maxReceiveBytes ?? 4 * 1024 * 1024,
    maxSendBytes: options.maxSendBytes ?? 0xffffffff,
  };
  for (const value of Object.values(result)) {
    if (!Number.isInteger(value) || value < 0 || value > 0xffffffff)
      throw new RangeError("Expected a 32-bit unsigned message size");
  }
  return result;
}

function tooLarge(limit: number) {
  return new GrpcError(
    Status.RESOURCE_EXHAUSTED,
    "Message exceeds " + limit + " bytes",
  );
}

export async function frame<T>(
  value: T,
  codec: Codec<T>,
  mode: Compression,
  max: number,
): Promise<Buffer> {
  let data: Uint8Array;
  try {
    data = codec.encode(value);
    if (!(data instanceof Uint8Array))
      throw new TypeError("Codec returned a non-binary value");
  } catch (cause) {
    throw new GrpcError(Status.INTERNAL, "Message serialization failed", {
      cause,
    });
  }
  if (data.length > max) throw tooLarge(max);
  // The compression flag is per message. Keep the original frame if the
  // compressed payload would cost more bytes or exceed a peer's matching limit.
  let body = data;
  if (mode !== "identity" && data.length > (mode === "gzip" ? 20 : 8)) {
    const candidate = await compress[mode](data);
    if (candidate.length < data.length) body = candidate;
  }
  const result = Buffer.allocUnsafe(5 + body.length);
  result[0] = Number(body !== data);
  result.writeUInt32BE(body.length, 1);
  result.set(body, 5);
  return result;
}

export async function writeFrame(
  stream: Http2Stream,
  data: Buffer,
  signal: AbortSignal,
) {
  signal.throwIfAborted();
  if (stream.destroyed || stream.closed || stream.writableEnded)
    throw new GrpcError(Status.CANCELLED, "Stream closed");
  if (!stream.write(data)) await once(stream, "drain", { signal });
}

async function decompress(data: Buffer, mode: Compression, max: number) {
  if (mode === "identity")
    throw new GrpcError(
      Status.INTERNAL,
      "Compressed frame requires grpc-encoding",
    );
  try {
    const bytes = await expand[mode](data, {
      maxOutputLength: Math.max(1, max),
    });
    if (bytes.length > max) throw tooLarge(max);
    return bytes;
  } catch (cause) {
    if (cause instanceof GrpcError) throw cause;
    if ((cause as NodeJS.ErrnoException).code === "ERR_BUFFER_TOO_LARGE")
      throw tooLarge(max);
    throw new GrpcError(Status.INTERNAL, "Invalid compressed message", {
      cause,
    });
  }
}

// DATA frames can split the five-byte prefix or contain many complete messages.
// Copy fragmented payloads once and keep contiguous payloads as views.
export async function* messages<T>(
  chunks: AsyncIterable<Buffer>,
  codec: Codec<T>,
  mode: Compression,
  max: number,
): AsyncGenerator<T> {
  const header = Buffer.allocUnsafe(5);
  let prefix = 0;
  let offset = 0;
  let length = 0;
  let partial: Buffer | undefined;
  for await (const chunk of chunks) {
    let i = 0;
    while (i < chunk.length) {
      if (prefix < 5) {
        const copied = chunk.copy(header, prefix, i, i + 5 - prefix);
        prefix += copied;
        i += copied;
        if (prefix < 5) continue;
        if (header[0]! > 1)
          throw new GrpcError(Status.INTERNAL, "Invalid compression flag");
        length = header.readUInt32BE(1);
        if (length > max) throw tooLarge(max);
      }
      let payload: Buffer;
      if (offset === 0 && chunk.length - i >= length) {
        payload = chunk.subarray(i, i + length);
        i += length;
      } else {
        partial ??= Buffer.allocUnsafe(length);
        const copied = chunk.copy(partial, offset, i, i + length - offset);
        offset += copied;
        i += copied;
        if (offset < length) continue;
        payload = partial;
        partial = undefined;
      }
      prefix = offset = 0;
      if (header[0]) payload = await decompress(payload, mode, max);
      let value;
      try {
        value = codec.decode(payload);
      } catch (cause) {
        throw new GrpcError(Status.INTERNAL, "Message deserialization failed", {
          cause,
        });
      }
      yield value;
    }
  }
  if (prefix !== 0)
    throw new GrpcError(Status.INTERNAL, "Truncated gRPC message");
}

export async function one<T>(
  values: AsyncIterable<T>,
  what: string,
): Promise<T> {
  let result: T | undefined;
  let seen = false;
  for await (const value of values) {
    if (seen)
      throw new GrpcError(
        Status.INTERNAL,
        "Expected one " + what + ", received multiple",
      );
    result = value;
    seen = true;
  }
  if (!seen) throw new GrpcError(Status.INTERNAL, "Missing " + what);
  return result as T;
}
