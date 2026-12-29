import {
  constants,
  type IncomingHttpHeaders,
  type OutgoingHttpHeaders,
} from "node:http2";
import { BinaryReader } from "buffers-protocol/runtime";
import {
  Metadata,
  base64,
  unbase64,
  toHeaders,
  type MetadataInit,
} from "./metadata.js";

export const Status = {
  OK: 0,
  CANCELLED: 1,
  UNKNOWN: 2,
  INVALID_ARGUMENT: 3,
  DEADLINE_EXCEEDED: 4,
  NOT_FOUND: 5,
  ALREADY_EXISTS: 6,
  PERMISSION_DENIED: 7,
  RESOURCE_EXHAUSTED: 8,
  FAILED_PRECONDITION: 9,
  ABORTED: 10,
  OUT_OF_RANGE: 11,
  UNIMPLEMENTED: 12,
  INTERNAL: 13,
  UNAVAILABLE: 14,
  DATA_LOSS: 15,
  UNAUTHENTICATED: 16,
} as const;
export type Status = (typeof Status)[keyof typeof Status];

export interface GrpcErrorOptions extends ErrorOptions {
  metadata?: MetadataInit;
  /** Serialized google.rpc.Status. */
  details?: Uint8Array;
}

export class GrpcError extends Error {
  override readonly name = "GrpcError";
  readonly metadata: Metadata;
  readonly details?: Uint8Array;
  constructor(
    readonly code: Status,
    message: string,
    options: GrpcErrorOptions = {},
  ) {
    super(message, options);
    if (!Number.isInteger(code) || code < 1 || code > 16)
      throw new RangeError("Expected a gRPC error code from 1 through 16");
    this.metadata = new Metadata(options.metadata);
    if (options.details) {
      checkDetails(options.details, code);
      this.details = Uint8Array.from(options.details);
    }
  }
}

// Field 1 of google.rpc.Status must agree with the transport status.
// Leave the message and Any payloads intact for the caller's own decoder.
function checkDetails(bytes: Uint8Array, code: Status) {
  const reader = new BinaryReader(bytes);
  while (!reader.done) {
    const tag = reader.readTag()!;
    if (tag >>> 3 === 1) {
      if (tag !== 8 || reader.readVarint() !== BigInt(code))
        throw new TypeError("Conflicting gRPC status details");
      continue;
    }
    switch (tag & 7) {
      case 0:
        reader.readVarint();
        break;
      case 1:
        reader.readBytes(8);
        break;
      case 2:
        reader.readBytes(reader.readLength());
        break;
      case 5:
        reader.readBytes(4);
        break;
      default:
        throw new TypeError("Invalid gRPC status details");
    }
  }
}

export function statusHeaders(
  error?: GrpcError,
  trailers?: Metadata,
): OutgoingHttpHeaders {
  const headers = toHeaders(trailers, error?.metadata);
  headers["grpc-status"] = String(error?.code ?? Status.OK);
  if (error?.message)
    headers["grpc-message"] = encodeURI(error.message.toWellFormed());
  if (error?.details)
    headers["grpc-status-details-bin"] = base64(error.details);
  return headers;
}

function decodeMessage(value: string) {
  try {
    return decodeURIComponent(value);
  } catch {
    return value;
  }
}

export function readStatus(headers: IncomingHttpHeaders, metadata: Metadata) {
  const wire = headers["grpc-status"];
  if (typeof wire !== "string" || !/^(?:[0-9]|1[0-6])$/.test(wire)) {
    throw new GrpcError(Status.UNKNOWN, "Missing or invalid grpc-status", {
      metadata,
    });
  }
  const code = Number(wire) as Status;
  const details = headers["grpc-status-details-bin"];
  if (code === Status.OK) {
    if (details !== undefined)
      throw new GrpcError(
        Status.INTERNAL,
        "Received error details with OK status",
      );
    return;
  }
  const message = decodeMessage(String(headers["grpc-message"] ?? ""));
  try {
    return new GrpcError(code, message, {
      metadata,
      ...(details === undefined ? {} : { details: unbase64(String(details)) }),
    });
  } catch (cause) {
    throw new GrpcError(Status.INTERNAL, "Invalid gRPC status details", {
      cause,
      metadata,
    });
  }
}

export function httpStatus(code: number): Status {
  switch (code) {
    case 400:
      return Status.INTERNAL;
    case 401:
      return Status.UNAUTHENTICATED;
    case 403:
      return Status.PERMISSION_DENIED;
    case 404:
      return Status.UNIMPLEMENTED;
    case 429:
    case 502:
    case 503:
    case 504:
      return Status.UNAVAILABLE;
    default:
      return Status.UNKNOWN;
  }
}

export function transportError(cause: unknown, reset?: number): GrpcError {
  if (cause instanceof GrpcError) return cause;
  // Node marks pending streams INTERNAL_ERROR when connection establishment fails.
  if (
    cause instanceof Error &&
    reset === constants.NGHTTP2_INTERNAL_ERROR &&
    (cause as NodeJS.ErrnoException).code !== "ERR_HTTP2_STREAM_ERROR"
  )
    return new GrpcError(Status.UNAVAILABLE, cause.message, { cause });
  let code: Status = Status.UNAVAILABLE;
  switch (reset) {
    case constants.NGHTTP2_CANCEL:
      code = Status.CANCELLED;
      break;
    case constants.NGHTTP2_ENHANCE_YOUR_CALM:
      code = Status.RESOURCE_EXHAUSTED;
      break;
    case constants.NGHTTP2_INADEQUATE_SECURITY:
      code = Status.PERMISSION_DENIED;
      break;
    case constants.NGHTTP2_REFUSED_STREAM:
      break;
    default:
      if (reset && reset !== constants.NGHTTP2_CONNECT_ERROR)
        code = Status.INTERNAL;
  }
  return new GrpcError(
    code,
    cause instanceof Error ? cause.message : "gRPC transport closed",
    { cause },
  );
}
