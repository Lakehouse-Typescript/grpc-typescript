import { GrpcError, Status } from "./status.js";
import type { CallOptions } from "./service.js";

const unitMs = { H: 3600000, M: 60000, S: 1000, m: 1, u: 0.001, n: 0.000001 };

export function parseTimeout(wire: string | undefined): number {
  if (wire === undefined) return Infinity;
  const match = /^(\d{1,8})([HMSmun])$/.exec(wire);
  if (!match)
    throw new GrpcError(Status.INVALID_ARGUMENT, "Invalid grpc-timeout");
  return Math.ceil(Number(match[1]) * unitMs[match[2] as keyof typeof unitMs]);
}

export function formatTimeout(ms: number): string {
  for (const suffix of ["m", "S", "M", "H"] as const) {
    const count = Math.ceil(ms / unitMs[suffix]);
    if (count <= 99999999) return String(count) + suffix;
  }
  return "99999999H";
}

export function deadlineOf(options: CallOptions, timeoutMs?: number) {
  const timeout = options.timeoutMs ?? timeoutMs ?? Infinity;
  if (timeout < 0 || Number.isNaN(timeout))
    throw new RangeError("Expected a non-negative timeout");
  const deadline = Number(options.deadline ?? Infinity);
  if (Number.isNaN(deadline)) throw new RangeError("Invalid deadline");
  return Math.min(deadline, Date.now() + timeout);
}
