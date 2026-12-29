import { compileProtoFiles, parseProto } from "buffers-protocol";
import { messageCodec } from "./protobuf.js";
import {
  defineService,
  unary,
  serverStream,
  type Handlers,
} from "./service.js";
import { GrpcError, Status } from "./status.js";

export const ServingStatus = {
  UNKNOWN: 0,
  SERVING: 1,
  NOT_SERVING: 2,
  SERVICE_UNKNOWN: 3,
} as const;
export type ServingStatus = (typeof ServingStatus)[keyof typeof ServingStatus];
type RegisteredStatus = Exclude<ServingStatus, 3>;

const schema = compileProtoFiles([
  parseProto(
    `
  syntax = "proto3";
  package grpc.health.v1;
  message HealthCheckRequest { string service = 1; }
  message HealthCheckResponse {
    enum ServingStatus { UNKNOWN = 0; SERVING = 1; NOT_SERVING = 2; SERVICE_UNKNOWN = 3; }
    ServingStatus status = 1;
  }
  message HealthListRequest {}
  message HealthListResponse { map<string, HealthCheckResponse> statuses = 1; }
`,
    "grpc/health/v1/health.proto",
  ),
]);
const query = messageCodec<{ service?: string }>(
  schema,
  "grpc.health.v1.HealthCheckRequest",
);
const response = messageCodec<{ status: ServingStatus }>(
  schema,
  "grpc.health.v1.HealthCheckResponse",
);
const listQuery = messageCodec<Record<string, never>>(
  schema,
  "grpc.health.v1.HealthListRequest",
);
const listResponse = messageCodec<{
  statuses: Record<string, { status: ServingStatus }>;
}>(schema, "grpc.health.v1.HealthListResponse");

export const Health = defineService("grpc.health.v1.Health", {
  check: unary(query, response, "Check"),
  list: unary(listQuery, listResponse, "List"),
  watch: serverStream(query, response, "Watch"),
});

/** The empty service name represents the health of the whole server. */
export class HealthRegistry implements Handlers<typeof Health> {
  readonly #states = new Map<string, RegisteredStatus>([
    ["", ServingStatus.SERVING],
  ]);
  readonly #watchers = new Map<string, Set<() => void>>();

  set(service: string, status: RegisteredStatus) {
    if (status !== 0 && status !== 1 && status !== 2)
      throw new RangeError("Invalid registered serving status");
    if (this.#states.get(service) === status) return;
    this.#states.set(service, status);
    this.#notify(service);
  }

  delete(service: string) {
    if (this.#states.delete(service)) this.#notify(service);
  }

  #notify(service: string) {
    for (const notify of this.#watchers.get(service) ?? []) notify();
  }

  check({ service = "" }: { service?: string }) {
    const status = this.#states.get(service);
    if (status === undefined)
      throw new GrpcError(Status.NOT_FOUND, "Unknown service " + service);
    return { status };
  }

  list() {
    return {
      statuses: Object.fromEntries(
        Array.from(this.#states, ([name, status]) => [name, { status }]),
      ),
    };
  }

  async *watch(
    { service = "" }: { service?: string },
    { signal }: { signal: AbortSignal },
  ) {
    const watchers = this.#watchers.get(service) ?? new Set<() => void>();
    this.#watchers.set(service, watchers);
    let wake: (() => void) | undefined;
    const notify = () => wake?.();
    watchers.add(notify);
    signal.addEventListener("abort", notify, { once: true });
    try {
      let last: ServingStatus | undefined;
      while (!signal.aborted) {
        const status =
          this.#states.get(service) ?? ServingStatus.SERVICE_UNKNOWN;
        if (last !== status) {
          last = status;
          yield { status };
        } else
          await new Promise<void>((resolve) => {
            wake = resolve;
          });
      }
    } finally {
      signal.removeEventListener("abort", notify);
      watchers.delete(notify);
      if (!watchers.size) this.#watchers.delete(service);
    }
  }
}
