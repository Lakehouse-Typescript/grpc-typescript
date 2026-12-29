import type { IncomingHttpHeaders, OutgoingHttpHeaders } from "node:http2";

export type MetadataValue = string | Uint8Array;
export type MetadataInit =
  Metadata | Readonly<Record<string, MetadataValue | readonly MetadataValue[]>>;

const reserved = new Set([
  "connection",
  "content-type",
  "content-length",
  "content-encoding",
  "host",
  "keep-alive",
  "proxy-connection",
  "te",
  "trailer",
  "transfer-encoding",
  "upgrade",
  "user-agent",
  "date",
]);

function validKey(key: string) {
  return (
    /^[a-z0-9_.-]+$/.test(key) && !key.startsWith("grpc-") && !reserved.has(key)
  );
}

function validate(key: string, value: MetadataValue) {
  if (!validKey(key))
    throw new TypeError("Invalid or reserved metadata key: " + key);
  if (key.endsWith("-bin")) {
    if (!(value instanceof Uint8Array))
      throw new TypeError(key + " requires a Uint8Array");
  } else if (typeof value !== "string" || /[^\x20-\x7e]/.test(value)) {
    throw new TypeError(key + " requires printable ASCII");
  }
}

export class Metadata implements Iterable<[string, MetadataValue]> {
  readonly #entries = new Map<string, MetadataValue[]>();

  constructor(init?: MetadataInit) {
    if (init instanceof Metadata) {
      for (const [key, value] of init) this.add(key, value);
    } else if (init) {
      for (const [key, values] of Object.entries(init)) {
        if (Array.isArray(values)) {
          for (const value of values) this.add(key, value);
        } else this.add(key, values as MetadataValue);
      }
    }
  }

  get size(): number {
    return this.#entries.size;
  }
  get(key: string): MetadataValue | undefined {
    return this.#entries.get(key.toLowerCase())?.[0];
  }
  getAll(key: string): readonly MetadataValue[] {
    return this.#entries.get(key.toLowerCase())?.slice() ?? [];
  }
  has(key: string): boolean {
    return this.#entries.has(key.toLowerCase());
  }
  set(key: string, value: MetadataValue): this {
    key = key.toLowerCase();
    validate(key, value);
    this.#entries.set(key, [value]);
    return this;
  }
  add(key: string, value: MetadataValue): this {
    key = key.toLowerCase();
    const entries = this.#entries.get(key);
    if (!entries) return this.set(key, value);
    validate(key, value);
    entries.push(value);
    return this;
  }
  delete(key: string): boolean {
    return this.#entries.delete(key.toLowerCase());
  }
  *[Symbol.iterator](): IterableIterator<[string, MetadataValue]> {
    for (const [key, values] of this.#entries) {
      for (const value of values) yield [key, value];
    }
  }
}

export function base64(value: Uint8Array): string {
  return Buffer.from(value.buffer, value.byteOffset, value.byteLength)
    .toString("base64")
    .replace(/=+$/, "");
}

export function unbase64(s: string): Buffer {
  if (
    !/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}(?:==)?|[A-Za-z0-9+/]{3}=?)?$/.test(
      s,
    )
  )
    throw new TypeError("Malformed binary metadata");
  return Buffer.from(s, "base64");
}

export function toHeaders(
  ...sources: (Metadata | undefined)[]
): OutgoingHttpHeaders {
  const result: Record<string, string | string[]> = Object.create(null);
  for (const source of sources) {
    if (!source) continue;
    for (const [key, value] of source) {
      const encoded = typeof value === "string" ? value : base64(value);
      const old = result[key];
      if (old === undefined) result[key] = encoded;
      else if (typeof old === "string") result[key] = [old, encoded];
      else old.push(encoded);
    }
  }
  return result;
}

export function fromHeaders(
  headers: IncomingHttpHeaders,
  raw?: readonly string[],
): Metadata {
  const result = new Metadata();
  function add(key: string, value: string) {
    if (!validKey(key)) return;
    if (key.endsWith("-bin")) {
      for (const part of value.split(","))
        result.add(key, unbase64(part.trim()));
    } else if (!/[^\x20-\x7e]/.test(value)) result.add(key, value);
  }
  if (raw) {
    for (let i = 0; i < raw.length; i += 2) add(raw[i]!, raw[i + 1]!);
  } else {
    for (const [key, value] of Object.entries(headers)) {
      if (typeof value === "string") add(key, value);
      else if (Array.isArray(value)) for (const part of value) add(key, part);
    }
  }
  return result;
}
