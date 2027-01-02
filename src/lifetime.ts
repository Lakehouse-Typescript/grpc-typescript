import { GrpcError, Status } from "./status.js";
import type { Source } from "./service.js";
export { parseTimeout, formatTimeout, deadlineOf } from "./deadline.js";

export function cancelled(cause?: unknown) {
  return new GrpcError(Status.CANCELLED, "Call cancelled", { cause });
}

export class Lifetime {
  readonly #controller = new AbortController();
  readonly signal: AbortSignal = this.#controller.signal;
  #timer?: NodeJS.Timeout;
  readonly #parent?: AbortSignal;
  readonly #onAbort = () => this.stop(cancelled(this.#parent?.reason));

  constructor(
    readonly deadline: number,
    parent?: AbortSignal,
  ) {
    if (parent) {
      this.#parent = parent;
      if (parent.aborted) this.#onAbort();
      else parent.addEventListener("abort", this.#onAbort, { once: true });
    }
    if (deadline !== Infinity && !this.signal.aborted) this.#arm();
  }

  #arm() {
    const left = Math.ceil(this.deadline - Date.now());
    if (left <= 0)
      this.stop(new GrpcError(Status.DEADLINE_EXCEEDED, "Deadline exceeded"));
    else
      this.#timer = setTimeout(() => this.#arm(), Math.min(left, 2147483647));
  }

  dispose() {
    clearTimeout(this.#timer);
    this.#parent?.removeEventListener("abort", this.#onAbort);
  }

  stop(error: GrpcError) {
    if (this.signal.aborted) return;
    this.dispose();
    this.#controller.abort(error);
  }
}

/** Release the call even when application code is waiting for unrelated work. */
export async function interruptible<T>(
  pending: PromiseLike<T> | T,
  signal: AbortSignal,
): Promise<T> {
  let abort: () => void;
  const stop = new Promise<never>((_, reject) => {
    abort = () => reject(signal.reason);
    if (signal.aborted) abort();
    else signal.addEventListener("abort", abort, { once: true });
  });
  try {
    return await Promise.race([stop, pending]);
  } finally {
    signal.removeEventListener("abort", abort!);
  }
}

export async function* cancellable<T>(source: Source<T>, signal: AbortSignal) {
  const iterator: Iterator<T> | AsyncIterator<T> =
    Symbol.asyncIterator in Object(source)
      ? (source as AsyncIterable<T>)[Symbol.asyncIterator]()
      : (source as Iterable<T>)[Symbol.iterator]();
  let done = false;
  try {
    while (true) {
      signal.throwIfAborted();
      const entry = await interruptible(iterator.next(), signal);
      if (entry.done) {
        done = true;
        return;
      }
      yield entry.value;
    }
  } finally {
    if (!done && iterator.return) {
      // An async generator can queue return() behind a pending next().
      const closed = Promise.resolve(iterator.return());
      if (signal.aborted) void closed.catch(() => {});
      else await closed;
    }
  }
}
