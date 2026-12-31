import type { EventView } from "@/lib/types";

export function jsonResponse(payload: unknown, init: ResponseInit = {}): Response {
  const headers = new Headers(init.headers);
  if (!headers.has("Content-Type")) headers.set("Content-Type", "application/json");
  return new Response(JSON.stringify(payload), { ...init, headers });
}

export function textResponse(text: string, init: ResponseInit = {}): Response {
  return new Response(text, init);
}

export interface Deferred<T> {
  promise: Promise<T>;
  resolve: (value: T | PromiseLike<T>) => void;
  reject: (reason?: unknown) => void;
}

export function deferred<T>(): Deferred<T> {
  let resolve!: Deferred<T>["resolve"];
  let reject!: Deferred<T>["reject"];
  const promise = new Promise<T>((promiseResolve, promiseReject) => {
    resolve = promiseResolve;
    reject = promiseReject;
  });
  return { promise, resolve, reject };
}

export function event(seq: number, overrides: Partial<EventView> = {}): EventView {
  return {
    event_id: `event-${seq}`,
    seq,
    schema_version: 1,
    type: "test.event",
    trace_id: "trace-test",
    payload: {},
    created_at: "2025-01-01T00:00:00Z",
    ...overrides,
  };
}

export function events(count: number, firstSeq = 1): EventView[] {
  return Array.from({ length: count }, (_, index) => event(firstSeq + index));
}
