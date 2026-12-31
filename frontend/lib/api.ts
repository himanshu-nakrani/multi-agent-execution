import type {
  AgentReceipt,
  CancellationResponse,
  DecisionCreation,
  EventView,
  ReconciliationCreation,
  RunAccepted,
  RunCreation,
  RunSummary,
  RunView,
  WorkflowReceipt,
  JsonObject,
} from "./types";

export const API_BASE = (
  process.env.NEXT_PUBLIC_API_URL || "http://localhost:8000"
).replace(/\/$/, "");

const TOKEN_KEY = "multi-agent-execution.demo-token";

export class ApiError extends Error {
  readonly status: number;
  readonly code: string;
  readonly details: unknown;

  constructor(status: number, code: string, message: string, details?: unknown) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.code = code;
    this.details = details;
  }
}

export function readToken(): string {
  return typeof window === "undefined" ? "" : window.localStorage.getItem(TOKEN_KEY) ?? "";
}

export function storeToken(token: string): void {
  window.localStorage.setItem(TOKEN_KEY, token);
}

export function removeStoredToken(): void {
  window.localStorage.removeItem(TOKEN_KEY);
}

export function newIdempotencyKey(): string {
  return crypto.randomUUID();
}

function errorFromPayload(status: number, payload: unknown): ApiError {
  if (typeof payload === "object" && payload !== null && "detail" in payload) {
    const detail = payload.detail;
    if (typeof detail === "object" && detail !== null && "code" in detail) {
      const code = detail.code;
      const message = "message" in detail ? detail.message : undefined;
      const details = "details" in detail ? detail.details : undefined;
      return new ApiError(
        status,
        typeof code === "string" ? code : `http_${status}`,
        typeof message === "string" ? message : "The request failed",
        details,
      );
    }
    if (typeof detail === "string") {
      return new ApiError(status, `http_${status}`, detail);
    }
    return new ApiError(status, "validation_error", "The request was invalid", detail);
  }
  return new ApiError(status, `http_${status}`, `Request failed with status ${status}`, payload);
}

async function request<T>(path: string, init: RequestInit = {}): Promise<T> {
  const token = readToken();
  if (!token) {
    throw new ApiError(401, "token_required", "Save a demo bearer token before making API requests");
  }

  const headers = new Headers(init.headers);
  headers.set("Accept", "application/json");
  headers.set("Authorization", `Bearer ${token}`);
  if (init.body !== undefined && init.body !== null) {
    headers.set("Content-Type", "application/json");
  }

  let response: Response;
  try {
    response = await fetch(`${API_BASE}${path}`, {
      ...init,
      headers,
      cache: "no-store",
    });
  } catch (error) {
    if (init.signal?.aborted) throw error;
    throw new ApiError(
      0,
      "network_error",
      error instanceof Error ? error.message : "Could not reach the control plane",
    );
  }

  const text = await response.text();
  let payload: unknown = undefined;
  if (text) {
    try {
      payload = JSON.parse(text);
    } catch {
      if (response.ok) {
        throw new ApiError(0, "invalid_response", "The control plane returned non-JSON data", text);
      }
      payload = text;
    }
  }

  if (!response.ok) {
    throw errorFromPayload(response.status, payload);
  }
  return payload as T;
}

async function post<T>(path: string, body?: unknown, idempotencyKey = newIdempotencyKey()): Promise<T> {
  return request<T>(path, {
    method: "POST",
    headers: { "Idempotency-Key": idempotencyKey },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
}

function collection<T>(payload: T[] | { runs?: T[]; events?: T[]; items?: T[] }, key: "runs" | "events"): T[] {
  if (Array.isArray(payload)) return payload;
  return payload[key] ?? payload.items ?? [];
}

export function registerAgent(registration: JsonObject): Promise<AgentReceipt> {
  return post<AgentReceipt>("/v1/agents", registration);
}

export function registerWorkflow(registration: JsonObject): Promise<WorkflowReceipt> {
  return post<WorkflowReceipt>("/v1/workflows", registration);
}

export function createRun(run: RunCreation, idempotencyKey: string): Promise<RunAccepted> {
  return post<RunAccepted>("/v1/runs", { ...run, idempotency_key: idempotencyKey }, idempotencyKey);
}

export async function listRuns(
  options: { offset?: number; limit?: number; signal?: AbortSignal } = {},
): Promise<RunSummary[]> {
  const params = new URLSearchParams();
  if (options.offset !== undefined) params.set("offset", String(options.offset));
  if (options.limit !== undefined) params.set("limit", String(options.limit));
  const query = params.toString();
  const payload = await request<RunSummary[] | { runs?: RunSummary[]; items?: RunSummary[] }>(
    `/v1/runs${query ? `?${query}` : ""}`,
    { signal: options.signal },
  );
  return collection(payload, "runs");
}

export function getRun(runId: string, signal?: AbortSignal): Promise<RunView> {
  return request<RunView>(`/v1/runs/${encodeURIComponent(runId)}`, { signal });
}

export async function listEvents(
  runId: string,
  options: { afterSeq?: number; limit?: number; signal?: AbortSignal } = {},
): Promise<EventView[]> {
  const params = new URLSearchParams();
  if (options.afterSeq !== undefined) params.set("after_seq", String(options.afterSeq));
  if (options.limit !== undefined) params.set("limit", String(options.limit));
  const query = params.toString();
  const payload = await request<EventView[] | { events?: EventView[]; items?: EventView[] }>(
    `/v1/runs/${encodeURIComponent(runId)}/events${query ? `?${query}` : ""}`,
    { signal: options.signal },
  );
  return collection(payload, "events");
}

export async function listAllEvents(
  runId: string,
  options: { afterSeq?: number; signal?: AbortSignal } = {},
): Promise<EventView[]> {
  const pageSize = 500;
  const events = new Map<number, EventView>();
  let cursor = options.afterSeq;

  while (true) {
    const page = await listEvents(runId, {
      afterSeq: cursor,
      limit: pageSize,
      signal: options.signal,
    });
    for (const event of page) events.set(event.seq, event);
    if (page.length < pageSize) break;

    const previousCursor = cursor ?? Number.NEGATIVE_INFINITY;
    const nextCursor = page.reduce((latest, event) => Math.max(latest, event.seq), previousCursor);
    if (!Number.isFinite(nextCursor) || nextCursor <= previousCursor) {
      throw new Error("Event pagination did not advance; the API must return events in seq order");
    }
    cursor = nextCursor;
  }

  return [...events.values()].sort((a, b) => a.seq - b.seq);
}

export function decide(
  runId: string,
  decision: DecisionCreation,
  idempotencyKey: string,
): Promise<unknown> {
  return post(
    `/v1/runs/${encodeURIComponent(runId)}/decisions`,
    { ...decision, idempotency_key: idempotencyKey },
    idempotencyKey,
  );
}

export function cancelRun(runId: string, idempotencyKey: string): Promise<CancellationResponse> {
  return post<CancellationResponse>(`/v1/runs/${encodeURIComponent(runId)}/cancel`, undefined, idempotencyKey);
}

export function reconcile(
  runId: string,
  reconciliation: ReconciliationCreation,
  idempotencyKey: string,
): Promise<unknown> {
  return post(
    `/v1/runs/${encodeURIComponent(runId)}/reconcile`,
    { ...reconciliation, idempotency_key: idempotencyKey },
    idempotencyKey,
  );
}
