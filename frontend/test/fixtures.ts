import type {
  EffectView,
  RunSummary,
  RunView,
} from "@/lib/types";

export function runSummary(overrides: Partial<RunSummary> = {}): RunSummary {
  return {
    run_id: "run-1",
    status: "running",
    workflow_id: "workflow-1",
    workflow_revision: 1,
    artifact_revision: null,
    parent_run_id: null,
    created_at: "2026-01-01T00:00:00Z",
    updated_at: "2026-01-01T00:01:00Z",
    ...overrides,
  };
}

export function uncertainEffect(overrides: Partial<EffectView> = {}): EffectView {
  return {
    effect_key: "effect-1",
    node_id: "publish",
    status: "uncertain",
    destination: "mock-outbox",
    operation: "publish",
    receipt_ref: null,
    evidence: null,
    ...overrides,
  };
}

export function runView(overrides: Partial<RunView> = {}): RunView {
  return {
    ...runSummary(),
    cancel_requested: false,
    workflow_id: "workflow-1",
    workflow_revision: 1,
    artifact_revision: null,
    approval_expires_at: null,
    completed_nodes: [],
    nodes: [],
    cost: { reserved_usd: 1, spent_usd: 0.25 },
    projection: { last_event_seq: 0, projected_event_seq: 0, lag_ms: 0 },
    effects: [],
    approvals: [],
    compensation_required: [],
    ...overrides,
  };
}
