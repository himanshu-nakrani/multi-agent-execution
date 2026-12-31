export type JsonObject = Record<string, unknown>;

export interface AgentRegistration {
  id: string;
  revision?: number;
  input_schema?: JsonObject;
  output_schema?: JsonObject;
  tool_allowlist?: string[];
  resource_limits?: JsonObject;
  model_policy?: JsonObject;
}

export interface WorkflowRegistration {
  name: string;
  id?: string;
  nodes: JsonObject[];
  limits?: JsonObject;
}

export interface AgentReceipt {
  id: string;
  revision: number;
}

export interface WorkflowReceipt {
  id: string;
  revision: number;
  graph_hash: string;
}

export interface RunCreation {
  workflow_id: string;
  revision: number;
  inputs: JsonObject;
  idempotency_key?: string;
  parent_run_id?: string;
}

export interface RunAccepted {
  run_id: string;
  status: string;
  pinned: JsonObject;
}

export interface RunSummary {
  run_id: string;
  status: string;
  workflow_id?: string;
  workflow_revision?: number;
  artifact_revision?: string | null;
  parent_run_id?: string | null;
  created_at?: string;
  updated_at?: string;
  cost?: CostView;
  projection?: ProjectionView;
}

export interface AttemptView {
  node_id?: string;
  ordinal: number;
  lease_id?: string | null;
  status: string;
  input_ref?: string | null;
  output_ref?: string | null;
  output_hash?: string | null;
  started_at?: string | null;
  finished_at?: string | null;
  error_class?: string | null;
}

export interface NodeView {
  id: string;
  state: string;
  attempts: number;
  attempt_details?: AttemptView[];
  attempt_history?: AttemptView[];
  output_ref?: string | null;
  output_hash?: string | null;
  error_class?: string | null;
  input_manifest?: JsonObject;
}

export interface CostView {
  reserved_usd: number;
  spent_usd: number;
}

export interface ProjectionView {
  last_event_seq: number;
  projected_event_seq: number;
  lag_ms: number;
}

export interface EffectView {
  effect_key: string;
  node_id?: string;
  status: string;
  destination?: string;
  operation?: string;
  receipt_ref?: string | null;
  evidence?: string | null;
}

export interface CompensationRequiredView {
  effect_key: string;
  node_id?: string | null;
  destination?: string | null;
  operation?: string | null;
  receipt_ref?: string | null;
  reason: string;
}

export interface ApprovalView {
  artifact_revision: string;
  accepted?: boolean | null;
  actor?: string;
  role?: string;
  decision?: string;
  status?: string;
  decided_at?: string | null;
  expires_at?: string | null;
  reason?: string | null;
}

export interface RunView extends RunSummary {
  cancel_requested: boolean;
  workflow_id: string;
  workflow_revision: number;
  artifact_revision: string | null;
  approval_expires_at?: string | null;
  completed_nodes: string[];
  nodes: NodeView[];
  attempts?: AttemptView[];
  cost: CostView;
  projection: ProjectionView;
  effects: EffectView[];
  approvals: ApprovalView[];
  compensation_required: CompensationRequiredView[];
}

export interface CancellationResponse {
  run_id: string;
  status: string;
  cancel_requested: boolean;
  completed_effects: EffectView[];
  compensation_required: CompensationRequiredView[];
}

export interface EventView {
  event_id: string;
  seq: number;
  schema_version: number;
  type: string;
  trace_id: string;
  payload: JsonObject;
  created_at: string;
}

export interface DecisionCreation {
  artifact_revision: string;
  decision: "approve" | "reject";
  idempotency_key?: string;
}

export interface ReconciliationCreation {
  effect_key: string;
  resolution: "confirmed" | "abandoned";
  evidence?: string | null;
  reason?: string | null;
  idempotency_key?: string;
}
