"""Public API schemas.

The API accepts JSON Schema documents for agent ports.  Execution payloads are
kept as dictionaries at the Temporal boundary so workflow history remains
portable and does not contain Python objects.
"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, field_validator


class APIModel(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)


class ResourceLimits(APIModel):
    estimated_cost_usd: float = Field(default=0.01, ge=0)
    max_wall_clock_s: int = Field(default=60, gt=0)
    model: str = "mock"
    tokens_in: int = Field(default=100, ge=0)
    tokens_out: int = Field(default=100, ge=0)


class AgentRegistration(APIModel):
    id: str = Field(min_length=1, max_length=128)
    revision: int = Field(default=1, ge=1)
    input_schema: dict[str, Any] = Field(
        default_factory=lambda: {"type": "object", "properties": {}}
    )
    output_schema: dict[str, Any] = Field(
        default_factory=lambda: {"type": "object", "properties": {}}
    )
    tool_allowlist: list[str] = Field(
        default_factory=list,
        validation_alias=AliasChoices("tool_allowlist", "tools"),
    )
    resource_limits: ResourceLimits = Field(default_factory=ResourceLimits)
    model_policy: dict[str, Any] = Field(default_factory=dict)


class EffectSpec(APIModel):
    destination: str = Field(min_length=1)
    operation: str = Field(min_length=1)
    mode: Literal["dedup", "queryable", "non_confirmable"] = "dedup"
    # Test-only fault controls are explicit definition data, never credentials.
    lose_ack: bool = False
    crash_after_accept: bool = False


class WorkflowNode(APIModel):
    id: str = Field(min_length=1, max_length=128)
    agent: str | None = None
    type: Literal["activity", "approval"] = "activity"
    tools: list[str] = Field(default_factory=list)
    depends_on: list[str] = Field(default_factory=list)
    optional_depends_on: list[str] = Field(default_factory=list)
    effect: EffectSpec | None = None
    input_schema: dict[str, Any] | None = None
    output_schema: dict[str, Any] | None = None


class WorkflowLimits(APIModel):
    max_cost_usd: float = Field(default=2.50, gt=0)
    max_wall_clock_s: int = Field(default=90000, gt=0)


class WorkflowRegistration(APIModel):
    name: str = Field(min_length=1, max_length=128)
    id: str | None = Field(default=None, min_length=1, max_length=128)
    nodes: list[WorkflowNode] = Field(min_length=1)
    limits: WorkflowLimits = Field(default_factory=WorkflowLimits)


class RunCreation(APIModel):
    workflow_id: str = Field(min_length=1)
    revision: int = Field(ge=1)
    inputs: dict[str, Any] = Field(default_factory=dict)
    idempotency_key: str | None = Field(default=None, min_length=1, max_length=128)
    parent_run_id: str | None = None


class DecisionCreation(APIModel):
    artifact_revision: str = Field(min_length=1)
    decision: Literal["approve", "reject"]
    idempotency_key: str | None = Field(default=None, min_length=1, max_length=128)


class ReconciliationCreation(APIModel):
    effect_key: str = Field(min_length=1)
    resolution: Literal["confirmed", "abandoned"]
    evidence: str | None = None
    reason: str | None = None
    idempotency_key: str | None = Field(default=None, min_length=1, max_length=128)

    @field_validator("evidence", "reason", mode="before")
    @classmethod
    def trim_optional_text(cls, value: Any) -> Any:
        return value.strip() if isinstance(value, str) else value


class RerunCreation(APIModel):
    inputs: dict[str, Any] = Field(default_factory=dict)
    idempotency_key: str | None = Field(default=None, min_length=1, max_length=128)


class ErrorBody(APIModel):
    code: str
    message: str
    details: Any = None


class ErrorEnvelope(APIModel):
    detail: ErrorBody


class WorkflowReceipt(APIModel):
    id: str
    revision: int
    graph_hash: str


class AgentReceipt(APIModel):
    id: str
    revision: int


class RunAccepted(APIModel):
    run_id: str
    status: str
    pinned: dict[str, Any]


class NodeView(APIModel):
    id: str
    state: str
    attempts: int = 0
    output_ref: str | None = None
    output_hash: str | None = None
    error_class: str | None = None
    input_manifest: dict[str, Any] = Field(default_factory=dict)


class CostView(APIModel):
    reserved_usd: float
    spent_usd: float


class ProjectionView(APIModel):
    last_event_seq: int
    projected_event_seq: int
    lag_ms: int


class RunView(APIModel):
    run_id: str
    status: str
    cancel_requested: bool = False
    workflow_id: str
    workflow_revision: int
    artifact_revision: str | None = None
    approval_expires_at: str | None = None
    parent_run_id: str | None = None
    completed_nodes: list[str]
    nodes: list[NodeView]
    cost: CostView
    projection: ProjectionView
    effects: list[dict[str, Any]] = Field(default_factory=list)
    approvals: list[dict[str, Any]] = Field(default_factory=list)
    compensation_required: list[dict[str, Any]] = Field(default_factory=list)


class EventView(APIModel):
    event_id: str
    seq: int
    schema_version: int
    type: str
    trace_id: str
    payload: dict[str, Any]
    created_at: str
