"""Rebuildable inspector views and explicit projection-lag reporting."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from .models import Approval, CostLedger, Effect, Event, NodeAttempt, Run


TERMINAL_STATES = frozenset(
    {"succeeded", "failed", "cancelled", "expired", "rejected", "abandoned"}
)


def compensation_required(run: Run, effects: list[Effect]) -> list[dict[str, Any]]:
    """Return completed effects needing compensation under the projection policy."""

    if not (run.cancel_requested or run.status in TERMINAL_STATES - {"succeeded"}):
        return []
    return [
        {
            "effect_key": effect.effect_key,
            "node_id": effect.node_id,
            "destination": effect.destination,
            "operation": effect.operation,
            "receipt_ref": effect.receipt_ref,
            "reason": "completed_effect_requires_explicit_compensation",
        }
        for effect in effects
        if effect.status in {"confirmed", "reconciled"}
    ]


def _utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def _iso(value: datetime | None) -> str | None:
    value = _utc(value)
    return value.isoformat() if value else None


def _parse_datetime(value: Any) -> datetime | None:
    if not value:
        return None
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return _utc(parsed)


def projection_lag(session: Session, run: Run) -> dict[str, int]:
    last_event_seq = session.scalar(
        select(func.max(Event.seq)).where(
            Event.run_id == run.run_id, Event.tenant_id == run.tenant_id
        )
    )
    last = max(run.last_event_seq or 0, last_event_seq or 0)
    projected = run.projection_seq or 0
    lag_ms = 0
    if projected < last:
        first_pending = session.scalar(
            select(Event)
            .where(
                Event.run_id == run.run_id,
                Event.tenant_id == run.tenant_id,
                Event.seq == projected + 1,
            )
            .limit(1)
        )
        # scalar(select(Entity)) returns the entity, not its first column.
        if first_pending is not None:
            created = _utc(first_pending.created_at) or datetime.now(timezone.utc)
            lag_ms = max(0, int((datetime.now(timezone.utc) - created).total_seconds() * 1000))
        else:
            updated = _utc(run.updated_at) or datetime.now(timezone.utc)
            lag_ms = max(0, int((datetime.now(timezone.utc) - updated).total_seconds() * 1000))
    return {
        "last_event_seq": last,
        "projected_event_seq": projected,
        "lag_ms": lag_ms,
    }


def _node_state(status: str | None) -> str:
    return {
        None: "pending",
        "running": "running",
        "waiting": "waiting_for_approval",
        "succeeded": "succeeded",
        "failed": "failed",
        "interrupted": "pending",
        "uncertain": "needs_reconciliation",
        "cancelled": "cancelled",
        "expired": "expired",
        "rejected": "rejected",
        "abandoned": "abandoned",
    }.get(status or "", status or "pending")


def build_run_view(
    session: Session, run_id: str, tenant_id: str | None = None
) -> dict[str, Any] | None:
    statement = select(Run).where(Run.run_id == run_id)
    if tenant_id is not None:
        statement = statement.where(Run.tenant_id == tenant_id)
    run = session.scalar(statement)
    if run is None:
        return None

    attempt_rows = list(
        session.scalars(
            select(NodeAttempt)
            .where(
                NodeAttempt.run_id == run_id, NodeAttempt.tenant_id == run.tenant_id
            )
            .order_by(NodeAttempt.node_id, NodeAttempt.ordinal)
        )
    )
    grouped: dict[str, list[NodeAttempt]] = {}
    for attempt in attempt_rows:
        grouped.setdefault(attempt.node_id, []).append(attempt)
    latest = {node_id: rows[-1] for node_id, rows in grouped.items()}

    nodes: list[dict[str, Any]] = []
    completed: list[str] = []
    for node in run.graph.get("nodes", []):
        node_id = node["id"]
        attempt = latest.get(node_id)
        state = _node_state(attempt.status if attempt else None)
        if state == "succeeded":
            completed.append(node_id)
        nodes.append(
            {
                "id": node_id,
                "state": state,
                "attempts": len(grouped.get(node_id, [])),
                "output_ref": attempt.output_ref if attempt else None,
                "output_hash": attempt.output_hash if attempt else None,
                "error_class": attempt.error_class if attempt else None,
                "input_manifest": attempt.input_manifest if attempt else {},
            }
        )

    effect_rows = list(
        session.scalars(
            select(Effect).where(
                Effect.run_id == run_id, Effect.tenant_id == run.tenant_id
            )
        )
    )
    effects = [
        {
            "effect_key": effect.effect_key,
            "node_id": effect.node_id,
            "destination": effect.destination,
            "operation": effect.operation,
            "status": effect.status,
            "receipt_ref": effect.receipt_ref,
            "evidence": effect.evidence,
        }
        for effect in effect_rows
    ]
    approval_rows = list(
        session.scalars(
            select(Approval)
            .where(Approval.run_id == run_id, Approval.tenant_id == run.tenant_id)
            .order_by(Approval.id)
        )
    )
    approvals = [
        {
            "artifact_revision": approval.artifact_revision,
            "actor": approval.actor,
            "role": approval.role,
            "decision": approval.decision,
            "accepted": approval.accepted,
            "reason": approval.reason,
            "decided_at": _iso(approval.decided_at),
            "expires_at": _iso(approval.expires_at),
        }
        for approval in approval_rows
    ]
    ledger = list(
        session.scalars(
            select(CostLedger).where(
                CostLedger.run_id == run_id, CostLedger.tenant_id == run.tenant_id
            )
        )
    )
    spent = sum(float(entry.actual_usd or 0) for entry in ledger)
    compensation = compensation_required(run, effect_rows)

    return {
        "run_id": run.run_id,
        "status": run.status,
        "cancel_requested": run.cancel_requested,
        "workflow_id": run.workflow_id,
        "workflow_revision": run.workflow_revision,
        "artifact_revision": run.artifact_revision,
        "approval_expires_at": _iso(run.approval_expires_at),
        "parent_run_id": run.parent_run_id,
        "completed_nodes": completed,
        "nodes": nodes,
        "cost": {"reserved_usd": run.cost_reserved or 0, "spent_usd": spent},
        "projection": projection_lag(session, run),
        "effects": effects,
        "approvals": approvals,
        "compensation_required": compensation,
    }


def build_inspector(
    session: Session, run_id: str, tenant_id: str | None = None
) -> dict[str, Any] | None:
    return build_run_view(session, run_id, tenant_id)


def rebuild_projection(session: Session, run_id: str) -> dict[str, Any] | None:
    """Fold authoritative events back into the mutable Run projection columns.

    Attempt, effect, approval, and ledger rows are durable local checkpoints and
    are read directly by ``build_run_view``; this fold restores all Run fields
    that are represented in engine history without replaying any activity.
    """

    run = session.scalar(select(Run).where(Run.run_id == run_id).with_for_update())
    if run is None:
        return None
    events = list(
        session.scalars(
            select(Event)
            .where(Event.run_id == run_id, Event.tenant_id == run.tenant_id)
            .order_by(Event.seq)
        )
    )
    status = "queued"
    started_at: datetime | None = None
    finished_at: datetime | None = None
    for event in events:
        payload = event.payload or {}
        created = _utc(event.created_at)
        previous_status = status
        if event.type == "run.started":
            started_at = created
            run.cost_reserved = float(payload.get("cost_reserved", run.cost_reserved) or 0)
            run.workflow_id = payload.get("workflow_id", run.workflow_id)
            run.workflow_revision = payload.get("workflow_revision", run.workflow_revision)
            run.parent_run_id = payload.get("parent_run_id", run.parent_run_id)
        if event.type in {"approval.expired", "run.expired"}:
            # Expiry is authoritative and terminal. Later stale control-plane
            # rejection events must not make a rebuild resurrect the wait.
            status = "expired"
        elif status != "expired" and payload.get("run_status"):
            status = payload["run_status"]
        if event.type == "approval.requested":
            run.artifact_revision = payload.get("artifact_revision")
            run.approval_expires_at = _parse_datetime(payload.get("expires_at"))
        elif (
            event.type == "approval.decided"
            and payload.get("decision") == "approve"
            and status != "expired"
        ):
            run.approval_expires_at = None
        if status in TERMINAL_STATES:
            if previous_status not in TERMINAL_STATES:
                finished_at = created
        elif status in {"running", "waiting_for_approval", "needs_reconciliation"}:
            finished_at = None
    run.status = status
    run.started_at = started_at or run.started_at
    run.finished_at = finished_at
    run.cancel_requested = any(event.type == "run.cancelled" for event in events)
    run.last_event_seq = events[-1].seq if events else 0
    run.projection_seq = run.last_event_seq
    run.cost_spent = sum(
        float(value or 0)
        for value in session.scalars(
            select(CostLedger.actual_usd).where(
                CostLedger.run_id == run_id, CostLedger.tenant_id == run.tenant_id
            )
        )
    )
    session.commit()
    return build_run_view(session, run_id, run.tenant_id)
