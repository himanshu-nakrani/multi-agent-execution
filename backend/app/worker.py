"""Concrete Temporal activities and the multi-queue worker entrypoint.

Run with ``python -m app.worker`` after setting ``EXECUTION_BACKEND=temporal``
for the API.  No activity imports or invokes ``LocalEngine``.
"""

from __future__ import annotations

import asyncio
import contextvars
import copy
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import Any, Iterator

from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, sessionmaker
from temporalio import activity
from temporalio.client import Client
from temporalio.exceptions import ApplicationError
from temporalio.worker import Worker

from .activities import ActivityResult, AttemptCancelled, MockADKActivity
from .artifacts import ArtifactStore
from .config import settings
from .contracts import derive_effect_key, hash_value
from .db import SessionLocal
from .effects import (
    LostAcknowledgement,
    MockOutbox,
    WorkerCrash,
    claim_effect,
    confirm_effect_claim,
    resume_run_if_resolved,
)
from .events import append_event
from .models import Approval, CostLedger, Effect, Event, IdempotencyRecord, NodeAttempt, Run
from .temporal import (
    AGENT_ACTIVITY,
    BEGIN_APPROVAL_ACTIVITY,
    CANCEL_ACTIVITY,
    DECIDE_ACTIVITY,
    EFFECT_ACTIVITY,
    EXPIRE_APPROVAL_ACTIVITY,
    FAILURE_ACTIVITY,
    FINISH_ACTIVITY,
    RESOLVE_EFFECT_ACTIVITY,
    START_ACTIVITY,
    UNCERTAIN_ACTIVITY,
    ExecutionWorkflow,
    resource_task_queues,
)

TERMINAL_STATES = frozenset(
    {"succeeded", "failed", "cancelled", "expired", "rejected", "abandoned"}
)
DUPLICATE_CLAIM_TIMEOUT_SECONDS = 5.0
DUPLICATE_CLAIM_POLL_SECONDS = 0.02


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _parse_datetime(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)


def _reject(
    status_code: int,
    code: str,
    message: str,
    *,
    details: Any = None,
    error_class: str | None = None,
) -> None:
    raise ApplicationError(
        message,
        {
            "status_code": status_code,
            "code": code,
            "details": details,
            "error_class": error_class or code,
        },
        type=error_class or code,
        non_retryable=True,
    )


class ConcurrencyLimiter:
    """Process-local model caps; multiple worker processes multiply these caps."""

    def __init__(self, tenant_cap: int, global_cap: int) -> None:
        self._tenant_cap = max(1, tenant_cap)
        self._global = threading.BoundedSemaphore(max(1, global_cap))
        self._lock = threading.Lock()
        self._tenants: dict[str, threading.BoundedSemaphore] = {}

    def _tenant(self, tenant_id: str) -> threading.BoundedSemaphore:
        with self._lock:
            return self._tenants.setdefault(
                tenant_id, threading.BoundedSemaphore(self._tenant_cap)
            )

    @contextmanager
    def model_slot(self, tenant_id: str) -> Iterator[None]:
        # Tenant first is intentional: waiters from a flooding tenant do not
        # hold global permits while waiting for their own saturated cap.
        with self._tenant(tenant_id):
            with self._global:
                yield


class TemporalActivities:
    """Idempotent persistence and typed ADK/artifact/outbox activity boundaries."""

    def __init__(
        self,
        session_factory: sessionmaker[Session] = SessionLocal,
        *,
        artifact_root: Any = None,
        artifact_store: ArtifactStore | None = None,
        adk: MockADKActivity | None = None,
        outbox: MockOutbox | None = None,
        limiter: ConcurrencyLimiter | None = None,
    ) -> None:
        self.session_factory = session_factory
        self.artifacts = artifact_store or ArtifactStore(artifact_root or settings.artifact_root)
        self.adk = adk or MockADKActivity()
        self.outbox = outbox or MockOutbox(session_factory)
        self.limiter = limiter

    def _run(self, session: Session, payload: dict[str, Any]) -> Run:
        run = session.scalar(
            select(Run).where(Run.run_id == payload["run_id"]).with_for_update()
        )
        if run is None or run.tenant_id != payload.get("tenant_id"):
            # Do not reveal cross-tenant existence through an activity error.
            _reject(404, "run_not_found", "Run not found", details={"run_id": payload["run_id"]})
        return run

    @staticmethod
    def _node(run: Run, node_id: str) -> dict[str, Any]:
        for node in run.graph.get("nodes", []):
            if node.get("id") == node_id:
                return copy.deepcopy(node)
        _reject(422, "node_not_found", "Node is not present in the pinned graph", details={"node_id": node_id})

    @staticmethod
    def _resolved_agent(run: Run, node: dict[str, Any]) -> dict[str, Any]:
        resolved = node.get("resolved_agent")
        if resolved:
            return copy.deepcopy(resolved)
        resolved = (run.pinned.get("agents") or {}).get(node.get("agent"))
        if not resolved:
            _reject(
                422,
                "agent_not_pinned",
                "The node has no pinned agent revision",
                details={"node_id": node.get("id"), "agent": node.get("agent")},
            )
        return copy.deepcopy(resolved)

    @staticmethod
    def _append_event(
        session: Session,
        run: Run,
        event_type: str,
        payload: dict[str, Any] | None = None,
    ) -> Event:
        return append_event(
            session,
            run,
            event_type,
            payload,
            projection="contiguous",
        )

    @staticmethod
    def _activity_request(
        payload: dict[str, Any], activity_name: str
    ) -> tuple[str, str]:
        body = {
            key: copy.deepcopy(value)
            for key, value in payload.items()
            if key not in {"request_id", "request_hash"}
        }
        request_id = str(payload.get("request_id") or "")
        if not request_id:
            legacy = hash_value(
                [
                    payload.get("tenant_id"),
                    activity_name,
                    payload.get("run_id"),
                    hash_value(body),
                ]
            )
            request_id = f"legacy_{legacy[:32]}"
        if not 1 <= len(request_id) <= 128:
            _reject(422, "invalid_request_id", "Request IDs must contain 1-128 characters")
        fingerprint = hash_value({**body, "request_id": request_id})
        supplied = str(payload.get("request_hash") or "")
        if supplied and supplied != fingerprint:
            _reject(
                409,
                "idempotency_conflict",
                "The request ID was already used with a different payload",
                details={"operation": activity_name},
            )
        return request_id, fingerprint

    def _activity_replay(
        self,
        session: Session,
        payload: dict[str, Any],
        activity_name: str,
    ) -> tuple[str, str, dict[str, Any] | None]:
        request_id, fingerprint = self._activity_request(payload, activity_name)
        operation = f"temporal.activity:{activity_name}"
        record = session.scalar(
            select(IdempotencyRecord).where(
                IdempotencyRecord.tenant_id == payload["tenant_id"],
                IdempotencyRecord.operation == operation,
                IdempotencyRecord.key == request_id,
            )
        )
        if record is None:
            return request_id, fingerprint, None
        if record.request_hash != fingerprint:
            _reject(
                409,
                "idempotency_conflict",
                "The request ID was already used with a different payload",
                details={"operation": activity_name},
            )
        return request_id, fingerprint, copy.deepcopy(record.response_body)

    @staticmethod
    def _store_activity_result(
        session: Session,
        run: Run,
        activity_name: str,
        request_id: str,
        fingerprint: str,
        result: dict[str, Any],
    ) -> None:
        session.add(
            IdempotencyRecord(
                tenant_id=run.tenant_id,
                operation=f"temporal.activity:{activity_name}",
                key=request_id,
                request_hash=fingerprint,
                response_status=200,
                response_body=copy.deepcopy(result),
            )
        )

    def _replay_after_conflict(
        self, payload: dict[str, Any], activity_name: str
    ) -> dict[str, Any] | None:
        with self.session_factory() as session:
            _, _, result = self._activity_replay(session, payload, activity_name)
            return result

    @staticmethod
    def _latest_attempt(session: Session, run: Run, node_id: str) -> NodeAttempt | None:
        return session.scalar(
            select(NodeAttempt)
            .where(
                NodeAttempt.run_id == run.run_id,
                NodeAttempt.tenant_id == run.tenant_id,
                NodeAttempt.node_id == node_id,
            )
            .order_by(NodeAttempt.ordinal.desc())
            .limit(1)
        )

    @staticmethod
    def _next_ordinal(session: Session, run: Run, node_id: str) -> int:
        largest = session.scalar(
            select(func.max(NodeAttempt.ordinal)).where(
                NodeAttempt.run_id == run.run_id,
                NodeAttempt.tenant_id == run.tenant_id,
                NodeAttempt.node_id == node_id,
            )
        )
        return int(largest or 0) + 1

    def _current_attempt(
        self,
        session: Session,
        run: Run,
        node_id: str,
        ordinal: int,
        lease_id: str,
    ) -> NodeAttempt:
        attempt = session.scalar(
            select(NodeAttempt).where(
                NodeAttempt.run_id == run.run_id,
                NodeAttempt.tenant_id == run.tenant_id,
                NodeAttempt.node_id == node_id,
                NodeAttempt.ordinal == ordinal,
                NodeAttempt.lease_id == lease_id,
            )
        )
        latest = self._latest_attempt(session, run, node_id)
        if attempt is None or latest is None or latest.lease_id != lease_id:
            self._append_event(
                session,
                run,
                "attempt.stale_completion",
                {"node_id": node_id, "ordinal": ordinal, "lease_id": lease_id},
            )
            session.commit()
            _reject(
                409,
                "stale_attempt",
                "The attempt lease is no longer current",
                error_class="StaleAttempt",
            )
        return attempt

    @staticmethod
    def _reference_manifest(node: dict[str, Any], manifest: dict[str, Any]) -> dict[str, Any]:
        dependencies = [
            *(node.get("depends_on") or []),
            *(node.get("optional_depends_on") or []),
        ]
        return {dependency: copy.deepcopy(manifest.get(dependency)) for dependency in dependencies}

    def _write_input(
        self,
        run: Run,
        node_id: str,
        ordinal: int,
        manifest: dict[str, Any],
    ) -> Any:
        return self.artifacts.write(
            manifest,
            tenant_id=run.tenant_id,
            run_id=run.run_id,
            node_id=node_id,
            ordinal=ordinal,
            kind="input",
        )

    def _append_settlement(
        self,
        session: Session,
        run: Run,
        attempt: NodeAttempt,
        result: ActivityResult,
    ) -> None:
        # Reservations and settlements are separate append-only rows. The
        # dispatch transaction already appended the reservation for this attempt.
        session.add(
            CostLedger(
                run_id=run.run_id,
                tenant_id=run.tenant_id,
                node_id=attempt.node_id,
                attempt_ordinal=attempt.ordinal,
                reserved_usd=0,
                actual_usd=result.actual_usd,
                model=result.model,
                tokens_in=result.tokens_in,
                tokens_out=result.tokens_out,
            )
        )
        session.flush()
        run.cost_spent = sum(
            float(value or 0)
            for value in session.scalars(
                select(CostLedger.actual_usd).where(
                    CostLedger.run_id == run.run_id,
                    CostLedger.tenant_id == run.tenant_id,
                )
            )
        )

    @staticmethod
    def _node_reserved_usd(session: Session, run: Run, node_id: str) -> float:
        return float(
            session.scalar(
                select(func.coalesce(func.sum(CostLedger.reserved_usd), 0.0)).where(
                    CostLedger.run_id == run.run_id,
                    CostLedger.tenant_id == run.tenant_id,
                    CostLedger.node_id == node_id,
                )
            )
            or 0
        )

    def _result_from_attempt(
        self,
        session: Session,
        run: Run,
        attempt: NodeAttempt,
    ) -> dict[str, Any]:
        ledger_rows = list(
            session.scalars(
                select(CostLedger)
                .where(
                    CostLedger.run_id == run.run_id,
                    CostLedger.tenant_id == run.tenant_id,
                    CostLedger.node_id == attempt.node_id,
                    CostLedger.attempt_ordinal == attempt.ordinal,
                )
                .order_by(CostLedger.id)
            )
        )
        ledger = ledger_rows[-1] if ledger_rows else None
        resolved = self._resolved_agent(run, self._node(run, attempt.node_id))
        limits = resolved.get("resource_limits") or {}
        return {
            "status": "succeeded",
            "node_id": attempt.node_id,
            "ordinal": attempt.ordinal,
            "lease_id": attempt.lease_id,
            "input_ref": attempt.input_ref,
            "output_ref": attempt.output_ref,
            "output_hash": attempt.output_hash,
            "reserved_usd": sum(float(row.reserved_usd or 0) for row in ledger_rows),
            "actual_usd": sum(float(row.actual_usd or 0) for row in ledger_rows),
            "node_reserved_usd": self._node_reserved_usd(session, run, attempt.node_id),
            "model": str(ledger.model if ledger else limits.get("model", "mock")),
            "tokens_in": int(ledger.tokens_in if ledger else limits.get("tokens_in", 0) or 0),
            "tokens_out": int(ledger.tokens_out if ledger else limits.get("tokens_out", 0) or 0),
        }

    @activity.defn(name=START_ACTIVITY)
    def start_execution(self, payload: dict[str, Any]) -> dict[str, Any]:
        with self.session_factory() as session:
            run = self._run(session, payload)
            if run.status not in TERMINAL_STATES and run.status == "queued":
                run.status = "running"
                run.started_at = run.started_at or _now()
                run.finished_at = None
                self._append_event(session, run, "run.started", {"workflow_id": run.workflow_id})
            session.commit()
            return {"status": run.status}

    @activity.defn(name=AGENT_ACTIVITY)
    def execute_agent(
        self,
        payload: dict[str, Any],
        _info: Any = None,
    ) -> dict[str, Any]:
        info = _info or activity.info()
        activity_id = str(info.activity_id)
        manifest = copy.deepcopy(payload["input_manifest"])
        node_id = str(payload["node_id"])

        # Start and idempotency check are committed before the model call. A
        # retry after a committed result returns its refs instead of recomputing.
        with self.session_factory() as session:
            run = self._run(session, payload)
            if run.cancel_requested or run.status in TERMINAL_STATES:
                raise AttemptCancelled("run is no longer accepting activity completions")
            node = self._node(run, node_id)
            resolved = self._resolved_agent(run, node)
            latest = self._latest_attempt(session, run, node_id)
            if (
                latest is not None
                and latest.output_ref
                and latest.status in {"running", "succeeded"}
                and latest.input_manifest == manifest
            ):
                return self._result_from_attempt(session, run, latest)
            now = _now()
            if latest is not None and latest.status == "running" and not latest.output_ref:
                latest.status = "interrupted"
                latest.error_class = "worker_lost"
                latest.finished_at = now
                self._append_event(
                    session,
                    run,
                    "attempt.interrupted",
                    {"node_id": node_id, "ordinal": latest.ordinal, "lease_id": latest.lease_id},
                )
            ordinal = self._next_ordinal(session, run, node_id)
            lease_id = hash_value([activity_id, node_id, ordinal])[:32]
            input_artifact = self._write_input(run, node_id, ordinal, manifest)
            attempt = NodeAttempt(
                run_id=run.run_id,
                tenant_id=run.tenant_id,
                node_id=node_id,
                ordinal=ordinal,
                lease_id=lease_id,
                status="running",
                input_ref=input_artifact.ref,
                input_manifest=copy.deepcopy(manifest),
            )
            session.add(attempt)
            limits = resolved.get("resource_limits") or {}
            session.add(
                CostLedger(
                    run_id=run.run_id,
                    tenant_id=run.tenant_id,
                    node_id=node_id,
                    attempt_ordinal=ordinal,
                    reserved_usd=float(limits.get("estimated_cost_usd", 0.01) or 0),
                    actual_usd=0,
                    model=str(limits.get("model", "mock")),
                    tokens_in=int(limits.get("tokens_in", 0) or 0),
                    tokens_out=int(limits.get("tokens_out", 0) or 0),
                )
            )
            self._append_event(
                session,
                run,
                "node.dispatched",
                {
                    "node_id": node_id,
                    "ordinal": ordinal,
                    "lease_id": lease_id,
                    "input_ref": input_artifact.ref,
                    "input_hash": input_artifact.hash,
                    "input_manifest": self._reference_manifest(node, manifest),
                    "missing_optional": payload.get("missing_optional") or [],
                    "temporal_attempt": int(getattr(info, "attempt", 1)),
                },
            )
            session.commit()
            tenant_id = run.tenant_id
            run_id = run.run_id

        cancel_event = threading.Event()
        stop_monitor = threading.Event()
        monitor: threading.Thread | None = None
        if _info is None:
            context = contextvars.copy_context()

            def watch_cancellation() -> None:
                def watch() -> None:
                    while not stop_monitor.wait(0.05):
                        if activity.is_cancelled():
                            cancel_event.set()
                            return

                context.run(watch)

            monitor = threading.Thread(target=watch_cancellation, name="temporal-activity-cancel", daemon=True)
            monitor.start()

        try:
            if self.limiter is not None and payload.get("resource") == "model":
                with self.limiter.model_slot(tenant_id):
                    result = self.adk.execute(
                        resolved,
                        manifest,
                        tenant_id=tenant_id,
                        run_id=run_id,
                        node_id=node_id,
                        ordinal=ordinal,
                        artifact_store=self.artifacts,
                        declared_tools=node.get("tools") or [],
                        cancel_event=cancel_event,
                        input_schema=node.get("input_schema"),
                        output_schema=node.get("output_schema"),
                    )
            else:
                result = self.adk.execute(
                    resolved,
                    manifest,
                    tenant_id=tenant_id,
                    run_id=run_id,
                    node_id=node_id,
                    ordinal=ordinal,
                    artifact_store=self.artifacts,
                    declared_tools=node.get("tools") or [],
                    cancel_event=cancel_event,
                    input_schema=node.get("input_schema"),
                    output_schema=node.get("output_schema"),
                )
        except Exception as exc:
            with self.session_factory() as session:
                run = self._run(session, payload)
                attempt = session.scalar(
                    select(NodeAttempt).where(
                        NodeAttempt.run_id == run.run_id,
                        NodeAttempt.tenant_id == run.tenant_id,
                        NodeAttempt.node_id == node_id,
                        NodeAttempt.ordinal == ordinal,
                        NodeAttempt.lease_id == lease_id,
                    )
                )
                latest = self._latest_attempt(session, run, node_id)
                if attempt is not None and latest is not None and latest.lease_id == lease_id:
                    cancelled = (
                        run.cancel_requested
                        or run.status in TERMINAL_STATES
                        or isinstance(exc, AttemptCancelled)
                        or cancel_event.is_set()
                    )
                    attempt.status = "cancelled" if cancelled else "failed"
                    attempt.error_class = (
                        "cancelled"
                        if cancelled
                        else str(getattr(exc, "error_class", None) or exc.__class__.__name__)[:128]
                    )
                    attempt.finished_at = _now()
                    self._append_event(
                        session,
                        run,
                        "attempt.cancelled" if cancelled else "attempt.failed",
                        {
                            "node_id": node_id,
                            "ordinal": ordinal,
                            "lease_id": lease_id,
                            "error_class": attempt.error_class,
                            "input_ref": attempt.input_ref,
                        },
                    )
                    session.commit()
            raise
        finally:
            stop_monitor.set()
            if monitor is not None:
                monitor.join(timeout=0.2)

        with self.session_factory() as session:
            run = self._run(session, payload)
            attempt = self._current_attempt(session, run, node_id, ordinal, lease_id)
            if run.cancel_requested or run.status in TERMINAL_STATES:
                attempt.status = "cancelled"
                attempt.error_class = "cancelled"
                attempt.finished_at = _now()
                self._append_event(
                    session,
                    run,
                    "attempt.cancelled",
                    {"node_id": node_id, "ordinal": ordinal, "lease_id": lease_id},
                )
                session.commit()
                raise AttemptCancelled("run cancelled before activity completion")
            attempt.output_ref = result.output_ref
            attempt.output_hash = result.output_hash
            # The blob remains in ArtifactStore. Neither Temporal payloads nor
            # the inspector projection need a second inline copy here.
            attempt.output = None
            has_effect = bool(node.get("effect"))
            attempt.status = "running" if has_effect else "succeeded"
            attempt.error_class = None
            attempt.finished_at = None if has_effect else _now()
            self._append_settlement(session, run, attempt, result)
            self._append_event(
                session,
                run,
                "attempt.output_ready" if has_effect else "attempt.succeeded",
                {
                    "node_id": node_id,
                    "ordinal": ordinal,
                    "lease_id": lease_id,
                    "output_ref": result.output_ref,
                    "output_hash": result.output_hash,
                },
            )
            session.commit()
            return self._result_from_attempt(session, run, attempt)

    def _effect(
        self,
        session: Session,
        run: Run,
        node: dict[str, Any],
    ) -> tuple[Effect, str]:
        spec = node.get("effect") or {}
        key = derive_effect_key(run.tenant_id, run.run_id, node["id"], spec["operation"])
        effect = session.scalar(
            select(Effect).where(
                Effect.tenant_id == run.tenant_id,
                Effect.run_id == run.run_id,
                Effect.effect_key == key,
            )
        )
        if effect is None:
            effect = Effect(
                tenant_id=run.tenant_id,
                effect_key=key,
                run_id=run.run_id,
                node_id=node["id"],
                destination=spec["destination"],
                operation=spec["operation"],
                status="intended",
            )
            session.add(effect)
            session.flush()
            self._append_event(
                session,
                run,
                "effect.intended",
                {
                    "node_id": node["id"],
                    "effect_key": key,
                    "destination": effect.destination,
                    "operation": effect.operation,
                },
            )
        return effect, key

    def _effect_result(
        self,
        agent_result: dict[str, Any],
        status: str,
        effect: Effect,
        run: Run,
    ) -> dict[str, Any]:
        return {
            **copy.deepcopy(agent_result),
            "status": status,
            "run_status": run.status,
            "effect_key": effect.effect_key,
            "effect_status": effect.status,
            "receipt_ref": effect.receipt_ref,
        }

    def _confirm_receipt(
        self,
        payload: dict[str, Any],
        receipt: dict[str, Any],
    ) -> dict[str, Any]:
        agent_result = payload["agent_result"]
        node_id = str(payload["node_id"])
        ordinal = int(agent_result["ordinal"])
        lease_id = str(agent_result["lease_id"])
        tenant_id = str(payload["tenant_id"])
        run_id = str(payload["run_id"])
        with self.session_factory() as session:
            outcome = confirm_effect_claim(
                session,
                tenant_id=tenant_id,
                run_id=run_id,
                node_id=node_id,
                effect_key=str(receipt["effect_key"]),
                ordinal=ordinal,
                lease_id=lease_id,
                receipt_ref=str(receipt["receipt_ref"]),
            )
            run = self._run(session, payload)
            effect = session.scalar(
                select(Effect).where(
                    Effect.tenant_id == tenant_id,
                    Effect.run_id == run_id,
                    Effect.effect_key == str(receipt["effect_key"]),
                )
            )
            if effect is None:
                _reject(404, "effect_not_found", "Effect not found for this run")
            attempt = session.scalar(
                select(NodeAttempt).where(
                    NodeAttempt.tenant_id == tenant_id,
                    NodeAttempt.run_id == run_id,
                    NodeAttempt.node_id == node_id,
                    NodeAttempt.ordinal == ordinal,
                    NodeAttempt.lease_id == lease_id,
                )
            )
            if outcome.confirmed:
                self._append_event(
                    session,
                    run,
                    "effect.confirmed",
                    {
                        "node_id": node_id,
                        "effect_key": effect.effect_key,
                        "receipt_ref": effect.receipt_ref,
                        "artifact_revision": receipt.get("artifact_revision"),
                        "deduplicated": bool(receipt.get("deduplicated")),
                    },
                )
            if outcome.attempt_completed and attempt is not None:
                self._append_event(
                    session,
                    run,
                    "attempt.succeeded",
                    {
                        "node_id": node_id,
                        "ordinal": ordinal,
                        "lease_id": lease_id,
                        "output_ref": attempt.output_ref,
                        "output_hash": attempt.output_hash,
                    },
                )
            if outcome.stale:
                self._append_event(
                    session,
                    run,
                    "attempt.stale_completion",
                    {"node_id": node_id, "ordinal": ordinal, "lease_id": lease_id},
                )
                if outcome.effect_changed or outcome.attempt_uncertain:
                    self._append_event(
                        session,
                        run,
                        "effect.uncertain",
                        {
                            "node_id": node_id,
                            "ordinal": ordinal,
                            "lease_id": lease_id,
                            "effect_key": effect.effect_key,
                            "output_ref": agent_result.get("output_ref"),
                            "output_hash": agent_result.get("output_hash"),
                            "stale_confirmation": True,
                        },
                    )
            session.commit()
            if effect.status == "abandoned":
                status = "abandoned"
            elif effect.status in {"confirmed", "reconciled"} and not outcome.stale:
                status = "succeeded"
            else:
                status = "needs_reconciliation"
            return self._effect_result(agent_result, status, effect, run)

    def _pending_effect(self, payload: dict[str, Any], effect_key: str) -> dict[str, Any]:
        with self.session_factory() as session:
            run = self._run(session, payload)
            effect = session.scalar(
                select(Effect).where(
                    Effect.tenant_id == run.tenant_id,
                    Effect.run_id == run.run_id,
                    Effect.effect_key == effect_key,
                )
            )
            if effect is None:
                _reject(404, "effect_not_found", "Effect not found for this run")
            return self._effect_result(
                payload["agent_result"], "pending", effect, run
            )

    def _await_duplicate_effect(
        self,
        payload: dict[str, Any],
        *,
        effect_key: str,
        ordinal: int,
        lease_id: str,
        mode: str,
        artifact_revision: str,
        destination: str,
    ) -> dict[str, Any]:
        """Wait for the owning delivery, then recover its committed outcome."""

        tenant_id = str(payload["tenant_id"])
        run_id = str(payload["run_id"])
        deadline = time.monotonic() + DUPLICATE_CLAIM_TIMEOUT_SECONDS
        while True:
            with self.session_factory() as session:
                self._run(session, payload)
                effect = session.scalar(
                    select(Effect).where(
                        Effect.tenant_id == tenant_id,
                        Effect.run_id == run_id,
                        Effect.effect_key == effect_key,
                    )
                )
                if effect is None:
                    _reject(404, "effect_not_found", "Effect not found for this run")
                status = effect.status
                receipt_ref = effect.receipt_ref
                claimed_destination = effect.destination
            if status in {"confirmed", "reconciled"}:
                return self._confirm_receipt(
                    payload,
                    {
                        "effect_key": effect_key,
                        "receipt_ref": receipt_ref,
                        "artifact_revision": artifact_revision,
                        "destination": claimed_destination or destination,
                        "deduplicated": True,
                    },
                )
            if status in {"uncertain", "abandoned"}:
                return self.mark_effect_uncertain(payload)
            if status == "started" and time.monotonic() < deadline:
                time.sleep(DUPLICATE_CLAIM_POLL_SECONDS)
                continue
            # A duplicate wait says nothing about whether the owner stopped.
            # Preserve its claim and let the workflow durably re-drive the same
            # payload, which looks up the receipt before any further publish.
            return self._pending_effect(payload, effect_key)

    @activity.defn(name=EFFECT_ACTIVITY)
    def execute_effect(self, payload: dict[str, Any]) -> dict[str, Any]:
        agent_result = payload["agent_result"]
        node_id = str(payload["node_id"])
        ordinal = int(agent_result["ordinal"])
        lease_id = str(agent_result["lease_id"])
        retry_non_confirmable = False
        stale_attempt = False
        with self.session_factory() as session:
            run = self._run(session, payload)
            node = self._node(run, node_id)
            spec = copy.deepcopy(node.get("effect") or {})
            effect, key = self._effect(session, run, node)
            attempt = session.scalar(
                select(NodeAttempt).where(
                    NodeAttempt.run_id == run.run_id,
                    NodeAttempt.tenant_id == run.tenant_id,
                    NodeAttempt.node_id == node_id,
                    NodeAttempt.ordinal == ordinal,
                    NodeAttempt.lease_id == lease_id,
                )
            )
            latest = self._latest_attempt(session, run, node_id)
            stale_attempt = bool(
                attempt is None
                or latest is None
                or latest.ordinal != ordinal
                or latest.lease_id != lease_id
            )
            if not stale_attempt and effect.status in {"uncertain", "abandoned"}:
                status = "needs_reconciliation" if effect.status == "uncertain" else "abandoned"
                session.commit()
                return self._effect_result(agent_result, status, effect, run)
            retry_non_confirmable = bool(
                spec.get("mode", "dedup") == "non_confirmable"
                and ordinal > 1
                and effect.status == "intended"
            )
            tenant_id = run.tenant_id
            run_id = run.run_id
            artifact_revision = run.artifact_revision or agent_result["output_hash"]
            destination = str(spec["destination"])
            operation = str(spec["operation"])
            mode = str(spec.get("mode", "dedup"))
            already_finished = effect.status in {"confirmed", "reconciled"}
            finished_receipt = effect.receipt_ref
            session.commit()

        if stale_attempt:
            return self.mark_effect_uncertain(payload)
        if already_finished:
            return self._confirm_receipt(
                payload,
                {
                    "effect_key": key,
                    "receipt_ref": finished_receipt,
                    "artifact_revision": artifact_revision,
                    "destination": destination,
                    "deduplicated": True,
                },
            )
        if retry_non_confirmable:
            return self.mark_effect_uncertain(payload)

        claim = claim_effect(
            self.session_factory,
            tenant_id=tenant_id,
            run_id=run_id,
            node_id=node_id,
            effect_key=key,
            ordinal=ordinal,
            lease_id=lease_id,
            mode=mode,
        )
        if claim.status in {"confirmed", "reconciled"}:
            return self._confirm_receipt(
                payload,
                {
                    "effect_key": key,
                    "receipt_ref": claim.receipt_ref,
                    "artifact_revision": artifact_revision,
                    "destination": claim.destination or destination,
                    "deduplicated": True,
                },
            )
        if claim.status == "duplicate":
            if mode in {"dedup", "queryable"}:
                recovered = self.outbox.lookup(tenant_id, key, mode=mode)
                if recovered is not None:
                    return self._confirm_receipt(payload, recovered)
            return self._await_duplicate_effect(
                payload,
                effect_key=key,
                ordinal=ordinal,
                lease_id=lease_id,
                mode=mode,
                artifact_revision=str(artifact_revision),
                destination=destination,
            )
        if claim.status == "pending":
            return self._pending_effect(payload, key)
        if claim.status in {"uncertain", "abandoned", "stale"}:
            return self.mark_effect_uncertain(payload)
        if claim.status == "missing":
            _reject(404, "effect_not_found", "Effect not found for this run")
        if claim.status != "claimed":
            return self.mark_effect_uncertain(payload)

        if mode in {"dedup", "queryable"}:
            # Every confirmable write is preceded by destination recovery. This
            # covers same-lease retries and new leases after claim recovery.
            recovered = self.outbox.lookup(tenant_id, key, mode=mode)
            if recovered is not None:
                return self._confirm_receipt(payload, recovered)

        publish_args = {
            "tenant_id": tenant_id,
            "run_id": run_id,
            "node_id": node_id,
            "operation": operation,
            "destination": destination,
            "mode": mode,
            "artifact_revision": str(artifact_revision),
            "payload": {
                "output_ref": agent_result["output_ref"],
                "output_hash": agent_result["output_hash"],
            },
            "effect_key": key,
            "lose_ack": bool(spec.get("lose_ack")),
            "crash_after_accept": bool(spec.get("crash_after_accept")),
        }
        try:
            receipt = self.outbox.publish(**publish_args)
            return self._confirm_receipt(payload, receipt)
        except LostAcknowledgement:
            if mode == "non_confirmable":
                return self.mark_effect_uncertain(payload)
            if mode == "dedup":
                recovered = self.outbox.publish(
                    **{**publish_args, "lose_ack": False, "crash_after_accept": False}
                )
                return self._confirm_receipt(payload, recovered)
            recovered = self.outbox.lookup(tenant_id, key, mode=mode)
            if recovered is not None:
                return self._confirm_receipt(payload, recovered)
            # A missing query result after a lost acknowledgement is still
            # ambiguous. Keep the claim and re-drive lookup through the workflow.
            return self._pending_effect(payload, key)
        except WorkerCrash:
            if mode == "non_confirmable":
                return self.mark_effect_uncertain(payload)
            # The started claim remains durable. The next invocation recovers
            # the prior receipt before any destination write.
            raise
        except Exception:
            if mode == "non_confirmable":
                return self.mark_effect_uncertain(payload)
            raise

    @activity.defn(name=UNCERTAIN_ACTIVITY)
    def mark_effect_uncertain(self, payload: dict[str, Any]) -> dict[str, Any]:
        agent_result = payload["agent_result"]
        node_id = str(payload["node_id"])
        ordinal = int(agent_result["ordinal"])
        lease_id = str(agent_result["lease_id"])
        with self.session_factory() as session:
            run = self._run(session, payload)
            node = self._node(run, node_id)
            effect, key = self._effect(session, run, node)
            if effect.status in {"confirmed", "reconciled"}:
                session.commit()
                return self._effect_result(agent_result, "succeeded", effect, run)
            if effect.status == "abandoned":
                session.commit()
                return self._effect_result(agent_result, "abandoned", effect, run)
            attempt = session.scalar(
                select(NodeAttempt).where(
                    NodeAttempt.run_id == run.run_id,
                    NodeAttempt.tenant_id == run.tenant_id,
                    NodeAttempt.node_id == node_id,
                    NodeAttempt.ordinal == ordinal,
                    NodeAttempt.lease_id == lease_id,
                )
            )
            changed = effect.status != "uncertain" or run.status != "needs_reconciliation"
            # Claim columns are intentionally retained for audit ownership.
            effect.status = "uncertain"
            if attempt is not None and attempt.status == "running":
                attempt.status = "uncertain"
                attempt.error_class = "effect_uncertain"
                attempt.finished_at = _now()
                changed = True
            if run.status not in TERMINAL_STATES:
                run.status = "needs_reconciliation"
                run.finished_at = None
            if not changed:
                session.commit()
                return self._effect_result(
                    agent_result, "needs_reconciliation", effect, run
                )
            self._append_event(
                session,
                run,
                "effect.uncertain",
                {
                    "node_id": node_id,
                    "ordinal": ordinal,
                    "lease_id": lease_id,
                    "effect_key": key,
                    "output_ref": attempt.output_ref if attempt else agent_result.get("output_ref"),
                    "output_hash": attempt.output_hash if attempt else agent_result.get("output_hash"),
                    "error_class": payload.get("error_class") or "effect_uncertain",
                },
            )
            session.commit()
            return self._effect_result(agent_result, "needs_reconciliation", effect, run)

    @activity.defn(name=FAILURE_ACTIVITY)
    def record_node_failure(self, payload: dict[str, Any]) -> dict[str, Any]:
        node_id = str(payload["node_id"])
        manifest = copy.deepcopy(payload["input_manifest"])
        with self.session_factory() as session:
            run = self._run(session, payload)
            node = self._node(run, node_id)
            resolved = self._resolved_agent(run, node)
            limits = resolved.get("resource_limits") or {}
            estimate = float(limits.get("estimated_cost_usd", 0.01) or 0)
            latest = self._latest_attempt(session, run, node_id)
            details = payload.get("details")
            stable = details if isinstance(details, dict) else {}
            error_class = str(
                stable.get("error_class")
                or stable.get("code")
                or payload.get("error_class")
                or "activity_failed"
            )[:128]
            if (
                latest is not None
                and latest.status == "failed"
                and latest.input_manifest == manifest
                and latest.error_class == error_class
            ):
                return {
                    "status": "failed",
                    "node_id": node_id,
                    "ordinal": latest.ordinal,
                    "lease_id": latest.lease_id,
                    "error_class": error_class,
                    "reserved_usd": estimate,
                    "node_reserved_usd": self._node_reserved_usd(session, run, node_id),
                }
            now = _now()
            if latest is not None and latest.status == "running" and latest.input_manifest == manifest:
                attempt = latest
            else:
                ordinal = self._next_ordinal(session, run, node_id)
                lease_id = hash_value(["failure", run.run_id, node_id, ordinal, error_class])[:32]
                input_artifact = self._write_input(run, node_id, ordinal, manifest)
                attempt = NodeAttempt(
                    run_id=run.run_id,
                    tenant_id=run.tenant_id,
                    node_id=node_id,
                    ordinal=ordinal,
                    lease_id=lease_id,
                    status="running",
                    input_ref=input_artifact.ref,
                    input_manifest=copy.deepcopy(manifest),
                    started_at=now,
                )
                session.add(attempt)
                session.flush()
            attempt.status = "failed"
            attempt.error_class = error_class
            attempt.finished_at = now
            self._append_event(
                session,
                run,
                "attempt.failed",
                {
                    "node_id": node_id,
                    "ordinal": attempt.ordinal,
                    "lease_id": attempt.lease_id,
                    "error_class": error_class,
                    "input_ref": attempt.input_ref,
                    "input_manifest": self._reference_manifest(node, manifest),
                    "missing_optional": payload.get("missing_optional") or [],
                    "details": payload.get("details"),
                },
            )
            session.commit()
            return {
                "status": "failed",
                "node_id": node_id,
                "ordinal": attempt.ordinal,
                "lease_id": attempt.lease_id,
                "error_class": error_class,
                "reserved_usd": estimate,
                "node_reserved_usd": self._node_reserved_usd(session, run, node_id),
            }

    @activity.defn(name=BEGIN_APPROVAL_ACTIVITY)
    def begin_approval(self, payload: dict[str, Any]) -> dict[str, Any]:
        node_id = str(payload["node_id"])
        manifest = copy.deepcopy(payload["input_manifest"])
        with self.session_factory() as session:
            run = self._run(session, payload)
            node = self._node(run, node_id)
            latest = self._latest_attempt(session, run, node_id)
            if (
                latest is not None
                and latest.status == "waiting"
                and run.artifact_revision == payload["artifact_revision"]
            ):
                return {
                    "ordinal": latest.ordinal,
                    "lease_id": latest.lease_id,
                    "artifact_revision": run.artifact_revision,
                    "expires_at": run.approval_expires_at.isoformat(),
                }
            if run.cancel_requested or run.status in TERMINAL_STATES:
                _reject(409, "invalid_run_state", "The run is not accepting approvals")
            ordinal = self._next_ordinal(session, run, node_id)
            lease_id = hash_value(["approval", run.run_id, node_id, ordinal, payload["artifact_revision"]])[:32]
            input_artifact = self._write_input(run, node_id, ordinal, manifest)
            expires_at = _parse_datetime(payload["expires_at"])
            session.add(
                NodeAttempt(
                    run_id=run.run_id,
                    tenant_id=run.tenant_id,
                    node_id=node_id,
                    ordinal=ordinal,
                    lease_id=lease_id,
                    status="waiting",
                    input_ref=input_artifact.ref,
                    input_manifest=copy.deepcopy(manifest),
                )
            )
            run.status = "waiting_for_approval"
            run.artifact_revision = payload["artifact_revision"]
            run.approval_expires_at = expires_at
            run.finished_at = None
            self._append_event(
                session,
                run,
                "approval.requested",
                {
                    "node_id": node_id,
                    "ordinal": ordinal,
                    "lease_id": lease_id,
                    "artifact_revision": run.artifact_revision,
                    "expires_at": payload["expires_at"],
                    "input_ref": input_artifact.ref,
                    "input_hash": input_artifact.hash,
                    "input_manifest": self._reference_manifest(node, manifest),
                    "missing_optional": payload.get("missing_optional") or [],
                },
            )
            session.commit()
            return {
                "ordinal": ordinal,
                "lease_id": lease_id,
                "artifact_revision": run.artifact_revision,
                "expires_at": payload["expires_at"],
            }

    @activity.defn(name=DECIDE_ACTIVITY)
    def record_decision(self, payload: dict[str, Any]) -> dict[str, Any]:
        try:
            with self.session_factory() as session:
                run = self._run(session, payload)
                request_id, fingerprint, replay = self._activity_replay(
                    session, payload, DECIDE_ACTIVITY
                )
                if replay is not None:
                    return replay
                decision = payload.get("decision")
                if decision not in {"approve", "reject"}:
                    _reject(422, "invalid_decision", "Decision must be approve or reject")
                if run.status != "waiting_for_approval":
                    _reject(409, "approval_not_waiting", "The run is not waiting for approval")
                expires_at = run.approval_expires_at
                if expires_at is not None and expires_at.tzinfo is None:
                    expires_at = expires_at.replace(tzinfo=timezone.utc)
                if expires_at is None or _now() >= expires_at:
                    _reject(409, "approval_expired", "The approval wait has expired")
                if payload.get("artifact_revision") != run.artifact_revision:
                    _reject(
                        409,
                        "stale_artifact_revision",
                        "The decision names a different artifact revision",
                        details={
                            "artifact_revision": payload.get("artifact_revision"),
                            "expected_revision": run.artifact_revision,
                        },
                    )
                attempt = self._current_attempt(
                    session,
                    run,
                    str(payload["node_id"]),
                    int(payload["ordinal"]),
                    str(payload["lease_id"]),
                )
                if attempt.status != "waiting":
                    _reject(409, "approval_not_waiting", "No approval attempt is waiting")
                now = _now()
                actor = str(payload.get("actor") or "")
                session.add(
                    Approval(
                        run_id=run.run_id,
                        tenant_id=run.tenant_id,
                        artifact_revision=str(run.artifact_revision),
                        actor=actor,
                        role="reviewer",
                        decision=decision,
                        accepted=True,
                        decided_at=now,
                        expires_at=expires_at,
                    )
                )
                output = {
                    "decision": decision,
                    "actor": actor,
                    "artifact_revision": run.artifact_revision,
                }
                artifact = self.artifacts.write(
                    output,
                    tenant_id=run.tenant_id,
                    run_id=run.run_id,
                    node_id=attempt.node_id,
                    ordinal=attempt.ordinal,
                    kind="approval",
                )
                attempt.output = None
                attempt.output_ref = artifact.ref
                attempt.output_hash = artifact.hash
                attempt.finished_at = now
                attempt.status = "succeeded" if decision == "approve" else "rejected"
                run.status = "running" if decision == "approve" else "rejected"
                run.approval_expires_at = None
                run.finished_at = None if decision == "approve" else now
                self._append_event(
                    session,
                    run,
                    "approval.decided",
                    {
                        "node_id": attempt.node_id,
                        "ordinal": attempt.ordinal,
                        "lease_id": attempt.lease_id,
                        "artifact_revision": run.artifact_revision,
                        "actor": actor,
                        "decision": decision,
                        "accepted": True,
                        "output_ref": artifact.ref,
                        "output_hash": artifact.hash,
                        "request_id": request_id,
                        "request_hash": fingerprint,
                    },
                )
                result = {
                    "run_status": run.status,
                    "output_ref": artifact.ref,
                    "output_hash": artifact.hash,
                }
                self._store_activity_result(
                    session, run, DECIDE_ACTIVITY, request_id, fingerprint, result
                )
                session.commit()
                return result
        except IntegrityError:
            replay = self._replay_after_conflict(payload, DECIDE_ACTIVITY)
            if replay is None:
                raise
            return replay

    @activity.defn(name=EXPIRE_APPROVAL_ACTIVITY)
    def expire_approval(self, payload: dict[str, Any]) -> dict[str, Any]:
        with self.session_factory() as session:
            run = self._run(session, payload)
            lease_id = str(payload["lease_id"])
            attempt = session.scalar(
                select(NodeAttempt).where(
                    NodeAttempt.run_id == run.run_id,
                    NodeAttempt.tenant_id == run.tenant_id,
                    NodeAttempt.node_id == str(payload["node_id"]),
                    NodeAttempt.ordinal == int(payload["ordinal"]),
                    NodeAttempt.lease_id == lease_id,
                )
            )
            latest = self._latest_attempt(session, run, str(payload["node_id"]))
            current = bool(
                attempt is not None
                and latest is not None
                and latest.lease_id == lease_id
            )

            def result() -> dict[str, Any]:
                body: dict[str, Any] = {"status": run.status}
                if payload.get("include_attempt") and current and attempt is not None:
                    body.update(
                        attempt_status=attempt.status,
                        output_ref=attempt.output_ref,
                        output_hash=attempt.output_hash,
                    )
                return body

            if run.status != "waiting_for_approval":
                return result()
            if not current or attempt is None or attempt.status != "waiting":
                return result()
            now = _now()
            attempt.status = "expired"
            attempt.error_class = "approval_expired"
            attempt.finished_at = now
            run.status = "expired"
            run.finished_at = now
            self._append_event(
                session,
                run,
                "approval.expired",
                {
                    "node_id": attempt.node_id,
                    "artifact_revision": run.artifact_revision,
                    "expires_at": run.approval_expires_at.isoformat() if run.approval_expires_at else None,
                },
            )
            session.commit()
            return result()

    @activity.defn(name=CANCEL_ACTIVITY)
    def cancel_execution(self, payload: dict[str, Any]) -> dict[str, Any]:
        with self.session_factory() as session:
            run = self._run(session, payload)
            uncertain = list(
                session.scalars(
                    select(Effect).where(
                        Effect.tenant_id == run.tenant_id,
                        Effect.run_id == run.run_id,
                        Effect.status == "uncertain",
                    )
                )
            )
            if run.cancel_requested and run.status == ("needs_reconciliation" if uncertain else "cancelled"):
                return {"status": run.status}
            now = _now()
            active = list(
                session.scalars(
                    select(NodeAttempt).where(
                        NodeAttempt.run_id == run.run_id,
                        NodeAttempt.tenant_id == run.tenant_id,
                        NodeAttempt.status.in_(["running", "waiting"]),
                    )
                )
            )
            for attempt in active:
                attempt.status = "cancelled"
                attempt.error_class = "run_terminated"
                attempt.finished_at = now
            run.cancel_requested = True
            run.status = "needs_reconciliation" if uncertain else "cancelled"
            run.finished_at = None if uncertain else now
            self._append_event(
                session,
                run,
                "cancel.requested" if uncertain else "run.cancelled",
                {
                    "pending_reconciliation": [effect.effect_key for effect in uncertain],
                    "cancelled_attempts": [
                        {"node_id": attempt.node_id, "ordinal": attempt.ordinal} for attempt in active
                    ],
                },
            )
            session.commit()
            return {"status": run.status}

    @activity.defn(name=RESOLVE_EFFECT_ACTIVITY)
    def resolve_effect(self, payload: dict[str, Any]) -> dict[str, Any]:
        try:
            with self.session_factory() as session:
                run = self._run(session, payload)
                request_id, fingerprint, replay = self._activity_replay(
                    session, payload, RESOLVE_EFFECT_ACTIVITY
                )
                if replay is not None:
                    return replay
                resolution = payload.get("resolution")
                evidence = payload.get("evidence")
                reason = payload.get("reason")
                if resolution not in {"confirmed", "abandoned"}:
                    _reject(422, "invalid_resolution", "Resolution must be confirmed or abandoned")
                if resolution == "confirmed" and not evidence:
                    _reject(422, "invalid_reconciliation", "Confirmed effects require evidence")
                if resolution == "abandoned" and not reason:
                    _reject(422, "invalid_reconciliation", "Abandoned effects require a reason")
                agent_result = payload["agent_result"]
                effect = session.scalar(
                    select(Effect).where(
                        Effect.tenant_id == run.tenant_id,
                        Effect.run_id == run.run_id,
                        Effect.effect_key == payload["effect_key"],
                    )
                )
                if effect is None:
                    _reject(404, "effect_not_found", "Effect not found for this run")
                if effect.status != "uncertain":
                    _reject(409, "effect_not_uncertain", "Only an uncertain effect can be reconciled")
                attempt = self._current_attempt(
                    session,
                    run,
                    effect.node_id,
                    int(agent_result["ordinal"]),
                    str(agent_result["lease_id"]),
                )
                now = _now()
                if resolution == "confirmed":
                    effect.status = "reconciled"
                    effect.receipt_ref = str(evidence)
                    effect.evidence = str(evidence)
                    attempt.status = "succeeded"
                    attempt.error_class = None
                    if attempt.output_ref is None:
                        attempt.output_ref = agent_result.get("output_ref")
                        attempt.output_hash = agent_result.get("output_hash")
                else:
                    effect.status = "abandoned"
                    effect.evidence = str(reason)
                    attempt.status = "abandoned"
                    attempt.error_class = "effect_abandoned"
                attempt.finished_at = now
                terminal_status = payload.get("terminal_status")
                if terminal_status in TERMINAL_STATES:
                    run.status = terminal_status
                elif run.cancel_requested:
                    run.status = "cancelled"
                elif resolution == "abandoned":
                    run.status = "abandoned"
                else:
                    run = resume_run_if_resolved(
                        session, tenant_id=run.tenant_id, run_id=run.run_id
                    ) or run
                run.finished_at = now if run.status in TERMINAL_STATES else None
                self._append_event(
                    session,
                    run,
                    "effect.reconciled",
                    {
                        "node_id": effect.node_id,
                        "effect_key": effect.effect_key,
                        "resolution": resolution,
                        "actor": str(payload.get("actor") or ""),
                        "receipt_ref": effect.receipt_ref,
                        "evidence_hash": hash_value(evidence or reason),
                        "output_ref": attempt.output_ref,
                        "output_hash": attempt.output_hash,
                        "request_id": request_id,
                        "request_hash": fingerprint,
                    },
                )
                result = self._effect_result(
                    agent_result,
                    "succeeded" if resolution == "confirmed" else "abandoned",
                    effect,
                    run,
                )
                result["output_ref"] = attempt.output_ref
                result["output_hash"] = attempt.output_hash
                self._store_activity_result(
                    session,
                    run,
                    RESOLVE_EFFECT_ACTIVITY,
                    request_id,
                    fingerprint,
                    result,
                )
                session.commit()
                return result
        except IntegrityError:
            replay = self._replay_after_conflict(payload, RESOLVE_EFFECT_ACTIVITY)
            if replay is None:
                raise
            return replay

    @activity.defn(name=FINISH_ACTIVITY)
    def finish_execution(self, payload: dict[str, Any]) -> dict[str, Any]:
        status = str(payload["status"])
        if status not in TERMINAL_STATES:
            _reject(422, "invalid_run_state", "Unknown terminal run status")
        with self.session_factory() as session:
            run = self._run(session, payload)
            if run.status in TERMINAL_STATES:
                return {"status": run.status}
            now = _now()
            active = list(
                session.scalars(
                    select(NodeAttempt).where(
                        NodeAttempt.run_id == run.run_id,
                        NodeAttempt.tenant_id == run.tenant_id,
                        NodeAttempt.status.in_(["running", "waiting"]),
                    )
                )
            )
            for attempt in active:
                attempt.status = "cancelled"
                attempt.error_class = "run_terminated"
                attempt.finished_at = now
            run.status = status
            run.finished_at = now
            run.cancel_requested = run.cancel_requested or status == "cancelled"
            self._append_event(
                session,
                run,
                f"run.{status}",
                {
                    "node_id": payload.get("node_id"),
                    "error_class": payload.get("error_class"),
                    "message": payload.get("message"),
                    "completed_nodes": payload.get("completed_nodes") or [],
                    "cancelled_attempts": [
                        {"node_id": attempt.node_id, "ordinal": attempt.ordinal} for attempt in active
                    ],
                },
            )
            session.commit()
            return {"status": run.status, "completed_nodes": payload.get("completed_nodes") or []}


async def _run_worker() -> None:
    client = await Client.connect(
        settings.temporal_host,
        namespace=settings.temporal_namespace,
        connect_timeout=timedelta(seconds=10),
    )
    queues = resource_task_queues(settings.temporal_task_queue)
    activities = TemporalActivities(
        SessionLocal,
        artifact_root=settings.artifact_root,
        limiter=ConcurrencyLimiter(
            settings.tenant_model_concurrency,
            settings.global_model_concurrency,
        ),
    )
    persistence = [
        activities.start_execution,
        activities.record_node_failure,
        activities.begin_approval,
        activities.record_decision,
        activities.expire_approval,
        activities.cancel_execution,
        activities.mark_effect_uncertain,
        activities.resolve_effect,
        activities.finish_execution,
    ]
    concurrency = {
        "persistence": 32,
        "model": settings.global_model_concurrency,
        "tool": settings.global_model_concurrency,
        "publish": settings.global_model_concurrency,
    }
    executors = {
        name: ThreadPoolExecutor(
            max_workers=count,
            thread_name_prefix=f"temporal-{name}-activity",
        )
        for name, count in concurrency.items()
    }
    workers: list[Worker] = []
    tasks: list[asyncio.Task[None]] = []
    try:
        workers = [
            Worker(
                client,
                task_queue=settings.temporal_task_queue,
                workflows=[ExecutionWorkflow],
                activities=persistence,
                max_concurrent_activities=concurrency["persistence"],
                activity_executor=executors["persistence"],
            ),
            Worker(
                client,
                task_queue=queues["model"],
                activities=[activities.execute_agent],
                max_concurrent_activities=concurrency["model"],
                activity_executor=executors["model"],
            ),
            Worker(
                client,
                task_queue=queues["tool"],
                activities=[activities.execute_agent],
                max_concurrent_activities=concurrency["tool"],
                activity_executor=executors["tool"],
            ),
            Worker(
                client,
                task_queue=queues["publish"],
                activities=[activities.execute_effect],
                max_concurrent_activities=concurrency["publish"],
                activity_executor=executors["publish"],
            ),
        ]
        # Temporal durably replays workflows after process restart. These workers
        # are deliberately separate pollers so publish/tool backlog cannot block
        # model work. Only the model cap has a per-tenant limiter, and it is local
        # to this process rather than a cluster-wide guarantee.
        tasks = [asyncio.create_task(worker.run()) for worker in workers]
        await asyncio.gather(*tasks)
    finally:
        await asyncio.gather(
            *(worker.shutdown() for worker in workers), return_exceptions=True
        )
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        for executor in executors.values():
            executor.shutdown(wait=True, cancel_futures=True)


def run_worker() -> None:
    asyncio.run(_run_worker())


if __name__ == "__main__":
    run_worker()


__all__ = ["TemporalActivities", "ConcurrencyLimiter", "run_worker"]
