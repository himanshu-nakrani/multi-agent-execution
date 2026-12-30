"""Durable local execution adapter implementing the shared ExecutionGateway.

The database is the checkpoint and event journal. A dispatcher only creates
short-lived work items; approval waits are database states and never occupy an
executor thread. Activity latency and destination calls happen outside database
sessions so independent DAG branches can overlap.
"""

from __future__ import annotations

import copy
import logging
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator

from sqlalchemy import select, update
from sqlalchemy.orm import Session, sessionmaker

from .activities import (
    ActivityError,
    ActivityResult,
    AttemptCancelled,
    MockADKActivity,
)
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
    recover_effect_claim,
)
from .events import append_event
from .models import Approval, CostLedger, Effect, Event, NodeAttempt, Run
from .projection import TERMINAL_STATES


_LOG = logging.getLogger(__name__)
_ACTIVE_STATES = frozenset({"queued", "running", "waiting_for_approval", "needs_reconciliation"})


class ExecutionError(Exception):
    """Gateway error translated to the public envelope by the control plane."""

    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        details: Any = None,
    ):
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.details = details


def _utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _iso(value: datetime | None) -> str | None:
    value = _utc(value)
    return value.isoformat() if value else None


class LocalEngine:
    def __init__(
        self,
        session_factory: sessionmaker[Session] = SessionLocal,
        artifact_root: str | Path = settings.artifact_root,
        start_reaper: bool = True,
        *,
        max_workers: int = 6,
    ):
        self.session_factory = session_factory
        self.artifact_store = ArtifactStore(artifact_root)
        self.activity = MockADKActivity()
        self._condition = threading.Condition()
        self._state_lock = threading.RLock()
        self._schedule_lock = threading.RLock()
        self._db_lock = threading.RLock()
        self._locks_guard = threading.Lock()
        self._run_locks: dict[str, threading.RLock] = {}
        self._cancel_events: dict[str, threading.Event] = {}
        self._active_leases: set[str] = set()
        self._stop = threading.Event()
        self._closed = False
        self.last_scheduler_error: Exception | None = None
        self._global_model_cap = max(1, int(settings.global_model_concurrency))
        self._tenant_model_cap = max(1, int(settings.tenant_model_concurrency))
        self._global_model_semaphore = threading.BoundedSemaphore(self._global_model_cap)
        self._tenant_semaphores: dict[str, threading.BoundedSemaphore] = {}
        # MockOutbox accepts any callable returning a session context manager.
        # Serializing DB work also makes in-memory SQLite test engines safe.
        self.outbox = MockOutbox(session_factory=self._session)  # type: ignore[arg-type]
        self._model_executor = ThreadPoolExecutor(
            max_workers=max(1, min(max_workers, self._global_model_cap)),
            thread_name_prefix="local-model",
        )
        self._publish_executor = ThreadPoolExecutor(
            max_workers=max(1, max_workers), thread_name_prefix="local-publish"
        )
        self._dispatcher = threading.Thread(
            target=self._dispatch_loop, name="local-dispatcher", daemon=True
        )
        self._dispatcher.start()
        self._reaper: threading.Thread | None = None
        if start_reaper:
            self._reaper = threading.Thread(
                target=self._reaper_loop, name="local-reaper", daemon=True
            )
            self._reaper.start()

    @contextmanager
    def _session(self) -> Iterator[Session]:
        with self._db_lock:
            with self.session_factory() as session:
                yield session

    def _run_lock(self, run_id: str) -> threading.RLock:
        with self._locks_guard:
            return self._run_locks.setdefault(run_id, threading.RLock())

    def _cancel_event(self, run_id: str) -> threading.Event:
        with self._state_lock:
            return self._cancel_events.setdefault(run_id, threading.Event())

    def _try_acquire_model(self, tenant_id: str) -> tuple[Any, ...] | None:
        """Reserve capacity before creating work, so waiters never fill workers."""

        if not self._global_model_semaphore.acquire(blocking=False):
            return None
        with self._state_lock:
            tenant_semaphore = self._tenant_semaphores.setdefault(
                tenant_id, threading.BoundedSemaphore(self._tenant_model_cap)
            )
        if not tenant_semaphore.acquire(blocking=False):
            self._global_model_semaphore.release()
            return None
        return self._global_model_semaphore, tenant_semaphore

    @staticmethod
    def _release_permits(permits: tuple[Any, ...]) -> None:
        for semaphore in reversed(permits):
            semaphore.release()

    def _signal(self) -> None:
        with self._condition:
            self._condition.notify_all()

    def _get_run(
        self, session: Session, run_id: str, *, for_update: bool = False
    ) -> Run:
        statement = select(Run).where(Run.run_id == run_id)
        if for_update:
            statement = statement.with_for_update()
        run = session.scalar(statement)
        if run is None:
            raise ExecutionError(404, "run_not_found", "Run not found", {"run_id": run_id})
        return run

    @staticmethod
    def _node(run: Run, node_id: str) -> dict[str, Any]:
        for node in run.graph.get("nodes", []):
            if node.get("id") == node_id:
                return node
        raise ExecutionError(
            422, "unknown_node", "The run graph does not contain the node", {"node": node_id}
        )

    @staticmethod
    def _resolved_agent(run: Run, node: dict[str, Any]) -> dict[str, Any]:
        resolved = node.get("resolved_agent")
        if resolved:
            return resolved
        reference = node.get("agent")
        resolved = (run.pinned.get("agents") or {}).get(reference)
        if not resolved:
            raise ExecutionError(
                422,
                "agent_not_pinned",
                "The node has no pinned agent revision",
                {"node": node.get("id"), "agent": reference},
            )
        return resolved

    def _append_event(
        self, session: Session, run: Run, event_type: str, payload: dict[str, Any] | None = None
    ) -> Event:
        return append_event(
            session, run, event_type, payload, projection="always"
        )

    @staticmethod
    def _latest_attempts(session: Session, run: Run) -> dict[str, list[NodeAttempt]]:
        rows = list(
            session.scalars(
                select(NodeAttempt)
                .where(
                    NodeAttempt.run_id == run.run_id,
                    NodeAttempt.tenant_id == run.tenant_id,
                )
                .order_by(NodeAttempt.node_id, NodeAttempt.ordinal)
            )
        )
        grouped: dict[str, list[NodeAttempt]] = {}
        for row in rows:
            grouped.setdefault(row.node_id, []).append(row)
        return grouped

    def start_run(self, run_id: str) -> None:
        with self._run_lock(run_id), self._session() as session:
            run = self._get_run(session, run_id, for_update=True)
            if run.status != "queued":
                return
            claimed = session.execute(
                update(Run)
                .where(
                    Run.tenant_id == run.tenant_id,
                    Run.run_id == run.run_id,
                    Run.status == "queued",
                )
                .values(
                    status="running",
                    started_at=datetime.now(timezone.utc),
                    finished_at=None,
                    cancel_requested=False,
                )
            )
            if claimed.rowcount != 1:
                session.rollback()
                return
            session.expire_all()
            run = self._get_run(session, run_id)
            self._append_event(
                session,
                run,
                "run.started",
                {
                    "workflow_id": run.workflow_id,
                    "workflow_revision": run.workflow_revision,
                    "graph_hash": hash_value(run.graph),
                    "inputs_hash": hash_value(run.inputs),
                    "cost_reserved": run.cost_reserved,
                    "parent_run_id": run.parent_run_id,
                },
            )
            session.commit()
        self._signal()

    def _dispatch_loop(self) -> None:
        while not self._stop.is_set():
            try:
                with self._schedule_lock:
                    if not self._stop.is_set():
                        self._schedule_ready()
            except Exception as exc:  # keep the daemon alive and expose the failure
                self.last_scheduler_error = exc
                _LOG.exception("local dispatcher iteration failed")
            with self._condition:
                self._condition.wait(0.05)

    def _reaper_loop(self) -> None:
        while not self._stop.wait(0.1):
            try:
                self.expire_due()
            except Exception as exc:
                self.last_scheduler_error = exc
                _LOG.exception("local approval reaper failed")

    def _schedule_ready(self) -> None:
        with self._session() as session:
            run_ids = list(
                session.scalars(select(Run.run_id).where(Run.status == "running"))
            )
        for run_id in run_ids:
            try:
                self._schedule_run(run_id)
            except ExecutionError:
                raise
            except Exception as exc:
                self.last_scheduler_error = exc
                _LOG.exception("failed to schedule run %s", run_id)

    @staticmethod
    def _required_failure(
        nodes: list[dict[str, Any]], failed_node_id: str
    ) -> bool:
        consumers = [node for node in nodes if failed_node_id in (node.get("depends_on") or [])]
        optional_consumers = [
            node for node in nodes if failed_node_id in (node.get("optional_depends_on") or [])
        ]
        if not consumers and not optional_consumers:
            return True
        return bool(consumers)

    def _schedule_run(self, run_id: str) -> None:
        with self._run_lock(run_id), self._session() as session:
            run = self._get_run(session, run_id, for_update=True)
            if run.status != "running" or run.cancel_requested:
                return
            nodes = run.graph.get("nodes", [])
            grouped = self._latest_attempts(session, run)
            latest = {node_id: rows[-1] for node_id, rows in grouped.items()}

            for node in nodes:
                attempt = latest.get(node["id"])
                if attempt and attempt.status == "failed" and self._required_failure(nodes, node["id"]):
                    self._terminate_locked(
                        session,
                        run,
                        "failed",
                        node_id=node["id"],
                        error_class=attempt.error_class,
                    )
                    session.commit()
                    self._signal()
                    return

            if nodes and all(
                node["id"] in latest
                and (
                    latest[node["id"]].status == "succeeded"
                    or (
                        latest[node["id"]].status == "failed"
                        and not self._required_failure(nodes, node["id"])
                    )
                )
                for node in nodes
            ):
                run.status = "succeeded"
                run.finished_at = datetime.now(timezone.utc)
                self._append_event(
                    session,
                    run,
                    "run.succeeded",
                    {
                        "completed_nodes": [
                            node["id"]
                            for node in nodes
                            if latest[node["id"]].status == "succeeded"
                        ]
                    },
                )
                session.commit()
                self._signal()
                return

            ready: list[dict[str, Any]] = []
            for node in nodes:
                node_id = node["id"]
                attempt = latest.get(node_id)
                if attempt and attempt.status != "interrupted":
                    continue
                required = node.get("depends_on") or []
                optional = node.get("optional_depends_on") or []
                if any(
                    dep not in latest or latest[dep].status != "succeeded" for dep in required
                ):
                    continue
                # Optional inputs are awaited until they succeed or fail. A
                # failed optional input is represented explicitly at the join.
                if any(
                    dep not in latest
                    or latest[dep].status not in {"succeeded", "failed"}
                    for dep in optional
                ):
                    continue
                ready.append(node)

            if not ready:
                return
            approval = next((node for node in ready if node.get("type") == "approval"), None)
            activities_ready = [
                node for node in ready if node.get("type") != "approval"
            ]
            attempts_running = any(
                attempt.status == "running"
                for rows in grouped.values()
                for attempt in rows
            )
            if approval is not None and not attempts_running and not activities_ready:
                self._begin_approval_locked(session, run, approval, grouped, latest)
                session.commit()
                self._signal()
                return

            # An approval is a join for the whole run, not just its declared
            # dependencies. Dispatch independent work first and reconsider the
            # approval after every outstanding attempt has finished.
            ready = activities_ready
            if not ready:
                return
            dispatches: list[tuple[str, str, int, str, tuple[Any, ...], bool]] = []
            for node in ready:
                allowed, reason, details, estimate = self._budget_gate(session, run, node)
                if not allowed:
                    self._record_budget_exceeded_locked(
                        session, run, node, grouped, latest, reason, details, estimate
                    )
                    break
                is_publish = bool(node.get("effect"))
                permits = () if is_publish else self._try_acquire_model(run.tenant_id)
                if permits is None:
                    continue
                try:
                    prepared = self._prepare_attempt_locked(
                        session, run, node, grouped, latest
                    )
                except Exception:
                    self._release_permits(permits)
                    raise
                dispatches.append((*prepared, permits, is_publish))
            try:
                session.commit()
            except Exception:
                for _, _, _, _, permits, _ in dispatches:
                    self._release_permits(permits)
                raise

        for run_id, node_id, ordinal, lease_id, permits, is_publish in dispatches:
            self._submit_attempt(
                run_id, node_id, ordinal, lease_id, permits, is_publish
            )
        self._signal()

    def _budget_gate(
        self, session: Session, run: Run, node: dict[str, Any]
    ) -> tuple[bool, str, dict[str, Any], float]:
        resolved = self._resolved_agent(run, node)
        limits = resolved.get("resource_limits") or {}
        previous = session.scalar(
            select(NodeAttempt)
            .where(
                NodeAttempt.run_id == run.run_id,
                NodeAttempt.tenant_id == run.tenant_id,
                NodeAttempt.node_id == node["id"],
            )
            .order_by(NodeAttempt.ordinal.desc())
        )
        restored = bool(
            node.get("effect")
            and previous
            and previous.status == "interrupted"
            and previous.output_ref
        )
        estimate = (
            0.0
            if restored
            else max(0.0, float(limits.get("estimated_cost_usd", 0) or 0))
        )
        ledger = list(
            session.scalars(
                select(CostLedger).where(
                    CostLedger.run_id == run.run_id,
                    CostLedger.tenant_id == run.tenant_id,
                )
            )
        )
        committed = sum(float(entry.reserved_usd or 0) for entry in ledger)
        ledger_attempts = {(entry.node_id, entry.attempt_ordinal) for entry in ledger}
        attempts = list(
            session.scalars(
                select(NodeAttempt).where(
                    NodeAttempt.run_id == run.run_id,
                    NodeAttempt.tenant_id == run.tenant_id,
                )
            )
        )
        for attempt in attempts:
            key = (attempt.node_id, attempt.ordinal)
            if attempt.status not in {"running", "waiting"} or key in ledger_attempts:
                continue
            attempt_node = self._node(run, attempt.node_id)
            if attempt_node.get("type") == "approval":
                continue
            attempt_limits = self._resolved_agent(run, attempt_node).get("resource_limits") or {}
            committed += max(
                0.0, float(attempt_limits.get("estimated_cost_usd", 0) or 0)
            )
        remaining = float(run.cost_reserved or 0) - committed
        details = {
            "estimated_cost_usd": estimate,
            "remaining_reserved_usd": remaining,
        }
        if estimate > remaining + 1e-9:
            return False, "cost_exceeded", details, estimate

        now = datetime.now(timezone.utc)
        started_at = _utc(run.started_at or run.created_at) or now
        wall_clock_limit = float(
            (run.graph.get("limits") or {}).get("max_wall_clock_s", 90000)
        )
        remaining_wall_clock = wall_clock_limit - (now - started_at).total_seconds()
        node_wall_clock = float(limits.get("max_wall_clock_s", 0) or 0)
        details["remaining_wall_clock_s"] = remaining_wall_clock
        details["node_max_wall_clock_s"] = node_wall_clock
        if remaining_wall_clock <= 0 or (
            node_wall_clock > 0 and node_wall_clock > remaining_wall_clock
        ):
            return False, "wall_clock_exceeded", details, estimate
        return True, "", details, estimate

    def _record_budget_exceeded_locked(
        self,
        session: Session,
        run: Run,
        node: dict[str, Any],
        grouped: dict[str, list[NodeAttempt]],
        latest: dict[str, NodeAttempt],
        reason: str,
        details: dict[str, Any],
        estimate: float,
    ) -> None:
        node_id = node["id"]
        rows = grouped.get(node_id, [])
        ordinal = max((row.ordinal for row in rows), default=0) + 1
        lease_id = uuid.uuid4().hex
        manifest, reference_manifest, missing = self._input_manifest(run, node, latest)
        input_artifact = self.artifact_store.write(
            manifest,
            tenant_id=run.tenant_id,
            run_id=run.run_id,
            node_id=node_id,
            ordinal=ordinal,
            kind="input",
        )
        now = datetime.now(timezone.utc)
        session.add(
            NodeAttempt(
                run_id=run.run_id,
                tenant_id=run.tenant_id,
                node_id=node_id,
                ordinal=ordinal,
                lease_id=lease_id,
                status="failed",
                input_ref=input_artifact.ref,
                input_manifest=manifest,
                error_class="budget_exceeded",
                started_at=now,
                finished_at=now,
            )
        )
        resolved = self._resolved_agent(run, node)
        limits = resolved.get("resource_limits") or {}
        session.add(
            CostLedger(
                run_id=run.run_id,
                tenant_id=run.tenant_id,
                node_id=node_id,
                attempt_ordinal=ordinal,
                reserved_usd=estimate,
                actual_usd=0,
                model=str(limits.get("model") or "mock"),
                tokens_in=0,
                tokens_out=0,
            )
        )
        self._append_event(
            session,
            run,
            "attempt.failed",
            {
                "node_id": node_id,
                "ordinal": ordinal,
                "lease_id": lease_id,
                "error_class": "budget_exceeded",
                "reason": reason,
                "details": details,
                "input_ref": input_artifact.ref,
                "input_hash": input_artifact.hash,
                "input_manifest": reference_manifest,
                "missing_optional": missing,
            },
        )

    def _input_manifest(
        self,
        run: Run,
        node: dict[str, Any],
        latest: dict[str, NodeAttempt],
    ) -> tuple[dict[str, Any], dict[str, Any], list[str]]:
        manifest = copy.deepcopy(run.inputs or {})
        reference_manifest: dict[str, Any] = {}
        missing: list[str] = []
        for dependency in [*(node.get("depends_on") or []), *(node.get("optional_depends_on") or [])]:
            attempt = latest.get(dependency)
            if attempt and attempt.status == "succeeded":
                value = {
                    "output_ref": attempt.output_ref,
                    "output_hash": attempt.output_hash,
                }
            else:
                value = {"missing_optional": True}
                missing.append(dependency)
            manifest[dependency] = copy.deepcopy(value)
            reference_manifest[dependency] = value
        return manifest, reference_manifest, missing

    def _prepare_attempt_locked(
        self,
        session: Session,
        run: Run,
        node: dict[str, Any],
        grouped: dict[str, list[NodeAttempt]],
        latest: dict[str, NodeAttempt],
    ) -> tuple[str, str, int, str]:
        node_id = node["id"]
        previous_rows = grouped.get(node_id, [])
        ordinal = max((row.ordinal for row in previous_rows), default=0) + 1
        lease_id = uuid.uuid4().hex
        manifest, reference_manifest, missing = self._input_manifest(run, node, latest)
        input_artifact = self.artifact_store.write(
            manifest,
            tenant_id=run.tenant_id,
            run_id=run.run_id,
            node_id=node_id,
            ordinal=ordinal,
            kind="input",
        )
        previous = previous_rows[-1] if previous_rows else None
        restored_output = bool(
            previous
            and previous.status == "interrupted"
            and previous.output_ref
            and node.get("effect")
        )
        attempt = NodeAttempt(
            run_id=run.run_id,
            tenant_id=run.tenant_id,
            node_id=node_id,
            ordinal=ordinal,
            lease_id=lease_id,
            status="running",
            input_ref=input_artifact.ref,
            input_manifest=manifest,
            output_ref=previous.output_ref if restored_output else None,
            output_hash=previous.output_hash if restored_output else None,
            output=None,
        )
        session.add(attempt)
        limits = self._resolved_agent(run, node).get("resource_limits") or {}
        estimate = float(limits.get("estimated_cost_usd", 0) or 0)
        session.add(
            CostLedger(
                run_id=run.run_id,
                tenant_id=run.tenant_id,
                node_id=node_id,
                attempt_ordinal=ordinal,
                reserved_usd=0 if restored_output else estimate,
                actual_usd=0,
                model=str(limits.get("model") or "mock"),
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
                "input_manifest": reference_manifest,
                "missing_optional": missing,
                "restored_output": restored_output,
            },
        )
        return run.run_id, node_id, ordinal, lease_id

    def _begin_approval_locked(
        self,
        session: Session,
        run: Run,
        node: dict[str, Any],
        grouped: dict[str, list[NodeAttempt]],
        latest: dict[str, NodeAttempt],
    ) -> None:
        node_id = node["id"]
        rows = grouped.get(node_id, [])
        ordinal = max((row.ordinal for row in rows), default=0) + 1
        lease_id = uuid.uuid4().hex
        manifest, reference_manifest, missing = self._input_manifest(run, node, latest)
        input_artifact = self.artifact_store.write(
            manifest,
            tenant_id=run.tenant_id,
            run_id=run.run_id,
            node_id=node_id,
            ordinal=ordinal,
            kind="input",
        )
        dependencies = [
            *(node.get("depends_on") or []),
            *(node.get("optional_depends_on") or []),
        ]
        dependency_inputs = {
            dependency: reference_manifest[dependency] for dependency in dependencies
        }
        only_dependency = dependency_inputs.get(dependencies[0]) if len(dependencies) == 1 else None
        artifact_revision = (
            only_dependency["output_hash"]
            if only_dependency is not None and only_dependency.get("output_hash")
            else hash_value(
                {"input_ref": input_artifact.ref, "dependencies": dependency_inputs}
            )
        )
        ttl = int(
            (run.pinned.get("policies") or {}).get(
                "approval_ttl_seconds", settings.approval_ttl_seconds
            )
        )
        expires_at = datetime.now(timezone.utc) + timedelta(seconds=ttl)
        session.add(
            NodeAttempt(
                run_id=run.run_id,
                tenant_id=run.tenant_id,
                node_id=node_id,
                ordinal=ordinal,
                lease_id=lease_id,
                status="waiting",
                input_ref=input_artifact.ref,
                input_manifest=manifest,
            )
        )
        run.status = "waiting_for_approval"
        run.artifact_revision = artifact_revision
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
                "artifact_revision": artifact_revision,
                "expires_at": _iso(expires_at),
                "input_ref": input_artifact.ref,
                "input_hash": input_artifact.hash,
                "input_manifest": reference_manifest,
                "missing_optional": missing,
            },
        )

    def _submit_attempt(
        self,
        run_id: str,
        node_id: str,
        ordinal: int,
        lease_id: str,
        permits: tuple[Any, ...],
        is_publish: bool,
    ) -> None:
        with self._state_lock:
            if self._closed or self._stop.is_set():
                self._release_permits(permits)
                return
            self._active_leases.add(lease_id)
        executor = self._publish_executor if is_publish else self._model_executor
        try:
            future = executor.submit(
                self._run_attempt, run_id, node_id, ordinal, lease_id
            )
        except Exception:
            self._release_permits(permits)
            self._lease_finished(lease_id)
            raise

        def finished(_: Any) -> None:
            self._release_permits(permits)
            self._lease_finished(lease_id)

        future.add_done_callback(finished)

    def _lease_finished(self, lease_id: str) -> None:
        with self._state_lock:
            self._active_leases.discard(lease_id)
        self._signal()

    def _attempt_for_update(
        self, session: Session, run: Run, node_id: str, ordinal: int, lease_id: str
    ) -> tuple[NodeAttempt | None, NodeAttempt | None]:
        rows = list(
            session.scalars(
                select(NodeAttempt)
                .where(
                    NodeAttempt.run_id == run.run_id,
                    NodeAttempt.tenant_id == run.tenant_id,
                    NodeAttempt.node_id == node_id,
                )
                .order_by(NodeAttempt.ordinal)
            )
        )
        current = next(
            (
                row
                for row in rows
                if row.ordinal == ordinal and row.lease_id == lease_id
            ),
            None,
        )
        return current, rows[-1] if rows else None

    def _record_cost(
        self,
        session: Session,
        run: Run,
        attempt: NodeAttempt,
        result: ActivityResult | None,
    ) -> None:
        if result is None:
            return
        reservation = session.scalar(
            select(CostLedger)
            .where(
                CostLedger.run_id == run.run_id,
                CostLedger.tenant_id == run.tenant_id,
                CostLedger.node_id == attempt.node_id,
                CostLedger.attempt_ordinal == attempt.ordinal,
            )
            .order_by(CostLedger.id)
            .limit(1)
        )
        if reservation is None:
            # Direct activity callers still get a reservation before settlement.
            session.add(
                CostLedger(
                    run_id=run.run_id,
                    tenant_id=run.tenant_id,
                    node_id=attempt.node_id,
                    attempt_ordinal=attempt.ordinal,
                    reserved_usd=result.reserved_usd,
                    actual_usd=0,
                    model=result.model,
                    tokens_in=result.tokens_in,
                    tokens_out=result.tokens_out,
                )
            )
            session.flush()
        # The ledger is append-only: settlement never mutates the reservation.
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

    def complete_attempt(
        self,
        run_id: str,
        node_id: str,
        ordinal: int,
        lease_id: str,
        output: Any = None,
        *,
        output_ref: str | None = None,
        output_hash: str | None = None,
        result: ActivityResult | None = None,
    ) -> bool:
        """Accept only the current lease; stale calls are audited and discarded."""

        with self._run_lock(run_id), self._session() as session:
            run = self._get_run(session, run_id, for_update=True)
            attempt, latest = self._attempt_for_update(session, run, node_id, ordinal, lease_id)
            if (
                attempt is None
                or latest is None
                or latest.ordinal != ordinal
                or latest.lease_id != lease_id
                or attempt.status != "running"
            ):
                self._append_event(
                    session,
                    run,
                    "attempt.stale_completion",
                    {
                        "node_id": node_id,
                        "ordinal": ordinal,
                        "lease_id": lease_id,
                        "output_ref": output_ref or (result.output_ref if result else None),
                        "output_hash": output_hash or (result.output_hash if result else None),
                    },
                )
                session.commit()
                return False
            if run.cancel_requested or run.status in TERMINAL_STATES:
                attempt.status = "cancelled"
                attempt.finished_at = datetime.now(timezone.utc)
                attempt.error_class = "cancelled"
                self._append_event(
                    session,
                    run,
                    "attempt.cancelled",
                    {"node_id": node_id, "ordinal": ordinal, "lease_id": lease_id},
                )
                session.commit()
                return False

            if result is not None:
                output = result.output
                output_ref = result.output_ref
                output_hash = result.output_hash
            if output_ref is None:
                artifact = self.artifact_store.write(
                    output,
                    tenant_id=run.tenant_id,
                    run_id=run.run_id,
                    node_id=node_id,
                    ordinal=ordinal,
                    kind="output",
                )
                output_ref, output_hash = artifact.ref, artifact.hash
            # New rows keep blobs only in ArtifactStore; the JSON column is
            # retained solely for reading legacy checkpoints.
            attempt.output = None
            attempt.output_ref = output_ref
            attempt.output_hash = output_hash or hash_value(output)
            attempt.status = "succeeded"
            attempt.error_class = None
            attempt.finished_at = datetime.now(timezone.utc)
            self._record_cost(session, run, attempt, result)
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
            session.commit()
        self._signal()
        return True

    def _fail_attempt(
        self,
        run_id: str,
        node_id: str,
        ordinal: int,
        lease_id: str,
        error_class: str,
        *,
        result: ActivityResult | None = None,
    ) -> bool:
        with self._run_lock(run_id), self._session() as session:
            run = self._get_run(session, run_id, for_update=True)
            attempt, latest = self._attempt_for_update(session, run, node_id, ordinal, lease_id)
            if (
                attempt is None
                or latest is None
                or latest.lease_id != lease_id
                or attempt.status != "running"
            ):
                self._append_event(
                    session,
                    run,
                    "attempt.stale_completion",
                    {"node_id": node_id, "ordinal": ordinal, "lease_id": lease_id},
                )
                session.commit()
                return False
            if run.cancel_requested or run.status in TERMINAL_STATES:
                attempt.status = "cancelled"
                attempt.error_class = "cancelled"
            else:
                attempt.status = "failed"
                attempt.error_class = error_class[:128]
            attempt.finished_at = datetime.now(timezone.utc)
            self._record_cost(session, run, attempt, result)
            self._append_event(
                session,
                run,
                "attempt.failed" if attempt.status == "failed" else "attempt.cancelled",
                {
                    "node_id": node_id,
                    "ordinal": ordinal,
                    "lease_id": lease_id,
                    "error_class": attempt.error_class,
                    "input_ref": attempt.input_ref,
                    "output_ref": attempt.output_ref,
                    "output_hash": attempt.output_hash,
                },
            )
            session.commit()
        self._signal()
        return True

    def _save_activity_output(
        self,
        run_id: str,
        node_id: str,
        ordinal: int,
        lease_id: str,
        result: ActivityResult,
        *,
        restored: bool,
    ) -> bool:
        with self._run_lock(run_id), self._session() as session:
            run = self._get_run(session, run_id, for_update=True)
            attempt, latest = self._attempt_for_update(session, run, node_id, ordinal, lease_id)
            if (
                attempt is None
                or latest is None
                or latest.lease_id != lease_id
                or attempt.status != "running"
                or run.cancel_requested
                or run.status != "running"
            ):
                return False
            attempt.output = None
            attempt.output_ref = result.output_ref
            attempt.output_hash = result.output_hash
            self._record_cost(session, run, attempt, result)
            self._append_event(
                session,
                run,
                "activity.restored" if restored else "activity.completed",
                {
                    "node_id": node_id,
                    "ordinal": ordinal,
                    "lease_id": lease_id,
                    "output_ref": result.output_ref,
                    "output_hash": result.output_hash,
                },
            )
            session.commit()
            return True

    def _run_attempt(self, run_id: str, node_id: str, ordinal: int, lease_id: str) -> None:
        try:
            with self._session() as session:
                run = self._get_run(session, run_id)
                attempt, latest = self._attempt_for_update(session, run, node_id, ordinal, lease_id)
                if (
                    attempt is None
                    or latest is None
                    or latest.lease_id != lease_id
                    or attempt.status != "running"
                    or run.status != "running"
                    or run.cancel_requested
                ):
                    return
                node = copy.deepcopy(self._node(run, node_id))
                resolved_agent = copy.deepcopy(self._resolved_agent(run, node))
                manifest = copy.deepcopy(attempt.input_manifest or {})
                tenant_id = run.tenant_id
                restored = bool(attempt.output_ref and node.get("effect"))
                existing_output = copy.deepcopy(attempt.output)
                existing_ref = attempt.output_ref
                existing_hash = attempt.output_hash

            cancel_event = self._cancel_event(run_id)
            if restored:
                if existing_output is None and existing_ref:
                    existing_output = self.artifact_store.read(str(existing_ref))
                result = ActivityResult(
                    output=existing_output,
                    output_ref=str(existing_ref),
                    output_hash=str(existing_hash),
                    reserved_usd=0,
                    actual_usd=0,
                    model="mock",
                    tokens_in=0,
                    tokens_out=0,
                )
            else:
                result = self.activity.execute(
                    resolved_agent,
                    manifest,
                    tenant_id=tenant_id,
                    run_id=run_id,
                    node_id=node_id,
                    ordinal=ordinal,
                    artifact_store=self.artifact_store,
                    declared_tools=node.get("tools") or [],
                    cancel_event=cancel_event,
                    input_schema=node.get("input_schema"),
                    output_schema=node.get("output_schema"),
                )
            if not node.get("effect"):
                self.complete_attempt(
                    run_id, node_id, ordinal, lease_id, result=result
                )
                return
            if not self._save_activity_output(
                run_id, node_id, ordinal, lease_id, result, restored=restored
            ):
                return
            self._execute_effect(run_id, node_id, ordinal, lease_id, result)
        except AttemptCancelled:
            return
        except WorkerCrash:
            # The accepted effect and saved activity output remain durable. A
            # explicit recover() creates a new lease; no automatic blind retry.
            with self._state_lock:
                self._active_leases.discard(lease_id)
            return
        except ActivityError as exc:
            self._fail_attempt(
                run_id, node_id, ordinal, lease_id, exc.error_class
            )
        except Exception as exc:
            self.last_scheduler_error = exc
            _LOG.exception("activity attempt failed unexpectedly")
            self._fail_attempt(
                run_id, node_id, ordinal, lease_id, "activity_internal_error"
            )

    def _execute_effect(
        self,
        run_id: str,
        node_id: str,
        ordinal: int,
        lease_id: str,
        result: ActivityResult,
    ) -> None:
        retry_non_confirmable = False
        with self._run_lock(run_id), self._session() as session:
            run = self._get_run(session, run_id, for_update=True)
            attempt, latest = self._attempt_for_update(session, run, node_id, ordinal, lease_id)
            if (
                attempt is None
                or latest is None
                or latest.lease_id != lease_id
                or attempt.status != "running"
                or run.cancel_requested
                or run.status != "running"
            ):
                return
            node = copy.deepcopy(self._node(run, node_id))
            spec = copy.deepcopy(node.get("effect") or {})
            operation = spec["operation"]
            mode = spec.get("mode", "dedup")
            key = derive_effect_key(run.tenant_id, run_id, node_id, operation)
            effect = session.scalar(
                select(Effect).where(
                    Effect.tenant_id == run.tenant_id, Effect.effect_key == key
                )
            )
            if effect is not None and effect.status == "abandoned":
                session.commit()
                return
            if effect is None:
                effect = Effect(
                    tenant_id=run.tenant_id,
                    effect_key=key,
                    run_id=run.run_id,
                    node_id=node_id,
                    destination=spec["destination"],
                    operation=operation,
                    status="intended",
                )
                session.add(effect)
                self._append_event(
                    session,
                    run,
                    "effect.intended",
                    {
                        "node_id": node_id,
                        "effect_key": key,
                        "destination": spec["destination"],
                        "operation": operation,
                    },
                )
            retry_non_confirmable = bool(
                mode == "non_confirmable" and ordinal > 1 and effect.status == "intended"
            )
            tenant_id = run.tenant_id
            artifact_revision = run.artifact_revision or result.output_hash
            destination = spec["destination"]
            session.commit()

        if retry_non_confirmable:
            # An intended non-confirmable effect is never blindly retried.
            self._mark_uncertain(run_id, node_id, ordinal, lease_id, key)
            return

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
        receipt: dict[str, Any] | None = None
        if claim.status in {"confirmed", "reconciled"}:
            receipt = {
                "effect_key": key,
                "receipt_ref": claim.receipt_ref,
                "artifact_revision": artifact_revision,
                "destination": claim.destination or destination,
                "deduplicated": True,
            }
        elif claim.status == "uncertain":
            self._mark_uncertain(run_id, node_id, ordinal, lease_id, key)
            return
        elif claim.status in {"abandoned", "stale", "missing", "pending"}:
            return
        elif claim.status == "duplicate":
            # A duplicate delivery never crosses the network boundary. A
            # confirmable destination may already hold the original receipt.
            if mode in {"dedup", "queryable"}:
                receipt = self.outbox.lookup(tenant_id, key, mode=mode)
            if receipt is None:
                return
        elif claim.status == "claimed" and mode in {"dedup", "queryable"}:
            # This also upgrades pre-claim rows left by older workers without
            # risking a second write during confirmable recovery.
            receipt = self.outbox.lookup(tenant_id, key, mode=mode)

        if receipt is None:
            # Cancellation may win the race after the database claim. The
            # claimed delivery must still be looked up/published and confirmed
            # (or marked uncertain), never left stranded in ``started``.
            try:
                receipt = self.outbox.publish(
                    tenant_id=tenant_id,
                    run_id=run_id,
                    node_id=node_id,
                    operation=operation,
                    destination=destination,
                    mode=mode,
                    artifact_revision=artifact_revision,
                    payload={"output_ref": result.output_ref, "output_hash": result.output_hash},
                    effect_key=key,
                    lose_ack=bool(spec.get("lose_ack")) and ordinal == 1,
                    crash_after_accept=bool(spec.get("crash_after_accept")) and ordinal == 1,
                )
            except LostAcknowledgement:
                if mode == "dedup":
                    receipt = self.outbox.publish(
                        tenant_id=tenant_id,
                        run_id=run_id,
                        node_id=node_id,
                        operation=operation,
                        destination=destination,
                        mode=mode,
                        artifact_revision=artifact_revision,
                        payload={
                            "output_ref": result.output_ref,
                            "output_hash": result.output_hash,
                        },
                        effect_key=key,
                    )
                elif mode == "queryable":
                    receipt = self.outbox.lookup(tenant_id, key, mode=mode)
                if receipt is None:
                    self._mark_uncertain(run_id, node_id, ordinal, lease_id, key)
                    return
            except WorkerCrash:
                raise

        self._confirm_effect(
            run_id,
            key,
            receipt,
            tenant_id=tenant_id,
            node_id=node_id,
            ordinal=ordinal,
            lease_id=lease_id,
        )

    def _confirm_effect(
        self,
        run_id: str,
        key: str,
        receipt: dict[str, Any],
        *,
        tenant_id: str,
        node_id: str,
        ordinal: int,
        lease_id: str,
    ) -> bool:
        with self._run_lock(run_id), self._session() as session:
            outcome = confirm_effect_claim(
                session,
                tenant_id=tenant_id,
                run_id=run_id,
                node_id=node_id,
                effect_key=key,
                ordinal=ordinal,
                lease_id=lease_id,
                receipt_ref=str(receipt["receipt_ref"]),
            )
            run = self._get_run(session, run_id, for_update=True)
            effect = session.scalar(
                select(Effect).where(
                    Effect.tenant_id == tenant_id, Effect.effect_key == key
                )
            )
            if effect is None:
                raise ExecutionError(404, "effect_not_found", "Effect not found", {"effect_key": key})
            attempt, _ = self._attempt_for_update(session, run, node_id, ordinal, lease_id)
            if outcome.confirmed:
                self._append_event(
                    session,
                    run,
                    "effect.confirmed",
                    {
                        "node_id": node_id,
                        "effect_key": key,
                        "receipt_ref": effect.receipt_ref,
                        "artifact_revision": receipt.get("artifact_revision"),
                        "deduplicated": bool(receipt.get("deduplicated")),
                    },
                )
            if outcome.attempt_completed and attempt is not None:
                # _save_activity_output settles actual cost when the activity
                # finishes, including attempts whose effects later become
                # uncertain. Confirmation only completes the attempt.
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
                            "effect_key": key,
                            "output_ref": attempt.output_ref if attempt else None,
                            "output_hash": attempt.output_hash if attempt else None,
                            "stale_confirmation": True,
                        },
                    )
            session.commit()
        self._signal()
        return outcome.status in {"confirmed", "reconciled"} and not outcome.stale

    def _mark_uncertain(
        self, run_id: str, node_id: str, ordinal: int, lease_id: str, key: str
    ) -> None:
        with self._run_lock(run_id), self._session() as session:
            run = self._get_run(session, run_id, for_update=True)
            effect = session.scalar(
                select(Effect).where(
                    Effect.tenant_id == run.tenant_id, Effect.effect_key == key
                )
            )
            if effect is None:
                raise ExecutionError(404, "effect_not_found", "Effect not found", {"effect_key": key})
            if effect.status in {"confirmed", "reconciled", "abandoned"}:
                session.commit()
                return
            attempt, _ = self._attempt_for_update(session, run, node_id, ordinal, lease_id)
            changed = effect.status != "uncertain"
            effect.status = "uncertain"
            if attempt is not None and attempt.status == "running":
                attempt.status = "uncertain"
                attempt.error_class = "effect_uncertain"
                attempt.finished_at = datetime.now(timezone.utc)
                changed = True
            if not run.cancel_requested and run.status not in TERMINAL_STATES:
                changed = changed or run.status != "needs_reconciliation"
                run.status = "needs_reconciliation"
                run.finished_at = None
            if not changed:
                session.commit()
                return
            self._append_event(
                session,
                run,
                "effect.uncertain",
                {
                    "node_id": node_id,
                    "ordinal": ordinal,
                    "lease_id": lease_id,
                    "effect_key": key,
                    "output_ref": attempt.output_ref if attempt else None,
                    "output_hash": attempt.output_hash if attempt else None,
                },
            )
            session.commit()
        self._signal()

    def decide(
        self,
        run_id: str,
        artifact_revision: str,
        decision: str,
        actor: str,
        *,
        request_id: str | None = None,
    ) -> None:
        if decision not in {"approve", "reject"}:
            raise ExecutionError(422, "invalid_decision", "Decision must be approve or reject")
        with self._run_lock(run_id), self._session() as session:
            run = self._get_run(session, run_id, for_update=True)
            previous_decisions = list(
                session.scalars(
                    select(Approval).where(
                        Approval.run_id == run.run_id,
                        Approval.tenant_id == run.tenant_id,
                        Approval.artifact_revision == artifact_revision,
                        Approval.accepted.is_(True),
                    )
                )
            )
            if any(
                approval.actor == actor and approval.decision == decision
                for approval in previous_decisions
            ):
                return
            if previous_decisions:
                raise ExecutionError(
                    409,
                    "approval_already_decided",
                    "The approval artifact already has a different accepted decision",
                )
            if run.status == "expired":
                raise ExecutionError(409, "approval_expired", "The approval wait has expired")
            if run.status != "waiting_for_approval":
                raise ExecutionError(
                    409, "approval_not_waiting", "The run is not waiting for approval"
                )
            expires_at = _utc(run.approval_expires_at)
            if expires_at and expires_at <= datetime.now(timezone.utc):
                self._expire_locked(session, run)
                session.commit()
                self._signal()
                raise ExecutionError(409, "approval_expired", "The approval wait has expired")
            if artifact_revision != run.artifact_revision:
                raise ExecutionError(
                    409,
                    "stale_artifact_revision",
                    "The decision names a different artifact revision",
                    {
                        "artifact_revision": artifact_revision,
                        "expected_revision": run.artifact_revision,
                    },
                )
            approval_attempt = session.scalar(
                select(NodeAttempt)
                .where(
                    NodeAttempt.run_id == run.run_id,
                    NodeAttempt.tenant_id == run.tenant_id,
                    NodeAttempt.status == "waiting",
                )
                .order_by(NodeAttempt.ordinal.desc())
            )
            if approval_attempt is None:
                raise ExecutionError(409, "approval_not_waiting", "No approval attempt is waiting")
            now = datetime.now(timezone.utc)
            session.add(
                Approval(
                    run_id=run.run_id,
                    tenant_id=run.tenant_id,
                    artifact_revision=artifact_revision,
                    actor=actor,
                    role="reviewer",
                    decision=decision,
                    accepted=True,
                    decided_at=now,
                    expires_at=run.approval_expires_at or now,
                )
            )
            output = {
                "decision": decision,
                "actor": actor,
                "artifact_revision": artifact_revision,
            }
            artifact = self.artifact_store.write(
                output,
                tenant_id=run.tenant_id,
                run_id=run.run_id,
                node_id=approval_attempt.node_id,
                ordinal=approval_attempt.ordinal,
                kind="approval",
            )
            approval_attempt.output = None
            approval_attempt.output_ref = artifact.ref
            approval_attempt.output_hash = artifact.hash
            approval_attempt.finished_at = now
            if decision == "approve":
                approval_attempt.status = "succeeded"
                run.status = "running"
                run.approval_expires_at = None
                run.finished_at = None
            else:
                approval_attempt.status = "rejected"
                run.status = "rejected"
                run.finished_at = now
                self._cancel_event(run_id).set()
            self._append_event(
                session,
                run,
                "approval.decided",
                {
                    "node_id": approval_attempt.node_id,
                    "ordinal": approval_attempt.ordinal,
                    "lease_id": approval_attempt.lease_id,
                    "artifact_revision": artifact_revision,
                    "actor": actor,
                    "decision": decision,
                    "accepted": True,
                    "output_ref": artifact.ref,
                    "output_hash": artifact.hash,
                },
            )
            session.commit()
        self._signal()

    def _expire_locked(self, session: Session, run: Run) -> None:
        waiting = list(
            session.scalars(
                select(NodeAttempt).where(
                    NodeAttempt.run_id == run.run_id,
                    NodeAttempt.tenant_id == run.tenant_id,
                    NodeAttempt.status == "waiting",
                )
            )
        )
        now = datetime.now(timezone.utc)
        for attempt in waiting:
            attempt.status = "expired"
            attempt.error_class = "approval_expired"
            attempt.finished_at = now
        run.status = "expired"
        run.finished_at = now
        self._cancel_event(run.run_id).set()
        self._append_event(
            session,
            run,
            "approval.expired",
            {
                "node_ids": [attempt.node_id for attempt in waiting],
                "artifact_revision": run.artifact_revision,
                "expires_at": _iso(run.approval_expires_at),
            },
        )

    def expire_due(self, now: datetime | None = None) -> int:
        current = _utc(now) or datetime.now(timezone.utc)
        with self._session() as session:
            candidates = list(
                session.scalars(select(Run).where(Run.status == "waiting_for_approval"))
            )
            run_ids = [
                run.run_id
                for run in candidates
                if _utc(run.approval_expires_at)
                and _utc(run.approval_expires_at) <= current
            ]
        expired = 0
        for run_id in run_ids:
            with self._run_lock(run_id), self._session() as session:
                run = self._get_run(session, run_id, for_update=True)
                expires_at = _utc(run.approval_expires_at)
                if run.status != "waiting_for_approval" or not expires_at or expires_at > current:
                    continue
                self._expire_locked(session, run)
                session.commit()
                expired += 1
        if expired:
            self._signal()
        return expired

    def _terminate_locked(
        self,
        session: Session,
        run: Run,
        status: str,
        *,
        node_id: str | None = None,
        error_class: str | None = None,
    ) -> None:
        if run.status in TERMINAL_STATES:
            return
        now = datetime.now(timezone.utc)
        active_attempts = list(
            session.scalars(
                select(NodeAttempt).where(
                    NodeAttempt.run_id == run.run_id,
                    NodeAttempt.tenant_id == run.tenant_id,
                    NodeAttempt.status.in_(["running", "waiting"]),
                )
            )
        )
        for attempt in active_attempts:
            attempt.status = "cancelled"
            attempt.error_class = "run_terminated"
            attempt.finished_at = now
        run.status = status
        run.finished_at = now
        run.cancel_requested = status == "cancelled" or run.cancel_requested
        self._cancel_event(run.run_id).set()
        self._append_event(
            session,
            run,
            f"run.{status}",
            {
                "node_id": node_id,
                "error_class": error_class,
                "cancelled_attempts": [
                    {"node_id": attempt.node_id, "ordinal": attempt.ordinal}
                    for attempt in active_attempts
                ],
            },
        )

    def cancel(self, run_id: str, *, request_id: str | None = None) -> None:
        with self._run_lock(run_id), self._session() as session:
            run = self._get_run(session, run_id, for_update=True)
            if run.status == "cancelled" and run.cancel_requested:
                return
            if run.status in TERMINAL_STATES:
                return
            self._terminate_locked(session, run, "cancelled")
            session.commit()
        self._cancel_event(run_id).set()
        self._signal()

    def reconcile(
        self,
        run_id: str,
        effect_key: str,
        resolution: str,
        evidence: str | None = None,
        reason: str | None = None,
        *,
        actor: str | None = None,
        request_id: str | None = None,
    ) -> None:
        if resolution not in {"confirmed", "abandoned"}:
            raise ExecutionError(422, "invalid_resolution", "Resolution must be confirmed or abandoned")
        with self._run_lock(run_id), self._session() as session:
            run = self._get_run(session, run_id, for_update=True)
            effect = session.scalar(
                select(Effect).where(
                    Effect.run_id == run_id,
                    Effect.tenant_id == run.tenant_id,
                    Effect.effect_key == effect_key,
                )
            )
            if effect is None:
                raise ExecutionError(404, "effect_not_found", "Effect not found", {"effect_key": effect_key})
            current_resolution = (
                "confirmed"
                if effect.status in {"confirmed", "reconciled"}
                else "abandoned"
                if effect.status == "abandoned"
                else None
            )
            if current_resolution is not None:
                if current_resolution == resolution:
                    return
                raise ExecutionError(
                    409,
                    "effect_already_resolved",
                    "The effect already has a different resolution",
                )
            if effect.status != "uncertain":
                raise ExecutionError(
                    409, "effect_not_uncertain", "Only an uncertain effect can be reconciled"
                )
            attempt = session.scalar(
                select(NodeAttempt)
                .where(
                    NodeAttempt.run_id == run_id,
                    NodeAttempt.tenant_id == run.tenant_id,
                    NodeAttempt.node_id == effect.node_id,
                )
                .order_by(NodeAttempt.ordinal.desc())
            )
            now = datetime.now(timezone.utc)
            if resolution == "confirmed":
                effect.status = "reconciled"
                effect.receipt_ref = evidence or effect.receipt_ref or f"operator-confirmation:{effect_key}"
                effect.evidence = evidence
                if attempt is not None and not run.cancel_requested and run.status not in TERMINAL_STATES:
                    if attempt.output_ref is None:
                        output = {
                            "effect_key": effect_key,
                            "receipt_ref": effect.receipt_ref,
                            "reconciled": True,
                        }
                        artifact = self.artifact_store.write(
                            output,
                            tenant_id=run.tenant_id,
                            run_id=run.run_id,
                            node_id=effect.node_id,
                            ordinal=attempt.ordinal,
                            kind="reconciliation",
                        )
                        attempt.output = None
                        attempt.output_ref = artifact.ref
                        attempt.output_hash = artifact.hash
                    attempt.status = "succeeded"
                    attempt.error_class = None
                    attempt.finished_at = now
                if not run.cancel_requested and run.status not in TERMINAL_STATES:
                    uncertain_remaining = session.scalar(
                        select(Effect.id)
                        .where(
                            Effect.run_id == run_id,
                            Effect.tenant_id == run.tenant_id,
                            Effect.status == "uncertain",
                        )
                        .limit(1)
                    )
                    if uncertain_remaining is None:
                        run.status = "running"
                        run.finished_at = None
                self._append_event(
                    session,
                    run,
                    "effect.reconciled",
                    {
                        "node_id": effect.node_id,
                        "effect_key": effect_key,
                        "resolution": resolution,
                        "actor": actor,
                        "receipt_ref": effect.receipt_ref,
                        "evidence_hash": hash_value(evidence) if evidence else None,
                        "output_ref": attempt.output_ref if attempt else None,
                        "output_hash": attempt.output_hash if attempt else None,
                    },
                )
            else:
                effect.status = "abandoned"
                effect.evidence = reason
                if attempt is not None:
                    attempt.status = "abandoned"
                    attempt.error_class = "effect_abandoned"
                    attempt.finished_at = now
                if not run.cancel_requested and run.status not in TERMINAL_STATES:
                    run.status = "abandoned"
                    run.finished_at = now
                    self._cancel_event(run_id).set()
                self._append_event(
                    session,
                    run,
                    "effect.reconciled",
                    {
                        "node_id": effect.node_id,
                        "effect_key": effect_key,
                        "resolution": resolution,
                        "actor": actor,
                        "reason_hash": hash_value(reason) if reason else None,
                    },
                )
            session.commit()
        self._signal()

    def recover(self) -> None:
        """Requeue interrupted leases without replaying succeeded nodes."""

        with self._schedule_lock:
            with self._session() as session:
                candidates = list(
                    session.scalars(
                        select(NodeAttempt).where(NodeAttempt.status == "running")
                    )
                )
                no_attempts = ~select(NodeAttempt.lease_id).where(
                    NodeAttempt.run_id == Run.run_id,
                    NodeAttempt.tenant_id == Run.tenant_id,
                ).exists()
                queued_run_ids = list(
                    session.scalars(
                        select(Run.run_id).where(Run.status == "queued", no_attempts)
                    )
                )
                identities = [
                    (row.run_id, row.node_id, row.ordinal, row.lease_id) for row in candidates
                ]
            for run_id, node_id, ordinal, lease_id in identities:
                with self._run_lock(run_id), self._session() as session:
                    run = self._get_run(session, run_id, for_update=True)
                    if run.status != "running" or run.cancel_requested:
                        continue
                    attempt, latest = self._attempt_for_update(
                        session, run, node_id, ordinal, lease_id
                    )
                    if (
                        attempt is None
                        or latest is None
                        or latest.lease_id != lease_id
                        or attempt.status != "running"
                    ):
                        continue
                    node = self._node(run, node_id)
                    spec = node.get("effect") or {}
                    mode = spec.get("mode", "dedup")
                    key = derive_effect_key(
                        run.tenant_id, run_id, node_id, spec.get("operation", "")
                    )
                    effect = session.scalar(
                        select(Effect).where(
                            Effect.tenant_id == run.tenant_id, Effect.effect_key == key
                        )
                    )
                    claim_started = bool(effect and effect.status == "started")
                    crash_candidate = bool(
                        spec.get("crash_after_accept")
                        and attempt.output_ref
                        and effect
                        and effect.status in {"intended", "started"}
                    )
                    with self._state_lock:
                        if lease_id in self._active_leases and not crash_candidate:
                            continue

                    recovered = None
                    if claim_started:
                        recovered = recover_effect_claim(
                            session,
                            tenant_id=run.tenant_id,
                            effect_key=key,
                            ordinal=ordinal,
                            lease_id=lease_id,
                            mode=mode,
                        )
                        if not recovered.changed:
                            session.rollback()
                            continue
                        run = self._get_run(session, run_id, for_update=True)
                        attempt = session.scalar(
                            select(NodeAttempt).where(
                                NodeAttempt.run_id == run_id,
                                NodeAttempt.tenant_id == run.tenant_id,
                                NodeAttempt.node_id == node_id,
                                NodeAttempt.ordinal == ordinal,
                                NodeAttempt.lease_id == lease_id,
                            )
                        )
                        if attempt is None:
                            session.commit()
                            continue

                    if (recovered and recovered.status == "uncertain") or (
                        mode == "non_confirmable" and crash_candidate
                    ):
                        # Started non-confirmable ownership remains attached to
                        # the original ordinal/lease as post-accept audit evidence.
                        effect = session.scalar(
                            select(Effect).where(
                                Effect.tenant_id == run.tenant_id,
                                Effect.effect_key == key,
                            )
                        )
                        if effect is not None:
                            effect.status = "uncertain"
                        attempt.status = "uncertain"
                        attempt.error_class = "effect_uncertain"
                        attempt.finished_at = datetime.now(timezone.utc)
                        run.status = "needs_reconciliation"
                        run.finished_at = None
                        self._append_event(
                            session,
                            run,
                            "effect.uncertain",
                            {
                                "node_id": node_id,
                                "ordinal": ordinal,
                                "lease_id": lease_id,
                                "effect_key": key,
                                "output_ref": attempt.output_ref,
                                "output_hash": attempt.output_hash,
                                "recovery": True,
                            },
                        )
                    else:
                        # Confirmable recovery clears ownership before the new
                        # lease claims the intended row and looks up any receipt.
                        attempt.status = "interrupted"
                        attempt.error_class = "worker_interrupted"
                        attempt.finished_at = datetime.now(timezone.utc)
                        self._append_event(
                            session,
                            run,
                            "attempt.interrupted",
                            {
                                "node_id": node_id,
                                "ordinal": ordinal,
                                "lease_id": lease_id,
                                "input_ref": attempt.input_ref,
                                "output_ref": attempt.output_ref,
                                "output_hash": attempt.output_hash,
                                "recovery": True,
                            },
                        )
                    session.commit()
            for queued_run_id in queued_run_ids:
                self.start_run(queued_run_id)
        self._signal()

    def wait_for_terminal(self, run_id: str, timeout: float = 10) -> str | None:
        import time

        deadline = time.monotonic() + float(timeout)
        while True:
            with self._session() as session:
                run = self._get_run(session, run_id)
                if run.status in TERMINAL_STATES:
                    return run.status
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            with self._condition:
                self._condition.wait(min(remaining, 0.1))

    def close(self) -> None:
        with self._state_lock:
            if self._closed:
                return
            self._closed = True
            self._stop.set()
            events = list(self._cancel_events.values())
        for event in events:
            event.set()
        self._signal()
        self._dispatcher.join(timeout=2)
        if self._reaper is not None:
            self._reaper.join(timeout=2)
        self._model_executor.shutdown(wait=True, cancel_futures=True)
        self._publish_executor.shutdown(wait=True, cancel_futures=True)
