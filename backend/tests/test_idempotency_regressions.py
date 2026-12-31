from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Iterator

import pytest
from fastapi import HTTPException
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session, sessionmaker

from app.control import ControlPlane
from app.contracts import hash_value
from app.db import Base
from app.execution import ExecutionError
from app.models import Approval, Effect, Event, IdempotencyRecord, Run
from app.security import Identity

AUTHOR = Identity("tenant-a", "author-a", frozenset({"author", "operator"}))
REVIEWER_A = Identity("tenant-a", "reviewer-a", frozenset({"reviewer"}))
REVIEWER_B = Identity("tenant-a", "reviewer-b", frozenset({"reviewer"}))
OPERATOR_A = Identity("tenant-a", "operator-a", frozenset({"operator"}))
OPERATOR_B = Identity("tenant-a", "operator-b", frozenset({"operator"}))
OBJECT_SCHEMA = {"type": "object", "properties": {}}


class TimeoutGateway:
    def __init__(self, sessions: sessionmaker[Session]) -> None:
        self.sessions = sessions
        self.timeout_operation: str | None = None
        self.definitive_operation: str | None = None
        self.decide_calls: list[str | None] = []
        self.cancel_calls: list[str | None] = []
        self.reconcile_calls: list[str | None] = []

    @staticmethod
    def _timeout() -> ExecutionError:
        return ExecutionError(
            504,
            "signal_observation_timeout",
            "The signal may have committed",
        )

    def decide(
        self,
        run_id: str,
        artifact_revision: str,
        decision: str,
        actor: str,
        *,
        request_id: str | None = None,
    ) -> None:
        self.decide_calls.append(request_id)
        if self.definitive_operation == "decide":
            raise ExecutionError(409, "decision_rejected", "Definitive rejection")
        if self.timeout_operation == "decide" and len(self.decide_calls) == 1:
            with self.sessions() as session:
                run = session.get(Run, run_id)
                run.status = "running"
                run.approval_expires_at = None
                session.commit()
            raise self._timeout()

    def cancel(self, run_id: str, *, request_id: str | None = None) -> None:
        self.cancel_calls.append(request_id)
        if self.definitive_operation == "cancel":
            raise ExecutionError(409, "cancel_rejected", "Definitive rejection")
        if self.timeout_operation == "cancel" and len(self.cancel_calls) == 1:
            with self.sessions() as session:
                run = session.get(Run, run_id)
                run.status = "cancelled"
                run.cancel_requested = True
                session.commit()
            raise self._timeout()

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
        self.reconcile_calls.append(request_id)
        if self.definitive_operation == "reconcile":
            raise ExecutionError(409, "reconciliation_rejected", "Definitive rejection")
        if self.timeout_operation == "reconcile" and len(self.reconcile_calls) == 1:
            with self.sessions() as session:
                effect = session.scalar(select(Effect).where(Effect.effect_key == effect_key))
                effect.status = "reconciled"
                effect.evidence = evidence
                run = session.get(Run, run_id)
                run.status = "running"
                session.commit()
            raise self._timeout()


@pytest.fixture()
def env(tmp_path: Any) -> Iterator[SimpleNamespace]:
    engine = create_engine(
        f"sqlite:///{tmp_path / 'idempotency-regressions.db'}",
        connect_args={"check_same_thread": False, "timeout": 5},
    )
    Base.metadata.create_all(engine)
    sessions = sessionmaker(bind=engine, class_=Session, expire_on_commit=False)
    yield SimpleNamespace(
        engine=engine,
        sessions=sessions,
        gateway=TimeoutGateway(sessions),
    )
    Base.metadata.drop_all(engine)
    engine.dispose()


def agent_payload() -> dict[str, Any]:
    return {
        "id": "agent",
        "revision": 1,
        "input_schema": OBJECT_SCHEMA,
        "output_schema": OBJECT_SCHEMA,
        "tool_allowlist": [],
        "resource_limits": {"estimated_cost_usd": 0.01, "max_wall_clock_s": 60},
    }


def make_run(env: SimpleNamespace, *, status: str = "waiting_for_approval") -> str:
    run_id = "run-control"
    with env.sessions() as session:
        session.add(
            Run(
                run_id=run_id,
                engine_id=run_id,
                tenant_id="tenant-a",
                workflow_id="workflow",
                workflow_revision=1,
                status=status,
                inputs={},
                pinned={},
                graph={"nodes": []},
                started_by=AUTHOR.actor,
                artifact_revision="artifact",
                approval_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
            )
        )
        session.commit()
    return run_id


def make_uncertain_run(env: SimpleNamespace) -> tuple[str, str]:
    run_id = make_run(env, status="needs_reconciliation")
    effect_key = "effect-control"
    with env.sessions() as session:
        session.add(
            Effect(
                tenant_id="tenant-a",
                effect_key=effect_key,
                run_id=run_id,
                node_id="publish",
                destination="unknown",
                operation="publish",
                status="uncertain",
            )
        )
        session.commit()
    return run_id, effect_key


def decision_payload() -> dict[str, Any]:
    return {"artifact_revision": "artifact", "decision": "approve"}


def add_pending(
    env: SimpleNamespace,
    operation: str,
    key: str,
    payload: dict[str, Any],
    claim_actor: str | None,
) -> None:
    with env.sessions() as session:
        session.add(
            IdempotencyRecord(
                tenant_id="tenant-a",
                operation=operation,
                key=key,
                request_hash=hash_value(payload),
                response_status=0,
                response_body={},
                claim_actor=claim_actor,
            )
        )
        session.commit()


def get_record(env: SimpleNamespace, key: str) -> IdempotencyRecord:
    with env.sessions() as session:
        record = session.scalar(select(IdempotencyRecord).where(IdempotencyRecord.key == key))
        assert record is not None
        session.expunge(record)
        return record


def raised(call: Any) -> HTTPException:
    with pytest.raises(HTTPException) as caught:
        call()
    return caught.value


@pytest.mark.parametrize(
    ("header", "body", "status", "code"),
    [
        ("", None, 422, "invalid_idempotency_key"),
        (None, "", 422, "invalid_idempotency_key"),
        ("", "body", 422, "invalid_idempotency_key"),
        ("header", "", 422, "invalid_idempotency_key"),
        ("header", "body", 409, "idempotency_key_mismatch"),
    ],
)
def test_empty_and_mismatched_keys_are_not_silent(
    env: SimpleNamespace,
    header: str | None,
    body: str | None,
    status: int,
    code: str,
) -> None:
    payload = agent_payload()
    if body is not None:
        payload["idempotency_key"] = body
    with env.sessions() as session:
        error = raised(
            lambda: ControlPlane(session).register_agent(AUTHOR, payload, header)
        )
    assert error.status_code == status
    assert error.detail["code"] == code
    with env.sessions() as session:
        assert session.scalar(select(func.count(IdempotencyRecord.id))) == 0


def test_request_id_derivation_includes_actor() -> None:
    operation = "run.cancel:run-control"
    request_hash = hash_value({})
    first = ControlPlane._request_id(OPERATOR_A, operation, None, request_hash)
    repeated = ControlPlane._request_id(OPERATOR_A, operation, None, request_hash)
    other = ControlPlane._request_id(OPERATOR_B, operation, None, request_hash)
    assert first == repeated
    assert first != other


def test_pending_claim_rejects_cross_actor_but_same_actor_can_finish(
    env: SimpleNamespace,
) -> None:
    run_id = make_run(env)
    payload = decision_payload()
    operation = f"run.decision:{run_id}"
    add_pending(env, operation, "pending-actor", payload, REVIEWER_A.actor)

    with env.sessions() as session:
        other = raised(
            lambda: ControlPlane(session, env.gateway).decide(
                REVIEWER_B, run_id, payload, "pending-actor"
            )
        )
    assert other.status_code == 409
    assert other.detail["code"] == "idempotency_conflict"
    assert env.gateway.decide_calls == []
    assert get_record(env, "pending-actor").response_status == 0

    with env.sessions() as session:
        status, _ = ControlPlane(session, env.gateway).decide(
            REVIEWER_A, run_id, payload, "pending-actor"
        )
    assert status == 202
    assert len(env.gateway.decide_calls) == 1
    record = get_record(env, "pending-actor")
    assert record.response_status == 202
    assert record.claim_actor == REVIEWER_A.actor


def test_legacy_pending_claim_without_actor_is_rejected(env: SimpleNamespace) -> None:
    run_id = make_run(env)
    payload = decision_payload()
    add_pending(
        env,
        f"run.decision:{run_id}",
        "legacy-pending",
        payload,
        None,
    )
    with env.sessions() as session:
        error = raised(
            lambda: ControlPlane(session, env.gateway).decide(
                REVIEWER_A, run_id, payload, "legacy-pending"
            )
        )
    assert error.status_code == 409
    assert error.detail["code"] == "idempotency_conflict"
    assert env.gateway.decide_calls == []
    assert get_record(env, "legacy-pending").response_status == 0


def test_ambiguous_decision_timeout_leaves_retryable_claim_without_audit(
    env: SimpleNamespace,
) -> None:
    run_id = make_run(env)
    payload = decision_payload()
    env.gateway.timeout_operation = "decide"

    with env.sessions() as session:
        first = raised(
            lambda: ControlPlane(session, env.gateway).decide(
                REVIEWER_A, run_id, payload, "ambiguous-decision"
            )
        )
    assert first.status_code == 504
    pending = get_record(env, "ambiguous-decision")
    assert pending.response_status == 0
    assert pending.claim_actor == REVIEWER_A.actor
    with env.sessions() as session:
        assert session.scalar(select(func.count(Approval.id))) == 0
        assert session.scalar(
            select(func.count(Event.event_id)).where(Event.type == "approval.rejected")
        ) == 0

    with env.sessions() as session:
        status, _ = ControlPlane(session, env.gateway).decide(
            REVIEWER_A, run_id, payload, "ambiguous-decision"
        )
    assert status == 202
    assert len(env.gateway.decide_calls) == 2
    assert env.gateway.decide_calls[0] == env.gateway.decide_calls[1]
    assert get_record(env, "ambiguous-decision").response_status == 202

    # Finished responses remain replayable by another endpoint-authorized actor.
    with env.sessions() as session:
        replay_status, _ = ControlPlane(session, env.gateway).decide(
            REVIEWER_B, run_id, payload, "ambiguous-decision"
        )
    assert replay_status == 202
    assert len(env.gateway.decide_calls) == 2


def test_ambiguous_cancel_timeout_uses_same_request_id_on_retry(
    env: SimpleNamespace,
) -> None:
    run_id = make_run(env)
    env.gateway.timeout_operation = "cancel"
    with env.sessions() as session:
        first = raised(
            lambda: ControlPlane(session, env.gateway).cancel(
                OPERATOR_A, run_id, "ambiguous-cancel"
            )
        )
    assert first.status_code == 504
    assert get_record(env, "ambiguous-cancel").response_status == 0

    with env.sessions() as session:
        status, _ = ControlPlane(session, env.gateway).cancel(
            OPERATOR_A, run_id, "ambiguous-cancel"
        )
    assert status == 202
    assert len(env.gateway.cancel_calls) == 2
    assert env.gateway.cancel_calls[0] == env.gateway.cancel_calls[1]
    assert get_record(env, "ambiguous-cancel").response_status == 202


def test_ambiguous_reconcile_timeout_uses_same_request_id_on_retry(
    env: SimpleNamespace,
) -> None:
    run_id, effect_key = make_uncertain_run(env)
    payload = {
        "effect_key": effect_key,
        "resolution": "confirmed",
        "evidence": "receipt",
    }
    env.gateway.timeout_operation = "reconcile"
    with env.sessions() as session:
        first = raised(
            lambda: ControlPlane(session, env.gateway).reconcile(
                OPERATOR_A, run_id, payload, "ambiguous-reconcile"
            )
        )
    assert first.status_code == 504
    assert get_record(env, "ambiguous-reconcile").response_status == 0

    with env.sessions() as session:
        status, _ = ControlPlane(session, env.gateway).reconcile(
            OPERATOR_A, run_id, payload, "ambiguous-reconcile"
        )
    assert status == 202
    assert len(env.gateway.reconcile_calls) == 2
    assert env.gateway.reconcile_calls[0] == env.gateway.reconcile_calls[1]
    assert get_record(env, "ambiguous-reconcile").response_status == 202


def test_definitive_gateway_domain_failure_is_recorded_and_replayed(
    env: SimpleNamespace,
) -> None:
    run_id = make_run(env)
    env.gateway.definitive_operation = "cancel"
    with env.sessions() as session:
        first = raised(
            lambda: ControlPlane(session, env.gateway).cancel(
                OPERATOR_A, run_id, "definitive-cancel"
            )
        )
    assert first.status_code == 409
    assert get_record(env, "definitive-cancel").response_status == 409

    with env.sessions() as session:
        replay = raised(
            lambda: ControlPlane(session, env.gateway).cancel(
                OPERATOR_A, run_id, "definitive-cancel"
            )
        )
    assert replay.status_code == 409
    assert replay.detail == first.detail
    assert len(env.gateway.cancel_calls) == 1
