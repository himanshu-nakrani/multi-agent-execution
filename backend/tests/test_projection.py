"""Tenant, timestamp, lag, and rebuild contracts for inspector projections."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

import app.projection as projection
from app.db import Base
from app.models import Approval, CostLedger, Effect, Event, NodeAttempt, Run
from app.projection import build_run_view, compensation_required, rebuild_projection

UTC = timezone.utc


@pytest.fixture()
def sessions() -> Iterator[sessionmaker[Session]]:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    factory = sessionmaker(bind=engine, class_=Session, expire_on_commit=False)
    yield factory
    engine.dispose()


def make_run(
    session: Session,
    *,
    run_id: str = "run-a",
    tenant_id: str = "tenant-a",
    status: str = "running",
) -> Run:
    run = Run(
        run_id=run_id,
        engine_id=f"engine-{run_id}",
        tenant_id=tenant_id,
        workflow_id="workflow",
        workflow_revision=1,
        status=status,
        inputs={},
        pinned={},
        graph={"nodes": [{"id": "work", "type": "activity"}]},
        started_by="author-a",
        cost_reserved=1.0,
        cost_spent=0.0,
        last_event_seq=0,
        projection_seq=0,
        created_at=datetime(2026, 1, 1, 8, tzinfo=UTC),
        updated_at=datetime(2026, 1, 1, 8, tzinfo=UTC),
    )
    session.add(run)
    session.commit()
    return run


def add_event(
    session: Session,
    run: Run,
    seq: int,
    event_type: str,
    *,
    payload: dict[str, Any] | None = None,
    created_at: datetime | None = None,
    tenant_id: str | None = None,
) -> Event:
    event = Event(
        event_id=f"event-{run.run_id}-{seq}",
        run_id=run.run_id,
        tenant_id=tenant_id or run.tenant_id,
        seq=seq,
        schema_version=1,
        type=event_type,
        trace_id="trace-a",
        payload=payload or {},
        created_at=created_at or datetime(2026, 1, 1, 9, tzinfo=UTC),
    )
    session.add(event)
    session.commit()
    return event


def add_attempt(
    session: Session,
    run: Run,
    ordinal: int,
    status: str,
    *,
    tenant_id: str | None = None,
    output_ref: str | None = None,
    error_class: str | None = None,
) -> None:
    session.add(
        NodeAttempt(
            run_id=run.run_id,
            tenant_id=tenant_id or run.tenant_id,
            node_id="work",
            ordinal=ordinal,
            lease_id=f"lease-{run.run_id}-{tenant_id or run.tenant_id}-{ordinal}",
            status=status,
            output_ref=output_ref,
            output_hash="hash" if output_ref else None,
            input_manifest={"ordinal": ordinal},
            error_class=error_class,
        )
    )
    session.commit()


def test_view_scopes_run_and_every_related_row_to_the_run_tenant(
    sessions: sessionmaker[Session],
) -> None:
    with sessions() as session:
        run = make_run(session)
        run.last_event_seq = 1
        run.projection_seq = 1
        add_attempt(session, run, 1, "running")
        add_attempt(
            session,
            run,
            2,
            "succeeded",
            tenant_id="tenant-b",
            output_ref="tenant-b-secret",
        )
        session.add_all(
            [
                Effect(
                    tenant_id="tenant-a",
                    effect_key="effect-a",
                    run_id=run.run_id,
                    node_id="work",
                    destination="mock-outbox",
                    operation="publish",
                    status="confirmed",
                    receipt_ref="receipt-a",
                ),
                Effect(
                    tenant_id="tenant-b",
                    effect_key="effect-b",
                    run_id=run.run_id,
                    node_id="work",
                    destination="mock-outbox",
                    operation="publish",
                    status="confirmed",
                    receipt_ref="tenant-b-secret",
                ),
                Approval(
                    run_id=run.run_id,
                    tenant_id="tenant-a",
                    artifact_revision="artifact-a",
                    actor="reviewer-a",
                    role="reviewer",
                    decision="approve",
                    accepted=True,
                    expires_at=datetime(2026, 1, 2, tzinfo=UTC),
                ),
                Approval(
                    run_id=run.run_id,
                    tenant_id="tenant-b",
                    artifact_revision="artifact-b",
                    actor="reviewer-b",
                    role="reviewer",
                    decision="approve",
                    accepted=True,
                    expires_at=datetime(2026, 1, 2, tzinfo=UTC),
                ),
                CostLedger(
                    run_id=run.run_id,
                    tenant_id="tenant-a",
                    node_id="work",
                    attempt_ordinal=1,
                    actual_usd=0.25,
                ),
                CostLedger(
                    run_id=run.run_id,
                    tenant_id="tenant-b",
                    node_id="work",
                    attempt_ordinal=2,
                    actual_usd=99.0,
                ),
            ]
        )
        session.commit()
        add_event(session, run, 1, "run.started")
        add_event(session, run, 2, "run.started", tenant_id="tenant-b")
        session.commit()

        view = build_run_view(session, run.run_id, "tenant-a")

        assert view is not None
        assert view["nodes"] == [
            {
                "id": "work",
                "state": "running",
                "attempts": 1,
                "output_ref": None,
                "output_hash": None,
                "error_class": None,
                "input_manifest": {"ordinal": 1},
            }
        ]
        assert [effect["effect_key"] for effect in view["effects"]] == ["effect-a"]
        assert [approval["actor"] for approval in view["approvals"]] == ["reviewer-a"]
        assert view["cost"]["spent_usd"] == 0.25
        assert view["projection"] == {
            "last_event_seq": 1,
            "projected_event_seq": 1,
            "lag_ms": 0,
        }
        assert build_run_view(session, run.run_id, "tenant-b") is None


def test_latest_attempt_alone_determines_node_state_and_output(
    sessions: sessionmaker[Session],
) -> None:
    with sessions() as session:
        run = make_run(session)
        add_attempt(session, run, 1, "succeeded", output_ref="old-output")
        add_attempt(
            session,
            run,
            2,
            "failed",
            output_ref="new-output",
            error_class="model_failed",
        )

        view = build_run_view(session, run.run_id, run.tenant_id)

        assert view["completed_nodes"] == []
        assert view["nodes"][0]["state"] == "failed"
        assert view["nodes"][0]["attempts"] == 2
        assert view["nodes"][0]["output_ref"] == "new-output"
        assert view["nodes"][0]["error_class"] == "model_failed"
        assert view["nodes"][0]["input_manifest"] == {"ordinal": 2}


def test_naive_and_aware_timestamps_are_rendered_as_utc(
    sessions: sessionmaker[Session],
) -> None:
    with sessions() as session:
        run = make_run(session, status="waiting_for_approval")
        run.artifact_revision = "artifact"
        run.approval_expires_at = datetime(2026, 1, 1, 12, 0, 0)
        session.add(
            Approval(
                run_id=run.run_id,
                tenant_id=run.tenant_id,
                artifact_revision="artifact",
                actor="reviewer-a",
                role="reviewer",
                decision="approve",
                accepted=True,
                decided_at=datetime(2026, 1, 1, 11, 0, 0, tzinfo=UTC),
                expires_at=datetime(2026, 1, 1, 12, 0, 0),
            )
        )
        session.commit()

        view = build_run_view(session, run.run_id, run.tenant_id)

        assert view["approval_expires_at"] == "2026-01-01T12:00:00+00:00"
        assert view["approvals"][0]["decided_at"] == "2026-01-01T11:00:00+00:00"
        assert view["approvals"][0]["expires_at"] == "2026-01-01T12:00:00+00:00"


def install_fixed_clock(monkeypatch: Any, now: datetime) -> None:
    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> datetime:
            return now if tz is not None else now.replace(tzinfo=None)

    monkeypatch.setattr(projection, "datetime", FixedDateTime)


def test_lag_uses_first_unprojected_event_and_accepts_naive_timestamp(
    sessions: sessionmaker[Session], monkeypatch: Any
) -> None:
    now = datetime(2026, 1, 1, 12, 0, 10, tzinfo=UTC)
    install_fixed_clock(monkeypatch, now)
    with sessions() as session:
        run = make_run(session)
        run.last_event_seq = 3
        run.projection_seq = 1
        run.updated_at = now - timedelta(seconds=8)
        session.commit()
        add_event(
            session,
            run,
            2,
            "node.started",
            created_at=(now - timedelta(seconds=2)).replace(tzinfo=None),
        )
        add_event(session, run, 3, "node.succeeded", created_at=now - timedelta(seconds=1))

        lag = projection.projection_lag(session, run)

        assert lag == {"last_event_seq": 3, "projected_event_seq": 1, "lag_ms": 2000}


def test_lag_sequence_gap_uses_run_update_time(
    sessions: sessionmaker[Session], monkeypatch: Any
) -> None:
    now = datetime(2026, 1, 1, 12, 0, 10, tzinfo=UTC)
    install_fixed_clock(monkeypatch, now)
    with sessions() as session:
        run = make_run(session)
        run.last_event_seq = 3
        run.projection_seq = 1
        run.updated_at = (now - timedelta(seconds=4)).replace(tzinfo=None)
        session.commit()
        add_event(session, run, 3, "node.succeeded", created_at=now - timedelta(seconds=1))

        lag = projection.projection_lag(session, run)

        assert lag == {"last_event_seq": 3, "projected_event_seq": 1, "lag_ms": 4000}


def test_caught_up_projection_has_zero_lag_regardless_of_event_age(
    sessions: sessionmaker[Session], monkeypatch: Any
) -> None:
    now = datetime(2026, 1, 1, 12, 0, 10, tzinfo=UTC)
    install_fixed_clock(monkeypatch, now)
    with sessions() as session:
        run = make_run(session)
        run.last_event_seq = 1
        run.projection_seq = 1
        session.commit()
        add_event(
            session,
            run,
            1,
            "run.started",
            created_at=datetime(2020, 1, 1, tzinfo=UTC),
        )

        assert projection.projection_lag(session, run) == {
            "last_event_seq": 1,
            "projected_event_seq": 1,
            "lag_ms": 0,
        }


def test_rebuild_restores_terminal_status_timestamps_identity_and_cost(
    sessions: sessionmaker[Session],
) -> None:
    started = datetime(2026, 1, 1, 9, 0, 0, tzinfo=UTC)
    finished = datetime(2026, 1, 1, 9, 5, 0, tzinfo=UTC)
    with sessions() as session:
        run = make_run(session)
        run.status = "running"
        run.cost_reserved = 0.0
        run.started_at = None
        run.finished_at = None
        session.commit()
        add_event(
            session,
            run,
            1,
            "run.started",
            payload={
                "run_status": "running",
                "cost_reserved": 1.25,
                "workflow_id": "workflow-rebuilt",
                "workflow_revision": 2,
                "parent_run_id": "parent-run",
            },
            created_at=started,
        )
        add_event(
            session,
            run,
            2,
            "run.failed",
            payload={"run_status": "failed"},
            created_at=finished,
        )
        run.status = "queued"
        run.last_event_seq = 0
        run.projection_seq = 0
        session.commit()

        rebuilt = rebuild_projection(session, run.run_id)

        assert rebuilt["status"] == "failed"
        assert rebuilt["workflow_id"] == "workflow-rebuilt"
        assert rebuilt["workflow_revision"] == 2
        assert rebuilt["parent_run_id"] == "parent-run"
        assert rebuilt["cost"]["reserved_usd"] == 1.25
        assert rebuilt["projection"] == {
            "last_event_seq": 2,
            "projected_event_seq": 2,
            "lag_ms": 0,
        }
        stored = session.get(Run, run.run_id)
        assert projection._utc(stored.started_at) == started
        assert projection._utc(stored.finished_at) == finished


@pytest.mark.xfail(
    reason="BUG-010: rebuild derives cancel_requested only from run.cancelled and loses deferred cancel.requested audit",
    strict=True,
)
def test_rebuild_preserves_deferred_cancellation_and_compensation(
    sessions: sessionmaker[Session],
) -> None:
    with sessions() as session:
        run = make_run(session, status="needs_reconciliation")
        run.cancel_requested = False
        session.add(
            Effect(
                tenant_id=run.tenant_id,
                effect_key="effect-uncertain",
                run_id=run.run_id,
                node_id="work",
                destination="mock-outbox",
                operation="publish",
                status="confirmed",
                receipt_ref="receipt-a",
            )
        )
        session.commit()
        add_event(
            session,
            run,
            1,
            "run.started",
            payload={"run_status": "running", "cost_reserved": 1.0},
        )
        add_event(
            session,
            run,
            2,
            "cancel.requested",
            payload={
                "run_status": "needs_reconciliation",
                "pending_reconciliation": ["effect-uncertain"],
            },
        )
        run.status = "queued"
        run.cancel_requested = False
        run.last_event_seq = 0
        run.projection_seq = 0
        session.commit()

        rebuilt = rebuild_projection(session, run.run_id)

        assert rebuilt["status"] == "needs_reconciliation"
        assert rebuilt["cancel_requested"] is True
        assert [item["effect_key"] for item in rebuilt["compensation_required"]] == [
            "effect-uncertain"
        ]
        assert session.get(Run, run.run_id).cancel_requested is True


@pytest.mark.parametrize(
    ("run_status", "cancel_requested", "effect_status", "expected"),
    [
        ("running", False, "confirmed", False),
        ("succeeded", False, "confirmed", False),
        ("running", True, "confirmed", True),
        ("failed", False, "reconciled", True),
        ("cancelled", False, "uncertain", False),
        ("cancelled", False, "intended", False),
    ],
)
def test_compensation_requires_cancellation_or_failure_and_a_completed_effect(
    run_status: str, cancel_requested: bool, effect_status: str, expected: bool
) -> None:
    run = SimpleNamespace(status=run_status, cancel_requested=cancel_requested)
    effect = SimpleNamespace(
        status=effect_status,
        effect_key="effect",
        node_id="work",
        destination="mock-outbox",
        operation="publish",
        receipt_ref="receipt",
    )

    required = compensation_required(run, [effect])

    assert bool(required) is expected
    if expected:
        assert required[0]["reason"] == "completed_effect_requires_explicit_compensation"
