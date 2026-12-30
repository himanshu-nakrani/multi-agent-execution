from __future__ import annotations

import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from threading import Barrier, Event

import pytest
from sqlalchemy import create_engine, func, inspect, select
from sqlalchemy.orm import sessionmaker

import app.db as db_module
import app.effects as effects_module
import app.execution as execution_module
import app.worker as worker_module
from app.activities import ActivityResult
from app.contracts import derive_effect_key
from app.db import Base
from app.effects import MockOutbox
from app.execution import LocalEngine
from app.models import CostLedger, Effect, Event as EventRow, NodeAttempt, OutboxEntry, Run
from app.worker import TemporalActivities


def _node(mode: str) -> dict:
    return {
        "id": "publish",
        "agent": "publish@1",
        "type": "activity",
        "tools": [],
        "depends_on": [],
        "optional_depends_on": [],
        "effect": {
            "destination": "mock-outbox",
            "operation": "publish",
            "mode": mode,
            "lose_ack": False,
            "crash_after_accept": False,
        },
        "resolved_agent": {
            "id": "publish",
            "revision": 1,
            "input_schema": {"type": "object"},
            "output_schema": {"type": "object"},
            "tool_allowlist": [],
            "resource_limits": {
                "estimated_cost_usd": 0.01,
                "model": "mock",
                "tokens_in": 0,
                "tokens_out": 0,
            },
            "model_policy": {"output": {"value": "publish"}},
        },
    }


def _seed_run(
    factory,
    *,
    mode: str = "non_confirmable",
    attempts: tuple[tuple[int, str], ...] = ((1, "lease-1"),),
    claim: tuple[int, str] | None = None,
    reservation: bool = False,
) -> tuple[str, str]:
    run_id = f"run_{uuid.uuid4().hex}"
    node = _node(mode)
    key = derive_effect_key("tenant-a", run_id, "publish", "publish")
    with factory() as session:
        session.add(
            Run(
                run_id=run_id,
                engine_id=f"engine-{run_id}",
                tenant_id="tenant-a",
                workflow_id="wf-atomicity",
                workflow_revision=1,
                status="running",
                inputs={},
                pinned={"agents": {}, "policies": {}},
                graph={
                    "name": "atomicity",
                    "nodes": [node],
                    "limits": {"max_cost_usd": 5.0, "max_wall_clock_s": 90000},
                },
                started_by="test",
                cost_reserved=5.0,
                started_at=datetime.now(timezone.utc),
            )
        )
        session.add(
            Effect(
                tenant_id="tenant-a",
                effect_key=key,
                run_id=run_id,
                node_id="publish",
                destination="mock-outbox",
                operation="publish",
                status="started" if claim else "intended",
                claim_ordinal=claim[0] if claim else None,
                claim_lease_id=claim[1] if claim else None,
            )
        )
        for ordinal, lease_id in attempts:
            session.add(
                NodeAttempt(
                    run_id=run_id,
                    tenant_id="tenant-a",
                    node_id="publish",
                    ordinal=ordinal,
                    lease_id=lease_id,
                    status="running",
                    input_manifest={},
                    output_ref=f"artifact:///publish-{ordinal}.json",
                    output_hash=f"hash-{ordinal}",
                )
            )
        if reservation:
            session.add(
                CostLedger(
                    run_id=run_id,
                    tenant_id="tenant-a",
                    node_id="publish",
                    attempt_ordinal=1,
                    reserved_usd=0.01,
                    actual_usd=0,
                    model="mock",
                    tokens_in=0,
                    tokens_out=0,
                )
            )
        session.commit()
    return run_id, key


def _result(ordinal: int = 1) -> ActivityResult:
    return ActivityResult(
        output={"value": "publish"},
        output_ref=f"artifact:///publish-{ordinal}.json",
        output_hash=f"hash-{ordinal}",
        reserved_usd=0.01,
        actual_usd=0.02,
        model="mock",
        tokens_in=0,
        tokens_out=0,
    )


def _payload(run_id: str, key: str, ordinal: int = 1, lease_id: str = "lease-1") -> dict:
    return {
        "run_id": run_id,
        "tenant_id": "tenant-a",
        "node_id": "publish",
        "agent_result": {
            "status": "succeeded",
            "node_id": "publish",
            "ordinal": ordinal,
            "lease_id": lease_id,
            "output_ref": f"artifact:///publish-{ordinal}.json",
            "output_hash": f"hash-{ordinal}",
        },
        "artifact_revision": f"hash-{ordinal}",
        "effect_key": key,
    }


@pytest.fixture
def factory(tmp_path):
    database = create_engine(
        f"sqlite:///{tmp_path / 'effect-atomicity.db'}",
        connect_args={"check_same_thread": False},
        pool_pre_ping=True,
    )
    Base.metadata.create_all(database)
    factory = sessionmaker(bind=database, expire_on_commit=False)
    try:
        yield factory
    finally:
        database.dispose()


@pytest.fixture
def local_engine(factory, tmp_path):
    engine = LocalEngine(
        session_factory=factory,
        artifact_root=tmp_path / "artifacts",
        start_reaper=False,
        max_workers=2,
    )
    try:
        yield engine
    finally:
        engine.close()


@pytest.fixture
def temporal_activities(factory, tmp_path):
    return TemporalActivities(factory, artifact_root=tmp_path / "temporal-artifacts")


def test_local_same_lease_non_confirmable_has_one_publish_and_confirmation(
    factory, local_engine, monkeypatch
):
    run_id, key = _seed_run(factory, reservation=True)
    # Match the public attempt path: output and its only actual-cost
    # settlement are durable before effect publication starts.
    assert local_engine._save_activity_output(
        run_id, "publish", 1, "lease-1", _result(), restored=False
    )
    claims = Barrier(2)
    real_claim = execution_module.claim_effect

    def synchronized_claim(*args, **kwargs):
        result = real_claim(*args, **kwargs)
        claims.wait(timeout=4)
        return result

    monkeypatch.setattr(execution_module, "claim_effect", synchronized_claim)
    publish_entered = Event()
    release_publish = Event()
    real_publish = local_engine.outbox.publish

    def gated_publish(**kwargs):
        publish_entered.set()
        if not release_publish.wait(timeout=4):
            raise TimeoutError("test did not release publish")
        return real_publish(**kwargs)

    monkeypatch.setattr(local_engine.outbox, "publish", gated_publish)
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(
                local_engine._execute_effect,
                run_id,
                "publish",
                1,
                "lease-1",
                _result(),
            )
            for _ in range(2)
        ]
        try:
            assert publish_entered.wait(timeout=4)
        finally:
            release_publish.set()
        for future in futures:
            future.result(timeout=4)

    with factory() as session:
        assert session.scalar(select(func.count(OutboxEntry.id))) == 1
        effect = session.scalar(select(Effect).where(Effect.effect_key == key))
        attempt = session.scalar(select(NodeAttempt).where(NodeAttempt.run_id == run_id))
        assert effect.status == "confirmed"
        assert (effect.claim_ordinal, effect.claim_lease_id) == (1, "lease-1")
        assert attempt.status == "succeeded"
        assert session.scalar(
            select(func.count(EventRow.event_id)).where(
                EventRow.run_id == run_id, EventRow.type == "effect.confirmed"
            )
        ) == 1
        assert session.scalar(
            select(func.count(EventRow.event_id)).where(
                EventRow.run_id == run_id, EventRow.type == "attempt.succeeded"
            )
        ) == 1
        ledger = list(
            session.scalars(
                select(CostLedger).where(CostLedger.run_id == run_id).order_by(CostLedger.id)
            )
        )
        assert len(ledger) == 2
        assert ledger[0].id != ledger[1].id
        assert (ledger[0].attempt_ordinal, ledger[0].reserved_usd, ledger[0].actual_usd) == (1, 0.01, 0)
        assert (ledger[1].attempt_ordinal, ledger[1].reserved_usd, ledger[1].actual_usd) == (1, 0, 0.02)


def test_dedup_concurrent_revisions_return_the_prior_receipt(factory, monkeypatch):
    outbox = MockOutbox(factory)
    key = "shared-dedup-key"
    revisions = Barrier(2)
    real_hash = effects_module.hash_value

    def synchronized_hash(value):
        digest = real_hash(value)
        if (
            isinstance(value, list)
            and len(value) in {2, 3}
            and value[0] == "tenant-a"
            and value[1] == key
        ):
            revisions.wait(timeout=4)
        return digest

    monkeypatch.setattr(effects_module, "hash_value", synchronized_hash)

    def publish(revision: str):
        return outbox.publish(
            tenant_id="tenant-a",
            run_id="run-dedup",
            node_id="publish",
            operation="publish",
            destination="mock-outbox",
            mode="dedup",
            artifact_revision=revision,
            payload={"revision": revision},
            effect_key=key,
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        receipts = list(pool.map(publish, ("revision-a", "revision-b")))

    with factory() as session:
        rows = list(session.scalars(select(OutboxEntry).where(OutboxEntry.effect_key == key)))
        assert len(rows) == 1
        original = next(receipt for receipt in receipts if not receipt["deduplicated"])
        duplicate = next(receipt for receipt in receipts if receipt["deduplicated"])
        assert duplicate["receipt_ref"] == original["receipt_ref"] == rows[0].receipt_ref
        assert duplicate["artifact_revision"] == original["artifact_revision"] == rows[0].artifact_revision


@pytest.mark.parametrize("claim", [(2, "lease-2"), (1, "lease-1")])
def test_local_stale_claim_confirmation_is_rejected(
    factory, local_engine, claim
):
    run_id, key = _seed_run(
        factory,
        attempts=((1, "lease-1"), (2, "lease-2")),
        claim=claim,
    )
    accepted = local_engine._confirm_effect(
        run_id,
        key,
        {
            "effect_key": key,
            "receipt_ref": "receipt-stale",
            "artifact_revision": "hash-1",
            "destination": "mock-outbox",
        },
        tenant_id="tenant-a",
        node_id="publish",
        ordinal=1,
        lease_id="lease-1",
    )

    assert accepted is False
    with factory() as session:
        effect = session.scalar(select(Effect).where(Effect.effect_key == key))
        attempts = list(
            session.scalars(
                select(NodeAttempt)
                .where(NodeAttempt.run_id == run_id)
                .order_by(NodeAttempt.ordinal)
            )
        )
        assert effect.status == "uncertain"
        assert effect.receipt_ref is None
        assert (effect.claim_ordinal, effect.claim_lease_id) == claim
        assert attempts[0].status != "succeeded"
        assert attempts[1].status != "succeeded"
        assert session.get(Run, run_id).status == "needs_reconciliation"
        assert session.scalar(
            select(func.count(EventRow.event_id)).where(
                EventRow.run_id == run_id, EventRow.type == "effect.confirmed"
            )
        ) == 0


def test_temporal_same_lease_duplicate_uses_shared_single_flight(
    factory, temporal_activities, monkeypatch
):
    run_id, key = _seed_run(factory)
    payload = _payload(run_id, key)
    claims = Barrier(2)
    real_claim = worker_module.claim_effect

    def synchronized_claim(*args, **kwargs):
        result = real_claim(*args, **kwargs)
        claims.wait(timeout=4)
        return result

    monkeypatch.setattr(worker_module, "claim_effect", synchronized_claim)
    publish_entered = Event()
    release_publish = Event()
    real_publish = temporal_activities.outbox.publish

    def gated_publish(**kwargs):
        publish_entered.set()
        if not release_publish.wait(timeout=4):
            raise TimeoutError("test did not release publish")
        return real_publish(**kwargs)

    monkeypatch.setattr(temporal_activities.outbox, "publish", gated_publish)
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(temporal_activities.execute_effect, payload) for _ in range(2)]
        try:
            assert publish_entered.wait(timeout=4)
        finally:
            release_publish.set()
        results = [future.result(timeout=4) for future in futures]

    assert any(result["status"] == "succeeded" for result in results)
    with factory() as session:
        assert session.scalar(select(func.count(OutboxEntry.id))) == 1
        effect = session.scalar(select(Effect).where(Effect.effect_key == key))
        attempt = session.scalar(select(NodeAttempt).where(NodeAttempt.run_id == run_id))
        assert effect.status == "confirmed"
        assert attempt.status == "succeeded"
        assert session.get(Run, run_id).status == "running"
        assert session.scalar(
            select(func.count(EventRow.event_id)).where(
                EventRow.run_id == run_id, EventRow.type == "effect.confirmed"
            )
        ) == 1
        assert session.scalar(
            select(func.count(EventRow.event_id)).where(
                EventRow.run_id == run_id, EventRow.type == "attempt.succeeded"
            )
        ) == 1


def test_temporal_stale_claim_confirmation_routes_to_reconciliation(
    factory, temporal_activities
):
    run_id, key = _seed_run(
        factory,
        attempts=((1, "lease-1"), (2, "lease-2")),
        claim=(2, "lease-2"),
    )
    result = temporal_activities._confirm_receipt(
        _payload(run_id, key),
        {
            "effect_key": key,
            "receipt_ref": "receipt-stale",
            "artifact_revision": "hash-1",
            "destination": "mock-outbox",
        },
    )

    assert result["status"] == "needs_reconciliation"
    with factory() as session:
        effect = session.scalar(select(Effect).where(Effect.effect_key == key))
        attempts = list(session.scalars(select(NodeAttempt).where(NodeAttempt.run_id == run_id)))
        assert effect.status == "uncertain"
        assert (effect.claim_ordinal, effect.claim_lease_id) == (2, "lease-2")
        assert all(attempt.status != "succeeded" for attempt in attempts)
        assert session.get(Run, run_id).status == "needs_reconciliation"


@pytest.mark.parametrize(
    ("mode", "revisions"),
    [("non_confirmable", ("same-revision", "same-revision")), ("queryable", ("rev-a", "rev-b"))],
)
def test_other_outbox_modes_keep_their_delivery_semantics(factory, mode, revisions):
    outbox = MockOutbox(factory)
    key = f"{mode}-key"
    receipts = [
        outbox.publish(
            tenant_id="tenant-a",
            run_id="run-modes",
            node_id="publish",
            operation="publish",
            destination="mock-outbox",
            mode=mode,
            artifact_revision=revision,
            payload={"revision": revision},
            effect_key=key,
        )
        for revision in revisions
    ]
    assert receipts[0]["receipt_ref"] != receipts[1]["receipt_ref"]
    with factory() as session:
        assert session.scalar(
            select(func.count(OutboxEntry.id)).where(OutboxEntry.effect_key == key)
        ) == 2


def test_init_db_upgrades_legacy_effect_table_idempotently(tmp_path, monkeypatch):
    database = create_engine(f"sqlite:///{tmp_path / 'legacy.db'}")
    with database.begin() as connection:
        connection.exec_driver_sql(
            """
            CREATE TABLE effect (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                tenant_id VARCHAR(64) NOT NULL,
                effect_key VARCHAR(64) NOT NULL,
                run_id VARCHAR(64) NOT NULL,
                node_id VARCHAR(128) NOT NULL,
                destination VARCHAR(128) NOT NULL,
                operation VARCHAR(128) NOT NULL,
                status VARCHAR(32) NOT NULL,
                receipt_ref TEXT,
                evidence TEXT,
                created_at DATETIME NOT NULL,
                updated_at DATETIME NOT NULL,
                UNIQUE (tenant_id, effect_key)
            )
            """
        )
    monkeypatch.setattr(db_module, "engine", database)
    try:
        db_module.init_db()
        db_module.init_db()
        columns = {column["name"] for column in inspect(database).get_columns("effect")}
        assert {"claim_lease_id", "claim_ordinal"} <= columns
    finally:
        database.dispose()
