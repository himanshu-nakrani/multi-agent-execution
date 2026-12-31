from __future__ import annotations

import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from threading import Barrier

from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

from app.db import Base
from app.effects import confirm_effect_claim
from app.execution import LocalEngine
from app.models import Effect, NodeAttempt, Run
from test_temporal import harness


def _two_uncertain_effects(factory):
    run_id = f"run_{uuid.uuid4().hex}"
    keys = {node_id: f"effect-{node_id}" for node_id in ("a", "b")}
    leases = {node_id: f"lease-{node_id}" for node_id in ("a", "b")}
    with factory() as session:
        session.add(
            Run(
                run_id=run_id,
                engine_id=run_id,
                tenant_id="tenant-a",
                workflow_id="wf-effects",
                workflow_revision=1,
                status="needs_reconciliation",
                inputs={},
                pinned={},
                graph={"nodes": []},
                started_by="author-a",
                cost_reserved=0,
            )
        )
        for node_id in ("a", "b"):
            session.add(
                NodeAttempt(
                    run_id=run_id,
                    tenant_id="tenant-a",
                    node_id=node_id,
                    ordinal=1,
                    lease_id=leases[node_id],
                    status="uncertain",
                    output_ref=f"artifact:///{node_id}",
                    output_hash=f"hash-{node_id}",
                    error_class="effect_uncertain",
                )
            )
            session.add(
                Effect(
                    tenant_id="tenant-a",
                    effect_key=keys[node_id],
                    run_id=run_id,
                    node_id=node_id,
                    destination="mock-outbox",
                    operation="publish",
                    status="uncertain",
                    claim_ordinal=1,
                    claim_lease_id=leases[node_id],
                )
            )
        session.commit()
    return run_id, keys, leases


def _resolution(run_id, node_id, key, lease_id):
    return {
        "run_id": run_id,
        "tenant_id": "tenant-a",
        "node_id": node_id,
        "effect_key": key,
        "agent_result": {
            "ordinal": 1,
            "lease_id": lease_id,
            "output_ref": f"artifact:///{node_id}",
            "output_hash": f"hash-{node_id}",
        },
        "resolution": "confirmed",
        "evidence": f"receipt-{node_id}",
        "reason": None,
        "actor": "operator-a",
        "terminal_status": None,
        "request_id": f"resolve-{node_id}",
    }


def test_worker_sequential_resolution_waits_for_every_uncertain_effect(harness):
    factory, activities = harness
    run_id, keys, leases = _two_uncertain_effects(factory)

    first = activities.resolve_effect(
        _resolution(run_id, "a", keys["a"], leases["a"])
    )

    assert first["run_status"] == "needs_reconciliation"
    with factory() as session:
        assert session.get(Run, run_id).status == "needs_reconciliation"
        assert session.scalar(
            select(NodeAttempt.status).where(
                NodeAttempt.run_id == run_id, NodeAttempt.node_id == "b"
            )
        ) == "uncertain"

    second = activities.resolve_effect(
        _resolution(run_id, "b", keys["b"], leases["b"])
    )

    assert second["run_status"] == "running"
    with factory() as session:
        assert session.get(Run, run_id).status == "running"
        attempts = list(
            session.scalars(select(NodeAttempt).where(NodeAttempt.run_id == run_id))
        )
        assert {attempt.status for attempt in attempts} == {"succeeded"}


def test_local_sequential_reconciliation_waits_for_every_uncertain_effect(tmp_path):
    database = create_engine(
        f"sqlite:///{tmp_path / 'local-effects.db'}",
        connect_args={"check_same_thread": False},
    )
    Base.metadata.create_all(database)
    factory = sessionmaker(bind=database, expire_on_commit=False)
    engine = LocalEngine(
        session_factory=factory,
        artifact_root=tmp_path / "artifacts",
        start_reaper=False,
        max_workers=2,
    )
    try:
        run_id, keys, _ = _two_uncertain_effects(factory)

        engine.reconcile(
            run_id,
            keys["a"],
            "confirmed",
            evidence="receipt-a",
            actor="operator-a",
        )
        with factory() as session:
            assert session.get(Run, run_id).status == "needs_reconciliation"

        engine.reconcile(
            run_id,
            keys["b"],
            "confirmed",
            evidence="receipt-b",
            actor="operator-a",
        )
        with factory() as session:
            assert session.get(Run, run_id).status == "running"
            effects = list(
                session.scalars(select(Effect).where(Effect.run_id == run_id))
            )
            assert {effect.status for effect in effects} == {"reconciled"}
    finally:
        engine.close()
        database.dispose()


def test_concurrent_final_confirmations_cannot_strand_run(tmp_path):
    database = create_engine(
        f"sqlite:///{tmp_path / 'concurrent-effects.db'}",
        connect_args={"check_same_thread": False},
        pool_pre_ping=True,
    )
    Base.metadata.create_all(database)
    factory = sessionmaker(bind=database, expire_on_commit=False)
    run_id, keys, leases = _two_uncertain_effects(factory)
    barrier = Barrier(2)

    def confirm(node_id):
        with factory() as session:
            barrier.wait(timeout=4)
            outcome = confirm_effect_claim(
                session,
                tenant_id="tenant-a",
                run_id=run_id,
                node_id=node_id,
                effect_key=keys[node_id],
                ordinal=1,
                lease_id=leases[node_id],
                receipt_ref=f"receipt-{node_id}",
            )
            session.commit()
            return outcome

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(confirm, ("a", "b")))

        assert all(outcome.confirmed for outcome in outcomes)
        with factory() as session:
            assert session.get(Run, run_id).status == "running"
            effects = list(
                session.scalars(select(Effect).where(Effect.run_id == run_id))
            )
            assert {effect.status for effect in effects} == {"confirmed"}
            attempts = list(
                session.scalars(
                    select(NodeAttempt).where(NodeAttempt.run_id == run_id)
                )
            )
            assert {attempt.status for attempt in attempts} == {"succeeded"}
    finally:
        database.dispose()


def test_resolution_restores_independent_approval_wait(harness):
    factory, activities = harness
    run_id, keys, leases = _two_uncertain_effects(factory)
    with factory() as session:
        run = session.get(Run, run_id)
        run.artifact_revision = "revision-approval"
        run.approval_expires_at = datetime.now(timezone.utc) + timedelta(minutes=5)
        session.add(
            NodeAttempt(
                run_id=run_id,
                tenant_id="tenant-a",
                node_id="review",
                ordinal=1,
                lease_id="approval-lease",
                status="waiting",
                input_manifest={},
            )
        )
        session.commit()

    activities.resolve_effect(
        _resolution(run_id, "a", keys["a"], leases["a"])
    )
    with factory() as session:
        assert session.get(Run, run_id).status == "needs_reconciliation"

    activities.resolve_effect(
        _resolution(run_id, "b", keys["b"], leases["b"])
    )
    with factory() as session:
        assert session.get(Run, run_id).status == "waiting_for_approval"

    decided = activities.record_decision(
        {
            "run_id": run_id,
            "tenant_id": "tenant-a",
            "node_id": "review",
            "ordinal": 1,
            "lease_id": "approval-lease",
            "artifact_revision": "revision-approval",
            "decision": "approve",
            "actor": "reviewer-a",
            "request_id": "decision-after-reconciliation",
        }
    )

    assert decided["run_status"] == "running"
    with factory() as session:
        assert session.get(Run, run_id).status == "running"
        approval = session.scalar(
            select(NodeAttempt).where(
                NodeAttempt.run_id == run_id, NodeAttempt.node_id == "review"
            )
        )
        assert approval.status == "succeeded"


def test_concurrent_worker_resolutions_cannot_strand_run(harness):
    factory, activities = harness
    run_id, keys, leases = _two_uncertain_effects(factory)
    barrier = Barrier(2)

    def resolve(node_id):
        barrier.wait(timeout=4)
        return activities.resolve_effect(
            _resolution(run_id, node_id, keys[node_id], leases[node_id])
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(resolve, ("a", "b")))

    assert {result["status"] for result in results} == {"succeeded"}
    with factory() as session:
        assert session.get(Run, run_id).status == "running"
        effects = list(
            session.scalars(select(Effect).where(Effect.run_id == run_id))
        )
        assert {effect.status for effect in effects} == {"reconciled"}
