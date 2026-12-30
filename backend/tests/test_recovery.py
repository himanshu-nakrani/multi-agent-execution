"""Worker-restart and artifact-reference recovery acceptance tests."""

from __future__ import annotations

import time
import uuid
from pathlib import Path
from typing import Any

from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker

from app.db import Base
from app.execution import LocalEngine
from app.models import Event, NodeAttempt, Run

OUTPUT_SCHEMA = {
    "type": "object",
    "properties": {"value": {"type": "string"}},
    "required": ["value"],
}


def activity_node(node_id: str, *, depends_on: list[str] | None = None, latency_s: float = 0) -> dict[str, Any]:
    return {
        "id": node_id,
        "type": "activity",
        "agent": f"{node_id}@1",
        "tools": [],
        "depends_on": depends_on or [],
        "optional_depends_on": [],
        "resolved_agent": {
            "id": node_id,
            "revision": 1,
            "input_schema": {"type": "object", "properties": {}},
            "output_schema": OUTPUT_SCHEMA,
            "tool_allowlist": [],
            "resource_limits": {
                "estimated_cost_usd": 0.01,
                "max_wall_clock_s": 60,
                "model": "mock",
                "tokens_in": 10,
                "tokens_out": 10,
            },
            "model_policy": {"output": {"value": node_id}, "latency_s": latency_s},
        },
    }


def create_run(factory: sessionmaker[Session], nodes: list[dict[str, Any]]) -> str:
    run_id = f"run_{uuid.uuid4().hex}"
    with factory() as session:
        session.add(
            Run(
                run_id=run_id,
                engine_id=f"local-{run_id}",
                tenant_id="tenant-a",
                workflow_id="wf-restart",
                workflow_revision=1,
                status="queued",
                inputs={"topic": "restart"},
                pinned={
                    "agents": {node["agent"]: node["resolved_agent"] for node in nodes},
                    "policies": {"approval_ttl_seconds": 60},
                },
                graph={
                    "name": "restart",
                    "nodes": nodes,
                    "limits": {"max_cost_usd": 1.0, "max_wall_clock_s": 90000},
                },
                started_by="author-a",
                cost_reserved=1.0,
            )
        )
        session.commit()
    return run_id


def wait_for_running_attempt(factory: sessionmaker[Session], run_id: str, node_id: str) -> None:
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline:
        with factory() as session:
            upstream = session.scalar(
                select(NodeAttempt).where(NodeAttempt.run_id == run_id, NodeAttempt.node_id == "upstream")
            )
            slow = session.scalar(
                select(NodeAttempt).where(NodeAttempt.run_id == run_id, NodeAttempt.node_id == node_id)
            )
            if upstream and upstream.status == "succeeded" and slow and slow.status == "running":
                return
        time.sleep(0.01)
    raise AssertionError("slow model attempt did not start after its upstream node")


def test_worker_restart_resumes_model_call_without_replaying_upstream(tmp_path: Path) -> None:
    database = create_engine(
        f"sqlite:///{tmp_path / 'restart.db'}",
        connect_args={"check_same_thread": False},
        pool_pre_ping=True,
    )
    Base.metadata.create_all(database)
    factory = sessionmaker(bind=database, class_=Session, expire_on_commit=False)
    nodes = [
        activity_node("upstream"),
        activity_node("slow", depends_on=["upstream"], latency_s=0.2),
        activity_node("downstream", depends_on=["slow"]),
    ]
    run_id = create_run(factory, nodes)
    first = LocalEngine(session_factory=factory, artifact_root=tmp_path / "artifacts", start_reaper=False, max_workers=2)
    second: LocalEngine | None = None
    try:
        first.start_run(run_id)
        wait_for_running_attempt(factory, run_id, "slow")
        first.close()  # simulates process loss; the interrupted row remains running

        second = LocalEngine(session_factory=factory, artifact_root=tmp_path / "artifacts", start_reaper=False, max_workers=2)
        second.recover()
        assert second.wait_for_terminal(run_id, 5) == "succeeded"

        with factory() as session:
            attempts = list(session.scalars(select(NodeAttempt).where(NodeAttempt.run_id == run_id)))
            by_node: dict[str, list[NodeAttempt]] = {}
            for attempt in attempts:
                by_node.setdefault(attempt.node_id, []).append(attempt)
            assert len(by_node["upstream"]) == 1
            assert len(by_node["downstream"]) == 1
            slow = sorted(by_node["slow"], key=lambda attempt: attempt.ordinal)
            assert [attempt.ordinal for attempt in slow] == [1, 2]
            assert [attempt.status for attempt in slow] == ["interrupted", "succeeded"]
            assert slow[0].lease_id != slow[1].lease_id
            assert all(attempt.output is None for attempt in attempts)
            assert second.artifact_store.read(str(slow[1].output_ref)) == {"value": "slow"}
            events = list(session.scalars(select(Event).where(Event.run_id == run_id).order_by(Event.seq)))
            assert [event.seq for event in events] == list(range(1, len(events) + 1))
            run = session.get(Run, run_id)
            assert run.projection_seq == run.last_event_seq == len(events)
    finally:
        first.close()
        if second is not None:
            second.close()
        database.dispose()
