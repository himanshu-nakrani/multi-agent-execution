from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from types import SimpleNamespace
from typing import Any, Iterator

import pytest
from fastapi import HTTPException
from pydantic import ValidationError
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session, sessionmaker

from app.control import ControlPlane
from app.db import Base
from app.models import AgentDefinition, IdempotencyRecord, WorkflowDefinition, WorkflowIdentity
from app.schemas import WorkflowRegistration
from app.security import Identity

AUTHOR = Identity("tenant-a", "author-a", frozenset({"author", "operator"}))
TENANT_B_AUTHOR = Identity("tenant-b", "author-b", frozenset({"author", "operator"}))
OBJECT_SCHEMA = {"type": "object", "properties": {}}
MISSING = object()


@pytest.fixture()
def env(tmp_path: Any) -> Iterator[SimpleNamespace]:
    engine = create_engine(
        f"sqlite:///{tmp_path / 'definition-regressions.db'}",
        connect_args={"check_same_thread": False, "timeout": 5},
    )
    Base.metadata.create_all(engine)
    sessions = sessionmaker(bind=engine, class_=Session, expire_on_commit=False)
    yield SimpleNamespace(engine=engine, sessions=sessions)
    Base.metadata.drop_all(engine)
    engine.dispose()


def agent_payload(agent_id: str = "agent") -> dict[str, Any]:
    return {
        "id": agent_id,
        "revision": 1,
        "input_schema": OBJECT_SCHEMA,
        "output_schema": OBJECT_SCHEMA,
        "tool_allowlist": [],
        "resource_limits": {
            "estimated_cost_usd": 0.01,
            "max_wall_clock_s": 60,
            "model": "mock",
            "tokens_in": 10,
            "tokens_out": 10,
        },
    }


def workflow_payload(
    name: str = "workflow",
    *,
    workflow_id: Any = MISSING,
    nodes: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    payload = {
        "name": name,
        "nodes": nodes or [{"id": "work", "agent": "agent@1"}],
        "limits": {"max_cost_usd": 2.5, "max_wall_clock_s": 90000},
    }
    if workflow_id is not MISSING:
        payload["id"] = workflow_id
    return payload


def register_agent(env: SimpleNamespace, identity: Identity = AUTHOR) -> None:
    with env.sessions() as session:
        ControlPlane(session).register_agent(identity, agent_payload())


def register_workflow(
    env: SimpleNamespace,
    payload: dict[str, Any],
    *,
    key: str | None = None,
    identity: Identity = AUTHOR,
) -> tuple[int, dict[str, Any]]:
    with env.sessions() as session:
        return ControlPlane(session).register_workflow(identity, payload, key)


def raised(call: Any) -> HTTPException:
    with pytest.raises(HTTPException) as caught:
        call()
    return caught.value


def test_forced_two_session_custom_id_name_race_has_one_identity(
    env: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    register_agent(env)
    barrier = threading.Barrier(2)
    original = ControlPlane._lock_workflow_identity

    def synchronized_lock(self: ControlPlane, *args: Any, **kwargs: Any) -> Any:
        barrier.wait(timeout=5)
        return original(self, *args, **kwargs)

    monkeypatch.setattr(ControlPlane, "_lock_workflow_identity", synchronized_lock)
    payloads = [
        workflow_payload("shared", workflow_id="custom-a"),
        workflow_payload(
            "shared",
            workflow_id="custom-b",
            nodes=[{"id": "other", "agent": "agent@1"}],
        ),
    ]

    def submit(payload: dict[str, Any]) -> int:
        with env.sessions() as session:
            try:
                return ControlPlane(session).register_workflow(AUTHOR, payload)[0]
            except HTTPException as exc:
                return exc.status_code

    with ThreadPoolExecutor(max_workers=2) as pool:
        statuses = list(pool.map(submit, payloads))

    assert sorted(statuses) == [201, 409]
    with env.sessions() as session:
        definitions = list(session.scalars(select(WorkflowDefinition)))
        identities = list(session.scalars(select(WorkflowIdentity)))
        assert len(definitions) == len(identities) == 1
        assert identities[0].id == definitions[0].id
        assert identities[0].name == definitions[0].name == "shared"


def test_forced_same_custom_id_race_allocates_each_revision_once(
    env: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    register_agent(env)
    barrier = threading.Barrier(2)
    original = ControlPlane._lock_workflow_identity

    def synchronized_lock(self: ControlPlane, *args: Any, **kwargs: Any) -> Any:
        barrier.wait(timeout=5)
        return original(self, *args, **kwargs)

    monkeypatch.setattr(ControlPlane, "_lock_workflow_identity", synchronized_lock)
    payloads = [
        workflow_payload("shared", workflow_id="custom"),
        workflow_payload(
            "shared",
            workflow_id="custom",
            nodes=[
                {"id": "work", "agent": "agent@1"},
                {"id": "other", "agent": "agent@1"},
            ],
        ),
    ]

    def submit(item: tuple[int, dict[str, Any]]) -> tuple[int, dict[str, Any]]:
        index, payload = item
        with env.sessions() as session:
            return ControlPlane(session).register_workflow(
                AUTHOR, payload, f"custom-race-{index}"
            )

    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = list(pool.map(submit, enumerate(payloads)))

    assert [status for status, _ in responses] == [201, 201]
    assert {body["revision"] for _, body in responses} == {1, 2}
    assert {body["id"] for _, body in responses} == {"custom"}
    with env.sessions() as session:
        assert session.scalar(select(func.count(WorkflowIdentity.tenant_id))) == 1
        assert session.scalar(select(func.count(WorkflowDefinition.revision))) == 2
        records = list(session.scalars(select(IdempotencyRecord)))
        assert len(records) == 2
        assert {record.response_status for record in records} == {201}


def test_name_only_registration_adopts_custom_id_and_allocates_revision(
    env: SimpleNamespace,
) -> None:
    register_agent(env)
    first = register_workflow(env, workflow_payload("named", workflow_id="custom-id"))
    revised_payload = workflow_payload(
        "named",
        nodes=[
            {"id": "work", "agent": "agent@1"},
            {"id": "other", "agent": "agent@1"},
        ],
    )
    revised = register_workflow(env, revised_payload)
    replayed = register_workflow(env, revised_payload)

    assert first[1]["id"] == "custom-id"
    assert revised[0] == 201
    assert revised[1]["id"] == "custom-id"
    assert revised[1]["revision"] == 2
    assert replayed[0] == 200
    assert replayed[1] == revised[1]
    with env.sessions() as session:
        assert session.scalar(select(func.count(WorkflowIdentity.tenant_id))) == 1
        assert session.scalar(select(func.count(WorkflowDefinition.revision))) == 2


def test_keyless_early_replay_commits_legacy_identity_backfill(
    env: SimpleNamespace,
) -> None:
    register_agent(env)
    payload = workflow_payload("legacy", workflow_id="custom")
    register_workflow(env, payload)
    with env.sessions() as session:
        identity = session.scalar(select(WorkflowIdentity))
        session.delete(identity)
        session.commit()

    status, body = register_workflow(env, payload)
    assert status == 200
    assert body["id"] == "custom"
    with env.sessions() as session:
        identities = list(session.scalars(select(WorkflowIdentity)))
        assert [(row.tenant_id, row.id, row.name) for row in identities] == [
            ("tenant-a", "custom", "legacy")
        ]
        assert session.scalar(select(func.count(WorkflowDefinition.revision))) == 1
        assert session.scalar(select(func.count(IdempotencyRecord.id))) == 0


def test_existing_id_cannot_be_rebound_and_identity_is_tenant_scoped(
    env: SimpleNamespace,
) -> None:
    register_agent(env)
    register_agent(env, TENANT_B_AUTHOR)
    register_workflow(env, workflow_payload("one", workflow_id="custom"))

    rebound = raised(
        lambda: register_workflow(env, workflow_payload("two", workflow_id="custom"))
    )
    assert rebound.status_code == 409
    assert rebound.detail["code"] == "workflow_id_conflict"
    name_conflict = raised(
        lambda: register_workflow(env, workflow_payload("one", workflow_id="other"))
    )
    assert name_conflict.status_code == 409
    assert name_conflict.detail["code"] == "workflow_name_conflict"

    other_tenant = register_workflow(
        env,
        workflow_payload("one", workflow_id="custom"),
        identity=TENANT_B_AUTHOR,
    )
    assert other_tenant[0] == 201
    with env.sessions() as session:
        identities = list(session.scalars(select(WorkflowIdentity)))
        assert len(identities) == 2
        assert {row.tenant_id for row in identities} == {"tenant-a", "tenant-b"}
        tenant_a = next(row for row in identities if row.tenant_id == "tenant-a")
        assert tenant_a.name == "one"


@pytest.mark.parametrize("ambiguity", ["multiple_names_ids", "multiple_id_names"])
def test_ambiguous_legacy_backfill_rolls_back_without_canonizing(
    env: SimpleNamespace, ambiguity: str
) -> None:
    register_agent(env)
    register_workflow(env, workflow_payload("legacy", workflow_id="custom"))
    with env.sessions() as session:
        original = session.scalar(select(WorkflowDefinition))
        identity = session.scalar(select(WorkflowIdentity))
        session.delete(identity)
        if ambiguity == "multiple_names_ids":
            session.add(
                WorkflowDefinition(
                    tenant_id=original.tenant_id,
                    id="legacy-other",
                    revision=1,
                    name=original.name,
                    graph=deepcopy(original.graph),
                    graph_hash=original.graph_hash,
                    created_by=original.created_by,
                )
            )
            payload = workflow_payload(
                "legacy", nodes=[{"id": "new", "agent": "agent@1"}]
            )
        else:
            session.add(
                WorkflowDefinition(
                    tenant_id=original.tenant_id,
                    id=original.id,
                    revision=2,
                    name="different-name",
                    graph=deepcopy(original.graph),
                    graph_hash=original.graph_hash,
                    created_by=original.created_by,
                )
            )
            payload = workflow_payload(
                "legacy",
                workflow_id=original.id,
                nodes=[{"id": "new", "agent": "agent@1"}],
            )
        session.commit()

    conflict = raised(lambda: register_workflow(env, payload))
    assert conflict.status_code == 409
    with env.sessions() as session:
        assert session.scalar(select(func.count(WorkflowIdentity.tenant_id))) == 0
        rows = list(session.scalars(select(WorkflowDefinition)))
        assert len(rows) == 2
        assert all(row.graph["nodes"][0]["id"] != "new" for row in rows)


def test_keyed_invalid_graph_replays_original_error_without_partial_writes(
    env: SimpleNamespace,
) -> None:
    register_agent(env)
    payload = workflow_payload(
        "invalid",
        workflow_id="invalid-id",
        nodes=[
            {"id": "a", "agent": "agent@1", "depends_on": ["b"]},
            {"id": "b", "agent": "agent@1", "depends_on": ["a"]},
        ],
    )
    first = raised(lambda: register_workflow(env, payload, key="invalid-graph"))
    second = raised(lambda: register_workflow(env, payload, key="invalid-graph"))

    assert first.status_code == second.status_code == 422
    assert first.detail == second.detail
    assert first.detail["code"] == "invalid_graph"
    conflict = raised(
        lambda: register_workflow(
            env, workflow_payload("valid", workflow_id="valid-id"), key="invalid-graph"
        )
    )
    assert conflict.status_code == 409
    assert conflict.detail["code"] == "idempotency_conflict"
    with env.sessions() as session:
        records = list(session.scalars(select(IdempotencyRecord)))
        assert len(records) == 1
        assert records[0].response_status == 422
        assert records[0].claim_actor == AUTHOR.actor
        assert session.scalar(select(func.count(WorkflowIdentity.tenant_id))) == 0
        assert session.scalar(select(func.count(WorkflowDefinition.revision))) == 0


def test_keyed_name_conflict_replays_and_rolls_back_identity(env: SimpleNamespace) -> None:
    register_agent(env)
    register_workflow(env, workflow_payload("shared", workflow_id="custom-a"))
    payload = workflow_payload("shared", workflow_id="custom-b")

    first = raised(lambda: register_workflow(env, payload, key="name-conflict"))
    second = raised(lambda: register_workflow(env, payload, key="name-conflict"))
    assert first.status_code == second.status_code == 409
    assert first.detail == second.detail
    assert first.detail["code"] == "workflow_name_conflict"
    with env.sessions() as session:
        identities = list(session.scalars(select(WorkflowIdentity)))
        assert [(row.id, row.name) for row in identities] == [("custom-a", "shared")]
        assert session.scalar(select(func.count(WorkflowDefinition.revision))) == 1
        records = list(session.scalars(select(IdempotencyRecord)))
        assert len(records) == 1
        assert records[0].response_status == 409
        assert records[0].response_body == {"detail": first.detail}


def test_agent_immutable_revision_error_is_durable(env: SimpleNamespace) -> None:
    register_agent(env)
    changed = agent_payload()
    changed["tool_allowlist"] = ["mcp:changed"]

    first = raised(
        lambda: _register_agent(env, changed, "agent-immutable")
    )
    second = raised(
        lambda: _register_agent(env, changed, "agent-immutable")
    )
    assert first.status_code == second.status_code == 409
    assert first.detail == second.detail
    assert first.detail["code"] == "immutable_agent_revision"
    with env.sessions() as session:
        assert session.scalar(select(func.count(AgentDefinition.revision))) == 1
        assert session.scalar(select(func.count(IdempotencyRecord.id))) == 1


def _register_agent(
    env: SimpleNamespace, payload: dict[str, Any], key: str
) -> tuple[int, dict[str, Any]]:
    with env.sessions() as session:
        return ControlPlane(session).register_agent(AUTHOR, payload, key)


def test_empty_definition_ids_are_rejected_for_schema_and_direct_dicts(
    env: SimpleNamespace,
) -> None:
    with pytest.raises(ValidationError):
        WorkflowRegistration.model_validate(workflow_payload(workflow_id=""))

    workflow_error = raised(
        lambda: register_workflow(env, workflow_payload(workflow_id=""))
    )
    assert workflow_error.status_code == 422
    assert workflow_error.detail["code"] == "invalid_workflow_id"
    agent_error = raised(lambda: _register_agent(env, agent_payload(""), "empty-agent"))
    assert agent_error.status_code == 422
    assert agent_error.detail["code"] == "invalid_agent_id"
    with env.sessions() as session:
        assert session.scalar(select(func.count(AgentDefinition.revision))) == 0
        assert session.scalar(select(func.count(WorkflowIdentity.tenant_id))) == 0
        assert session.scalar(select(func.count(IdempotencyRecord.id))) == 0
