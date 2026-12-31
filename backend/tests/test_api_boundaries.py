"""Public HTTP validation, tenant-isolation, and idempotency boundaries."""

from __future__ import annotations

import json
from collections.abc import Iterator
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.db import Base, get_db
from app.models import IdempotencyRecord, Run
from app.routes import router

AUTHOR_A = {"Authorization": "Bearer demo-author-a"}
OPERATOR_A = {"Authorization": "Bearer demo-operator-a"}
REVIEWER_A = {"Authorization": "Bearer demo-reviewer-a"}
AUTHOR_B = {"Authorization": "Bearer demo-author-b"}
OPERATOR_B = {"Authorization": "Bearer demo-operator-b"}
REVIEWER_B = {"Authorization": "Bearer demo-reviewer-b"}
OBJECT_SCHEMA = {"type": "object", "properties": {}}


class FakeGateway:
    def __init__(self, sessions: sessionmaker[Session]) -> None:
        self.sessions = sessions
        self.start_calls: list[str] = []
        self.decide_calls: list[tuple[Any, ...]] = []
        self.cancel_calls: list[str] = []
        self.reconcile_calls: list[tuple[Any, ...]] = []

    def start_run(self, run_id: str) -> None:
        self.start_calls.append(run_id)

    def decide(self, *args: Any, **kwargs: Any) -> None:
        self.decide_calls.append((args, kwargs))

    def cancel(self, run_id: str, *, request_id: str | None = None) -> None:
        self.cancel_calls.append(run_id)
        with self.sessions() as session:
            run = session.get(Run, run_id)
            run.cancel_requested = True
            run.status = "cancelled"
            run.finished_at = datetime.now(timezone.utc)
            session.commit()

    def reconcile(self, *args: Any, **kwargs: Any) -> None:
        self.reconcile_calls.append((args, kwargs))

    def recover(self) -> None:
        pass


@pytest.fixture()
def env(tmp_path: Any) -> Iterator[Any]:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    sessions = sessionmaker(bind=engine, class_=Session, expire_on_commit=False)
    gateway = FakeGateway(sessions)
    app = FastAPI()
    app.state.gateway = gateway
    app.include_router(router)

    def override_db() -> Iterator[Session]:
        with sessions() as session:
            yield session

    app.dependency_overrides[get_db] = override_db
    with TestClient(app, raise_server_exceptions=False) as client:
        yield SimpleNamespace(client=client, sessions=sessions, gateway=gateway)
    engine.dispose()


def agent_payload(**updates: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "id": "agent",
        "revision": 1,
        "input_schema": OBJECT_SCHEMA,
        "output_schema": OBJECT_SCHEMA,
        "tool_allowlist": [],
        "resource_limits": {
            "estimated_cost_usd": 0.01,
            "max_wall_clock_s": 60,
            "model": "mock",
            "tokens_in": 10,
            "tokens_out": 20,
        },
    }
    payload.update(updates)
    return payload


def workflow_payload(**updates: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "id": "workflow",
        "name": "workflow",
        "nodes": [{"id": "work", "agent": "agent@1"}],
        "limits": {"max_cost_usd": 2.5, "max_wall_clock_s": 90000},
    }
    payload.update(updates)
    return payload


def register_agent(
    env: Any,
    *,
    headers: dict[str, str] = AUTHOR_A,
    key: str | None = None,
    **updates: Any,
) -> Any:
    request_headers = dict(headers)
    if key is not None:
        request_headers["Idempotency-Key"] = key
    return env.client.post(
        "/v1/agents", headers=request_headers, json=agent_payload(**updates)
    )


def register_workflow(
    env: Any,
    *,
    headers: dict[str, str] = AUTHOR_A,
    key: str | None = None,
    **updates: Any,
) -> Any:
    request_headers = dict(headers)
    if key is not None:
        request_headers["Idempotency-Key"] = key
    return env.client.post(
        "/v1/workflows", headers=request_headers, json=workflow_payload(**updates)
    )


def create_workflow(
    env: Any, *, headers: dict[str, str] = AUTHOR_A, workflow_id: str = "workflow"
) -> None:
    agent = register_agent(env, headers=headers)
    assert agent.status_code in {200, 201}, agent.text
    workflow = register_workflow(env, headers=headers, id=workflow_id, name=workflow_id)
    assert workflow.status_code in {200, 201}, workflow.text


def launch(
    env: Any,
    *,
    headers: dict[str, str] = AUTHOR_A,
    workflow_id: str = "workflow",
    key: str | None = None,
    **extra: Any,
) -> Any:
    request_headers = dict(headers)
    if key is not None:
        request_headers["Idempotency-Key"] = key
    return env.client.post(
        "/v1/runs",
        headers=request_headers,
        json={"workflow_id": workflow_id, "revision": 1, **extra},
    )


def assert_error(response: Any, status: int, code: str) -> None:
    assert response.status_code == status, response.text
    body = response.json()
    assert set(body) == {"detail"}
    assert body["detail"]["code"] == code
    assert isinstance(body["detail"]["message"], str)
    assert "details" in body["detail"]


def assert_request_validation(response: Any) -> None:
    assert_error(response, 422, "request_validation_failed")
    assert isinstance(response.json()["detail"]["details"], list)


BODY_ROUTES = [
    "/v1/agents",
    "/v1/workflows",
    "/v1/runs",
    "/v1/runs/run-id/decisions",
    "/v1/runs/run-id/reconcile",
    "/v1/runs/run-id/rerun",
]


@pytest.mark.parametrize("path", BODY_ROUTES)
def test_malformed_json_has_structured_validation_error(env: Any, path: str) -> None:
    response = env.client.post(
        path,
        headers={**AUTHOR_A, "Content-Type": "application/json"},
        content=b'{"id":',
    )
    assert_request_validation(response)


@pytest.mark.parametrize("path", BODY_ROUTES)
@pytest.mark.parametrize("payload", [None, [], "scalar"], ids=["null", "array", "scalar"])
def test_non_object_json_body_is_rejected(env: Any, path: str, payload: Any) -> None:
    response = env.client.post(
        path,
        headers={**AUTHOR_A, "Content-Type": "application/json"},
        content=json.dumps(payload),
    )
    assert_request_validation(response)


@pytest.mark.parametrize(
    ("path", "payload"),
    [
        ("/v1/agents", agent_payload(unexpected=True)),
        ("/v1/agents", agent_payload(resource_limits={"unexpected": True})),
        ("/v1/workflows", workflow_payload(unexpected=True)),
        (
            "/v1/workflows",
            workflow_payload(nodes=[{"id": "work", "agent": "agent@1", "unexpected": True}]),
        ),
        ("/v1/runs", {"workflow_id": "workflow", "revision": 1, "unexpected": True}),
        (
            "/v1/runs/run-id/decisions",
            {"artifact_revision": "artifact", "decision": "approve", "unexpected": True},
        ),
        (
            "/v1/runs/run-id/reconcile",
            {
                "effect_key": "effect",
                "resolution": "confirmed",
                "evidence": "receipt",
                "unexpected": True,
            },
        ),
        ("/v1/runs/run-id/rerun", {"inputs": {}, "unexpected": True}),
    ],
)
def test_unknown_fields_are_rejected_at_every_object_boundary(
    env: Any, path: str, payload: dict[str, Any]
) -> None:
    response = env.client.post(path, headers=AUTHOR_A, json=payload)
    assert_request_validation(response)


@pytest.mark.parametrize(
    ("path", "payload"),
    [
        ("/v1/agents", agent_payload(id=None)),
        ("/v1/agents", agent_payload(revision=[])),
        ("/v1/agents", agent_payload(resource_limits=[])),
        ("/v1/workflows", workflow_payload(name=None)),
        ("/v1/workflows", workflow_payload(nodes={})),
        ("/v1/workflows", workflow_payload(limits=[])),
        ("/v1/runs", {"workflow_id": None, "revision": 1}),
        ("/v1/runs", {"workflow_id": "workflow", "revision": []}),
        ("/v1/runs", {"workflow_id": "workflow", "revision": 1, "inputs": []}),
        ("/v1/runs/run-id/decisions", {"artifact_revision": None, "decision": "approve"}),
        ("/v1/runs/run-id/decisions", {"artifact_revision": [], "decision": "approve"}),
        ("/v1/runs/run-id/reconcile", {"effect_key": None, "resolution": "confirmed"}),
        ("/v1/runs/run-id/reconcile", {"effect_key": "effect", "resolution": None}),
        ("/v1/runs/run-id/rerun", {"inputs": []}),
        ("/v1/runs/run-id/rerun", {"idempotency_key": []}),
    ],
)
def test_null_and_wrong_type_fields_are_rejected(
    env: Any, path: str, payload: dict[str, Any]
) -> None:
    response = env.client.post(path, headers=AUTHOR_A, json=payload)
    assert_request_validation(response)


@pytest.mark.parametrize(
    "query",
    [
        "/v1/runs?limit=0",
        "/v1/runs?limit=1001",
        "/v1/runs?limit=wrong",
        "/v1/runs?offset=-1",
        "/v1/runs?offset=wrong",
        "/v1/runs/run-id/events?after_seq=-1",
        "/v1/runs/run-id/events?after_seq=wrong",
        "/v1/runs/run-id/events?limit=0",
        "/v1/runs/run-id/events?limit=1001",
        "/v1/runs/run-id/events?limit=wrong",
    ],
)
def test_invalid_query_bounds_and_types_are_rejected(env: Any, query: str) -> None:
    response = env.client.get(query, headers=AUTHOR_A)
    assert_request_validation(response)


def test_inclusive_query_boundaries_are_accepted(env: Any) -> None:
    create_workflow(env)
    launched = launch(env)
    assert launched.status_code == 202, launched.text
    run_id = launched.json()["run_id"]

    for query in (
        "/v1/runs?limit=1&offset=0",
        "/v1/runs?limit=1000&offset=0",
        f"/v1/runs/{run_id}/events?after_seq=0&limit=1",
        f"/v1/runs/{run_id}/events?after_seq=0&limit=1000",
    ):
        response = env.client.get(query, headers=AUTHOR_A)
        assert response.status_code == 200, response.text


@pytest.mark.xfail(
    reason="BUG-005: public schemas accept whitespace-only identifiers instead of returning 422",
    strict=True,
)
@pytest.mark.parametrize(
    ("path", "payload"),
    [
        ("/v1/agents", agent_payload(id=" \t ")),
        ("/v1/workflows", workflow_payload(name=" \t ")),
        ("/v1/workflows", workflow_payload(id=" \t ")),
        ("/v1/workflows", workflow_payload(nodes=[{"id": " \t ", "agent": "agent@1"}])),
        ("/v1/runs", {"workflow_id": " \t ", "revision": 1}),
        ("/v1/runs/run-id/decisions", {"artifact_revision": " \t ", "decision": "approve"}),
        ("/v1/runs/run-id/reconcile", {"effect_key": " \t ", "resolution": "confirmed"}),
    ],
)
def test_blank_public_identifiers_are_rejected(
    env: Any, path: str, payload: dict[str, Any]
) -> None:
    response = env.client.post(path, headers=AUTHOR_A, json=payload)
    assert_request_validation(response)


@pytest.mark.xfail(
    reason="BUG-005: infinite resource values pass public schema and control validation",
    strict=True,
)
@pytest.mark.parametrize(
    ("path", "payload"),
    [
        (
            "/v1/agents",
            agent_payload(
                resource_limits={
                    "estimated_cost_usd": float("inf"),
                    "max_wall_clock_s": 60,
                }
            ),
        ),
        (
            "/v1/workflows",
            workflow_payload(
                limits={"max_cost_usd": float("inf"), "max_wall_clock_s": 90000}
            ),
        ),
    ],
    ids=["agent-estimated-cost", "workflow-max-cost"],
)
def test_nonfinite_resource_values_are_rejected(
    env: Any, path: str, payload: dict[str, Any]
) -> None:
    response = env.client.post(
        path,
        headers={**AUTHOR_A, "Content-Type": "application/json"},
        content=json.dumps(payload),
    )
    assert_request_validation(response)


@pytest.mark.parametrize(
    ("method", "path", "headers", "payload"),
    [
        ("GET", "/v1/runs/run-id", OPERATOR_B, None),
        ("GET", "/v1/runs/run-id/events", OPERATOR_B, None),
        (
            "POST",
            "/v1/runs/run-id/decisions",
            REVIEWER_B,
            {"artifact_revision": "artifact", "decision": "approve"},
        ),
        ("POST", "/v1/runs/run-id/cancel", OPERATOR_B, None),
        (
            "POST",
            "/v1/runs/run-id/reconcile",
            OPERATOR_B,
            {"effect_key": "effect", "resolution": "abandoned", "reason": "stop"},
        ),
        ("POST", "/v1/runs/run-id/rerun", OPERATOR_B, {"inputs": {}}),
    ],
)
def test_cross_tenant_reads_and_mutations_return_404_without_side_effects(
    env: Any,
    method: str,
    path: str,
    headers: dict[str, str],
    payload: dict[str, Any] | None,
) -> None:
    create_workflow(env)
    launched = launch(env)
    run_id = launched.json()["run_id"]
    path = path.replace("run-id", run_id)

    response = env.client.request(method, path, headers=headers, json=payload)

    assert_error(response, 404, "run_not_found")
    assert env.gateway.start_calls == [run_id]
    assert env.gateway.decide_calls == []
    assert env.gateway.cancel_calls == []
    assert env.gateway.reconcile_calls == []
    with env.sessions() as session:
        assert session.scalar(select(func.count(Run.run_id))) == 1
        assert session.get(Run, run_id).status == "queued"


@pytest.mark.xfail(
    reason="BUG-008: rerun checks role before tenant lookup and violates the required cross-tenant 404 contract with 403",
    strict=True,
)
def test_cross_tenant_rerun_wrong_role_still_returns_404(env: Any) -> None:
    create_workflow(env)
    run_id = launch(env).json()["run_id"]

    response = env.client.post(
        f"/v1/runs/{run_id}/rerun", headers=REVIEWER_B, json={"inputs": {}}
    )

    assert_error(response, 404, "run_not_found")


def test_same_tenant_rerun_still_requires_operator_role(env: Any) -> None:
    create_workflow(env)
    run_id = launch(env).json()["run_id"]

    response = env.client.post(
        f"/v1/runs/{run_id}/rerun", headers=REVIEWER_A, json={"inputs": {}}
    )

    assert_error(response, 403, "forbidden")
    with env.sessions() as session:
        assert session.scalar(select(func.count(Run.run_id))) == 1


def test_direct_create_cannot_use_another_tenants_parent(env: Any) -> None:
    create_workflow(env, headers=AUTHOR_A)
    parent_id = launch(env, headers=AUTHOR_A).json()["run_id"]
    create_workflow(env, headers=AUTHOR_B)

    response = launch(env, headers=AUTHOR_B, parent_run_id=parent_id)

    assert_error(response, 404, "run_not_found")
    with env.sessions() as session:
        assert session.scalar(
            select(func.count(Run.run_id)).where(Run.tenant_id == "tenant-b")
        ) == 0


@pytest.mark.xfail(
    reason="BUG-009: direct run creation links to an active parent instead of requiring a terminal parent",
    strict=True,
)
def test_direct_create_rejects_active_parent(env: Any) -> None:
    create_workflow(env)
    parent_id = launch(env).json()["run_id"]

    response = launch(env, parent_run_id=parent_id)

    assert_error(response, 409, "invalid_run_state")
    assert env.gateway.start_calls == [parent_id]
    with env.sessions() as session:
        assert session.scalar(select(func.count(Run.run_id))) == 1


def test_direct_create_accepts_terminal_parent_and_preserves_link(env: Any) -> None:
    create_workflow(env)
    parent_id = launch(env).json()["run_id"]
    with env.sessions() as session:
        parent = session.get(Run, parent_id)
        parent.status = "succeeded"
        parent.finished_at = datetime.now(timezone.utc)
        session.commit()

    response = launch(env, parent_run_id=parent_id, inputs={"fresh": True})

    assert response.status_code == 202, response.text
    assert response.json()["parent_run_id"] == parent_id
    assert response.json()["run_id"] != parent_id
    with env.sessions() as session:
        child = session.get(Run, response.json()["run_id"])
        assert child.parent_run_id == parent_id
        assert child.inputs == {"fresh": True}


def test_same_idempotency_key_is_independent_across_tenants(env: Any) -> None:
    first = register_agent(env, headers=AUTHOR_A, key="shared-key")
    second = register_agent(env, headers=AUTHOR_B, key="shared-key")

    assert first.status_code == second.status_code == 201
    with env.sessions() as session:
        records = list(session.scalars(select(IdempotencyRecord)))
        assert {(row.tenant_id, row.operation, row.key) for row in records} == {
            ("tenant-a", "agent.register", "shared-key"),
            ("tenant-b", "agent.register", "shared-key"),
        }


def test_same_idempotency_key_is_independent_across_registration_operations(
    env: Any,
) -> None:
    agent = register_agent(env, key="shared-key")
    workflow = register_workflow(env, key="shared-key")

    assert agent.status_code == workflow.status_code == 201
    with env.sessions() as session:
        operations = set(
            session.scalars(
                select(IdempotencyRecord.operation).where(
                    IdempotencyRecord.key == "shared-key"
                )
            )
        )
        assert operations == {"agent.register", "workflow.register"}


def test_create_and_rerun_shared_key_conflicts_without_second_run(env: Any) -> None:
    create_workflow(env)
    original = launch(env, key="shared-launch-key")
    assert original.status_code == 202, original.text
    original_id = original.json()["run_id"]
    with env.sessions() as session:
        run = session.get(Run, original_id)
        run.status = "succeeded"
        run.finished_at = datetime.now(timezone.utc)
        session.commit()

    rerun = env.client.post(
        f"/v1/runs/{original_id}/rerun",
        headers={**OPERATOR_A, "Idempotency-Key": "shared-launch-key"},
        json={"inputs": {"fresh": True}},
    )

    assert_error(rerun, 409, "idempotency_conflict")
    assert env.gateway.start_calls == [original_id]
    with env.sessions() as session:
        assert session.scalar(select(func.count(Run.run_id))) == 1


def test_128_character_idempotency_key_is_accepted(env: Any) -> None:
    response = register_agent(env, key="k" * 128)
    assert response.status_code == 201, response.text


def test_129_character_header_idempotency_key_is_rejected(env: Any) -> None:
    response = register_agent(env, key="k" * 129)
    assert_error(response, 422, "invalid_idempotency_key")
    with env.sessions() as session:
        assert session.scalar(select(func.count(IdempotencyRecord.id))) == 0


@pytest.mark.xfail(
    reason="BUG-011: whitespace-only body idempotency keys satisfy min_length and are persisted",
    strict=True,
)
def test_whitespace_only_idempotency_key_is_rejected(env: Any) -> None:
    create_workflow(env)
    response = env.client.post(
        "/v1/runs",
        headers=AUTHOR_A,
        json={
            "workflow_id": "workflow",
            "revision": 1,
            "idempotency_key": " \t ",
        },
    )
    assert_request_validation(response)
    with env.sessions() as session:
        assert session.scalar(select(func.count(IdempotencyRecord.id))) == 0
        assert session.scalar(select(func.count(Run.run_id))) == 0
