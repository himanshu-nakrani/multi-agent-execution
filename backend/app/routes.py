"""FastAPI control-plane routes."""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, Depends, Header, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute
from sqlalchemy.orm import Session

from .control import ControlPlane
from .db import get_db
from .errors import api_error
from .schemas import (
    AgentRegistration,
    DecisionCreation,
    ReconciliationCreation,
    RerunCreation,
    RunCreation,
    WorkflowRegistration,
)
from .security import CurrentIdentity


class StructuredAPIRoute(APIRoute):
    """Keep request-schema failures in the public error envelope as well."""

    def get_route_handler(self) -> Any:
        original = super().get_route_handler()

        async def handler(request: Request) -> Any:
            try:
                return await original(request)
            except RequestValidationError as exc:
                raise api_error(
                    422,
                    "request_validation_failed",
                    "Request validation failed",
                    jsonable_encoder(exc.errors()),
                ) from exc

        return handler


router = APIRouter(route_class=StructuredAPIRoute, tags=["control-plane"])


def get_control_plane(
    request: Request, session: Annotated[Session, Depends(get_db)]
) -> ControlPlane:
    return ControlPlane(session, getattr(request.app.state, "gateway", None))


ControlDependency = Annotated[ControlPlane, Depends(get_control_plane)]
IdempotencyHeader = Annotated[str | None, Header()]


def _response(result: tuple[int, dict[str, Any]]) -> JSONResponse:
    status, body = result
    return JSONResponse(status_code=status, content=body)


@router.post("/v1/agents")
def register_agent(
    payload: AgentRegistration,
    identity: CurrentIdentity,
    control: ControlDependency,
    idempotency_key: IdempotencyHeader = None,
) -> JSONResponse:
    return _response(control.register_agent(identity, payload, idempotency_key))


@router.get("/v1/agents")
def list_agents(identity: CurrentIdentity, control: ControlDependency) -> list[dict[str, Any]]:
    return control.list_agents(identity)


@router.get("/v1/agents/{agent_id}")
def get_agent(
    agent_id: str, identity: CurrentIdentity, control: ControlDependency
) -> dict[str, Any]:
    return control.get_agent(identity, agent_id)


@router.get("/v1/agents/{agent_id}/revisions/{revision}")
def get_agent_revision(
    agent_id: str,
    revision: int,
    identity: CurrentIdentity,
    control: ControlDependency,
) -> dict[str, Any]:
    return control.get_agent(identity, agent_id, revision)


@router.post("/v1/workflows")
def register_workflow(
    payload: WorkflowRegistration,
    identity: CurrentIdentity,
    control: ControlDependency,
    idempotency_key: IdempotencyHeader = None,
) -> JSONResponse:
    return _response(control.register_workflow(identity, payload, idempotency_key))


@router.get("/v1/workflows")
def list_workflows(
    identity: CurrentIdentity, control: ControlDependency
) -> list[dict[str, Any]]:
    return control.list_workflows(identity)


@router.get("/v1/workflows/{workflow_id}")
def get_workflow(
    workflow_id: str, identity: CurrentIdentity, control: ControlDependency
) -> dict[str, Any]:
    return control.get_workflow(identity, workflow_id)


@router.get("/v1/workflows/{workflow_id}/revisions/{revision}")
def get_workflow_revision(
    workflow_id: str,
    revision: int,
    identity: CurrentIdentity,
    control: ControlDependency,
) -> dict[str, Any]:
    return control.get_workflow(identity, workflow_id, revision)


@router.post("/v1/runs")
def create_run(
    payload: RunCreation,
    identity: CurrentIdentity,
    control: ControlDependency,
    idempotency_key: IdempotencyHeader = None,
) -> JSONResponse:
    return _response(control.create_run(identity, payload, idempotency_key))


@router.get("/v1/runs")
def list_runs(
    identity: CurrentIdentity,
    control: ControlDependency,
    status: str | None = None,
    limit: Annotated[int, Query(ge=1, le=1000)] = 100,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> list[dict[str, Any]]:
    return control.list_runs(identity, status, limit, offset)


@router.get("/v1/runs/{run_id}")
def inspect_run(
    run_id: str, identity: CurrentIdentity, control: ControlDependency
) -> dict[str, Any]:
    return control.inspect_run(identity, run_id)


@router.get("/v1/runs/{run_id}/events")
def list_events(
    run_id: str,
    identity: CurrentIdentity,
    control: ControlDependency,
    after_seq: Annotated[int, Query(ge=0)] = 0,
    limit: Annotated[int, Query(ge=1, le=1000)] = 500,
) -> list[dict[str, Any]]:
    return control.list_events(identity, run_id, after_seq, limit)


@router.post("/v1/runs/{run_id}/decisions")
def decide(
    run_id: str,
    payload: DecisionCreation,
    identity: CurrentIdentity,
    control: ControlDependency,
    idempotency_key: IdempotencyHeader = None,
) -> JSONResponse:
    return _response(control.decide(identity, run_id, payload, idempotency_key))


@router.post("/v1/runs/{run_id}/cancel")
def cancel(
    run_id: str,
    identity: CurrentIdentity,
    control: ControlDependency,
    idempotency_key: IdempotencyHeader = None,
) -> JSONResponse:
    return _response(control.cancel(identity, run_id, idempotency_key))


@router.post("/v1/runs/{run_id}/reconcile")
def reconcile(
    run_id: str,
    payload: ReconciliationCreation,
    identity: CurrentIdentity,
    control: ControlDependency,
    idempotency_key: IdempotencyHeader = None,
) -> JSONResponse:
    return _response(control.reconcile(identity, run_id, payload, idempotency_key))


@router.post("/v1/runs/{run_id}/rerun")
def rerun(
    run_id: str,
    payload: RerunCreation,
    identity: CurrentIdentity,
    control: ControlDependency,
    idempotency_key: IdempotencyHeader = None,
) -> JSONResponse:
    return _response(control.rerun(identity, run_id, payload, idempotency_key))
