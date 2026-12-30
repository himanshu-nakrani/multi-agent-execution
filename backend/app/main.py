"""FastAPI composition root.

``local`` is the explicit development/test adapter.  Set
``EXECUTION_BACKEND=temporal`` and run ``app.worker`` for the Temporal path.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from .config import settings
from .contracts import ExecutionGateway
from .db import SessionLocal, get_db, init_db
from .routes import router


def _error_content(exc: HTTPException) -> dict[str, Any]:
    if isinstance(exc.detail, dict) and {"code", "message"}.issubset(exc.detail):
        return {"detail": exc.detail}
    return {
        "detail": {
            "code": "http_error",
            "message": str(exc.detail),
            "details": None,
        }
    }


def create_app(gateway: ExecutionGateway | None = None) -> FastAPI:
    init_db()
    if gateway is None:
        if settings.execution_backend == "temporal":
            from .temporal import TemporalGateway

            gateway = TemporalGateway()
        elif settings.execution_backend == "local":
            from .execution import LocalEngine

            gateway = LocalEngine(session_factory=SessionLocal)
        else:
            raise RuntimeError(f"Unknown EXECUTION_BACKEND: {settings.execution_backend}")

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        gateway.recover()
        try:
            yield
        finally:
            close = getattr(gateway, "close", None)
            if close is not None:
                close()

    app = FastAPI(
        title="Multi-Agent Execution",
        version="0.1.0",
        description="Versioned DAG execution with approvals and explicit effect reconciliation.",
        lifespan=lifespan,
    )
    app.state.gateway = gateway
    app.state.session_factory = SessionLocal
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["http://localhost:3000", "http://127.0.0.1:3000"],
        allow_credentials=False,
        allow_methods=["*"],
        allow_headers=["Authorization", "Content-Type", "Idempotency-Key"],
    )
    app.include_router(router)

    @app.get("/health", tags=["system"])
    def health() -> dict[str, str]:
        return {"status": "ok", "execution_backend": settings.execution_backend}

    @app.exception_handler(HTTPException)
    async def http_error(_: Request, exc: HTTPException) -> JSONResponse:
        return JSONResponse(status_code=exc.status_code, content=_error_content(exc))

    @app.exception_handler(RequestValidationError)
    async def validation_error(_: Request, exc: RequestValidationError) -> JSONResponse:
        return JSONResponse(
            status_code=422,
            content={
                "detail": {
                    "code": "validation_error",
                    "message": "Request validation failed",
                    "details": exc.errors(),
                }
            },
        )

    return app


app = create_app()
