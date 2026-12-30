"""Runtime configuration.

The local adapter is intentionally selective: it is useful for development and
 deterministic tests, while ``EXECUTION_BACKEND=temporal`` selects the Temporal
client path.  No configuration value is read from a run payload.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    database_url: str = os.getenv("DATABASE_URL", "sqlite:///./multi_agent.db")
    execution_backend: str = os.getenv("EXECUTION_BACKEND", "local")
    temporal_host: str = os.getenv("TEMPORAL_HOST", "localhost:7233")
    temporal_namespace: str = os.getenv("TEMPORAL_NAMESPACE", "default")
    temporal_task_queue: str = os.getenv("TEMPORAL_TASK_QUEUE", "multi-agent-execution")
    artifact_root: Path = Path(os.getenv("ARTIFACT_ROOT", "./artifacts"))
    approval_ttl_seconds: int = int(os.getenv("APPROVAL_TTL_SECONDS", "86400"))
    tenant_model_concurrency: int = int(os.getenv("TENANT_MODEL_CONCURRENCY", "4"))
    global_model_concurrency: int = int(os.getenv("GLOBAL_MODEL_CONCURRENCY", "6"))
    tenant_budget_usd: float = float(os.getenv("TENANT_BUDGET_USD", "100"))
    demo_auth: bool = os.getenv("DEMO_AUTH", "true").lower() == "true"


settings = Settings()
