"""Content-addressed JSON artifact storage for the local execution adapter."""

from __future__ import annotations

import hashlib
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import quote, unquote

from .contracts import canonical_json


@dataclass(frozen=True)
class ArtifactRef:
    ref: str
    hash: str
    size: int


class ArtifactStore:
    """Write immutable JSON values below a tenant-scoped artifact root."""

    def __init__(self, root: str | Path):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def write(
        self,
        value: Any,
        *,
        tenant_id: str,
        run_id: str,
        node_id: str,
        ordinal: int,
        kind: str,
    ) -> ArtifactRef:
        if not kind or not kind.replace("_", "").isalnum():
            raise ValueError("artifact kind must be alphanumeric")
        data = canonical_json(value).encode("utf-8")
        digest = hashlib.sha256(data).hexdigest()
        relative = Path(
            quote(tenant_id, safe=""),
            quote(run_id, safe=""),
            quote(node_id, safe=""),
            str(ordinal),
            f"{kind}-{digest}.json",
        )
        destination = self.root / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        temporary_name: str | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="wb", dir=destination.parent, delete=False
            ) as temporary:
                temporary.write(data)
                temporary_name = temporary.name
            os.replace(temporary_name, destination)
        finally:
            if temporary_name and os.path.exists(temporary_name):
                os.unlink(temporary_name)
        return ArtifactRef(
            ref=f"artifact:///{relative.as_posix()}", hash=digest, size=len(data)
        )

    def read(self, reference: str) -> Any:
        prefix = "artifact:///"
        if not reference.startswith(prefix):
            raise ValueError("unsupported artifact reference")
        relative = Path(unquote(reference.removeprefix(prefix)))
        if relative.is_absolute() or ".." in relative.parts:
            raise ValueError("invalid artifact reference")
        candidate = (self.root / relative).resolve()
        if self.root.resolve() not in candidate.parents:
            raise ValueError("artifact reference escapes the artifact root")
        import json

        with candidate.open("r", encoding="utf-8") as stream:
            return json.load(stream)


def write_artifact(root: str | Path, value: Any, **identity: Any) -> ArtifactRef:
    """Functional convenience wrapper used by small adapters and tests."""

    return ArtifactStore(root).write(value, **identity)
