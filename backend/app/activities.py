"""Deterministic ADK-like activities with schema and tool-policy enforcement."""

from __future__ import annotations

import copy
import threading
from dataclasses import dataclass
from typing import Any

from jsonschema import Draft202012Validator

from .artifacts import ArtifactStore


class ActivityError(Exception):
    error_class = "activity_failed"

    def __init__(self, message: str, *, error_class: str | None = None):
        super().__init__(message)
        if error_class:
            self.error_class = error_class


class ToolNotAllowed(ActivityError):
    error_class = "tool_not_allowed"


class OutputValidationError(ActivityError):
    error_class = "output_schema_invalid"


class InputValidationError(ActivityError):
    error_class = "input_schema_invalid"


class MockActivityFailure(ActivityError):
    error_class = "mock_failure"


class AttemptCancelled(ActivityError):
    error_class = "cancelled"


@dataclass(frozen=True)
class ActivityResult:
    output: Any
    output_ref: str
    output_hash: str
    reserved_usd: float
    actual_usd: float
    model: str
    tokens_in: int
    tokens_out: int


def _schema_example(schema: dict[str, Any], name: str = "value") -> Any:
    """Build a small deterministic instance; validation remains authoritative."""

    if not isinstance(schema, dict) or schema is True:
        return {}
    if schema is False:
        raise OutputValidationError("the output schema rejects every value")
    for keyword in ("const", "default"):
        if keyword in schema:
            return copy.deepcopy(schema[keyword])
    if schema.get("enum"):
        return copy.deepcopy(schema["enum"][0])
    for keyword in ("oneOf", "anyOf"):
        if schema.get(keyword):
            return _schema_example(schema[keyword][0], name)
    if schema.get("allOf"):
        merged: dict[str, Any] = {}
        for part in schema["allOf"]:
            if isinstance(part, dict):
                merged.update(part)
        return _schema_example(merged, name)

    raw_type = schema.get("type")
    if isinstance(raw_type, list):
        raw_type = next((item for item in raw_type if item != "null"), "null")
    if raw_type is None:
        raw_type = "object" if "properties" in schema else "string"
    if raw_type == "object":
        properties = schema.get("properties") or {}
        required = set(schema.get("required") or [])
        names = list(properties) or list(required)
        value = {
            key: _schema_example(properties.get(key, {}), key)
            for key in names
            if key in required or key in properties
        }
        additional = schema.get("additionalProperties")
        if not properties and isinstance(additional, dict):
            value[name] = _schema_example(additional, name)
        return value
    if raw_type == "array":
        count = int(schema.get("minItems", 0))
        return [_schema_example(schema.get("items") or {}, name) for _ in range(count)]
    if raw_type == "string":
        length = max(1, int(schema.get("minLength", 1)))
        return (name or "x")[:1] * length if length > 1 else (name or "x")
    if raw_type == "integer":
        return int(schema.get("minimum", 0))
    if raw_type == "number":
        return float(schema.get("minimum", 0))
    if raw_type == "boolean":
        return True
    if raw_type == "null":
        return None
    return {}


class MockADKActivity:
    """A deterministic activity boundary; no client payload alters pinned policy."""

    def execute(
        self,
        resolved_agent: dict[str, Any],
        input_manifest: dict[str, Any],
        *,
        tenant_id: str,
        run_id: str,
        node_id: str,
        ordinal: int,
        artifact_store: ArtifactStore,
        declared_tools: list[str] | None = None,
        cancel_event: threading.Event | None = None,
        input_schema: Any = None,
        output_schema: Any = None,
    ) -> ActivityResult:
        effective_input_schema = (
            resolved_agent.get("input_schema") if input_schema is None else input_schema
        )
        effective_output_schema = (
            resolved_agent.get("output_schema") if output_schema is None else output_schema
        )
        if effective_input_schema is None:
            effective_input_schema = {}
        if effective_output_schema is None:
            effective_output_schema = {}
        policy = resolved_agent.get("model_policy") or {}
        allowlist = set(resolved_agent.get("tool_allowlist") or [])
        requested = policy.get("requested_tools") or []
        if isinstance(requested, str):
            requested = [requested]
        for tool in [*requested, *(declared_tools or [])]:
            if tool not in allowlist:
                raise ToolNotAllowed(f"tool {tool!r} is not in the pinned allowlist")

        try:
            Draft202012Validator.check_schema(effective_input_schema)
            Draft202012Validator(effective_input_schema).validate(input_manifest)
        except Exception as exc:
            raise InputValidationError(f"activity input is invalid: {exc}") from exc

        latency = float(policy.get("latency_s", 0) or 0)
        if latency < 0:
            raise ActivityError("latency_s cannot be negative", error_class="invalid_policy")
        if latency and cancel_event is not None:
            if cancel_event.wait(latency):
                raise AttemptCancelled("attempt cancelled")
        elif latency:
            threading.Event().wait(latency)

        failure = policy.get("fail", False)
        if failure:
            raise MockActivityFailure(
                str(failure) if isinstance(failure, str) else "mock activity failure"
            )

        output = (
            copy.deepcopy(policy["output"])
            if "output" in policy
            else _schema_example(effective_output_schema)
        )
        try:
            Draft202012Validator.check_schema(effective_output_schema)
            Draft202012Validator(effective_output_schema).validate(output)
        except Exception as exc:
            raise OutputValidationError(f"activity output is invalid: {exc}") from exc

        artifact = artifact_store.write(
            output,
            tenant_id=tenant_id,
            run_id=run_id,
            node_id=node_id,
            ordinal=ordinal,
            kind="output",
        )
        limits = resolved_agent.get("resource_limits") or {}
        reserved = float(limits.get("estimated_cost_usd", 0) or 0)
        actual = float(policy.get("actual_cost_usd", reserved) or 0)
        return ActivityResult(
            output=output,
            output_ref=artifact.ref,
            output_hash=artifact.hash,
            reserved_usd=reserved,
            actual_usd=actual,
            model=str(policy.get("model") or limits.get("model") or "mock"),
            tokens_in=int(limits.get("tokens_in", 0) or 0),
            tokens_out=int(limits.get("tokens_out", 0) or 0),
        )

    __call__ = execute


MockActivity = MockADKActivity
