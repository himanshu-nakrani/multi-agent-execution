from __future__ import annotations

import copy
from pathlib import Path
import threading
from typing import Any

import pytest
from pydantic import ValidationError

from app.activities import (
    ActivityError,
    AttemptCancelled,
    InputValidationError,
    MockADKActivity,
    MockActivityFailure,
    OutputValidationError,
    ToolNotAllowed,
)
from app.artifacts import ArtifactStore
from app.contracts import hash_value
from app.schemas import (
    AgentRegistration,
    ResourceLimits,
    RunCreation,
    WorkflowLimits,
    WorkflowRegistration,
)


INPUT_SCHEMA = {
    "type": "object",
    "properties": {"topic": {"type": "string"}},
    "required": ["topic"],
    "additionalProperties": False,
}
OUTPUT_SCHEMA = {
    "type": "object",
    "properties": {"value": {"type": "string"}},
    "required": ["value"],
    "additionalProperties": False,
}
_DEFAULT_MANIFEST = object()


def _agent(
    *,
    policy: dict[str, Any] | None = None,
    input_schema: Any = INPUT_SCHEMA,
    output_schema: Any = OUTPUT_SCHEMA,
    allowlist: list[str] | None = None,
    limits: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "input_schema": copy.deepcopy(input_schema),
        "output_schema": copy.deepcopy(output_schema),
        "tool_allowlist": list(allowlist or []),
        "resource_limits": copy.deepcopy(
            {
                "estimated_cost_usd": 0.01,
                "model": "limits-model",
                "tokens_in": 10,
                "tokens_out": 5,
            }
            if limits is None
            else limits
        ),
        "model_policy": copy.deepcopy(policy or {}),
    }


def _execute(
    store: ArtifactStore,
    resolved_agent: dict[str, Any],
    manifest: Any = _DEFAULT_MANIFEST,
    **overrides: Any,
) -> Any:
    if manifest is _DEFAULT_MANIFEST:
        manifest = {"topic": "durable"}
    arguments = {
        "tenant_id": "tenant-a",
        "run_id": "run-a",
        "node_id": "node-a",
        "ordinal": 1,
        "artifact_store": store,
    }
    arguments.update(overrides)
    return MockADKActivity().execute(resolved_agent, manifest, **arguments)


def _files(root: Path) -> list[Path]:
    return [path for path in root.rglob("*") if path.is_file()]


@pytest.mark.parametrize("source", ["requested", "declared"])
def test_tool_outside_pinned_allowlist_is_rejected_before_output_write(
    tmp_path: Path, source: str
) -> None:
    # Arrange
    root = tmp_path / "artifacts"
    store = ArtifactStore(root)
    resolved = _agent(
        policy={"requested_tools": ["forbidden"] if source == "requested" else []},
        allowlist=["allowed"],
    )
    declared = ["forbidden"] if source == "declared" else []

    # Act/Assert
    with pytest.raises(ToolNotAllowed) as caught:
        _execute(store, resolved, declared_tools=declared)
    assert caught.value.error_class == "tool_not_allowed"
    assert _files(root) == []


def test_requested_string_and_declared_tools_may_use_pinned_allowlist(
    tmp_path: Path,
) -> None:
    # Arrange
    store = ArtifactStore(tmp_path / "artifacts")
    resolved = _agent(
        policy={"requested_tools": "search", "output": {"value": "ok"}},
        allowlist=["search", "publish"],
    )

    # Act
    result = _execute(store, resolved, declared_tools=["publish"])

    # Assert
    assert result.output == {"value": "ok"}
    assert store.read(result.output_ref) == {"value": "ok"}


@pytest.mark.parametrize(
    ("input_schema", "manifest"),
    [
        (INPUT_SCHEMA, {"topic": 7}),
        ({"type": "not-a-json-schema-type"}, {"topic": "durable"}),
    ],
)
def test_invalid_input_schema_or_manifest_is_rejected_without_output(
    tmp_path: Path, input_schema: Any, manifest: Any
) -> None:
    # Arrange
    root = tmp_path / "artifacts"
    store = ArtifactStore(root)
    resolved = _agent(input_schema=input_schema)

    # Act/Assert
    with pytest.raises(InputValidationError) as caught:
        _execute(store, resolved, manifest)
    assert caught.value.error_class == "input_schema_invalid"
    assert _files(root) == []


@pytest.mark.parametrize(
    ("output_schema", "policy"),
    [
        (False, {}),
        ({"type": "not-a-json-schema-type"}, {"output": {"value": "ok"}}),
        (OUTPUT_SCHEMA, {"output": {"value": 7}}),
    ],
)
def test_invalid_output_schema_or_example_is_rejected_without_checkpoint(
    tmp_path: Path, output_schema: Any, policy: dict[str, Any]
) -> None:
    # Arrange
    root = tmp_path / "artifacts"
    store = ArtifactStore(root)
    resolved = _agent(output_schema=output_schema, policy=policy)

    # Act/Assert
    with pytest.raises(OutputValidationError) as caught:
        _execute(store, resolved)
    assert caught.value.error_class == "output_schema_invalid"
    assert _files(root) == []


@pytest.mark.parametrize(
    ("schema", "expected"),
    [
        ({"const": {"nested": [1, "✓"]}}, {"nested": [1, "✓"]}),
        ({"default": "fallback"}, "fallback"),
        ({"enum": ["first", "second"]}, "first"),
        (
            {"oneOf": [{"type": "integer", "minimum": 3}, {"type": "string"}]},
            3,
        ),
        ({"anyOf": [{"type": "boolean"}, {"type": "null"}]}, True),
        (
            {
                "allOf": [
                    {
                        "type": "object",
                        "properties": {"value": {"type": "string"}},
                        "required": ["value"],
                    },
                    {"properties": {"value": {"minLength": 2}}},
                ]
            },
            {"value": "vv"},
        ),
        (
            {
                "type": "object",
                "properties": {
                    "name": {"type": "string"},
                    "count": {"type": "integer", "minimum": 2},
                },
                "required": ["name"],
                "additionalProperties": False,
            },
            {"name": "name", "count": 2},
        ),
        (
            {"type": "array", "items": {"type": "string", "minLength": 2}, "minItems": 2},
            ["vv", "vv"],
        ),
        ({"type": ["null", "string"], "minLength": 3}, "vvv"),
        (
            {"type": "object", "additionalProperties": {"type": "integer", "minimum": 4}},
            {"value": 4},
        ),
        ({"type": "number", "minimum": 0.5}, 0.5),
        ({"type": "boolean"}, True),
        ({"type": "null"}, None),
    ],
)
def test_schema_examples_are_deterministic_valid_and_checkpointed(
    tmp_path: Path, schema: Any, expected: Any
) -> None:
    # Arrange
    store = ArtifactStore(tmp_path / "artifacts")
    resolved = _agent(output_schema=schema)

    # Act
    first = _execute(store, resolved)
    second = _execute(store, resolved)

    # Assert
    assert first.output == second.output == expected
    assert first.output_ref == second.output_ref
    assert store.read(first.output_ref) == expected


@pytest.mark.parametrize("source", ["policy", "schema"])
def test_generated_output_is_deep_copied_from_policy_and_schema(
    tmp_path: Path, source: str
) -> None:
    # Arrange
    store = ArtifactStore(tmp_path / "artifacts")
    original = {"nested": {"items": []}}
    if source == "policy":
        resolved = _agent(policy={"output": original}, output_schema={})
    else:
        resolved = _agent(output_schema={"const": original})

    # Act
    first = _execute(store, resolved)
    first.output["nested"]["items"].append("caller mutation")
    second = _execute(store, resolved)

    # Assert
    assert store.read(first.output_ref) == original
    assert second.output == original
    assert second.output is not first.output
    if source == "policy":
        assert resolved["model_policy"]["output"] == original
    else:
        assert resolved["output_schema"]["const"] == original


def test_already_signalled_cancellation_interrupts_activity_without_output(
    tmp_path: Path,
) -> None:
    # Arrange
    root = tmp_path / "artifacts"
    store = ArtifactStore(root)
    resolved = _agent(policy={"latency_s": 60})
    cancel_event = threading.Event()
    cancel_event.set()

    # Act/Assert
    with pytest.raises(AttemptCancelled) as caught:
        _execute(store, resolved, cancel_event=cancel_event)
    assert caught.value.error_class == "cancelled"
    assert _files(root) == []


@pytest.mark.parametrize("failure", [True, "injected activity failure"])
def test_injected_failure_has_stable_error_and_no_output(
    tmp_path: Path, failure: bool | str
) -> None:
    # Arrange
    root = tmp_path / "artifacts"
    store = ArtifactStore(root)
    resolved = _agent(policy={"fail": failure})

    # Act/Assert
    with pytest.raises(MockActivityFailure) as caught:
        _execute(store, resolved)
    assert caught.value.error_class == "mock_failure"
    if isinstance(failure, str):
        assert str(caught.value) == failure
    assert _files(root) == []


def test_negative_latency_is_an_invalid_policy_without_output(tmp_path: Path) -> None:
    # Arrange
    root = tmp_path / "artifacts"
    store = ArtifactStore(root)
    resolved = _agent(policy={"latency_s": -0.01})

    # Act/Assert
    with pytest.raises(ActivityError) as caught:
        _execute(store, resolved)
    assert caught.value.error_class == "invalid_policy"
    assert _files(root) == []


@pytest.mark.parametrize(
    ("policy", "limits", "expected"),
    [
        (
            {"model": "policy-model", "actual_cost_usd": 0},
            {
                "estimated_cost_usd": 0.25,
                "model": "limits-model",
                "tokens_in": 11,
                "tokens_out": 7,
            },
            (0.25, 0, "policy-model", 11, 7),
        ),
        (
            {},
            {
                "estimated_cost_usd": 0.25,
                "model": "limits-model",
                "tokens_in": 11,
                "tokens_out": 7,
            },
            (0.25, 0.25, "limits-model", 11, 7),
        ),
        ({}, {}, (0, 0, "mock", 0, 0)),
    ],
)
def test_activity_result_metadata_and_cost_boundaries(
    tmp_path: Path,
    policy: dict[str, Any],
    limits: dict[str, Any],
    expected: tuple[float, float, str, int, int],
) -> None:
    # Arrange
    store = ArtifactStore(tmp_path / "artifacts")
    resolved = _agent(policy=policy, limits=limits)

    # Act
    result = _execute(store, resolved)

    # Assert
    reserved, actual, model, tokens_in, tokens_out = expected
    assert result.reserved_usd == pytest.approx(reserved)
    assert result.actual_usd == pytest.approx(actual)
    assert result.model == model
    assert (result.tokens_in, result.tokens_out) == (tokens_in, tokens_out)
    assert result.output_hash == hash_value(result.output)
    assert store.read(result.output_ref) == result.output
    assert result.output_ref.startswith("artifact:///")


@pytest.mark.xfail(
    strict=True,
    reason=(
        "BUG-004: MockADKActivity accepts negative and non-finite actual costs "
        "after writing the output artifact"
    ),
)
@pytest.mark.parametrize("actual", [-0.01, float("inf"), float("-inf"), float("nan")])
def test_invalid_actual_cost_is_rejected_before_artifact_commit(
    tmp_path: Path, actual: float
) -> None:
    # Arrange
    root = tmp_path / "artifacts"
    store = ArtifactStore(root)
    resolved = _agent(policy={"actual_cost_usd": actual})

    # Act/Assert
    with pytest.raises((ActivityError, ValueError)):
        _execute(store, resolved)
    assert _files(root) == []


@pytest.mark.xfail(
    strict=True,
    reason="BUG-005: public schemas accept whitespace-only agent, workflow, and node identifiers",
)
@pytest.mark.parametrize(
    ("model", "payload"),
    [
        (AgentRegistration, {"id": "   "}),
        (WorkflowRegistration, {"name": "\t", "nodes": [{"id": "node"}]}),
        (
            WorkflowRegistration,
            {"name": "workflow", "id": " ", "nodes": [{"id": "node"}]},
        ),
        (WorkflowRegistration, {"name": "workflow", "nodes": [{"id": " "}]}),
        (RunCreation, {"workflow_id": " ", "revision": 1}),
    ],
)
def test_blank_public_identifiers_receive_validation_errors(
    model: type[Any], payload: dict[str, Any]
) -> None:
    # Arrange/Act/Assert
    with pytest.raises(ValidationError):
        model.model_validate(payload)


@pytest.mark.xfail(
    strict=True,
    reason="BUG-005: public resource schemas accept positive infinite cost limits",
)
@pytest.mark.parametrize(
    ("model", "payload"),
    [
        (ResourceLimits, {"estimated_cost_usd": float("inf")}),
        (WorkflowLimits, {"max_cost_usd": float("inf")}),
    ],
)
def test_non_finite_public_resource_limits_receive_validation_errors(
    model: type[Any], payload: dict[str, Any]
) -> None:
    # Arrange/Act/Assert
    with pytest.raises(ValidationError):
        model.model_validate(payload)
