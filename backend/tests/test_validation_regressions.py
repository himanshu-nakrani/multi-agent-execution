from __future__ import annotations

from typing import Any

import pytest

from app.validation import GraphValidationError, validate_workflow


def _agent(
    agent_id: str = "agent",
    *,
    input_schema: dict[str, Any] | None = None,
    output_schema: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "id": agent_id,
        "revision": 1,
        "input_schema": input_schema or {},
        "output_schema": output_schema or {},
        "tool_allowlist": [],
        "resource_limits": {},
        "model_policy": {},
    }


def _node(
    node_id: str,
    *,
    agent: str = "agent@1",
    depends_on: list[str] | None = None,
) -> dict[str, Any]:
    return {
        "id": node_id,
        "type": "activity",
        "agent": agent,
        "depends_on": depends_on or [],
    }


def _graph(nodes: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "name": "validation-regression",
        "nodes": nodes,
        "limits": {"max_cost_usd": 1.0, "max_wall_clock_s": 60},
    }


def test_multi_node_unknown_dependency_returns_structured_issue() -> None:
    graph = _graph(
        [
            _node("first"),
            _node("second", depends_on=["first"]),
            _node("consumer", depends_on=["second", "missing"]),
        ]
    )

    with pytest.raises(GraphValidationError) as caught:
        validate_workflow(graph, [_agent()])

    assert {
        "node": "consumer",
        "field": "depends_on",
        "reason": "unknown_node",
        "dependency": "missing",
    } in caught.value.issues


def test_partially_overlapping_edge_types_are_rejected() -> None:
    graph = _graph(
        [
            _node("producer", agent="producer@1"),
            _node("consumer", agent="consumer@1", depends_on=["producer"]),
        ]
    )
    agents = [
        _agent("producer", output_schema={"type": ["integer", "string"]}),
        _agent("consumer", input_schema={"type": "string"}),
    ]

    with pytest.raises(GraphValidationError) as caught:
        validate_workflow(graph, agents)

    assert {
        "node": "consumer",
        "field": "input_schema",
        "reason": "incompatible_schema",
        "source_node": "producer",
        "schema_reason": "type_mismatch",
        "path": "output",
    } in caught.value.issues


def test_producer_type_subset_is_accepted() -> None:
    graph = _graph(
        [
            _node("producer", agent="producer@1"),
            _node("consumer", agent="consumer@1", depends_on=["producer"]),
        ]
    )
    agents = [
        _agent("producer", output_schema={"type": ["string"]}),
        _agent("consumer", input_schema={"type": ["integer", "string"]}),
    ]

    normalized = validate_workflow(graph, agents)

    assert [node["id"] for node in normalized["nodes"]] == ["producer", "consumer"]
