"""Deterministic validation and revision resolution for workflow graphs."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from copy import deepcopy
from typing import Any

from jsonschema import exceptions as jsonschema_exceptions
from jsonschema import validators

from .contracts import parse_agent_ref

MAX_NODES = 20
MAX_PARALLEL_BRANCHES = 8


class GraphValidationError(ValueError):
    """A collection of stable, node-level graph validation failures."""

    def __init__(self, issues: list[dict[str, Any]]) -> None:
        super().__init__("workflow graph is invalid")
        self.issues = issues


def _issue(
    issues: list[dict[str, Any]],
    node: str | None,
    field: str,
    reason: str,
    **extra: Any,
) -> None:
    issues.append({"node": node, "field": field, "reason": reason, **extra})


def _value(definition: Any, key: str, default: Any = None) -> Any:
    if isinstance(definition, Mapping):
        value = definition.get(key, default)
    else:
        value = getattr(definition, key, default)
    if hasattr(value, "model_dump"):
        value = value.model_dump(mode="json")
    return deepcopy(value)


def _agent_map(agents: Iterable[Any] | Mapping[Any, Any]) -> dict[tuple[str, int], Any]:
    if not isinstance(agents, Mapping):
        return {
            (_value(agent, "id"), int(_value(agent, "revision"))): agent
            for agent in agents
        }
    mapped: dict[tuple[str, int], Any] = {}
    for key, agent in agents.items():
        if isinstance(key, tuple):
            mapped[(str(key[0]), int(key[1]))] = agent
        else:
            mapped[parse_agent_ref(str(key))] = agent
    return mapped


def _schema_types(schema: Any) -> set[str] | None:
    if not isinstance(schema, Mapping) or "type" not in schema:
        return None
    raw = schema["type"]
    if isinstance(raw, str):
        return {raw}
    if isinstance(raw, list) and all(isinstance(item, str) for item in raw):
        return set(raw)
    return set()


def _schema_error(path: str, reason: str) -> dict[str, str]:
    return {"path": path, "reason": reason}


def schema_compatibility(producer: Any, consumer: Any, path: str = "output") -> list[dict[str, str]]:
    """Return provable port mismatches between an output and an input schema.

    This deliberately checks the portable structural subset used by the demo:
    types, required/properties, array items, const, and enum. Unknown keywords
    remain execution-time JSON Schema concerns rather than being guessed here.
    """

    if consumer is False:
        return [] if producer is False else [_schema_error(path, "schema_mismatch")]
    if producer is False or consumer is True or producer is True:
        return []
    if not isinstance(producer, Mapping) or not isinstance(consumer, Mapping):
        return [_schema_error(path, "schema_mismatch")]

    errors: list[dict[str, str]] = []
    producer_types = _schema_types(producer)
    consumer_types = _schema_types(consumer)
    if producer_types is not None and consumer_types is not None:
        if not producer_types or not consumer_types or not producer_types.issubset(consumer_types):
            errors.append(_schema_error(path, "type_mismatch"))

    if "const" in consumer:
        if producer.get("const", object()) != consumer["const"]:
            if "const" not in producer or producer["const"] != consumer["const"]:
                errors.append(_schema_error(path, "const_mismatch"))
    if "enum" in consumer:
        accepted = consumer["enum"]
        if not isinstance(accepted, list):
            errors.append(_schema_error(path, "invalid_consumer_enum"))
        elif "enum" in producer:
            if not isinstance(producer["enum"], list) or any(
                value not in accepted for value in producer["enum"]
            ):
                errors.append(_schema_error(path, "enum_mismatch"))
        elif "const" in producer:
            if producer["const"] not in accepted:
                errors.append(_schema_error(path, "enum_mismatch"))
        else:
            errors.append(_schema_error(path, "unconstrained_enum"))

    object_consumer = (consumer_types is None or "object" in consumer_types) and (
        "properties" in consumer or "required" in consumer or "additionalProperties" in consumer
    )
    if object_consumer:
        producer_properties = producer.get("properties", {})
        consumer_properties = consumer.get("properties", {})
        if not isinstance(producer_properties, Mapping) or not isinstance(consumer_properties, Mapping):
            errors.append(_schema_error(path, "invalid_properties"))
        else:
            for name in consumer.get("required", []):
                if name not in producer_properties:
                    errors.append(_schema_error(f"{path}.{name}", "missing_required_property"))
            if consumer.get("additionalProperties") is False:
                for name in producer_properties:
                    if name not in consumer_properties:
                        errors.append(_schema_error(f"{path}.{name}", "additional_property"))
            for name, consumer_port in consumer_properties.items():
                if name in producer_properties:
                    errors.extend(
                        schema_compatibility(
                            producer_properties[name], consumer_port, f"{path}.{name}"
                        )
                    )

    array_consumer = (consumer_types is None or "array" in consumer_types) and "items" in consumer
    if array_consumer and "items" in producer:
        errors.extend(schema_compatibility(producer["items"], consumer["items"], f"{path}[]"))
    return errors


def _check_schema(schema: Any) -> bool:
    try:
        validator_for = validators.validator_for(schema)
        validator_for.check_schema(schema)
    except (jsonschema_exceptions.SchemaError, TypeError, AttributeError):
        return False
    return True


def _parallel_width(node_ids: list[str], dependencies: dict[str, set[str]]) -> int:
    """Compute the DAG width (maximum antichain) using transitive closure."""

    index = {node_id: position for position, node_id in enumerate(node_ids)}
    reachable: list[set[int]] = [set() for _ in node_ids]

    def visit(position: int, seen: set[int]) -> set[int]:
        if position in seen:
            return reachable[position]
        seen.add(position)
        descendants: set[int] = set()
        for dependency in dependencies[node_ids[position]]:
            dependency_position = index[dependency]
            descendants.add(dependency_position)
            descendants.update(visit(dependency_position, seen))
        reachable[position].update(descendants)
        return descendants

    # Edges are dependency -> dependent; reverse them for descendant traversal.
    dependents: dict[str, set[str]] = {node_id: set() for node_id in node_ids}
    for node_id, required in dependencies.items():
        for dependency in required:
            dependents[dependency].add(node_id)
    dependencies = dependents

    for position in range(len(node_ids)):
        visit(position, set())

    matched_right: dict[int, int] = {}

    def augment(left: int, seen: set[int]) -> bool:
        for right in sorted(reachable[left]):
            if right in seen:
                continue
            seen.add(right)
            if right not in matched_right or augment(matched_right[right], seen):
                matched_right[right] = left
                return True
        return False

    matching = sum(augment(left, set()) for left in range(len(node_ids)))
    return len(node_ids) - matching


def validate_workflow(
    graph: Mapping[str, Any], agents: Iterable[Any] | Mapping[Any, Any]
) -> dict[str, Any]:
    """Validate a graph and return a deep-copied, agent-resolved manifest.

    Raises ``GraphValidationError`` containing ``{node, field, reason}`` items.
    Agent definitions may be ORM objects or mappings and must already be scoped
    to one tenant by the caller.
    """

    issues: list[dict[str, Any]] = []
    raw_nodes = graph.get("nodes") if isinstance(graph, Mapping) else None
    if not isinstance(raw_nodes, list) or not raw_nodes:
        _issue(issues, None, "nodes", "missing_nodes")
        raise GraphValidationError(issues)
    if len(raw_nodes) > MAX_NODES:
        _issue(
            issues,
            None,
            "nodes",
            "too_many_nodes",
            maximum=MAX_NODES,
            actual=len(raw_nodes),
        )

    limits = graph.get("limits", {})
    if not isinstance(limits, Mapping):
        _issue(issues, None, "limits", "invalid_limits")
        limits = {}
    else:
        if not isinstance(limits.get("max_cost_usd"), (int, float)) or limits.get("max_cost_usd") <= 0:
            _issue(issues, None, "limits", "invalid_max_cost_usd")
        if not isinstance(limits.get("max_wall_clock_s"), int) or limits.get("max_wall_clock_s") <= 0:
            _issue(issues, None, "limits", "invalid_max_wall_clock_s")

    agent_map = _agent_map(agents)
    normalized = deepcopy(dict(graph))
    normalized["limits"] = deepcopy(dict(limits))
    normalized_nodes: list[dict[str, Any]] = []
    node_ids: list[str] = []
    seen: set[str] = set()
    dependencies: dict[str, set[str]] = {}

    for position, raw_node in enumerate(raw_nodes):
        if not isinstance(raw_node, Mapping):
            _issue(issues, None, f"nodes.{position}", "missing_node")
            continue
        node = deepcopy(dict(raw_node))
        normalized_nodes.append(node)
        raw_id = node.get("id")
        node_id = raw_id if isinstance(raw_id, str) and raw_id else f"nodes.{position}"
        if not isinstance(raw_id, str) or not raw_id:
            _issue(issues, None, f"nodes.{position}.id", "missing_node_id")
            continue
        if raw_id in seen:
            _issue(issues, raw_id, "id", "duplicate_node")
            continue
        seen.add(raw_id)
        node_ids.append(raw_id)

        node_type = node.get("type", "activity")
        if node_type not in {"activity", "approval"}:
            _issue(issues, raw_id, "type", "invalid_node_type")
        node["type"] = node_type
        node.setdefault("tools", [])
        node.setdefault("depends_on", [])
        node.setdefault("optional_depends_on", [])

        all_dependencies: set[str] = set()
        for field in ("depends_on", "optional_depends_on"):
            values = node.get(field)
            if not isinstance(values, list) or any(not isinstance(value, str) or not value for value in values):
                _issue(issues, raw_id, field, "invalid_dependencies")
                node[field] = []
                continue
            if len(values) != len(set(values)):
                _issue(issues, raw_id, field, "duplicate_dependency")
            all_dependencies.update(values)
        overlap = set(node["depends_on"]) & set(node["optional_depends_on"])
        if overlap:
            _issue(issues, raw_id, "optional_depends_on", "duplicate_dependency", dependencies=sorted(overlap))
        dependencies[raw_id] = all_dependencies

        if node_type == "approval":
            if node.get("agent") is not None or node.get("tools") or node.get("effect") is not None:
                _issue(issues, raw_id, "type", "invalid_approval_node")
            if node.get("input_schema") is not None or node.get("output_schema") is not None:
                _issue(issues, raw_id, "type", "invalid_approval_node")
            node["resolved_agent"] = None
            continue

        reference = node.get("agent")
        resolved: dict[str, Any] | None = None
        if not isinstance(reference, str) or not reference:
            _issue(issues, raw_id, "agent", "missing_agent")
        else:
            try:
                agent_id, revision = parse_agent_ref(reference)
            except ValueError as exc:
                _issue(issues, raw_id, "agent", "malformed_agent_ref", message=str(exc))
            else:
                definition = agent_map.get((agent_id, revision))
                if definition is None:
                    _issue(issues, raw_id, "agent", "unknown_agent", agent_id=agent_id, revision=revision)
                else:
                    resolved = {
                        "id": _value(definition, "id"),
                        "revision": _value(definition, "revision"),
                        "input_schema": _value(definition, "input_schema", {}),
                        "output_schema": _value(definition, "output_schema", {}),
                        "tool_allowlist": _value(definition, "tool_allowlist", []),
                        "resource_limits": _value(definition, "resource_limits", {}),
                        "model_policy": _value(definition, "model_policy", {}),
                    }
        node["resolved_agent"] = resolved

        tools = node.get("tools")
        if not isinstance(tools, list) or any(not isinstance(tool, str) or not tool for tool in tools):
            _issue(issues, raw_id, "tools", "invalid_tools")
        elif resolved is not None:
            allowlist = set(resolved["tool_allowlist"] or [])
            for tool in tools:
                if tool not in allowlist:
                    _issue(issues, raw_id, "tools", "undeclared_tool", tool=tool)

        effect = node.get("effect")
        if effect is not None:
            valid_effect = isinstance(effect, Mapping)
            if valid_effect:
                valid_effect = all(
                    isinstance(effect.get(field), str) and bool(effect.get(field))
                    for field in ("destination", "operation")
                ) and effect.get("mode", "dedup") in {"dedup", "queryable", "non_confirmable"}
                valid_effect = valid_effect and all(
                    isinstance(effect.get(field, False), bool)
                    for field in ("lose_ack", "crash_after_accept")
                )
            if not valid_effect:
                _issue(issues, raw_id, "effect", "invalid_effect_node")

        for field in ("input_schema", "output_schema"):
            schema = node.get(field)
            if schema is not None and not _check_schema(schema):
                _issue(issues, raw_id, field, "invalid_json_schema")
        if resolved is not None:
            for field in ("input_schema", "output_schema"):
                if not _check_schema(resolved[field]):
                    _issue(issues, raw_id, f"resolved_agent.{field}", "invalid_json_schema")

    normalized["nodes"] = normalized_nodes

    for node in normalized_nodes:
        node_id = node.get("id")
        if node_id not in dependencies:
            continue
        for field in ("depends_on", "optional_depends_on"):
            for dependency in node.get(field, []):
                if dependency not in seen:
                    _issue(issues, node_id, field, "unknown_node", dependency=dependency)

    # Kahn's algorithm detects cycles, including cycles through optional edges.
    indegree = {node_id: 0 for node_id in node_ids}
    dependents: dict[str, set[str]] = {node_id: set() for node_id in node_ids}
    for node_id in node_ids:
        for dependency in dependencies.get(node_id, set()):
            if dependency in indegree:
                indegree[node_id] += 1
                dependents[dependency].add(node_id)
    ready = sorted(node_id for node_id, degree in indegree.items() if degree == 0)
    visited: list[str] = []
    while ready:
        node_id = ready.pop(0)
        visited.append(node_id)
        for dependent in sorted(dependents[node_id]):
            indegree[dependent] -= 1
            if indegree[dependent] == 0:
                ready.append(dependent)
        ready.sort()
    cyclic = sorted(set(node_ids) - set(visited))
    if cyclic:
        for node_id in cyclic:
            _issue(issues, node_id, "depends_on", "cycle")
    elif len(node_ids) > 1:
        known_dependencies = {
            node_id: required & seen for node_id, required in dependencies.items()
        }
        width = _parallel_width(node_ids, known_dependencies)
        if width > MAX_PARALLEL_BRANCHES:
            _issue(
                issues,
                None,
                "nodes",
                "too_many_parallel_branches",
                maximum=MAX_PARALLEL_BRANCHES,
                actual=width,
            )

    # Check every edge only after node IDs and resolved ports are known.
    nodes_by_id = {node.get("id"): node for node in normalized_nodes}
    for node in normalized_nodes:
        consumer_id = node.get("id")
        if consumer_id not in seen:
            continue
        consumer_agent = node.get("resolved_agent")
        consumer_schema = node.get("input_schema") or (
            consumer_agent.get("input_schema") if consumer_agent else None
        )
        for field in ("depends_on", "optional_depends_on"):
            for producer_id in node.get(field, []):
                producer = nodes_by_id.get(producer_id)
                if producer is None:
                    continue
                producer_agent = producer.get("resolved_agent")
                producer_schema = producer.get("output_schema") or (
                    producer_agent.get("output_schema") if producer_agent else None
                )
                if producer_schema is None or consumer_schema is None:
                    if node.get("type") == "activity" and producer.get("type") == "activity":
                        _issue(issues, consumer_id, "input_schema", "missing_port_schema", source_node=producer_id)
                    continue
                if producer.get("type") == "approval" or node.get("type") == "approval":
                    # Approval artifacts are revision-bound; their input port is
                    # checked by execution against the exact artifact revision.
                    continue
                for mismatch in schema_compatibility(producer_schema, consumer_schema):
                    mismatch = dict(mismatch)
                    schema_reason = mismatch.pop("reason")
                    _issue(
                        issues,
                        consumer_id,
                        "input_schema",
                        "incompatible_schema",
                        source_node=producer_id,
                        schema_reason=schema_reason,
                        **mismatch,
                    )

    if issues:
        raise GraphValidationError(issues)
    return normalized
