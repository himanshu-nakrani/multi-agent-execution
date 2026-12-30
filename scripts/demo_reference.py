#!/usr/bin/env python3
"""Run the reference workflow against a locally running API.

Usage: python3 scripts/demo_reference.py [--mode dedup|queryable|non_confirmable]
The script uses only the public HTTP API and the fixed demo identities.
"""

from __future__ import annotations

import argparse
import json
import time
import uuid
from typing import Any
from urllib.error import HTTPError
from urllib.request import Request, urlopen


OBJECT_SCHEMA = {"type": "object", "properties": {}}
VALUE_SCHEMA = {
    "type": "object",
    "properties": {"value": {"type": "string"}},
    "required": ["value"],
}


def call(base: str, method: str, path: str, token: str, body: Any = None, key: str | None = None) -> tuple[int, Any]:
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    if key:
        headers["Idempotency-Key"] = key
    request = Request(
        base.rstrip("/") + path,
        method=method,
        headers=headers,
        data=json.dumps(body).encode() if body is not None else None,
    )
    try:
        with urlopen(request, timeout=30) as response:
            return response.status, json.loads(response.read())
    except HTTPError as exc:
        return exc.code, json.loads(exc.read())


def expect(base: str, method: str, path: str, token: str, body: Any = None, key: str | None = None, statuses: set[int] | None = None) -> Any:
    status, payload = call(base, method, path, token, body, key)
    if statuses is not None and status not in statuses:
        raise RuntimeError(f"{method} {path} returned {status}: {payload}")
    if statuses is None and status >= 400:
        raise RuntimeError(f"{method} {path} returned {status}: {payload}")
    return payload


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="http://localhost:8000")
    parser.add_argument("--mode", choices=["dedup", "queryable", "non_confirmable"], default="dedup")
    parser.add_argument("--lose-ack", action="store_true")
    parser.add_argument("--decision", choices=["approve", "reject"], default="approve")
    parser.add_argument("--cancel", action="store_true")
    parser.add_argument("--latency-s", type=float, default=0.05)
    args = parser.parse_args()
    author = "demo-author-a"
    reviewer = "demo-reviewer-a"
    suffix = uuid.uuid4().hex[:8]
    agents = [
        ("researcher", ["mcp:search"], f"research:{suffix}"),
        ("metrics", ["mcp:sql.readonly"], f"metrics:{suffix}"),
        ("writer", [], f"draft:{suffix}"),
        ("publisher", [], f"published:{suffix}"),
    ]
    for agent_id, tools, output in agents:
        expect(args.base, "POST", "/v1/agents", author, {
            "id": f"{agent_id}-{suffix}",
            "revision": 1,
            "input_schema": OBJECT_SCHEMA,
            "output_schema": VALUE_SCHEMA,
            "tool_allowlist": tools,
            "resource_limits": {"estimated_cost_usd": 0.01, "model": "mock"},
            "model_policy": {"latency_s": args.latency_s, "output": {"value": output}},
        }, key=f"agent-{agent_id}-{suffix}", statuses={201, 200})
    prefix = suffix
    workflow = expect(args.base, "POST", "/v1/workflows", author, {
        "name": f"research-publish-{prefix}",
        "nodes": [
            {"id": "research", "agent": f"researcher-{prefix}@1", "tools": ["mcp:search"]},
            {"id": "metrics", "agent": f"metrics-{prefix}@1", "tools": ["mcp:sql.readonly"]},
            {"id": "draft", "agent": f"writer-{prefix}@1", "depends_on": ["research", "metrics"]},
            {"id": "review", "type": "approval", "depends_on": ["draft"]},
            {"id": "publish", "agent": f"publisher-{prefix}@1", "depends_on": ["review"], "effect": {
                "destination": "mock-outbox", "operation": "publish", "mode": args.mode,
                "lose_ack": args.lose_ack,
            }},
        ],
        "limits": {"max_cost_usd": 2.5, "max_wall_clock_s": 90000},
    }, key=f"workflow-{prefix}", statuses={201, 200})
    run = expect(args.base, "POST", "/v1/runs", author, {
        "workflow_id": workflow["id"], "revision": workflow["revision"],
        "inputs": {"topic": "durable execution"},
    }, key=f"run-{prefix}", statuses={202, 200})
    run_id = run["run_id"]
    print(f"run={run_id} workflow={workflow['id']}@{workflow['revision']}")
    deadline = time.monotonic() + 30
    cancel_sent = False
    while time.monotonic() < deadline:
        view = expect(args.base, "GET", f"/v1/runs/{run_id}", author)
        print(f"status={view['status']} completed={view['completed_nodes']}")
        active_attempt = any(
            attempt.get("status") == "running"
            for node in view["nodes"]
            for attempt in node.get("attempt_history", [])
        )
        if args.cancel and not cancel_sent and (active_attempt or view["status"] == "waiting_for_approval"):
            first_status, first = call(
                args.base, "POST", f"/v1/runs/{run_id}/cancel", author, key=f"cancel-{prefix}"
            )
            second_status, second = call(
                args.base, "POST", f"/v1/runs/{run_id}/cancel", author, key=f"cancel-{prefix}"
            )
            if (first_status, second_status) != (202, 200):
                raise RuntimeError(f"unexpected cancel statuses: {first_status}={first}, {second_status}={second}")
            cancel_sent = True
            print(f"cancel_first={first_status} cancel_second={second_status}")
            continue
        if view["status"] == "waiting_for_approval" and not args.cancel:
            revision = view["artifact_revision"]
            decision_response = expect(args.base, "POST", f"/v1/runs/{run_id}/decisions", reviewer, {
                "artifact_revision": revision, "decision": args.decision,
            }, key=f"decision-{prefix}", statuses={200, 202})
            print(f"decision={args.decision} artifact={revision} response={decision_response}")
        if view["status"] in {"succeeded", "failed", "cancelled", "expired", "rejected", "abandoned", "needs_reconciliation"}:
            if args.cancel and not cancel_sent:
                raise RuntimeError(f"run finished before cancellation could be sent: {view['status']}")
            print(json.dumps(view, indent=2, sort_keys=True))
            return
        time.sleep(0.1)
    raise RuntimeError(f"run {run_id} did not reach a terminal or waiting state: {view}")


if __name__ == "__main__":
    main()
