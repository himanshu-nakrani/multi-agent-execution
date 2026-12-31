"""Temporal workflow, deterministic scheduling helpers, and synchronous gateway.

The module is intentionally safe for Temporal's workflow sandbox: database and
client imports are lazy and live only in :class:`TemporalGateway`.  Workflow
history contains JSON-compatible manifests and artifact references, never
activity output blobs.
"""

from __future__ import annotations

import asyncio
import copy
import logging
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any

from temporalio import workflow
from temporalio.common import RetryPolicy

from .contracts import hash_value

WORKFLOW_NAME = "ExecutionWorkflow"
DECISION_SIGNAL = "decision"
CANCEL_SIGNAL = "cancel"
RECONCILE_SIGNAL = "reconcile"
OBSERVATION_QUERY = "observation"

START_ACTIVITY = "start_execution"
AGENT_ACTIVITY = "execute_agent"
EFFECT_ACTIVITY = "execute_effect"
FAILURE_ACTIVITY = "record_node_failure"
BEGIN_APPROVAL_ACTIVITY = "begin_approval"
DECIDE_ACTIVITY = "record_decision"
EXPIRE_APPROVAL_ACTIVITY = "expire_approval"
CANCEL_ACTIVITY = "cancel_execution"
UNCERTAIN_ACTIVITY = "mark_effect_uncertain"
RESOLVE_EFFECT_ACTIVITY = "resolve_effect"
FINISH_ACTIVITY = "finish_execution"

TERMINAL_STATES = frozenset(
    {"succeeded", "failed", "cancelled", "expired", "rejected", "abandoned"}
)
NON_RETRYABLE_ERRORS = [
    "ToolNotAllowed",
    "InputValidationError",
    "OutputValidationError",
    "AttemptCancelled",
    "BudgetExceeded",
    "StaleAttempt",
    "DecisionRejected",
    "ReconciliationRejected",
]

_ACTIVITY_ERROR_CLASS_ALIASES = {
    "ToolNotAllowed": "tool_not_allowed",
    "OutputValidationError": "output_schema_invalid",
    "InputValidationError": "input_schema_invalid",
    "MockActivityFailure": "mock_failure",
    "AttemptCancelled": "cancelled",
}

EFFECT_PENDING_RETRY_SECONDS = 1.0
_CONFIRMABLE_EFFECT_MODES = frozenset({"dedup", "queryable"})
_LOG = logging.getLogger(__name__)


def signal_request_hash(run_id: str, signal: str, payload: dict[str, Any]) -> str:
    """Hash the canonical signal body, excluding transport idempotency fields."""

    body = {
        key: copy.deepcopy(value)
        for key, value in payload.items()
        if key not in {"request_id", "request_hash"}
    }
    return hash_value([run_id, signal, body])


class GatewayError(Exception):
    """An execution error translated by the control plane into an API error."""

    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        details: Any = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.details = details


def agent_resource_for_node(node: dict[str, Any]) -> str:
    """Select the agent stage queue; an effect never moves model work to publish."""

    resolved = node.get("resolved_agent") or {}
    policy = resolved.get("model_policy") or {}
    requested = policy.get("requested_tools") or []
    if isinstance(requested, str):
        requested = [requested]
    return "tool" if (node.get("tools") or requested) else "model"


def resource_for_node(node: dict[str, Any]) -> str:
    """Select the node's final stage resource without consulting worker state."""

    return "publish" if node.get("effect") else agent_resource_for_node(node)


def resource_task_queues(base_queue: str) -> dict[str, str]:
    return {resource: f"{base_queue}:{resource}" for resource in ("model", "tool", "publish")}


def task_queue_for_node(base_queue: str, node: dict[str, Any]) -> str:
    return resource_task_queues(base_queue)[resource_for_node(node)]


def ready_nodes(graph: dict[str, Any], results: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """Return nodes whose required and optional inputs have all settled."""

    ready: list[dict[str, Any]] = []
    for node in graph.get("nodes", []):
        node_id = node["id"]
        if node_id in results:
            continue
        required = node.get("depends_on") or []
        optional = node.get("optional_depends_on") or []
        if any(
            dependency not in results
            or results[dependency].get("status") != "succeeded"
            for dependency in required
        ):
            continue
        if any(
            dependency not in results
            or results[dependency].get("status") not in {"succeeded", "failed"}
            for dependency in optional
        ):
            continue
        ready.append(node)
    return sorted(ready, key=lambda item: item["id"])


def build_input_manifest(
    inputs: dict[str, Any],
    node: dict[str, Any],
    results: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """Join references and make every absent optional input explicit."""

    manifest = copy.deepcopy(inputs)
    optional = set(node.get("optional_depends_on") or [])
    for dependency in [*(node.get("depends_on") or []), *(node.get("optional_depends_on") or [])]:
        result = results.get(dependency) or {}
        if result.get("status") == "succeeded" and result.get("output_ref"):
            manifest[dependency] = {
                "output_ref": result["output_ref"],
                "output_hash": result.get("output_hash"),
            }
        elif dependency in optional:
            manifest[dependency] = {"missing_optional": True}
        else:
            raise ValueError(f"required dependency {dependency!r} has not succeeded")
    return manifest


def missing_optional_inputs(node: dict[str, Any], manifest: dict[str, Any]) -> list[str]:
    return [
        dependency
        for dependency in (node.get("optional_depends_on") or [])
        if (manifest.get(dependency) or {}).get("missing_optional") is True
    ]


def required_failure(nodes: list[dict[str, Any]], failed_node_id: str) -> bool:
    """Whether a failure is terminal rather than merely a missing optional input."""

    required_consumers = [
        node for node in nodes if failed_node_id in (node.get("depends_on") or [])
    ]
    optional_consumers = [
        node for node in nodes if failed_node_id in (node.get("optional_depends_on") or [])
    ]
    return bool(required_consumers) or not optional_consumers


def approval_revision(node: dict[str, Any], manifest: dict[str, Any]) -> str:
    dependencies = [
        *(node.get("depends_on") or []),
        *(node.get("optional_depends_on") or []),
    ]
    hashes = [
        (manifest.get(dependency) or {}).get("output_hash")
        for dependency in (node.get("depends_on") or [])
        if (manifest.get(dependency) or {}).get("output_hash")
    ]
    if len(dependencies) == 1 and len(hashes) == 1:
        return str(hashes[0])
    return hash_value(
        {
            "node_id": node["id"],
            "dependencies": {dependency: manifest.get(dependency) for dependency in dependencies},
        }
    )


def decision_error(
    payload: dict[str, Any],
    *,
    artifact_revision: str,
    now: datetime,
    expires_at: datetime,
) -> dict[str, Any] | None:
    """Pure second-line validation performed by the workflow on every signal."""

    decision = payload.get("decision")
    if decision not in {"approve", "reject"}:
        return {
            "status_code": 422,
            "code": "invalid_decision",
            "message": "Decision must be approve or reject",
        }
    if now >= expires_at:
        return {
            "status_code": 409,
            "code": "approval_expired",
            "message": "The approval wait has expired",
        }
    if payload.get("artifact_revision") != artifact_revision:
        return {
            "status_code": 409,
            "code": "stale_artifact_revision",
            "message": "The decision names a different artifact revision",
            "details": {
                "artifact_revision": payload.get("artifact_revision"),
                "expected_revision": artifact_revision,
            },
        }
    return None


def retry_policy_for_node(node: dict[str, Any], *, for_effect: bool = False) -> RetryPolicy:
    """Bound agent retries separately from the non-retryable ambiguous publish stage."""

    effect = (node.get("effect") or {}) if for_effect else {}
    resolved = node.get("resolved_agent") or {}
    limits = resolved.get("resource_limits") or {}
    maximum_attempts = 1 if effect.get("mode") == "non_confirmable" else 3
    if not for_effect:
        maximum_attempts = min(3, max(1, int(limits.get("max_attempts", 3) or 3)))
    initial = min(5.0, max(0.1, float(limits.get("retry_initial_interval_s", 1.0) or 1.0)))
    maximum = min(30.0, max(initial, float(limits.get("retry_max_interval_s", 10.0) or 10.0)))
    return RetryPolicy(
        initial_interval=timedelta(seconds=initial),
        backoff_coefficient=2.0,
        maximum_interval=timedelta(seconds=maximum),
        maximum_attempts=maximum_attempts,
        non_retryable_error_types=NON_RETRYABLE_ERRORS,
    )


def estimated_cost_for_node(node: dict[str, Any]) -> float:
    limits = (node.get("resolved_agent") or {}).get("resource_limits") or {}
    return max(0.0, float(limits.get("estimated_cost_usd", 0.01) or 0.0))


def budget_error(
    graph: dict[str, Any],
    node: dict[str, Any],
    *,
    committed_usd: float,
    elapsed_seconds: float,
) -> dict[str, Any] | None:
    """Fail before dispatch when either reserved cost or wall clock is insufficient."""

    if node.get("type") == "approval":
        return None
    limits = (node.get("resolved_agent") or {}).get("resource_limits") or {}
    estimate = estimated_cost_for_node(node)
    run_limits = graph.get("limits") or {}
    maximum_cost = float(run_limits.get("max_cost_usd", 0.0) or 0.0)
    remaining_cost = maximum_cost - committed_usd
    if estimate > remaining_cost + 1e-9:
        return {
            "code": "cost_exceeded",
            "estimated_cost_usd": estimate,
            "remaining_reserved_usd": remaining_cost,
        }
    maximum_wall_clock = float(run_limits.get("max_wall_clock_s", 90000) or 90000)
    remaining_wall_clock = maximum_wall_clock - elapsed_seconds
    node_wall_clock = float(limits.get("max_wall_clock_s", 0) or 0)
    if remaining_wall_clock <= 0 or (node_wall_clock > 0 and node_wall_clock > remaining_wall_clock):
        return {
            "code": "wall_clock_exceeded",
            "estimated_cost_usd": estimate,
            "remaining_wall_clock_s": remaining_wall_clock,
            "node_max_wall_clock_s": node_wall_clock,
        }
    return None


def activity_error_info(exc: BaseException) -> dict[str, Any]:
    """Extract stable, serializable error data from a Temporal activity failure."""

    cause = getattr(exc, "cause", None) or exc
    details = list(getattr(cause, "details", []) or [])
    detail = details[0] if details and isinstance(details[0], dict) else {}
    raw_error_class = str(
        detail.get("error_class")
        or detail.get("code")
        or getattr(cause, "type", None)
        or cause.__class__.__name__
        or "activity_failed"
    )[:128]
    return {
        # Plain activity exceptions arrive through Temporal as type names,
        # while the attempt writer stores the activity's canonical error_class.
        # Normalize at this boundary so failure recording reuses that attempt.
        "error_class": _ACTIVITY_ERROR_CLASS_ALIASES.get(raw_error_class, raw_error_class),
        "message": str(getattr(cause, "message", None) or str(cause)),
        "status_code": int(detail.get("status_code", 500) or 500),
        "code": str(detail.get("code") or getattr(cause, "type", None) or "activity_failed"),
        "details": detail.get("details"),
    }


def _iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat()


def _parse_datetime(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)


@workflow.defn(name=WORKFLOW_NAME)
class ExecutionWorkflow:
    """Deterministic DAG sequencing; all database/network/clock effects are activities."""

    def __init__(self) -> None:
        self._manifest: dict[str, Any] = {}
        self._results: dict[str, dict[str, Any]] = {}
        self._decisions: list[dict[str, Any]] = []
        self._cancels: list[dict[str, Any]] = []
        self._reconciliations: list[dict[str, Any]] = []
        self._observations: dict[str, dict[str, Any]] = {}
        self._seen_requests: set[str] = set()
        self._request_hashes: dict[str, str] = {}
        self._request_fingerprints: dict[str, str] = {}
        self._request_conflicts: dict[tuple[str, str], dict[str, Any]] = {}
        self._retry_requests: dict[
            str, tuple[list[dict[str, Any]], dict[str, Any]]
        ] = {}
        self._duplicate_requests: set[str] = set()
        self._cancel_requested = False
        self._approval: dict[str, Any] | None = None
        self._approval_wait: dict[str, Any] | None = None
        self._reconciliation: dict[str, Any] | None = None
        self._terminal_request: str | None = None
        self._artifact_revision: str | None = None
        self._started_at = datetime.min.replace(tzinfo=timezone.utc)
        self._committed_usd = 0.0

    @workflow.signal(name=DECISION_SIGNAL)
    def decision(self, payload: dict[str, Any]) -> None:
        self._enqueue(self._decisions, payload, signal=DECISION_SIGNAL)

    @workflow.signal(name=CANCEL_SIGNAL)
    def cancel(self, payload: dict[str, Any]) -> None:
        self._cancel_requested = True
        self._enqueue(self._cancels, payload, signal=CANCEL_SIGNAL)

    @workflow.signal(name=RECONCILE_SIGNAL)
    def reconcile(self, payload: dict[str, Any]) -> None:
        self._enqueue(self._reconciliations, payload, signal=RECONCILE_SIGNAL)

    @workflow.query(name=OBSERVATION_QUERY)
    def observation(
        self, request_id: str, request_hash: str | None = None
    ) -> dict[str, Any]:
        if request_hash is not None:
            conflict = self._request_conflicts.get((request_id, request_hash))
            if conflict is not None:
                return copy.deepcopy(conflict)
            known_hash = self._request_hashes.get(request_id)
            if known_hash is not None and known_hash != request_hash:
                return copy.deepcopy(self._conflict_observation(request_id))
        return copy.deepcopy(
            self._observations.get(
                request_id,
                {
                    "state": "pending",
                    "request_id": request_id,
                    "seen": request_id in self._seen_requests,
                },
            )
        )

    @staticmethod
    def _conflict_observation(request_id: str) -> dict[str, Any]:
        return {
            "state": "completed",
            "request_id": request_id,
            "accepted": False,
            "status_code": 409,
            "code": "idempotency_conflict",
            "message": "The request ID was already used with a different payload",
            "details": None,
        }

    def _enqueue(
        self,
        queue: list[dict[str, Any]],
        payload: dict[str, Any],
        *,
        signal: str,
    ) -> None:
        request_id = str(payload.get("request_id") or "")
        if not request_id:
            return
        run_id = str(self._manifest.get("run_id") or payload.get("run_id") or "")
        expected_hash = signal_request_hash(run_id, signal, payload)
        # Keep the producer value as an observation alias for backwards
        # compatibility, but never use it to decide whether payloads match.
        request_hash = str(payload.get("request_hash") or expected_hash)
        if request_id in self._seen_requests:
            known_hash = self._request_hashes.get(request_id, request_hash)
            known_fingerprint = self._request_fingerprints.get(request_id, expected_hash)
            if known_hash != request_hash or known_fingerprint != expected_hash:
                self._request_conflicts[(request_id, request_hash)] = (
                    self._conflict_observation(request_id)
                )
                return
            if request_id in self._observations:
                return
            retry = self._retry_requests.pop(request_id, None)
            if retry is not None:
                retry_queue, pending = retry
                retry_queue.append(copy.deepcopy(pending))
                self._duplicate_requests.discard(request_id)
            else:
                # Remember a duplicate that arrives while the original is
                # queued or in flight. A transient failure can then retry once
                # immediately instead of waiting for a third signal.
                self._duplicate_requests.add(request_id)
            return
        self._seen_requests.add(request_id)
        self._request_hashes[request_id] = request_hash
        self._request_fingerprints[request_id] = expected_hash
        queue.append(copy.deepcopy(payload))

    def _complete(self, request_id: str, *, accepted: bool, **values: Any) -> None:
        self._retry_requests.pop(request_id, None)
        self._duplicate_requests.discard(request_id)
        if request_id in self._observations:
            return
        self._observations[request_id] = {
            "state": "completed",
            "request_id": request_id,
            "accepted": accepted,
            **copy.deepcopy(values),
        }

    def _requeue_pending(
        self, queue: list[dict[str, Any]], excluded: set[str]
    ) -> bool:
        pending = [
            (request_id, body)
            for request_id, (retry_queue, body) in self._retry_requests.items()
            if retry_queue is queue and request_id not in excluded
        ]
        for request_id, body in pending:
            excluded.add(request_id)
            self._retry_requests.pop(request_id, None)
            self._duplicate_requests.discard(request_id)
            queue.append(copy.deepcopy(body))
        return bool(pending)

    def _retry_later(
        self,
        request_id: str,
        queue: list[dict[str, Any]],
        payload: dict[str, Any],
    ) -> None:
        self._retry_requests[request_id] = (queue, payload)
        if request_id in self._duplicate_requests:
            self._duplicate_requests.discard(request_id)
            retry_queue, pending = self._retry_requests.pop(request_id)
            retry_queue.append(copy.deepcopy(pending))

    def _with_request_fingerprint(
        self, payload: dict[str, Any], request_id: str
    ) -> dict[str, Any]:
        body = copy.deepcopy(payload)
        body.pop("request_hash", None)
        body["request_id"] = request_id
        body["request_hash"] = hash_value(body)
        return body

    def _reject_observation(self, payload: dict[str, Any], error: dict[str, Any]) -> None:
        self._complete(
            str(payload["request_id"]),
            accepted=False,
            status_code=error.get("status_code", 409),
            code=error.get("code", "signal_rejected"),
            message=error.get("message", "The execution engine rejected the signal"),
            details=error.get("details"),
        )

    def _has_signals(self) -> bool:
        return bool(self._decisions or self._cancels or self._reconciliations)

    @workflow.run
    async def run(self, manifest: dict[str, Any]) -> dict[str, Any]:
        self._manifest = copy.deepcopy(manifest)
        self._started_at = workflow.now()
        try:
            return await self._execute()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            error = activity_error_info(exc)
            # Last-resort terminal projection. If persistence is unavailable,
            # the original exception remains visible in Temporal history.
            await self._activity(
                FINISH_ACTIVITY,
                {
                    "run_id": self._run_id,
                    "tenant_id": self._tenant_id,
                    "status": "failed",
                    "error_class": error["error_class"],
                    "message": error["message"],
                },
            )
            return {"status": "failed", "error_class": error["error_class"]}

    @property
    def _run_id(self) -> str:
        return str(self._manifest["run_id"])

    @property
    def _tenant_id(self) -> str:
        return str(self._manifest["tenant_id"])

    @property
    def _base_queue(self) -> str:
        return str(self._manifest["task_queue"])

    def _identity(self) -> dict[str, str]:
        return {"run_id": self._run_id, "tenant_id": self._tenant_id}

    def _activity_id(self, kind: str, node_id: str = "", request_id: str = "") -> str:
        return f"{kind}-{hash_value([self._run_id, kind, node_id, request_id])[:32]}"

    async def _activity(
        self,
        name: str,
        payload: dict[str, Any],
        *,
        node: dict[str, Any] | None = None,
        request_id: str = "",
    ) -> dict[str, Any]:
        node = node or {}
        if name == AGENT_ACTIVITY:
            queue = resource_task_queues(self._base_queue)[agent_resource_for_node(node)]
        elif name == EFFECT_ACTIVITY:
            queue = resource_task_queues(self._base_queue)["publish"]
        else:
            queue = self._base_queue
        retry_policy = retry_policy_for_node(
            node, for_effect=name == EFFECT_ACTIVITY
        ) if node else RetryPolicy(
            initial_interval=timedelta(seconds=1),
            backoff_coefficient=2.0,
            maximum_interval=timedelta(seconds=10),
            maximum_attempts=3,
            non_retryable_error_types=NON_RETRYABLE_ERRORS,
        )
        limits = (node.get("resolved_agent") or {}).get("resource_limits") or {}
        seconds = max(1.0, float(limits.get("max_wall_clock_s", 60) or 60))
        if node:
            start_to_close = timedelta(seconds=seconds)
            schedule_to_close = timedelta(
                seconds=seconds * retry_policy.maximum_attempts + 30
            )
        else:
            start_to_close = timedelta(seconds=30)
            schedule_to_close = timedelta(minutes=5)
        return await workflow.execute_activity(
            name,
            args=[payload],
            activity_id=self._activity_id(name, str(node.get("id", "")), request_id),
            task_queue=queue,
            start_to_close_timeout=start_to_close,
            schedule_to_close_timeout=schedule_to_close,
            retry_policy=retry_policy,
            cancellation_type=workflow.ActivityCancellationType.TRY_CANCEL,
            result_type=dict,
        )

    async def _execute(self) -> dict[str, Any]:
        await self._activity(START_ACTIVITY, self._identity())
        running: dict[str, dict[str, Any]] = {}
        nodes = self._manifest["graph"].get("nodes", [])

        while True:
            if self._cancels:
                terminal = await self._stop_and_settle(running, "cancelled")
                running.clear()
                if terminal and str(terminal.get("status") or "") in TERMINAL_STATES:
                    return terminal
                continue

            if self._reconciliation and self._reconciliations:
                terminal = await self._process_reconciliation(running)
                if terminal and str(terminal.get("status") or "") in TERMINAL_STATES:
                    return terminal
                continue

            self._reject_misplaced_signals()

            if running:
                done = [node_id for node_id, state in running.items() if state["task"].done()]
                if not done:
                    await workflow.wait_condition(
                        lambda: self._has_signals()
                        or any(state["task"].done() for state in running.values())
                    )
                    continue
                for node_id in sorted(done):
                    state = running.pop(node_id)
                    result = state["task"].result()
                    total_reserved = float(
                        result.get("node_reserved_usd", result.get("reserved_usd", 0)) or 0
                    )
                    self._committed_usd += max(
                        0.0, total_reserved - float(state.get("reserved_usd", 0) or 0)
                    )
                    if result.get("status") == "needs_reconciliation":
                        self._reconciliation = {
                            "node_id": node_id,
                            "effect_key": result["effect_key"],
                            "result": result,
                        }
                    elif result.get("status") != "cancelled":
                        self._results[node_id] = result
                failed = [
                    node_id
                    for node_id, result in self._results.items()
                    if result.get("status") == "failed" and required_failure(nodes, node_id)
                ]
                if failed and not self._terminal_request:
                    node_id = sorted(failed)[0]
                    error = self._results[node_id]
                    terminal = await self._stop_and_settle(
                        running,
                        "failed",
                        node_id=node_id,
                        error_class=str(error.get("error_class") or "activity_failed"),
                    )
                    running.clear()
                    if terminal:
                        return terminal
                    continue

            if self._terminal_request or self._reconciliation:
                if not running:
                    # Decisions remain queued while an independent effect is
                    # reconciled; only cancellation or reconciliation can unblock.
                    await workflow.wait_condition(
                        lambda: bool(self._cancels or self._reconciliations)
                    )
                continue

            ready = [
                node
                for node in ready_nodes(self._manifest["graph"], self._results)
                if node["id"] not in running
            ]
            activities = [node for node in ready if node.get("type", "activity") == "activity"]
            if activities:
                # Budget failures are recorded before any node in this batch is dispatched.
                budget_failed = False
                elapsed = (workflow.now() - self._started_at).total_seconds()
                planned_committed = self._committed_usd
                planned_estimates: dict[str, float] = {}
                for node in activities:
                    error = budget_error(
                        self._manifest["graph"], node, committed_usd=planned_committed, elapsed_seconds=elapsed
                    )
                    if error:
                        manifest = build_input_manifest(self._manifest.get("inputs") or {}, node, self._results)
                        result = await self._activity(
                            FAILURE_ACTIVITY,
                            {
                                **self._identity(),
                                "node_id": node["id"],
                                "input_manifest": manifest,
                                "error_class": "budget_exceeded",
                                "message": error["code"],
                                "details": error,
                            },
                            node=node,
                        )
                        self._results[node["id"]] = result
                        budget_failed = True
                        break
                    estimate = estimated_cost_for_node(node)
                    planned_estimates[node["id"]] = estimate
                    planned_committed += estimate
                if budget_failed:
                    continue

                for node in activities:
                    node_id = node["id"]
                    manifest = build_input_manifest(self._manifest.get("inputs") or {}, node, self._results)
                    estimate = planned_estimates[node_id]
                    self._committed_usd += estimate
                    state: dict[str, Any] = {
                        "node": node,
                        "stage": "agent",
                        "reserved_usd": estimate,
                    }
                    state["task"] = asyncio.create_task(self._run_node(node, manifest, state))
                    running[node_id] = state
                continue

            approvals = [node for node in ready if node.get("type") == "approval"]
            if approvals and not running:
                if self._approval_wait is not None and not self._has_signals():
                    await workflow.wait_condition(lambda: self._has_signals())
                    continue
                # Re-enter with the retained approval context when a decision
                # arrives or reconciliation releases the scheduler.
                self._approval_wait = None
                terminal = await self._run_approval(approvals[0])
                if terminal:
                    status = str(terminal.get("status") or "")
                    if status in TERMINAL_STATES:
                        return terminal
                    self._approval_wait = terminal
                continue

            if nodes and all(
                node["id"] in self._results
                and self._results[node["id"]].get("status") in {"succeeded", "failed"}
                for node in nodes
            ):
                return await self._activity(
                    FINISH_ACTIVITY,
                    {
                        **self._identity(),
                        "status": "succeeded",
                        "completed_nodes": [
                            node["id"]
                            for node in nodes
                            if self._results[node["id"]].get("status") == "succeeded"
                        ],
                    },
                )

            if not ready and not running:
                return await self._activity(
                    FINISH_ACTIVITY,
                    {
                        **self._identity(),
                        "status": "failed",
                        "error_class": "graph_not_schedulable",
                        "message": "The graph has no ready node or settled terminal state",
                    },
                )

    async def _run_node(
        self,
        node: dict[str, Any],
        manifest: dict[str, Any],
        state: dict[str, Any],
    ) -> dict[str, Any]:
        node_id = node["id"]
        payload = {
            **self._identity(),
            "node_id": node_id,
            "node": copy.deepcopy(node),
            "input_manifest": manifest,
            "missing_optional": missing_optional_inputs(node, manifest),
            "resource": agent_resource_for_node(node),
        }
        try:
            result = await self._activity(AGENT_ACTIVITY, payload, node=node)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if self._cancel_requested or self._terminal_request:
                return {"status": "cancelled"}
            error = activity_error_info(exc)
            return await self._activity(
                FAILURE_ACTIVITY,
                {
                    **self._identity(),
                    "node_id": node_id,
                    "input_manifest": manifest,
                    "missing_optional": missing_optional_inputs(node, manifest),
                    "error_class": error["error_class"],
                    "message": error["message"],
                    "details": error,
                },
                node=node,
            )

        if not node.get("effect"):
            return result
        state["stage"] = "effect"
        effect_payload = {
            **payload,
            "agent_result": result,
            "artifact_revision": self._artifact_revision or result["output_hash"],
        }
        mode = str((node.get("effect") or {}).get("mode", "dedup"))
        while True:
            try:
                result = await self._activity(
                    EFFECT_ACTIVITY, effect_payload, node=node
                )
                if result.get("status") != "pending":
                    return result
                error = {
                    "error_class": "effect_pending",
                    "message": "The effect owner has not committed an outcome",
                }
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                error = activity_error_info(exc)
                status_code = int(error.get("status_code", 500) or 500)
                definitive = 400 <= status_code < 500 and status_code not in {408, 429}
                if mode in _CONFIRMABLE_EFFECT_MODES and not definitive:
                    # Timeout, transport failure, retry exhaustion, and worker
                    # loss do not prove that the publisher stopped. Re-drive
                    # the same payload so its receipt is looked up first.
                    await asyncio.sleep(EFFECT_PENDING_RETRY_SECONDS)
                    continue
            if mode not in _CONFIRMABLE_EFFECT_MODES or error.get("error_class") != "effect_pending":
                return await self._activity(
                    UNCERTAIN_ACTIVITY,
                    {
                        **effect_payload,
                        "error_class": error["error_class"],
                        "message": error["message"],
                    },
                    node=node,
                )
            await asyncio.sleep(EFFECT_PENDING_RETRY_SECONDS)

    async def _run_approval(self, node: dict[str, Any]) -> dict[str, Any] | None:
        resumed = bool(
            self._approval is not None
            and self._approval.get("node_id") == node["id"]
        )
        if resumed:
            assert self._approval is not None
            revision = str(self._approval["artifact_revision"])
            expires_at = self._approval["expires_at"]
        else:
            manifest = build_input_manifest(
                self._manifest.get("inputs") or {}, node, self._results
            )
            revision = approval_revision(node, manifest)
            ttl = int(
                (self._manifest.get("pinned", {}).get("policies") or {}).get(
                    "approval_ttl_seconds", 86400
                )
            )
            expires_at = workflow.now() + timedelta(seconds=max(1, ttl))
            begun = await self._activity(
                BEGIN_APPROVAL_ACTIVITY,
                {
                    **self._identity(),
                    "node_id": node["id"],
                    "input_manifest": manifest,
                    "missing_optional": missing_optional_inputs(node, manifest),
                    "artifact_revision": revision,
                    "expires_at": _iso(expires_at),
                },
                node=node,
            )
            self._approval = {
                **begun,
                "node_id": node["id"],
                "artifact_revision": revision,
                "expires_at": expires_at,
            }
        self._artifact_revision = revision
        retried_expiry: set[str] = set()
        preserve_approval = False
        try:
            while True:
                if self._cancels:
                    return await self._stop_and_settle({}, "cancelled")
                if self._reconciliation:
                    # Hand the independent effect back to the scheduler without
                    # discarding this approval's ordinal, lease, or deadline.
                    preserve_approval = True
                    return {
                        "status": "needs_reconciliation",
                        "node_id": node["id"],
                    }
                if self._decisions:
                    payload = self._decisions.pop(0)
                    request_id = str(payload["request_id"])
                    error = decision_error(
                        payload,
                        artifact_revision=revision,
                        now=workflow.now(),
                        expires_at=expires_at,
                    )
                    if error and error["code"] != "approval_expired":
                        self._reject_observation(payload, error)
                        continue
                    decision_payload = self._with_request_fingerprint(
                        {
                            **self._identity(),
                            **self._approval_payload(),
                            "decision": payload["decision"],
                            "actor": str(payload.get("actor") or ""),
                        },
                        request_id,
                    )
                    try:
                        # Dispatch even after local expiry: a committed activity
                        # retry must get its original result before expiry wins.
                        decided = await self._activity(
                            DECIDE_ACTIVITY,
                            decision_payload,
                            node=node,
                            request_id=request_id,
                        )
                    except Exception as exc:
                        error = activity_error_info(exc)
                        if int(error.get("status_code", 500) or 500) >= 500:
                            self._retry_later(request_id, self._decisions, payload)
                            continue
                        self._reject_observation(payload, error)
                        if error.get("code") == "approval_expired":
                            expired = await self._expire_approval(node, request_id)
                            status = str(expired.get("status") or "")
                            if status in TERMINAL_STATES:
                                return {"status": status}
                        continue
                    self._complete(
                        request_id,
                        accepted=True,
                        status=decided["run_status"],
                        artifact_revision=revision,
                        decision=payload["decision"],
                    )
                    if payload["decision"] == "reject":
                        return {"status": "rejected"}
                    self._results[node["id"]] = {
                        "status": "succeeded",
                        "output_ref": decided["output_ref"],
                        "output_hash": decided["output_hash"],
                        "reserved_usd": 0.0,
                    }
                    return None
                if self._reconciliations:
                    self._reject_misplaced_signals()
                    continue
                remaining = (expires_at - workflow.now()).total_seconds()
                if remaining <= 0:
                    expired = await self._expire_approval(node)
                    status = str(expired.get("status") or "expired")
                    if status in TERMINAL_STATES:
                        return {"status": status}
                    if self._requeue_pending(self._decisions, retried_expiry):
                        continue
                    if expired.get("attempt_status") == "succeeded" and expired.get("output_ref"):
                        self._results[node["id"]] = {
                            "status": "succeeded",
                            "output_ref": expired["output_ref"],
                            "output_hash": expired.get("output_hash"),
                            "reserved_usd": 0.0,
                        }
                        return None
                    preserve_approval = True
                    return {"status": status, "node_id": node["id"]}
                try:
                    await workflow.wait_condition(
                        lambda: self._has_signals(),
                        timeout=remaining,
                        timeout_summary=f"approval:{node['id']}",
                    )
                except asyncio.TimeoutError:
                    expired = await self._expire_approval(node)
                    status = str(expired.get("status") or "expired")
                    if status in TERMINAL_STATES:
                        return {"status": status}
                    if self._requeue_pending(self._decisions, retried_expiry):
                        continue
                    if expired.get("attempt_status") == "succeeded" and expired.get("output_ref"):
                        self._results[node["id"]] = {
                            "status": "succeeded",
                            "output_ref": expired["output_ref"],
                            "output_hash": expired.get("output_hash"),
                            "reserved_usd": 0.0,
                        }
                        return None
                    preserve_approval = True
                    return {"status": status, "node_id": node["id"]}
        finally:
            if not preserve_approval:
                self._approval = None

    def _approval_payload(self) -> dict[str, Any]:
        assert self._approval is not None
        return {
            "node_id": self._approval["node_id"],
            "ordinal": self._approval["ordinal"],
            "lease_id": self._approval["lease_id"],
            "artifact_revision": self._approval["artifact_revision"],
            "expires_at": _iso(self._approval["expires_at"]),
        }

    async def _expire_approval(
        self, node: dict[str, Any], request_id: str = ""
    ) -> dict[str, Any]:
        payload = {
            **self._identity(),
            **self._approval_payload(),
            "include_attempt": True,
        }
        if request_id:
            payload = self._with_request_fingerprint(payload, request_id)
        return await self._activity(
            EXPIRE_APPROVAL_ACTIVITY,
            payload,
            node=node,
            request_id=request_id,
        )

    def _reject_misplaced_signals(self) -> None:
        while self._decisions and not self._approval:
            payload = self._decisions.pop(0)
            self._reject_observation(
                payload,
                {
                    "status_code": 409,
                    "code": "approval_not_waiting",
                    "message": "The run is not waiting for approval",
                },
            )
        while self._reconciliations and not self._reconciliation:
            payload = self._reconciliations.pop(0)
            self._reject_observation(
                payload,
                {
                    "status_code": 409,
                    "code": "effect_not_uncertain",
                    "message": "Only an uncertain effect can be reconciled",
                },
            )

    async def _process_reconciliation(self, running: dict[str, dict[str, Any]]) -> dict[str, Any] | None:
        assert self._reconciliation is not None
        current = self._reconciliation
        payload = self._reconciliations.pop(0)
        request_id = str(payload["request_id"])
        resolution = payload.get("resolution")
        if payload.get("effect_key") != current["effect_key"]:
            self._reject_observation(
                payload,
                {"status_code": 409, "code": "effect_key_mismatch", "message": "The effect is not awaiting reconciliation"},
            )
            return None
        if resolution not in {"confirmed", "abandoned"}:
            self._reject_observation(
                payload,
                {"status_code": 422, "code": "invalid_resolution", "message": "Resolution must be confirmed or abandoned"},
            )
            return None
        if resolution == "confirmed" and not payload.get("evidence"):
            self._reject_observation(
                payload,
                {"status_code": 422, "code": "invalid_reconciliation", "message": "Confirmed effects require evidence"},
            )
            return None
        if resolution == "abandoned" and not payload.get("reason"):
            self._reject_observation(
                payload,
                {"status_code": 422, "code": "invalid_reconciliation", "message": "Abandoned effects require a reason"},
            )
            return None
        resolve_payload = self._with_request_fingerprint(
            {
                **self._identity(),
                "node_id": current["node_id"],
                "effect_key": current["effect_key"],
                "agent_result": current["result"],
                "resolution": resolution,
                "evidence": payload.get("evidence"),
                "reason": payload.get("reason"),
                "actor": str(payload.get("actor") or ""),
                "terminal_status": self._terminal_request,
            },
            request_id,
        )
        try:
            resolved = await self._activity(
                RESOLVE_EFFECT_ACTIVITY,
                resolve_payload,
                node=current["result"].get("node"),
                request_id=request_id,
            )
        except Exception as exc:
            error = activity_error_info(exc)
            if int(error.get("status_code", 500) or 500) >= 500:
                self._retry_later(request_id, self._reconciliations, payload)
            else:
                self._reject_observation(payload, error)
            return None
        self._complete(
            request_id,
            accepted=True,
            status=resolved["run_status"],
            effect_key=current["effect_key"],
            resolution=resolution,
        )
        self._reconciliation = None
        if (
            self._approval_wait is not None
            and self._approval_wait.get("status") == "needs_reconciliation"
        ):
            self._approval_wait = None
        if self._terminal_request:
            terminal = await self._stop_and_settle(running, self._terminal_request)
            running.clear()
            return terminal or {"status": resolved["run_status"]}
        if resolution == "abandoned":
            self._terminal_request = "abandoned"
            terminal = await self._stop_and_settle(running, "abandoned")
            running.clear()
            return terminal or {"status": "abandoned"}
        self._results[current["node_id"]] = {
            **current["result"],
            **resolved,
            "status": "succeeded",
        }
        return None

    async def _stop_and_settle(
        self,
        running: dict[str, dict[str, Any]],
        status: str,
        *,
        node_id: str | None = None,
        error_class: str | None = None,
    ) -> dict[str, Any] | None:
        self._terminal_request = status
        if status == "cancelled":
            request_id = str(self._cancels[0].get("request_id") or "") if self._cancels else ""
            payload = self._identity()
            if request_id:
                payload = self._with_request_fingerprint(payload, request_id)
            await self._activity(
                CANCEL_ACTIVITY, payload, request_id=request_id
            )
        else:
            await self._activity(
                FINISH_ACTIVITY,
                {
                    **self._identity(),
                    "status": status,
                    "node_id": node_id,
                    "error_class": error_class,
                },
            )
        for state in running.values():
            # Never interrupt an external publish. Agent calls are cooperative
            # through their activity cancellation event; publish outcomes must
            # be recorded so compensation/reconciliation remains possible.
            if state["stage"] != "effect":
                state["task"].cancel()
        states = list(running.values())
        if states:
            await asyncio.gather(*(state["task"] for state in states), return_exceptions=True)
        for state in states:
            task = state["task"]
            if task.cancelled() or not task.done():
                continue
            try:
                result = task.result()
            except Exception:
                continue
            if isinstance(result, dict) and result.get("status") == "needs_reconciliation":
                self._reconciliation = {
                    "node_id": state["node"]["id"],
                    "effect_key": result["effect_key"],
                    "result": result,
                }
        while self._cancels:
            payload = self._cancels.pop(0)
            self._complete(
                str(payload["request_id"]),
                accepted=True,
                status="needs_reconciliation" if self._reconciliation else status,
            )
        if self._reconciliation:
            return None
        return {"status": status}


class _EventLoopBridge:
    """Own a client event loop on a dedicated thread, never call asyncio.run."""

    def __init__(self) -> None:
        self._ready = threading.Event()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread_id: int | None = None
        self._thread = threading.Thread(target=self._run, name="temporal-client", daemon=True)
        self._thread.start()
        self._ready.wait()
        assert self._loop is not None

    def _run(self) -> None:
        loop = asyncio.new_event_loop()
        self._loop = loop
        self._thread_id = threading.get_ident()
        asyncio.set_event_loop(loop)
        self._ready.set()
        try:
            loop.run_forever()
        finally:
            pending = asyncio.all_tasks(loop)
            for task in pending:
                task.cancel()
            if pending:
                loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
            loop.close()

    def call(self, coroutine: Any, timeout: float) -> Any:
        if threading.get_ident() == self._thread_id:
            coroutine.close()
            raise RuntimeError("TemporalGateway cannot block on its own client event-loop thread")
        assert self._loop is not None
        future = asyncio.run_coroutine_threadsafe(coroutine, self._loop)
        try:
            return future.result(timeout=timeout)
        except Exception:
            future.cancel()
            raise

    def close(self) -> None:
        if self._loop is not None and self._thread.is_alive():
            self._loop.call_soon_threadsafe(self._loop.stop)
        if threading.get_ident() != self._thread_id:
            self._thread.join(timeout=5)


class TemporalGateway:
    """Synchronous ExecutionGateway backed by a thread-safe Temporal client.

    ``session_factory`` defaults lazily to ``SessionLocal`` so importing the
    workflow module does not import or initialize the database in the sandbox.
    Signal calls wait until the workflow's post-activity observation is visible;
    a timeout is ambiguous and never rolls back an already accepted signal.
    """

    def __init__(
        self,
        session_factory: Any = None,
        *,
        client: Any = None,
        observation_timeout: float = 30.0,
    ) -> None:
        if session_factory is None:
            from .db import SessionLocal

            session_factory = SessionLocal
        from .config import settings

        self._session_factory = session_factory
        self._settings = settings
        self._client = client
        self._observation_timeout = observation_timeout
        self._bridge: _EventLoopBridge | None = None
        self._closed = False
        self.last_recovery_failures: list[str] = []

    def _get_bridge(self) -> _EventLoopBridge:
        if self._closed:
            raise GatewayError(503, "execution_closed", "The Temporal gateway is closed")
        if self._bridge is None:
            self._bridge = _EventLoopBridge()
        return self._bridge

    async def _connected_client(self) -> Any:
        if self._client is None:
            from temporalio.client import Client

            self._client = await Client.connect(
                self._settings.temporal_host,
                namespace=self._settings.temporal_namespace,
                connect_timeout=timedelta(seconds=10),
            )
        return self._client

    def _call(self, operation: Any, *, timeout: float | None = None) -> Any:
        async def invoke() -> Any:
            client = await self._connected_client()
            return await operation(client)

        return self._get_bridge().call(invoke(), timeout or self._observation_timeout + 10)

    def _run_snapshot(self, run_id: str) -> dict[str, Any]:
        from .models import Run

        with self._session_factory() as session:
            run = session.get(Run, run_id)
            if run is None:
                raise GatewayError(404, "run_not_found", "Run not found", {"run_id": run_id})
            return {
                "run_id": run.run_id,
                "tenant_id": run.tenant_id,
                "status": run.status,
                "graph": copy.deepcopy(run.graph),
                "inputs": copy.deepcopy(run.inputs),
                "pinned": copy.deepcopy(run.pinned),
                "artifact_revision": run.artifact_revision,
                "approval_expires_at": run.approval_expires_at,
                "cancel_requested": run.cancel_requested,
            }

    def _record_workflow_outcome(
        self,
        run_id: str,
        *,
        run_status: str,
        workflow_status: str,
        error_class: str | None,
        message: str,
    ) -> None:
        """Settle a queued projection when an existing execution owns its ID."""

        from sqlalchemy import select

        from .events import append_event
        from .models import Run

        with self._session_factory() as session:
            run = session.scalar(
                select(Run).where(Run.run_id == run_id).with_for_update()
            )
            if run is None or run.status != "queued":
                return
            now = datetime.now(timezone.utc)
            run.status = run_status
            run.started_at = run.started_at or now
            run.finished_at = None if run_status == "running" else now
            append_event(
                session,
                run,
                "run.started" if run_status == "running" else f"run.{run_status}",
                {
                    "workflow_id": run.workflow_id,
                    "workflow_status": workflow_status,
                    "error_class": error_class,
                    "message": message,
                    "existing_execution": True,
                },
            )
            session.commit()

    def start_run(self, run_id: str) -> None:
        run = self._run_snapshot(run_id)
        if run["status"] != "queued":
            return
        manifest = {
            "run_id": run_id,
            "tenant_id": run["tenant_id"],
            "graph": run["graph"],
            "inputs": run["inputs"],
            "pinned": run["pinned"],
            "task_queue": self._settings.temporal_task_queue,
        }

        async def start(client: Any) -> dict[str, Any] | None:
            from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy
            from temporalio.exceptions import WorkflowAlreadyStartedError

            async def start_with_policy(policy: Any) -> None:
                await client.start_workflow(
                    WORKFLOW_NAME,
                    arg=manifest,
                    id=run_id,
                    task_queue=self._settings.temporal_task_queue,
                    id_reuse_policy=policy,
                    id_conflict_policy=WorkflowIDConflictPolicy.FAIL,
                    rpc_timeout=timedelta(seconds=10),
                )

            async def existing_status() -> str:
                description = await client.get_workflow_handle(run_id).describe()
                status = description.status
                return str(getattr(status, "name", status) or "UNKNOWN").upper()

            def outcome(
                run_status: str,
                workflow_status: str,
                error_class: str | None,
                message: str,
            ) -> dict[str, Any]:
                return {
                    "run_status": run_status,
                    "workflow_status": workflow_status,
                    "error_class": error_class,
                    "message": message,
                }

            def ambiguous_status(workflow_status: str = "UNKNOWN") -> GatewayError:
                return GatewayError(
                    504,
                    "signal_observation_timeout",
                    "The existing workflow execution status was not observed; the start outcome is ambiguous",
                    {"run_id": run_id, "workflow_status": workflow_status},
                )

            try:
                await start_with_policy(WorkflowIDReusePolicy.REJECT_DUPLICATE)
                return None
            except WorkflowAlreadyStartedError:
                pass

            try:
                status = await existing_status()
            except Exception as exc:
                raise ambiguous_status() from exc

            if status in {"FAILED", "TIMED_OUT"}:
                try:
                    # Only failed/timed-out executions are eligible for ID reuse.
                    await start_with_policy(
                        WorkflowIDReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY
                    )
                    return None
                except WorkflowAlreadyStartedError:
                    # A concurrent recoverer may have won the start race. Read
                    # the current owner before deciding the projection outcome.
                    try:
                        status = await existing_status()
                    except Exception as exc:
                        raise ambiguous_status() from exc

            if status in {"RUNNING", "PAUSED"}:
                return outcome(
                    "running",
                    status,
                    None,
                    "An active execution already owns this workflow ID",
                )
            if status == "COMPLETED":
                try:
                    result = await client.get_workflow_handle(run_id).result()
                except Exception as exc:
                    raise ambiguous_status(status) from exc
                # ExecutionWorkflow returns normally with {"status": "failed"}
                # for graph/activity failures. Temporal COMPLETED therefore
                # does not prove application success; read the explicit result.
                app_status = str(
                    result.get("status") if isinstance(result, dict) else ""
                ).lower()
                if app_status not in TERMINAL_STATES:
                    raise ambiguous_status(status)
                return outcome(
                    app_status,
                    status,
                    None
                    if app_status == "succeeded"
                    else str(
                        result.get("error_class") or "workflow_id_conflict"
                    ),
                    "The closed workflow returned its explicit application status",
                )
            terminal = {
                "FAILED": "failed",
                "TIMED_OUT": "failed",
                "CANCELED": "cancelled",
                "TERMINATED": "abandoned",
            }.get(status)
            if terminal is not None:
                return outcome(
                    terminal,
                    status,
                    "workflow_id_conflict",
                    "The workflow ID already belongs to a closed execution",
                )
            raise ambiguous_status(status)

        outcome = self._call(start, timeout=35)
        if outcome is not None:
            self._record_workflow_outcome(run_id, **outcome)

    def decide(
        self,
        run_id: str,
        artifact_revision: str,
        decision: str,
        actor: str,
        *,
        request_id: str | None = None,
    ) -> None:
        run = self._run_snapshot(run_id)
        expires_at = run["approval_expires_at"]
        validation_error: GatewayError | None = None
        if run["status"] == "expired":
            validation_error = GatewayError(
                409, "approval_expired", "The approval wait has expired"
            )
        elif run["status"] != "waiting_for_approval":
            validation_error = GatewayError(
                409, "approval_not_waiting", "The run is not waiting for approval"
            )
        else:
            if expires_at is not None:
                if expires_at.tzinfo is None:
                    expires_at = expires_at.replace(tzinfo=timezone.utc)
                if datetime.now(timezone.utc) >= expires_at:
                    validation_error = GatewayError(
                        409, "approval_expired", "The approval wait has expired"
                    )
            if validation_error is None:
                error = decision_error(
                    {"artifact_revision": artifact_revision, "decision": decision},
                    artifact_revision=str(run["artifact_revision"] or ""),
                    now=datetime.now(timezone.utc),
                    expires_at=expires_at or datetime.max.replace(tzinfo=timezone.utc),
                )
                if error:
                    validation_error = GatewayError(
                        int(error["status_code"]),
                        error["code"],
                        error["message"],
                        error.get("details"),
                    )
        if validation_error is not None and request_id is None:
            raise validation_error
        self._signal_and_wait(
            run_id,
            DECISION_SIGNAL,
            {"artifact_revision": artifact_revision, "decision": decision, "actor": actor},
            request_id=request_id,
            new_request_error=validation_error,
        )

    def cancel(self, run_id: str, *, request_id: str | None = None) -> None:
        run = self._run_snapshot(run_id)
        if request_id is None and (
            run["cancel_requested"] or run["status"] in TERMINAL_STATES
        ):
            return
        self._signal_and_wait(run_id, CANCEL_SIGNAL, {}, request_id=request_id)

    def reconcile(
        self,
        run_id: str,
        effect_key: str,
        resolution: str,
        evidence: str | None = None,
        reason: str | None = None,
        *,
        actor: str | None = None,
        request_id: str | None = None,
    ) -> None:
        from .models import Effect

        run = self._run_snapshot(run_id)
        with self._session_factory() as session:
            effect = session.query(Effect).filter_by(
                tenant_id=run["tenant_id"], run_id=run_id, effect_key=effect_key
            ).one_or_none()
            if effect is None:
                raise GatewayError(404, "effect_not_found", "Effect not found for this run")
            status = effect.status
        if resolution not in {"confirmed", "abandoned"}:
            raise GatewayError(422, "invalid_resolution", "Resolution must be confirmed or abandoned")
        if resolution == "confirmed" and not evidence:
            raise GatewayError(422, "invalid_reconciliation", "Confirmed effects require evidence")
        if resolution == "abandoned" and not reason:
            raise GatewayError(422, "invalid_reconciliation", "Abandoned effects require a reason")
        if request_id is None:
            if status in {"confirmed", "reconciled"} and resolution == "confirmed":
                return
            if status == "abandoned" and resolution == "abandoned":
                return
            if status != "uncertain":
                raise GatewayError(409, "effect_not_uncertain", "Only an uncertain effect can be reconciled")
        self._signal_and_wait(
            run_id,
            RECONCILE_SIGNAL,
            {
                "effect_key": effect_key,
                "resolution": resolution,
                "evidence": evidence,
                "reason": reason,
                "actor": str(actor or ""),
            },
            request_id=request_id,
        )

    def _signal_and_wait(
        self,
        run_id: str,
        signal: str,
        payload: dict[str, Any],
        *,
        request_id: str | None = None,
        new_request_error: GatewayError | None = None,
    ) -> dict[str, Any]:
        import uuid

        stable_request = request_id is not None
        if stable_request:
            request_id = str(request_id)
            if not 1 <= len(request_id) <= 128:
                raise GatewayError(
                    422, "invalid_request_id", "Request IDs must contain 1-128 characters"
                )
        else:
            request_id = uuid.uuid4().hex
        request_hash = signal_request_hash(run_id, signal, payload)
        body = {
            **payload,
            "request_id": request_id,
            "request_hash": request_hash,
        }

        def ambiguous() -> GatewayError:
            return GatewayError(
                504,
                "signal_observation_timeout",
                "The signal was sent but its workflow transition was not observed before the deadline",
                {"run_id": run_id, "request_id": request_id},
            )

        def conclusive(observed: dict[str, Any]) -> dict[str, Any]:
            if observed.get("state") == "unknown":
                raise ambiguous()
            return observed

        async def signal_and_observe(client: Any) -> dict[str, Any]:
            from temporalio.service import RPCError, RPCStatusCode

            handle = client.get_workflow_handle(run_id)

            async def query_observation() -> dict[str, Any]:
                try:
                    return await handle.query(
                        OBSERVATION_QUERY,
                        args=[request_id, request_hash],
                        result_type=dict,
                        rpc_timeout=timedelta(seconds=5),
                    )
                except RPCError as exc:
                    if exc.status not in {
                        RPCStatusCode.UNAVAILABLE,
                        RPCStatusCode.DEADLINE_EXCEEDED,
                    }:
                        raise
                    return {"state": "unknown", "request_id": request_id}

            if stable_request:
                observed = conclusive(await query_observation())
                if observed.get("state") == "completed":
                    return observed
                if new_request_error is not None and not observed.get("seen", False):
                    raise new_request_error
            await handle.signal(signal, arg=body, rpc_timeout=timedelta(seconds=10))
            deadline = time.monotonic() + self._observation_timeout
            while True:
                observed = conclusive(await query_observation())
                if observed.get("state") == "completed":
                    return observed
                if time.monotonic() >= deadline:
                    raise ambiguous()
                await asyncio.sleep(0.05)

        try:
            observed = self._call(signal_and_observe)
        except GatewayError:
            raise
        except TimeoutError as exc:
            # The bridge's total deadline can expire after Temporal accepted
            # the signal. Never expose it as an unclassified internal error.
            raise ambiguous() from exc
        except Exception as exc:
            # Closed handles and RPC failures are inconclusive at this boundary;
            # stable request IDs make a control-plane retry safe.
            raise ambiguous() from exc
        if not observed.get("accepted", False):
            raise GatewayError(
                int(observed.get("status_code", 409)),
                str(observed.get("code") or "signal_rejected"),
                str(observed.get("message") or "The execution engine rejected the signal"),
                observed.get("details"),
            )
        return observed

    def recover(self) -> None:
        """Restart every queued run without one failure aborting the others."""

        from sqlalchemy import select

        from .models import Run

        # The scan transaction is closed before any network RPC. Concurrent
        # recoverers may select the same IDs; start_run relies on workflow-ID
        # conflict handling rather than holding a database claim across RPC.
        with self._session_factory() as session:
            run_ids = list(
                session.scalars(
                    select(Run.run_id)
                    .where(Run.status == "queued")
                    .order_by(Run.created_at, Run.run_id)
                )
            )
        failures: list[str] = []
        for run_id in run_ids:
            try:
                self.start_run(run_id)
            except Exception:
                failures.append(run_id)
                _LOG.exception("Failed to recover Temporal run %s", run_id)
        self.last_recovery_failures = failures
        if failures:
            _LOG.error(
                "Temporal recovery failed for run IDs: %s",
                ", ".join(failures),
            )

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._bridge is not None:
            self._bridge.close()
            self._bridge = None


__all__ = [
    "ExecutionWorkflow",
    "TemporalGateway",
    "GatewayError",
    "WORKFLOW_NAME",
    "DECISION_SIGNAL",
    "CANCEL_SIGNAL",
    "RECONCILE_SIGNAL",
    "OBSERVATION_QUERY",
    "START_ACTIVITY",
    "AGENT_ACTIVITY",
    "EFFECT_ACTIVITY",
    "FAILURE_ACTIVITY",
    "BEGIN_APPROVAL_ACTIVITY",
    "DECIDE_ACTIVITY",
    "EXPIRE_APPROVAL_ACTIVITY",
    "CANCEL_ACTIVITY",
    "UNCERTAIN_ACTIVITY",
    "RESOLVE_EFFECT_ACTIVITY",
    "FINISH_ACTIVITY",
    "resource_for_node",
    "agent_resource_for_node",
    "estimated_cost_for_node",
    "resource_task_queues",
    "task_queue_for_node",
    "ready_nodes",
    "build_input_manifest",
    "missing_optional_inputs",
    "required_failure",
    "approval_revision",
    "decision_error",
    "retry_policy_for_node",
    "budget_error",
    "activity_error_info",
    "signal_request_hash",
]
