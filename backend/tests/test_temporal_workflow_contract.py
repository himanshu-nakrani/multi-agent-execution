from __future__ import annotations

import asyncio
import copy
from collections import Counter
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, Awaitable, Callable

import pytest

import app.temporal as temporal_module
from app.temporal import (
    AGENT_ACTIVITY,
    CANCEL_ACTIVITY,
    EFFECT_ACTIVITY,
    FINISH_ACTIVITY,
    RESOLVE_EFFECT_ACTIVITY,
    START_ACTIVITY,
    UNCERTAIN_ACTIVITY,
    ExecutionWorkflow,
)


async def _bounded(awaitable: Awaitable[Any], timeout: float = 1.0) -> Any:
    return await asyncio.wait_for(awaitable, timeout=timeout)


def _node(
    node_id: str,
    *,
    depends_on: list[str] | None = None,
    effect_mode: str | None = None,
) -> dict[str, Any]:
    effect = None
    if effect_mode is not None:
        effect = {
            "destination": "mock-outbox",
            "operation": "publish",
            "mode": effect_mode,
        }
    return {
        "id": node_id,
        "agent": f"{node_id}@1",
        "type": "activity",
        "tools": [],
        "depends_on": depends_on or [],
        "optional_depends_on": [],
        "effect": effect,
        "resolved_agent": {
            "id": node_id,
            "revision": 1,
            "resource_limits": {
                "estimated_cost_usd": 0.01,
                "max_wall_clock_s": 60,
                "max_attempts": 2,
            },
            "model_policy": {"output": {"value": node_id}},
        },
    }


def _manifest(nodes: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "run_id": "run-contract",
        "tenant_id": "tenant-a",
        "task_queue": "contract",
        "graph": {
            "nodes": nodes,
            "limits": {"max_cost_usd": 1.0, "max_wall_clock_s": 60},
        },
        "inputs": {},
        "pinned": {},
    }


class _FakeWorkflow:
    """Task-aware Temporal primitives with a frozen clock and no real timers."""

    def __init__(
        self,
        handler: Callable[[str, dict[str, Any]], Awaitable[dict[str, Any]]],
    ) -> None:
        self.workflow = ExecutionWorkflow()
        self.handler = handler
        self.changed = asyncio.Event()
        self.tasks: set[asyncio.Task[Any]] = set()
        self.frozen_now = datetime(2026, 1, 1, tzinfo=timezone.utc)
        self.on_sleep: Callable[[], None] | None = None
        self._reconcile = self.workflow.reconcile
        self._cancel = self.workflow.cancel

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(temporal_module.workflow, "now", lambda: self.frozen_now)
        monkeypatch.setattr(temporal_module.workflow, "execute_activity", self.execute_activity)
        monkeypatch.setattr(temporal_module.workflow, "wait_condition", self.wait_condition)
        monkeypatch.setattr(self.workflow, "reconcile", self.reconcile)
        monkeypatch.setattr(self.workflow, "cancel", self.cancel)
        monkeypatch.setattr(
            temporal_module,
            "asyncio",
            SimpleNamespace(
                CancelledError=asyncio.CancelledError,
                TimeoutError=asyncio.TimeoutError,
                create_task=self.create_task,
                gather=self.gather,
                sleep=self.sleep,
            ),
        )

    def create_task(self, coroutine: Awaitable[Any]) -> asyncio.Task[Any]:
        task = asyncio.create_task(coroutine)
        self.tasks.add(task)
        task.add_done_callback(self._task_done)
        return task

    def _task_done(self, task: asyncio.Task[Any]) -> None:
        self.tasks.discard(task)
        self.changed.set()

    async def gather(self, *args: Any, **kwargs: Any) -> Any:
        return await asyncio.gather(*args, **kwargs)

    async def sleep(self, seconds: float) -> None:
        # Advance no wall clock. A call-soon future yields to peer workflow tasks
        # without using a real timer or a busy loop.
        del seconds
        if self.on_sleep is not None:
            self.on_sleep()
        loop = asyncio.get_running_loop()
        yielded = loop.create_future()

        def resolve_yield() -> None:
            if not yielded.done():
                yielded.set_result(None)

        loop.call_soon(resolve_yield)
        await yielded
        self.changed.set()

    async def execute_activity(
        self, name: str, *, args: list[dict[str, Any]], **kwargs: Any
    ) -> dict[str, Any]:
        del kwargs
        try:
            return await self.handler(name, args[0])
        finally:
            self.changed.set()

    async def wait_condition(
        self,
        predicate: Callable[[], bool],
        *,
        timeout: float | None = None,
        timeout_summary: str | None = None,
    ) -> None:
        assert timeout is None, timeout_summary
        while not predicate():
            self.changed.clear()
            if predicate():
                return
            await self.changed.wait()

    def reconcile(self, payload: dict[str, Any]) -> None:
        self._reconcile(payload)
        self.changed.set()

    def cancel(self, payload: dict[str, Any]) -> None:
        self._cancel(payload)
        self.changed.set()

    async def cleanup(self, *tasks: asyncio.Task[Any]) -> None:
        owned = {*(self.tasks), *(task for task in tasks if not task.done())}
        for task in owned:
            task.cancel()
        if owned:
            await _bounded(asyncio.gather(*owned, return_exceptions=True))


async def _cleanup_tasks(*tasks: asyncio.Task[Any]) -> None:
    owned = {task for task in tasks if not task.done()}
    for task in owned:
        task.cancel()
    if owned:
        await _bounded(asyncio.gather(*owned, return_exceptions=True))


@pytest.mark.parametrize("resolution_order", [("left", "right"), ("right", "left")])
@pytest.mark.asyncio
@pytest.mark.xfail(
    strict=True,
    reason=(
        "BUG-003: one workflow reconciliation slot loses a simultaneous uncertain "
        "effect; the peer is dispatched again instead of remaining independently resolvable"
    ),
)
async def test_simultaneous_non_confirmable_effects_resolve_in_either_order_without_recomputation(
    monkeypatch: pytest.MonkeyPatch, resolution_order: tuple[str, str]
) -> None:
    # Arrange: two independent lost acknowledgements become uncertain together;
    # their dependent must run once, only after both operator resolutions.
    calls: Counter[str] = Counter()
    resolutions: list[str] = []
    both_uncertain = asyncio.Event()
    recomputed = asyncio.Event()
    sources = {"left", "right"}

    async def activity(name: str, payload: dict[str, Any]) -> dict[str, Any]:
        node_id = str(payload.get("node_id") or "")
        if name == START_ACTIVITY:
            return {"status": "running"}
        if name == AGENT_ACTIVITY:
            calls[f"agent:{node_id}"] += 1
            if node_id in sources and calls[f"agent:{node_id}"] > 1:
                recomputed.set()
            return {
                "status": "succeeded",
                "output_ref": f"artifact:///{node_id}",
                "output_hash": f"hash-{node_id}",
                "ordinal": 1,
                "lease_id": f"lease-{node_id}",
                "node_reserved_usd": 0.01,
            }
        if name == EFFECT_ACTIVITY:
            calls[f"effect:{node_id}"] += 1
            raise TimeoutError("lost non-confirmable acknowledgement")
        if name == UNCERTAIN_ACTIVITY:
            calls[f"uncertain:{node_id}"] += 1
            if all(calls[f"uncertain:{source}"] == 1 for source in sources):
                both_uncertain.set()
            return {
                **copy.deepcopy(payload["agent_result"]),
                "status": "needs_reconciliation",
                "run_status": "needs_reconciliation",
                "effect_key": f"key-{node_id}",
                "effect_status": "uncertain",
                "receipt_ref": None,
            }
        if name == RESOLVE_EFFECT_ACTIVITY:
            calls[f"resolve:{node_id}"] += 1
            resolutions.append(node_id)
            return {
                **copy.deepcopy(payload["agent_result"]),
                "status": "succeeded",
                "run_status": "running",
                "effect_key": payload["effect_key"],
                "effect_status": "reconciled",
                "receipt_ref": payload["evidence"],
            }
        if name == FINISH_ACTIVITY:
            return {
                "status": payload["status"],
                "completed_nodes": payload.get("completed_nodes") or [],
            }
        raise AssertionError(f"unexpected activity: {name}")

    fake = _FakeWorkflow(activity)
    fake.install(monkeypatch)
    workflow = fake.workflow
    manifest = _manifest(
        [
            _node("left", effect_mode="non_confirmable"),
            _node("right", effect_mode="non_confirmable"),
            _node("dependent", depends_on=["left", "right"]),
        ]
    )
    run_task = asyncio.create_task(workflow.run(manifest))
    waiters: list[asyncio.Task[Any]] = []
    try:
        await _bounded(both_uncertain.wait())
        for node_id in resolution_order:
            fake.reconcile(
                {
                    "request_id": f"resolve-{node_id}",
                    "effect_key": f"key-{node_id}",
                    "resolution": "confirmed",
                    "evidence": f"receipt-{node_id}",
                    "actor": "operator-a",
                }
            )

        recomputed_waiter = asyncio.create_task(recomputed.wait())
        waiters.append(recomputed_waiter)
        await _bounded(
            asyncio.wait(
                {run_task, recomputed_waiter},
                return_when=asyncio.FIRST_COMPLETED,
            )
        )

        # Act/assert: neither resolution order may recompute a model or effect.
        assert not recomputed.is_set(), (
            f"BUG-003 recomputed an effect after resolution order {resolution_order}: "
            f"{dict(calls)}"
        )
        result = await _bounded(run_task)
        assert result["status"] == "succeeded"
        assert result["completed_nodes"] == ["left", "right", "dependent"]
        assert resolutions == list(resolution_order)
        for request_id in ("resolve-left", "resolve-right"):
            assert workflow.observation(request_id)["accepted"] is True
        for node_id in ("left", "right"):
            assert calls[f"agent:{node_id}"] == 1
            assert calls[f"effect:{node_id}"] == 1
            assert calls[f"uncertain:{node_id}"] == 1
            assert calls[f"resolve:{node_id}"] == 1
        assert calls["agent:dependent"] == 1
    finally:
        await _cleanup_tasks(run_task, *waiters)
        await fake.cleanup()


@pytest.mark.asyncio
@pytest.mark.xfail(
    strict=True,
    reason=(
        "BUG-007: persistent confirmable ambiguity is re-driven after cancellation; "
        "the cancel observation cannot settle while the effect task never exits"
    ),
)
async def test_persistent_confirmable_ambiguity_cancellation_settles_without_redrive(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange: every confirmable attempt remains pending. Cancellation must stop
    # re-drive and settle as needs_reconciliation rather than wait forever.
    retry_started = asyncio.Event()
    cancel_recorded = asyncio.Event()
    cancel_settled = asyncio.Event()
    redrive_after_cancel = asyncio.Event()
    uncertain_calls = 0

    async def activity(name: str, payload: dict[str, Any]) -> dict[str, Any]:
        nonlocal uncertain_calls
        if name == START_ACTIVITY:
            return {"status": "running"}
        if name == AGENT_ACTIVITY:
            return {
                "status": "succeeded",
                "output_ref": "artifact:///publish",
                "output_hash": "hash-publish",
                "ordinal": 1,
                "lease_id": "lease-publish",
                "node_reserved_usd": 0.01,
            }
        if name == EFFECT_ACTIVITY:
            if cancel_recorded.is_set():
                redrive_after_cancel.set()
            return {"status": "pending"}
        if name == CANCEL_ACTIVITY:
            cancel_recorded.set()
            return {"status": "running"}
        if name == UNCERTAIN_ACTIVITY:
            uncertain_calls += 1
            return {
                **copy.deepcopy(payload["agent_result"]),
                "status": "needs_reconciliation",
                "run_status": "needs_reconciliation",
                "effect_key": "key-publish",
                "effect_status": "uncertain",
                "receipt_ref": None,
            }
        if name == FINISH_ACTIVITY:
            return {"status": payload["status"]}
        raise AssertionError(f"unexpected activity: {name}")

    fake = _FakeWorkflow(activity)
    fake.install(monkeypatch)
    fake.on_sleep = retry_started.set
    workflow = fake.workflow
    original_complete = workflow._complete

    def complete(request_id: str, *, accepted: bool, **values: Any) -> None:
        original_complete(request_id, accepted=accepted, **values)
        if request_id == "cancel-1":
            cancel_settled.set()
            fake.changed.set()

    monkeypatch.setattr(workflow, "_complete", complete)
    run_task = asyncio.create_task(
        workflow.run(_manifest([_node("publish", effect_mode="dedup")]))
    )
    waiters: list[asyncio.Task[Any]] = []
    try:
        await _bounded(retry_started.wait())
        fake.cancel({"request_id": "cancel-1"})
        settled_waiter = asyncio.create_task(cancel_settled.wait())
        redrive_waiter = asyncio.create_task(redrive_after_cancel.wait())
        waiters.extend([settled_waiter, redrive_waiter])
        await _bounded(
            asyncio.wait(
                {settled_waiter, redrive_waiter},
                return_when=asyncio.FIRST_COMPLETED,
            )
        )

        # Act/assert: a post-cancel re-drive is a deterministic no-hang failure;
        # a correct implementation settles the cancel through reconciliation.
        assert cancel_settled.is_set(), (
            "cancellation remained pending while the ambiguous effect was re-driven"
        )
        assert not redrive_after_cancel.is_set()
        observation = workflow.observation("cancel-1")
        assert observation["accepted"] is True
        assert observation["status"] == "needs_reconciliation"
        assert uncertain_calls == 1
    finally:
        await _cleanup_tasks(run_task, *waiters)
        await fake.cleanup()
