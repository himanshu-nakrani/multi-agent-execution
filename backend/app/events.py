"""Atomic event append shared by control-plane and execution writers."""

from __future__ import annotations

from copy import deepcopy
from typing import Literal

from sqlalchemy import func, update
from sqlalchemy.orm import Session

from .contracts import hash_value
from .models import Event, Run


def append_event(
    session: Session,
    run: Run,
    event_type: str,
    payload: dict | None = None,
    *,
    projection: Literal["always", "contiguous"] = "contiguous",
) -> Event:
    """Allocate the next sequence while holding the run row's database lock.

    The counter update and event insert commit in the caller's transaction.
    ``projection`` describes how the caller folds the event into its run view:
    the local adapter always folds synchronously; other writers advance only
    across a contiguous projected prefix.
    """

    allocated = session.execute(
        update(Run)
        .where(Run.tenant_id == run.tenant_id, Run.run_id == run.run_id)
        .values(last_event_seq=func.coalesce(Run.last_event_seq, 0) + 1)
        .returning(Run.last_event_seq, Run.projection_seq, Run.status)
    ).one()
    seq, projected_seq, locked_status = allocated
    # The identity map may contain a status read before another process
    # committed cancellation or a decision. Use the row state returned by the
    # same locked UPDATE for both the event payload and subsequent projection.
    run.status = locked_status
    body = deepcopy(payload or {})
    body.setdefault("run_status", locked_status)
    event = Event(
        event_id=f"evt_{hash_value([run.run_id, seq])[:32]}",
        run_id=run.run_id,
        tenant_id=run.tenant_id,
        seq=seq,
        schema_version=1,
        type=event_type,
        trace_id=f"trace_{hash_value([run.tenant_id, run.run_id])[:24]}",
        payload=body,
    )
    session.add(event)
    if projection == "always" or int(projected_seq or 0) >= seq - 1:
        run.projection_seq = seq
    return event


__all__ = ["append_event"]
