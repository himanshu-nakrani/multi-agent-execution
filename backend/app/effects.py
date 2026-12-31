"""Mock external effects with atomic claims, dedup, and ambiguity behavior."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, sessionmaker

from .contracts import derive_effect_key, hash_value
from .db import SessionLocal
from .models import Effect, NodeAttempt, OutboxEntry, Run

_TERMINAL_STATES = frozenset(
    {"succeeded", "failed", "cancelled", "expired", "rejected", "abandoned"}
)
_CONFIRMABLE_MODES = frozenset({"dedup", "queryable"})


@dataclass(frozen=True)
class EffectClaim:
    status: str
    receipt_ref: str | None = None
    destination: str | None = None
    claim_ordinal: int | None = None
    claim_lease_id: str | None = None
    recovered: bool = False
    changed: bool = False


@dataclass(frozen=True)
class EffectConfirmation:
    status: str
    effect_changed: bool = False
    confirmed: bool = False
    attempt_completed: bool = False
    attempt_uncertain: bool = False
    stale: bool = False


def _claim_snapshot(
    effect: Effect,
    *,
    status: str | None = None,
    recovered: bool = False,
    changed: bool = False,
) -> EffectClaim:
    return EffectClaim(
        status=status or effect.status,
        receipt_ref=effect.receipt_ref,
        destination=effect.destination,
        claim_ordinal=effect.claim_ordinal,
        claim_lease_id=effect.claim_lease_id,
        recovered=recovered,
        changed=changed,
    )


def _latest_attempt(
    session: Session, *, tenant_id: str, run_id: str, node_id: str
) -> NodeAttempt | None:
    return session.scalar(
        select(NodeAttempt)
        .where(
            NodeAttempt.tenant_id == tenant_id,
            NodeAttempt.run_id == run_id,
            NodeAttempt.node_id == node_id,
        )
        .order_by(NodeAttempt.ordinal.desc())
        .limit(1)
    )


def _current_lease_exists(
    *,
    tenant_id: str,
    run_id: str,
    node_id: str,
    ordinal: int,
    lease_id: str,
    running_only: bool = False,
) -> Any:
    attempt_scope = (
        NodeAttempt.tenant_id == tenant_id,
        NodeAttempt.run_id == run_id,
        NodeAttempt.node_id == node_id,
    )
    latest_ordinal = (
        select(func.max(NodeAttempt.ordinal)).where(*attempt_scope).scalar_subquery()
    )
    predicates = [
        *attempt_scope,
        NodeAttempt.ordinal == ordinal,
        NodeAttempt.ordinal == latest_ordinal,
        NodeAttempt.lease_id == lease_id,
    ]
    if running_only:
        predicates.append(NodeAttempt.status == "running")
    return select(NodeAttempt.lease_id).where(*predicates).exists()


def _run_accepting_completion(*, tenant_id: str, run_id: str) -> Any:
    return (
        select(Run.run_id)
        .where(
            Run.tenant_id == tenant_id,
            Run.run_id == run_id,
            Run.cancel_requested.is_(False),
            Run.status.in_({"running", "needs_reconciliation"}),
            Run.status.not_in(_TERMINAL_STATES),
        )
        .exists()
    )


def _lock_run(session: Session, *, tenant_id: str, run_id: str) -> Run | None:
    return session.scalar(
        select(Run)
        .where(Run.tenant_id == tenant_id, Run.run_id == run_id)
        .with_for_update()
    )


def resume_run_if_resolved(
    session: Session, *, tenant_id: str, run_id: str
) -> Run | None:
    """Restore scheduling or an approval wait after rechecking every effect."""

    run = _lock_run(session, tenant_id=tenant_id, run_id=run_id)
    if (
        run is None
        or run.cancel_requested
        or run.status in _TERMINAL_STATES
        or run.status not in {"running", "needs_reconciliation", "waiting_for_approval"}
    ):
        return run
    # The SELECT autoflushes the confirmed/reconciled effect. On PostgreSQL the
    # row lock above serializes this recheck with every other resolution; on
    # SQLite the effect write has already acquired the database write lock.
    uncertain = session.scalar(
        select(Effect.id)
        .where(
            Effect.tenant_id == tenant_id,
            Effect.run_id == run_id,
            Effect.status == "uncertain",
        )
        .limit(1)
    )
    if uncertain is None:
        waiting_approval = session.scalar(
            select(NodeAttempt.lease_id)
            .where(
                NodeAttempt.tenant_id == tenant_id,
                NodeAttempt.run_id == run_id,
                NodeAttempt.status == "waiting",
            )
            .limit(1)
        )
        run.status = (
            "waiting_for_approval" if waiting_approval is not None else "running"
        )
        run.finished_at = None
        # Callers expire their identity map after confirmation; flush the run
        # transition now so that cleanup cannot discard the resume write.
        session.flush()
    return run


def claim_effect(
    session_factory: sessionmaker[Session],
    *,
    tenant_id: str,
    run_id: str,
    node_id: str,
    effect_key: str,
    ordinal: int,
    lease_id: str,
    mode: str,
) -> EffectClaim:
    """Claim one database-backed publication lease before destination I/O.

    The conditional ``intended -> started`` update is the single-flight boundary;
    process-local locks are deliberately not part of it. A confirmable current
    retry lease may reset an older started claim, but must recover the destination
    receipt before publishing. Non-confirmable ownership instead becomes uncertain.
    """

    if mode not in {*_CONFIRMABLE_MODES, "non_confirmable"}:
        raise ValueError(f"unknown outbox mode: {mode}")
    recovered = False
    for _ in range(4):
        with session_factory() as session:
            current_running = _current_lease_exists(
                tenant_id=tenant_id,
                run_id=run_id,
                node_id=node_id,
                ordinal=ordinal,
                lease_id=lease_id,
                running_only=True,
            )
            claimed = session.execute(
                update(Effect)
                .where(
                    Effect.tenant_id == tenant_id,
                    Effect.effect_key == effect_key,
                    Effect.status == "intended",
                    current_running,
                )
                .values(
                    status="started",
                    claim_ordinal=ordinal,
                    claim_lease_id=lease_id,
                )
            )
            if claimed.rowcount == 1:
                effect = session.scalar(
                    select(Effect).where(
                        Effect.tenant_id == tenant_id,
                        Effect.effect_key == effect_key,
                    )
                )
                if effect is None:
                    raise RuntimeError("claimed effect disappeared")
                result = _claim_snapshot(
                    effect, status="claimed", recovered=recovered, changed=True
                )
                session.commit()
                return result
            session.rollback()

            effect = session.scalar(
                select(Effect).where(
                    Effect.tenant_id == tenant_id,
                    Effect.effect_key == effect_key,
                )
            )
            if effect is None:
                return EffectClaim(status="missing")
            if effect.status in {"confirmed", "reconciled", "uncertain", "abandoned"}:
                return _claim_snapshot(effect, recovered=recovered)

            latest = _latest_attempt(
                session, tenant_id=tenant_id, run_id=run_id, node_id=node_id
            )
            current = bool(
                latest is not None
                and latest.ordinal == ordinal
                and latest.lease_id == lease_id
                and latest.status == "running"
            )
            if not current:
                return _claim_snapshot(effect, status="stale", recovered=recovered)
            if effect.status == "intended":
                continue
            if effect.status != "started":
                return _claim_snapshot(effect, recovered=recovered)
            if (
                effect.claim_ordinal == ordinal
                and effect.claim_lease_id == lease_id
            ):
                return _claim_snapshot(effect, status="duplicate", recovered=recovered)

            ownership = (
                Effect.id == effect.id,
                Effect.status == "started",
                Effect.claim_ordinal == effect.claim_ordinal,
                Effect.claim_lease_id == effect.claim_lease_id,
            )
            if mode == "non_confirmable":
                # Keep the original claim fields as audit evidence of the only
                # delivery that was allowed to cross the network boundary.
                changed = session.execute(
                    update(Effect)
                    .where(*ownership)
                    .values(status="uncertain")
                )
                session.expire_all()
                effect = session.scalar(
                    select(Effect).where(Effect.id == effect.id)
                )
                result = _claim_snapshot(
                    effect,
                    status="uncertain",
                    recovered=recovered,
                    changed=changed.rowcount == 1,
                )
                session.commit()
                return result

            reset = session.execute(
                update(Effect)
                .where(*ownership)
                .values(
                    status="intended",
                    claim_ordinal=None,
                    claim_lease_id=None,
                )
            )
            if reset.rowcount == 1:
                session.commit()
                recovered = True
                continue
            session.rollback()
    return EffectClaim(status="pending", recovered=recovered)


def recover_effect_claim(
    session: Session,
    *,
    tenant_id: str,
    effect_key: str,
    ordinal: int,
    lease_id: str,
    mode: str,
) -> EffectClaim:
    """Recover an owned started claim in the caller's transaction."""

    confirmable = mode in _CONFIRMABLE_MODES
    values: dict[str, Any] = (
        {"status": "intended", "claim_ordinal": None, "claim_lease_id": None}
        if confirmable
        else {"status": "uncertain"}
    )
    changed = session.execute(
        update(Effect)
        .where(
            Effect.tenant_id == tenant_id,
            Effect.effect_key == effect_key,
            Effect.status == "started",
            Effect.claim_ordinal == ordinal,
            Effect.claim_lease_id == lease_id,
        )
        .values(**values)
    )
    session.expire_all()
    effect = session.scalar(
        select(Effect).where(
            Effect.tenant_id == tenant_id,
            Effect.effect_key == effect_key,
        )
    )
    if effect is None:
        return EffectClaim(status="missing")
    return _claim_snapshot(effect, changed=changed.rowcount == 1)


def confirm_effect_claim(
    session: Session,
    *,
    tenant_id: str,
    run_id: str,
    node_id: str,
    effect_key: str,
    ordinal: int,
    lease_id: str,
    receipt_ref: str,
) -> EffectConfirmation:
    """Confirm only the matching claim and current attempt lease.

    Effect, attempt, and run state change in the caller's transaction. A stale
    receipt never succeeds the attempt; it conservatively routes live state to
    reconciliation while retaining the original claim ownership for audit.
    """

    # PostgreSQL must serialize the effect mutation and the all-effect recheck
    # with other confirmations. On SQLite, do not open a read snapshot before
    # the conditional effect write: that write acquires the database lock and
    # makes the subsequent all-effect recheck current.
    if session.get_bind().dialect.name != "sqlite":
        _lock_run(session, tenant_id=tenant_id, run_id=run_id)
    current_lease = _current_lease_exists(
        tenant_id=tenant_id,
        run_id=run_id,
        node_id=node_id,
        ordinal=ordinal,
        lease_id=lease_id,
    )
    changed = session.execute(
        update(Effect)
        .where(
            Effect.tenant_id == tenant_id,
            Effect.effect_key == effect_key,
            Effect.status.in_({"started", "uncertain"}),
            Effect.claim_ordinal == ordinal,
            Effect.claim_lease_id == lease_id,
            current_lease,
        )
        .values(status="confirmed", receipt_ref=receipt_ref)
    )
    effect_changed = changed.rowcount == 1
    session.expire_all()
    effect = session.scalar(
        select(Effect).where(
            Effect.tenant_id == tenant_id,
            Effect.effect_key == effect_key,
        )
    )
    if effect is None:
        return EffectConfirmation(status="missing", stale=True)

    latest = _latest_attempt(
        session, tenant_id=tenant_id, run_id=run_id, node_id=node_id
    )
    claim_matches = bool(
        effect.claim_ordinal == ordinal and effect.claim_lease_id == lease_id
    )
    current = bool(
        latest is not None
        and latest.ordinal == ordinal
        and latest.lease_id == lease_id
    )
    accepted = effect.status in {"confirmed", "reconciled"} and claim_matches and current

    attempt_completed = False
    if accepted:
        accepting = _run_accepting_completion(tenant_id=tenant_id, run_id=run_id)
        completed = session.execute(
            update(NodeAttempt)
            .where(
                NodeAttempt.tenant_id == tenant_id,
                NodeAttempt.run_id == run_id,
                NodeAttempt.node_id == node_id,
                NodeAttempt.ordinal == ordinal,
                NodeAttempt.lease_id == lease_id,
                NodeAttempt.status.in_({"running", "uncertain"}),
                current_lease,
                accepting,
            )
            .values(
                status="succeeded",
                error_class=None,
                finished_at=datetime.now(timezone.utc),
            )
        )
        attempt_completed = completed.rowcount == 1
        # Even an already-completed attempt must recheck the run: a concurrent
        # final confirmation may have committed its effect before this lock was
        # acquired, and must not leave the run stranded in reconciliation.
        resume_run_if_resolved(session, tenant_id=tenant_id, run_id=run_id)
        session.expire_all()
        return EffectConfirmation(
            status=effect.status,
            effect_changed=effect_changed,
            confirmed=effect_changed,
            attempt_completed=attempt_completed,
        )

    if effect.status in {"confirmed", "reconciled", "abandoned"}:
        session.expire_all()
        return EffectConfirmation(status=effect.status, stale=True)

    uncertain = session.execute(
        update(Effect)
        .where(
            Effect.id == effect.id,
            Effect.status.in_({"intended", "started"}),
        )
        .values(status="uncertain")
    )
    attempt_uncertain = session.execute(
        update(NodeAttempt)
        .where(
            NodeAttempt.tenant_id == tenant_id,
            NodeAttempt.run_id == run_id,
            NodeAttempt.node_id == node_id,
            NodeAttempt.ordinal == ordinal,
            NodeAttempt.lease_id == lease_id,
            NodeAttempt.status == "running",
        )
        .values(
            status="uncertain",
            error_class="effect_uncertain",
            finished_at=datetime.now(timezone.utc),
        )
    )
    session.execute(
        update(Run)
        .where(
            Run.tenant_id == tenant_id,
            Run.run_id == run_id,
            Run.cancel_requested.is_(False),
            Run.status.not_in(_TERMINAL_STATES),
        )
        .values(status="needs_reconciliation", finished_at=None)
    )
    session.expire_all()
    return EffectConfirmation(
        status="uncertain",
        effect_changed=uncertain.rowcount == 1,
        attempt_uncertain=attempt_uncertain.rowcount == 1,
        stale=True,
    )


class EffectFault(Exception):
    def __init__(self, message: str, receipt: dict[str, Any]):
        super().__init__(message)
        self.receipt = receipt


class LostAcknowledgement(EffectFault):
    pass


class WorkerCrash(EffectFault):
    """Simulate process loss after destination acceptance, before local ack."""


class MockOutbox:
    def __init__(self, session_factory: sessionmaker[Session] = SessionLocal):
        self.session_factory = session_factory

    @staticmethod
    def _receipt(row: OutboxEntry, *, deduplicated: bool = False) -> dict[str, Any]:
        return {
            "effect_key": row.effect_key,
            "receipt_ref": row.receipt_ref,
            "artifact_revision": row.artifact_revision,
            "destination": row.destination,
            "deduplicated": deduplicated,
        }

    def lookup(
        self,
        tenant_id: str,
        effect_key: str | None = None,
        *,
        receipt_ref: str | None = None,
        mode: str = "queryable",
    ) -> dict[str, Any] | None:
        """Query a confirmable destination; non-confirmable destinations return None."""

        if mode == "non_confirmable" or not (effect_key or receipt_ref):
            return None
        with self.session_factory() as session:
            statement = select(OutboxEntry).where(OutboxEntry.tenant_id == tenant_id)
            if effect_key:
                statement = statement.where(OutboxEntry.effect_key == effect_key)
            if receipt_ref:
                statement = statement.where(OutboxEntry.receipt_ref == receipt_ref)
            row = session.scalars(statement).first()
            return self._receipt(row, deduplicated=True) if row else None

    def publish(
        self,
        *,
        tenant_id: str,
        run_id: str,
        node_id: str,
        operation: str,
        destination: str,
        mode: str = "dedup",
        artifact_revision: str,
        payload: dict[str, Any],
        effect_key: str | None = None,
        lose_ack: bool = False,
        crash_after_accept: bool = False,
    ) -> dict[str, Any]:
        key = effect_key or derive_effect_key(tenant_id, run_id, node_id, operation)
        if mode not in {"dedup", "queryable", "non_confirmable"}:
            raise ValueError(f"unknown outbox mode: {mode}")

        with self.session_factory() as session:
            if mode == "dedup":
                existing = session.scalars(
                    select(OutboxEntry).where(
                        OutboxEntry.tenant_id == tenant_id,
                        OutboxEntry.effect_key == key,
                    )
                ).first()
                if existing:
                    return self._receipt(existing, deduplicated=True)
                # Do not upgrade a read snapshot to a write on SQLite. The
                # deterministic receipt below resolves the remaining insert race.
                session.rollback()

            if mode == "non_confirmable":
                receipt_ref = f"receipt_{uuid.uuid4().hex}"
            elif mode == "dedup":
                # Destination dedup identity is deliberately independent of the
                # artifact revision; the unique receipt resolves insert races.
                receipt_ref = f"receipt_{hash_value([tenant_id, key])[:32]}"
            else:
                receipt_ref = f"receipt_{hash_value([tenant_id, key, artifact_revision])[:32]}"
            row = OutboxEntry(
                tenant_id=tenant_id,
                effect_key=key,
                destination=destination,
                artifact_revision=artifact_revision,
                payload=payload,
                receipt_ref=receipt_ref,
            )
            session.add(row)
            try:
                session.commit()
            except IntegrityError:
                session.rollback()
                if mode == "non_confirmable":
                    raise
                conflict = select(OutboxEntry).where(
                    OutboxEntry.tenant_id == tenant_id,
                    OutboxEntry.effect_key == key,
                )
                if mode == "queryable":
                    conflict = conflict.where(
                        OutboxEntry.receipt_ref == receipt_ref
                    )
                existing = session.scalars(conflict).first()
                if existing is None:
                    raise
                return self._receipt(existing, deduplicated=True)
            receipt = self._receipt(row)

        # Faults happen only after the destination commit. In particular, the
        # non-confirmable path must never be automatically retried by the engine.
        if crash_after_accept:
            raise WorkerCrash("worker crashed after destination acceptance", receipt)
        if lose_ack:
            raise LostAcknowledgement("destination accepted but acknowledgement was lost", receipt)
        return receipt
