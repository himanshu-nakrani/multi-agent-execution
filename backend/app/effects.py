"""Mock external effects with explicit dedup, lookup, and ambiguity behavior."""

from __future__ import annotations

import uuid
from typing import Any

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, sessionmaker

from .contracts import derive_effect_key, hash_value
from .db import SessionLocal
from .models import OutboxEntry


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

            receipt_ref = (
                f"receipt_{uuid.uuid4().hex}"
                if mode == "non_confirmable"
                else f"receipt_{hash_value([tenant_id, key, artifact_revision])[:32]}"
            )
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
                existing = session.scalars(
                    select(OutboxEntry).where(
                        OutboxEntry.tenant_id == tenant_id,
                        OutboxEntry.effect_key == key,
                    )
                ).first()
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
