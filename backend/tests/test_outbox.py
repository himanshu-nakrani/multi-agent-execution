from __future__ import annotations

from pathlib import Path
from typing import Any, Iterator

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker

from app.contracts import derive_effect_key
from app.effects import LostAcknowledgement, MockOutbox, WorkerCrash
from app.models import OutboxEntry


@pytest.fixture
def factory(tmp_path: Path) -> Iterator[sessionmaker[Session]]:
    database = create_engine(
        f"sqlite:///{tmp_path / 'outbox.db'}",
        connect_args={"check_same_thread": False},
        pool_pre_ping=True,
    )
    OutboxEntry.__table__.create(database)
    sessions = sessionmaker(bind=database, class_=Session, expire_on_commit=False)
    try:
        yield sessions
    finally:
        database.dispose()


def _publish(outbox: MockOutbox, **overrides: Any) -> dict[str, Any]:
    arguments = {
        "tenant_id": "tenant-a",
        "run_id": "run-a",
        "node_id": "publish",
        "operation": "publish",
        "destination": "mock-outbox",
        "mode": "dedup",
        "artifact_revision": "revision-a",
        "payload": {"value": "durable"},
        "effect_key": "effect-a",
    }
    arguments.update(overrides)
    return outbox.publish(**arguments)


def _rows(factory: sessionmaker[Session]) -> list[OutboxEntry]:
    with factory() as session:
        return list(session.scalars(select(OutboxEntry).order_by(OutboxEntry.id)))


def test_derived_effect_key_is_stable_and_tenant_scoped(
    factory: sessionmaker[Session],
) -> None:
    # Arrange
    outbox = MockOutbox(factory)

    # Act
    tenant_a = _publish(outbox, effect_key=None, tenant_id="tenant-a")
    tenant_b = _publish(outbox, effect_key=None, tenant_id="tenant-b")

    # Assert
    expected_a = derive_effect_key("tenant-a", "run-a", "publish", "publish")
    expected_b = derive_effect_key("tenant-b", "run-a", "publish", "publish")
    assert tenant_a["effect_key"] == expected_a
    assert tenant_b["effect_key"] == expected_b
    assert expected_a != expected_b
    assert tenant_a["receipt_ref"] != tenant_b["receipt_ref"]
    assert [(row.tenant_id, row.effect_key) for row in _rows(factory)] == [
        ("tenant-a", expected_a),
        ("tenant-b", expected_b),
    ]


def test_lookup_scopes_effect_key_and_receipt_to_tenant(
    factory: sessionmaker[Session],
) -> None:
    # Arrange
    outbox = MockOutbox(factory)
    tenant_a = _publish(outbox, tenant_id="tenant-a", artifact_revision="revision-a")
    tenant_b = _publish(
        outbox,
        tenant_id="tenant-b",
        artifact_revision="revision-b",
        payload={"value": "tenant-b"},
    )

    # Act/Assert
    assert outbox.lookup("tenant-a", "effect-a") == {
        **tenant_a,
        "deduplicated": True,
    }
    assert outbox.lookup("tenant-b", "effect-a") == {
        **tenant_b,
        "deduplicated": True,
    }
    assert outbox.lookup("tenant-b", receipt_ref=tenant_a["receipt_ref"]) is None
    assert outbox.lookup("tenant-a", receipt_ref=tenant_b["receipt_ref"]) is None


def test_invalid_publish_mode_is_rejected_without_a_durable_row(
    factory: sessionmaker[Session],
) -> None:
    # Arrange
    outbox = MockOutbox(factory)

    # Act/Assert
    with pytest.raises(ValueError, match="unknown outbox mode"):
        _publish(outbox, mode="invalid")
    assert _rows(factory) == []


@pytest.mark.parametrize(
    "reference",
    [
        {},
        {"effect_key": ""},
        {"receipt_ref": ""},
        {"effect_key": "missing"},
        {"receipt_ref": "missing"},
        {"effect_key": "effect-a", "receipt_ref": "missing"},
    ],
)
def test_missing_unknown_and_mismatched_lookup_references_return_none(
    factory: sessionmaker[Session], reference: dict[str, str]
) -> None:
    # Arrange
    outbox = MockOutbox(factory)
    _publish(outbox)

    # Act
    receipt = outbox.lookup("tenant-a", **reference)

    # Assert
    assert receipt is None


@pytest.mark.parametrize("mode", ["dedup", "queryable"])
def test_confirmable_lookup_supports_effect_key_and_receipt_ref(
    factory: sessionmaker[Session], mode: str
) -> None:
    # Arrange
    outbox = MockOutbox(factory)
    published = _publish(outbox, mode=mode)
    expected = {**published, "deduplicated": True}

    # Act/Assert
    assert outbox.lookup("tenant-a", "effect-a", mode=mode) == expected
    assert (
        outbox.lookup(
            "tenant-a", receipt_ref=published["receipt_ref"], mode=mode
        )
        == expected
    )


def test_non_confirmable_lookup_does_not_disclose_a_receipt(
    factory: sessionmaker[Session],
) -> None:
    # Arrange
    outbox = MockOutbox(factory)
    published = _publish(outbox, mode="non_confirmable")

    # Act/Assert
    assert (
        outbox.lookup("tenant-a", "effect-a", mode="non_confirmable") is None
    )
    assert (
        outbox.lookup(
            "tenant-a",
            receipt_ref=published["receipt_ref"],
            mode="non_confirmable",
        )
        is None
    )
    assert len(_rows(factory)) == 1


@pytest.mark.parametrize("mode", ["dedup", "queryable"])
def test_confirmable_retry_recovers_receipt_after_lost_acknowledgement(
    factory: sessionmaker[Session], mode: str
) -> None:
    # Arrange
    outbox = MockOutbox(factory)
    with pytest.raises(LostAcknowledgement) as caught:
        _publish(outbox, mode=mode, lose_ack=True)

    # Act
    replayed = _publish(outbox, mode=mode)

    # Assert
    assert replayed == {**caught.value.receipt, "deduplicated": True}
    assert len(_rows(factory)) == 1


@pytest.mark.parametrize("mode", ["dedup", "queryable", "non_confirmable"])
@pytest.mark.parametrize(
    ("fault", "error_type"),
    [("lose_ack", LostAcknowledgement), ("crash_after_accept", WorkerCrash)],
)
def test_fault_is_raised_only_after_destination_commit(
    factory: sessionmaker[Session],
    mode: str,
    fault: str,
    error_type: type[Exception],
) -> None:
    # Arrange
    outbox = MockOutbox(factory)

    # Act
    with pytest.raises(error_type) as caught:
        _publish(outbox, mode=mode, **{fault: True})

    # Assert
    receipt = caught.value.receipt
    rows = _rows(factory)
    assert len(rows) == 1
    assert rows[0].tenant_id == "tenant-a"
    assert rows[0].effect_key == receipt["effect_key"] == "effect-a"
    assert rows[0].receipt_ref == receipt["receipt_ref"]
    assert rows[0].artifact_revision == receipt["artifact_revision"] == "revision-a"
    assert rows[0].destination == receipt["destination"] == "mock-outbox"
    assert rows[0].payload == {"value": "durable"}
    looked_up = outbox.lookup("tenant-a", "effect-a", mode=mode)
    if mode == "non_confirmable":
        assert looked_up is None
    else:
        assert looked_up == {**receipt, "deduplicated": True}
