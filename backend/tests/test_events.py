"""Concurrency and projection tests for the shared event allocator."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker

from app.db import Base
from app.events import append_event
from app.models import Event, Run


def make_run(run_id: str = "run_events") -> Run:
    return Run(
        run_id=run_id,
        engine_id=f"engine-{run_id}",
        tenant_id="tenant-a",
        workflow_id="wf-events",
        workflow_revision=1,
        status="running",
        started_by="author-a",
    )


def test_concurrent_sessions_allocate_contiguous_sequences(tmp_path):
    database = create_engine(
        f"sqlite:///{tmp_path / 'events.db'}",
        connect_args={"check_same_thread": False},
    )
    Base.metadata.create_all(database)
    sessions = sessionmaker(bind=database, class_=Session, expire_on_commit=False)
    with sessions() as session:
        session.add(make_run())
        session.commit()
    barrier = Barrier(2)

    def append(number: int) -> int:
        with sessions() as session:
            run = session.get(Run, "run_events")
            barrier.wait(timeout=5)
            event = append_event(session, run, f"event.{number}", {"number": number})
            session.commit()
            return event.seq

    with ThreadPoolExecutor(max_workers=2) as pool:
        sequences = list(pool.map(append, range(2)))

    assert sorted(sequences) == [1, 2]
    with sessions() as session:
        events = list(session.scalars(select(Event).order_by(Event.seq)))
        assert [event.seq for event in events] == [1, 2]
        assert len({event.event_id for event in events}) == 2
        assert len({event.trace_id for event in events}) == 1
        run = session.get(Run, "run_events")
        assert run.last_event_seq == 2
        assert run.projection_seq == 2
    database.dispose()


def test_contiguous_projection_preserves_existing_lag(tmp_path):
    database = create_engine(f"sqlite:///{tmp_path / 'lag.db'}")
    Base.metadata.create_all(database)
    with Session(database) as session:
        run = make_run()
        run.last_event_seq = 4
        run.projection_seq = 2
        session.add(run)
        session.flush()
        for seq in range(1, 5):
            session.add(
                Event(
                    event_id=f"evt-{seq}",
                    run_id=run.run_id,
                    tenant_id=run.tenant_id,
                    seq=seq,
                    type="existing",
                    trace_id="trace-existing",
                    payload={},
                )
            )
        event = append_event(session, run, "new", projection="contiguous")
        assert event.seq == 5
        assert run.last_event_seq == 5
        assert run.projection_seq == 2
        session.commit()
    database.dispose()


def test_append_autoflushes_a_new_run_before_allocating(tmp_path):
    database = create_engine(f"sqlite:///{tmp_path / 'new.db'}")
    Base.metadata.create_all(database)
    with Session(database) as session:
        run = make_run("run_new")
        session.add(run)
        event = append_event(session, run, "run.created", projection="contiguous")
        session.commit()
        assert event.seq == 1
        assert run.last_event_seq == 1
        assert run.projection_seq == 1
    database.dispose()


def test_append_uses_status_returned_under_the_allocation_lock(tmp_path):
    database = create_engine(f"sqlite:///{tmp_path / 'status.db'}")
    Base.metadata.create_all(database)
    sessions = sessionmaker(bind=database, class_=Session, expire_on_commit=False)
    with sessions() as session:
        session.add(make_run("run_status"))
        session.commit()

    with sessions() as stale:
        run = stale.get(Run, "run_status")
        assert run.status == "running"
        stale.commit()  # Retain the stale identity-map value without a read lock.
        with sessions() as writer:
            locked = writer.get(Run, "run_status")
            locked.status = "cancelled"
            locked.cancel_requested = True
            writer.commit()

        event = append_event(stale, run, "approval.rejected", projection="always")
        stale.commit()
        assert event.payload["run_status"] == "cancelled"
        assert run.status == "cancelled"

    with sessions() as session:
        persisted = session.scalar(select(Event).where(Event.run_id == "run_status"))
        assert persisted.payload["run_status"] == "cancelled"
    database.dispose()
