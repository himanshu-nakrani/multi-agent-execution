"""Database session and schema lifecycle."""

from __future__ import annotations

from collections.abc import Generator

from sqlalchemy import create_engine, inspect
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker

from .config import settings


class Base(DeclarativeBase):
    pass


connect_args = (
    {"check_same_thread": False} if settings.database_url.startswith("sqlite") else {}
)
engine = create_engine(
    settings.database_url,
    connect_args=connect_args,
    pool_pre_ping=True,
    future=True,
)
SessionLocal = sessionmaker(bind=engine, class_=Session, expire_on_commit=False)


def get_db() -> Generator[Session, None, None]:
    with SessionLocal() as session:
        yield session


def _lock_schema(connection) -> None:
    # Keep the original lock keys so old and new application processes exclude
    # one another during a rolling upgrade. The lock covers create_all too:
    # checking for a missing table and creating it must be one locked operation.
    if connection.dialect.name == "postgresql":
        connection.exec_driver_sql(
            "SELECT pg_advisory_xact_lock("
            "hashtext('multi-agent-execution'), hashtext('effect-column-upgrade'))"
        )


def _upgrade_columns(connection, table: str, additions: dict[str, str]) -> None:
    columns = {column["name"] for column in inspect(connection).get_columns(table)}
    for name, column_type in additions.items():
        if name not in columns:
            connection.exec_driver_sql(
                f"ALTER TABLE {table} ADD COLUMN {name} {column_type}"
            )


def _upgrade_effect_columns(connection, *, lock: bool = True) -> None:
    if lock:
        _lock_schema(connection)
    _upgrade_columns(
        connection,
        "effect",
        {"claim_lease_id": "VARCHAR(64)", "claim_ordinal": "INTEGER"},
    )


def _upgrade_idempotency_columns(connection) -> None:
    _upgrade_columns(connection, "idempotency_record", {"claim_actor": "VARCHAR(128)"})


def init_db() -> None:
    # Importing models registers every table before create_all.
    from . import models  # noqa: F401

    # Table creation and alterations share one transaction and, on Postgres,
    # one advisory lock. A second process re-inspects only after the first commit.
    with engine.begin() as connection:
        _lock_schema(connection)
        Base.metadata.create_all(bind=connection)
        _upgrade_effect_columns(connection, lock=False)
        _upgrade_idempotency_columns(connection)
