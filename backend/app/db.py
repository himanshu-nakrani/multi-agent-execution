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


def _upgrade_effect_columns(connection) -> None:
    # Postgres advisory transaction locks serialize concurrent application
    # processes. Inspect only after acquiring the lock so the loser sees the
    # winner's committed columns. SQLite retains its original lightweight path.
    if connection.dialect.name == "postgresql":
        connection.exec_driver_sql(
            "SELECT pg_advisory_xact_lock("
            "hashtext('multi-agent-execution'), hashtext('effect-column-upgrade'))"
        )
    columns = {
        column["name"] for column in inspect(connection).get_columns("effect")
    }
    additions = {
        "claim_lease_id": "VARCHAR(64)",
        "claim_ordinal": "INTEGER",
    }
    for name, column_type in additions.items():
        if name not in columns:
            connection.exec_driver_sql(
                f"ALTER TABLE effect ADD COLUMN {name} {column_type}"
            )


def init_db() -> None:
    # Importing models registers every table before create_all.
    from . import models  # noqa: F401

    Base.metadata.create_all(bind=engine)

    # create_all does not alter existing tables. Keep this small, idempotent
    # upgrade beside it so both SQLite and Postgres gain nullable claim ownership.
    with engine.begin() as connection:
        _upgrade_effect_columns(connection)
