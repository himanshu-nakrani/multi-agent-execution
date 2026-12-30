from __future__ import annotations

from types import SimpleNamespace

from sqlalchemy import create_engine, inspect

import app.db as db


def test_sqlite_legacy_effect_upgrade_is_idempotent(tmp_path):
    database = create_engine(f"sqlite:///{tmp_path / 'legacy.db'}")
    try:
        with database.begin() as connection:
            connection.exec_driver_sql(
                "CREATE TABLE effect ("
                "id INTEGER PRIMARY KEY, "
                "tenant_id VARCHAR(64), "
                "effect_key VARCHAR(64))"
            )
            db._upgrade_effect_columns(connection)

        with database.begin() as connection:
            # A second application process re-inspects and performs no ALTER.
            db._upgrade_effect_columns(connection)

        columns = {
            column["name"] for column in inspect(database).get_columns("effect")
        }
        assert {"claim_lease_id", "claim_ordinal"}.issubset(columns)
    finally:
        database.dispose()


def test_postgres_upgrade_locks_before_reinspection(monkeypatch):
    statements = []

    class Connection:
        dialect = SimpleNamespace(name="postgresql")

        def exec_driver_sql(self, statement):
            statements.append(statement)

    class Inspector:
        def get_columns(self, table):
            assert table == "effect"
            assert statements and "pg_advisory_xact_lock" in statements[0]
            return [{"name": "id"}, {"name": "claim_lease_id"}]

    monkeypatch.setattr(db, "inspect", lambda connection: Inspector())
    connection = Connection()
    db._upgrade_effect_columns(connection)

    assert "pg_advisory_xact_lock" in statements[0]
    assert statements[1:] == ["ALTER TABLE effect ADD COLUMN claim_ordinal INTEGER"]


def test_postgres_upgrade_reinspects_existing_columns_after_lock(monkeypatch):
    statements = []

    class Connection:
        dialect = SimpleNamespace(name="postgresql")

        def exec_driver_sql(self, statement):
            statements.append(statement)

    class Inspector:
        def get_columns(self, table):
            return [
                {"name": "id"},
                {"name": "claim_lease_id"},
                {"name": "claim_ordinal"},
            ]

    monkeypatch.setattr(db, "inspect", lambda connection: Inspector())
    db._upgrade_effect_columns(Connection())

    assert len(statements) == 1
    assert "pg_advisory_xact_lock" in statements[0]
