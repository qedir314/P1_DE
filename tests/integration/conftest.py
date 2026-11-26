from pathlib import Path

import pytest
from psycopg import sql

from quake_pipeline.db.migrate import _connect_from_env, run_migrations

MIGRATIONS_DIR = Path(__file__).resolve().parents[2] / "migrations"
KEPT_TABLES = {("ops", "schema_migrations"), ("gold", "dim_date")}


def _connect_to_test_database():
    """Connect, and stop the whole run unless the database is named as a test database."""
    # Every fixture connection goes through here, so no database is changed before this check.
    conn = _connect_from_env()
    name = conn.info.dbname
    if not name.endswith("_test"):
        conn.close()
        pytest.exit(
            f"POSTGRES_DB is {name!r}. The integration tests empty the pipeline tables, so "
            "they only run against a database whose name ends in _test, for example "
            "POSTGRES_DB=quakes_test.",
            returncode=1,
        )
    return conn


@pytest.fixture(scope="session")
def _migrated_database():
    """Migrate the test database once per test run."""
    conn = _connect_to_test_database()
    try:
        run_migrations(conn, MIGRATIONS_DIR)
    finally:
        conn.close()


@pytest.fixture
def db_conn(_migrated_database):
    """Connection to the migrated database, with all pipeline tables emptied."""
    conn = _connect_to_test_database()
    try:
        _empty_pipeline_tables(conn)
        yield conn
    finally:
        conn.close()


def _empty_pipeline_tables(conn):
    tables = conn.execute(
        "SELECT schemaname, tablename FROM pg_tables "
        "WHERE schemaname IN ('ops', 'bronze', 'silver', 'gold')"
    ).fetchall()
    to_empty = [sql.Identifier(*table) for table in tables if table not in KEPT_TABLES]
    if to_empty:
        # One TRUNCATE that names every table satisfies the foreign keys between them.
        conn.execute(
            sql.SQL("TRUNCATE TABLE {} RESTART IDENTITY").format(sql.SQL(", ").join(to_empty))
        )
