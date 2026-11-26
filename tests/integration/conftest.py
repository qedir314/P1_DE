from pathlib import Path

import pytest
from psycopg import sql

from quake_pipeline.db.migrate import _connect_from_env, run_migrations

MIGRATIONS_DIR = Path(__file__).resolve().parents[2] / "migrations"
MAX_ROWS_SAFE_TO_WIPE = 50_000
KEPT_TABLES = {("ops", "schema_migrations"), ("gold", "dim_date")}


@pytest.fixture(scope="session")
def _migrated_database():
    """Migrate the test database once, and refuse to use one that holds the full backfill."""
    conn = _connect_from_env()
    try:
        run_migrations(conn, MIGRATIONS_DIR)
        bronze = conn.execute("SELECT to_regclass('bronze.earthquakes_raw')").fetchone()[0]
        if bronze is not None:
            rows = conn.execute("SELECT count(*) FROM bronze.earthquakes_raw").fetchone()[0]
            if rows > MAX_ROWS_SAFE_TO_WIPE:
                pytest.exit(
                    f"bronze.earthquakes_raw holds {rows} rows. This looks like the full backfill "
                    "database, and the tests refuse to empty it. Set POSTGRES_DB to a test "
                    "database.",
                    returncode=1,
                )
    finally:
        conn.close()


@pytest.fixture
def db_conn(_migrated_database):
    """Connection to the migrated database, with all pipeline tables emptied."""
    conn = _connect_from_env()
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
