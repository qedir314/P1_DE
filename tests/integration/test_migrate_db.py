import logging
import shutil
import uuid
from pathlib import Path

import psycopg
import pytest
from psycopg import sql

from quake_pipeline.config import get_settings
from quake_pipeline.db.migrate import MigrationError, _connect_from_env, run_migrations

pytestmark = pytest.mark.integration

REAL_MIGRATIONS = Path(__file__).resolve().parents[2] / "migrations"


def connect_to(conn, *, dbname=None, autocommit=True):
    """Open another connection to the same server, by default to the same database."""
    return psycopg.connect(
        conn.info.dsn,
        dbname=dbname or conn.info.dbname,
        password=conn.info.password,
        autocommit=autocommit,
    )


@pytest.fixture
def empty_db(db_conn):
    """Connection to a new, completely empty database that is dropped after the test."""
    name = f"migrate_test_{uuid.uuid4().hex}"
    db_conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    conn = None
    try:
        conn = connect_to(db_conn, dbname=name)
        yield conn
    finally:
        if conn is not None:
            conn.close()
        db_conn.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))


@pytest.fixture
def directory(tmp_path):
    """Migrations directory with the real 001 and one small test migration."""
    shutil.copy(REAL_MIGRATIONS / "001_schemas.sql", tmp_path)
    write(tmp_path, "002_first.sql", "CREATE TABLE ops.first (id INT);\n")
    return tmp_path


def write(directory, name, text):
    (directory / name).write_bytes(text.encode())


def recorded(conn):
    rows = conn.execute("SELECT filename FROM ops.schema_migrations ORDER BY filename").fetchall()
    return [row[0] for row in rows]


def exists(conn, table):
    return conn.execute("SELECT to_regclass(%s)", (table,)).fetchone()[0] is not None


def lock_is_free(conn):
    """Try the migration lock from another session, because a session can re-take its own lock."""
    # Closing the other session releases the lock again.
    other = connect_to(conn)
    try:
        query = "SELECT pg_try_advisory_lock(hashtext('quake_pipeline.migrate'))"
        return other.execute(query).fetchone()[0]
    finally:
        other.close()


def test_real_migrations_build_database_from_zero(empty_db):
    run_migrations(empty_db, REAL_MIGRATIONS)

    schemas = empty_db.execute("SELECT nspname FROM pg_namespace").fetchall()
    assert {("ops",), ("bronze",), ("silver",), ("gold",)} <= set(schemas)
    assert "001_schemas.sql" in recorded(empty_db)


def test_second_run_applies_nothing(empty_db, directory):
    assert run_migrations(empty_db, directory) == ["001_schemas.sql", "002_first.sql"]
    assert run_migrations(empty_db, directory) == []
    assert recorded(empty_db) == ["001_schemas.sql", "002_first.sql"]


def test_failing_migration_rolls_back_and_is_not_recorded(empty_db, directory):
    write(directory, "003_bad.sql", "CREATE TABLE ops.bad (id INT);\nSELECT 1/0;\n")
    write(directory, "004_later.sql", "CREATE TABLE ops.later (id INT);\n")

    with pytest.raises(MigrationError, match="003_bad.sql"):
        run_migrations(empty_db, directory)

    assert not exists(empty_db, "ops.bad")
    assert not exists(empty_db, "ops.later")
    assert recorded(empty_db) == ["001_schemas.sql", "002_first.sql"]

    (directory / "004_later.sql").unlink()
    write(directory, "003_bad.sql", "CREATE TABLE ops.bad (id INT);\n")
    assert run_migrations(empty_db, directory) == ["003_bad.sql"]


def test_file_and_its_record_commit_together(empty_db, directory):
    # The file succeeds, but recording it fails because it already inserted its own name.
    write(
        directory,
        "003_half.sql",
        "CREATE TABLE ops.half (id INT);\n"
        "INSERT INTO ops.schema_migrations (filename, checksum) VALUES ('003_half.sql', 'x');\n",
    )

    with pytest.raises(MigrationError, match="003_half.sql"):
        run_migrations(empty_db, directory)

    assert not exists(empty_db, "ops.half")
    assert recorded(empty_db) == ["001_schemas.sql", "002_first.sql"]


def test_edited_applied_file_raises(empty_db, directory):
    run_migrations(empty_db, directory)
    write(directory, "002_first.sql", "CREATE TABLE ops.first (id BIGINT);\n")
    write(directory, "003_new.sql", "CREATE TABLE ops.new (id INT);\n")

    with pytest.raises(MigrationError, match="002_first.sql was edited"):
        run_migrations(empty_db, directory)

    assert not exists(empty_db, "ops.new")
    assert recorded(empty_db) == ["001_schemas.sql", "002_first.sql"]


def test_lower_number_added_later_is_applied(empty_db, directory):
    write(directory, "003_second.sql", "CREATE TABLE ops.second (id INT);\n")
    (directory / "002_first.sql").unlink()
    run_migrations(empty_db, directory)

    write(directory, "002_first.sql", "CREATE TABLE ops.first (id INT);\n")

    assert run_migrations(empty_db, directory) == ["002_first.sql"]


def test_missing_applied_file_only_warns(empty_db, directory, caplog):
    run_migrations(empty_db, directory)
    (directory / "002_first.sql").unlink()

    with caplog.at_level(logging.WARNING):
        assert run_migrations(empty_db, directory) == []

    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert "002_first.sql" in warnings[0]


def test_lock_released_after_success_and_after_failure(empty_db, directory):
    run_migrations(empty_db, directory)
    assert lock_is_free(empty_db)

    write(directory, "003_bad.sql", "SELECT 1/0;\n")
    with pytest.raises(MigrationError):
        run_migrations(empty_db, directory)
    assert lock_is_free(empty_db)


def test_waits_while_lock_is_held(empty_db, directory):
    with connect_to(empty_db) as other:
        other.execute("SELECT pg_advisory_lock(hashtext('quake_pipeline.migrate'))")
        empty_db.execute("SET lock_timeout = '500ms'")

        with pytest.raises(psycopg.errors.LockNotAvailable):
            run_migrations(empty_db, directory)

    assert not exists(empty_db, "ops.schema_migrations")


def test_requires_autocommit(empty_db, directory):
    with connect_to(empty_db, autocommit=False) as conn:
        with pytest.raises(MigrationError, match="autocommit"):
            run_migrations(conn, directory)

    assert not exists(empty_db, "ops.schema_migrations")


def test_refuses_open_transaction(empty_db, directory):
    with empty_db.transaction():
        with pytest.raises(MigrationError, match="open transaction"):
            run_migrations(empty_db, directory)

    assert not exists(empty_db, "ops.schema_migrations")
    assert lock_is_free(empty_db)


def test_db_conn_is_migrated_utc_autocommit(db_conn):
    assert "001_schemas.sql" in recorded(db_conn)
    assert db_conn.execute("SHOW timezone").fetchone()[0] == "UTC"
    assert db_conn.autocommit is True


def test_db_conn_checks_its_own_database(_migrated_database, monkeypatch, request):
    # POSTGRES_DB changes after the session check: db_conn must still refuse to empty it.
    name = f"migrate_guard_{uuid.uuid4().hex}"
    admin = _connect_from_env()
    admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    try:
        with connect_to(admin, dbname=name) as other:
            other.execute("CREATE SCHEMA bronze")
            other.execute("CREATE TABLE bronze.sentinel (id INT)")
            other.execute("INSERT INTO bronze.sentinel VALUES (1)")
            monkeypatch.setenv("POSTGRES_DB", name)
            get_settings.cache_clear()

            with pytest.raises(pytest.exit.Exception, match="_test"):
                request.getfixturevalue("db_conn")

            assert other.execute("SELECT count(*) FROM bronze.sentinel").fetchone()[0] == 1
    finally:
        get_settings.cache_clear()
        admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))
        admin.close()
