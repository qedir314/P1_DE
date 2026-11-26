"""Apply the SQL files in `migrations/` in order, each exactly once."""

import hashlib
import logging
import os
import re
import sys
import time
from pathlib import Path
from typing import NamedTuple

import psycopg

from quake_pipeline.errors import PipelineError

logger = logging.getLogger(__name__)

FILENAME_PATTERN = re.compile(r"\d{3}_[a-z0-9_]+\.sql", re.ASCII)


class MigrationError(PipelineError):
    """A migration file is invalid, was edited after it was applied, or failed."""


class Migration(NamedTuple):
    filename: str
    checksum: str
    sql: str


def run_migrations(conn: psycopg.Connection, directory: str | Path | None = None) -> list[str]:
    """Apply all pending migrations and return the filenames applied in this call."""
    if not conn.autocommit:
        # Otherwise psycopg opens an outer transaction and the files no longer commit one by one.
        raise MigrationError("The migration runner needs a connection with autocommit=True")
    if conn.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
        # Inside an outer transaction the files would only commit when the caller commits.
        raise MigrationError("The migration runner cannot run inside an open transaction")

    if directory is None:
        directory = os.environ.get("MIGRATIONS_DIR") or "./migrations"
    migrations = [_read_migration(path) for path in _list_migration_files(Path(directory))]

    # The lock belongs to the session, so it covers all the transactions below. If this process
    # dies, PostgreSQL releases the lock when it ends the session, at the latest after the
    # statement that is still running.
    conn.execute("SELECT pg_advisory_lock(hashtext('quake_pipeline.migrate'))")
    try:
        applied = _read_applied(conn)
        _verify_applied(migrations, applied)
        pending = [m for m in migrations if m.filename not in applied]
        for migration in pending:
            _apply(conn, migration)
    finally:
        # A lost connection has already released the lock, and unlocking would hide the real error.
        if not conn.closed:
            conn.execute("SELECT pg_advisory_unlock(hashtext('quake_pipeline.migrate'))")
    return [m.filename for m in pending]


def _list_migration_files(directory: Path) -> list[Path]:
    """Return the SQL files sorted by name, after checking that every name is valid."""
    if not directory.is_dir():
        raise MigrationError(f"Migrations directory does not exist: {directory}")

    files = sorted(directory.glob("*.sql"), key=lambda path: path.name)
    filename_by_number: dict[str, str] = {}
    for path in files:
        if not FILENAME_PATTERN.fullmatch(path.name):
            raise MigrationError(f"Bad migration filename {path.name}, expected NNN_name.sql")
        number = path.name[:3]
        if number in filename_by_number:
            raise MigrationError(
                f"Migration number {number} is used twice: "
                f"{filename_by_number[number]} and {path.name}"
            )
        filename_by_number[number] = path.name
    return files


def _read_migration(path: Path) -> Migration:
    data = path.read_bytes()
    try:
        sql = data.decode("utf-8-sig")  # also accepts the byte order mark some editors add
    except UnicodeDecodeError as exc:
        raise MigrationError(f"Migration file is not valid UTF-8: {path.name}") from exc
    if not sql.strip():
        raise MigrationError(f"Migration file is empty: {path.name}")
    return Migration(path.name, _checksum(data), sql)


def _checksum(data: bytes) -> str:
    """Hash the content so that Windows (CRLF) and Linux (LF) checkouts give the same value."""
    return hashlib.sha256(data.replace(b"\r\n", b"\n")).hexdigest()


def _read_applied(conn: psycopg.Connection) -> dict[str, str]:
    """Return the checksum of every applied file, by filename."""
    # On a new database the table does not exist yet: 001_schemas.sql creates it.
    table = conn.execute("SELECT to_regclass('ops.schema_migrations')").fetchone()[0]
    if table is None:
        return {}
    return dict(conn.execute("SELECT filename, checksum FROM ops.schema_migrations").fetchall())


def _verify_applied(migrations: list[Migration], applied: dict[str, str]) -> None:
    """Stop before any change when a file that is already applied has been edited."""
    for migration in migrations:
        if migration.filename in applied and migration.checksum != applied[migration.filename]:
            raise MigrationError(
                f"{migration.filename} was edited after it was applied. An applied migration must "
                "never be edited: put the change in a new file. A local development database can "
                "simply be recreated."
            )

    on_disk = {migration.filename for migration in migrations}
    for filename in sorted(applied.keys() - on_disk):
        logger.warning("Applied migration %s is not in the migrations directory", filename)


def _apply(conn: psycopg.Connection, migration: Migration) -> None:
    """Run one file and record it in the same transaction, so both happen or neither does."""
    started = time.monotonic()
    try:
        with conn.transaction():
            # Without a parameters argument psycopg runs several statements and leaves % alone.
            conn.execute(migration.sql)
            conn.execute(
                "INSERT INTO ops.schema_migrations (filename, checksum) VALUES (%s, %s)",
                (migration.filename, migration.checksum),
            )
    except psycopg.Error as exc:
        raise MigrationError(f"Migration {migration.filename} failed: {exc}") from exc
    logger.info("Applied %s in %.2f s", migration.filename, time.monotonic() - started)


# Replaced by get_connection() in M2-02.
def _connect_from_env() -> psycopg.Connection:
    for name in ("POSTGRES_USER", "POSTGRES_PASSWORD"):
        if not os.environ.get(name):
            raise MigrationError(f"Required environment variable {name} is not set")
    conn = psycopg.connect(
        host=os.environ.get("POSTGRES_HOST", "postgres"),
        port=os.environ.get("POSTGRES_PORT", "5432"),
        dbname=os.environ.get("POSTGRES_DB", "quakes"),
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        autocommit=True,
    )
    conn.execute("SET TIME ZONE 'UTC'")
    return conn


def main() -> int:
    """Migrate the database named by the POSTGRES_* variables and return the exit code."""
    logging.basicConfig(level=logging.INFO)
    conn = None
    try:
        conn = _connect_from_env()
        applied = run_migrations(conn)
    except (PipelineError, psycopg.Error) as exc:
        logger.error("Migration run failed: %s", exc)
        return 1
    finally:
        if conn is not None:
            conn.close()

    if applied:
        logger.info("Applied migrations: %s", ", ".join(applied))
    else:
        logger.info("database is up to date")
    return 0


if __name__ == "__main__":
    sys.exit(main())
