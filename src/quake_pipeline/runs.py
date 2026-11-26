"""Keep one run active at a time and persist its outcome."""

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from uuid import UUID, uuid4

from psycopg import Connection
from psycopg.pq import TransactionStatus

from quake_pipeline.config import get_build_revision
from quake_pipeline.errors import PipelineError

_RUN_LOCK_KEY = int.from_bytes(b"quakeRun", "big")
_METRIC_COLUMNS = (
    "rows_fetched",
    "rows_bronze",
    "rows_validated",
    "rows_quarantined",
    "rows_silver",
    "rows_gold",
)


class RunAlreadyActiveError(PipelineError):
    """Another database session holds the pipeline run lock."""


def _require_idle_connection(conn: Connection) -> None:
    if conn.info.transaction_status != TransactionStatus.IDLE:
        raise PipelineError("Run tracking requires a connection with no open transaction")


@contextmanager
def run_lock(conn: Connection) -> Iterator[None]:
    """Hold the session lock through the run and fail abandoned runs on entry."""
    _require_idle_connection(conn)
    acquired = False
    try:
        with conn.transaction():
            acquired = conn.execute("SELECT pg_try_advisory_lock(%s)", (_RUN_LOCK_KEY,)).fetchone()[
                0
            ]
            if not acquired:
                raise RunAlreadyActiveError("Another pipeline run is active")
            conn.execute(
                """
                UPDATE ops.pipeline_runs
                SET status = 'failed', finished_at = now(),
                    error_message = 'The previous pipeline process stopped before completing the run.'
                WHERE status = 'running'
                """
            )
        yield
    finally:
        if acquired and not conn.closed:
            if conn.info.transaction_status != TransactionStatus.IDLE:
                conn.rollback()
            with conn.transaction():
                conn.execute("SELECT pg_advisory_unlock(%s)", (_RUN_LOCK_KEY,))


def start_run(
    conn: Connection, run_type: str, window_start: datetime, window_end: datetime
) -> UUID:
    """Commit the new run before any pipeline step starts."""
    _require_idle_connection(conn)
    run_id = uuid4()
    with conn.transaction():
        conn.execute(
            """
            INSERT INTO ops.pipeline_runs (run_id, run_type, window_start, window_end, status, git_sha)
            VALUES (%s, %s, %s, %s, 'running', %s)
            """,
            (run_id, run_type, window_start, window_end, get_build_revision()),
        )
    return run_id


def finish_run(
    conn: Connection,
    run_id: UUID,
    status: str,
    metrics: dict[str, int],
    error: str | None = None,
) -> None:
    """Commit the terminal status and counters together."""
    if status not in {"succeeded", "failed", "quality_failed"}:
        raise PipelineError(f"Invalid final run status {status!r}")
    _require_idle_connection(conn)
    with conn.transaction():
        result = conn.execute(
            """
            UPDATE ops.pipeline_runs
            SET status = %s, finished_at = now(), error_message = %s,
                rows_fetched = %s, rows_bronze = %s, rows_validated = %s,
                rows_quarantined = %s, rows_silver = %s, rows_gold = %s
            WHERE run_id = %s AND status = 'running'
            """,
            (status, error, *(metrics.get(column, 0) for column in _METRIC_COLUMNS), run_id),
        )
        if result.rowcount != 1:
            raise PipelineError(f"Run {run_id} is missing or already finished")
