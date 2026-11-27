"""Store one checkpoint row per backfill chunk, so an interrupted run can resume."""

import logging
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from psycopg import Connection
from psycopg.pq import TransactionStatus

from quake_pipeline.errors import PipelineError

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Checkpoint:
    """One chunk and the progress stored for it."""

    chunk_start: datetime
    chunk_end: datetime
    status: str
    next_offset: int
    rows_fetched: int


def _require_transaction(conn: Connection, function: str) -> None:
    """Refuse to change a checkpoint on an autocommit connection outside a transaction."""
    if conn.autocommit and conn.info.transaction_status == TransactionStatus.IDLE:
        raise RuntimeError(f"{function} must be called inside `with conn.transaction():`")


def ensure_checkpoints(
    conn: Connection,
    chunks: list[tuple[datetime, datetime]],
    run_id: UUID,
) -> int:
    """Insert a pending row for every chunk, leaving existing rows untouched."""
    inserted = 0
    with conn.transaction():
        for chunk_start, chunk_end in chunks:
            cursor = conn.execute(
                """
                INSERT INTO ops.ingestion_checkpoints (chunk_start, chunk_end, run_id)
                VALUES (%s, %s, %s)
                ON CONFLICT (chunk_start, chunk_end) DO NOTHING
                """,
                (chunk_start, chunk_end, run_id),
            )
            inserted += cursor.rowcount
    logger.info("Planned %s chunks and inserted %s new checkpoints", len(chunks), inserted)
    return inserted


def next_open_chunk(
    conn: Connection, window_start: datetime, window_end: datetime
) -> Checkpoint | None:
    """Return the first chunk in the window that is not done, if there is one."""
    row = conn.execute(
        """
        SELECT chunk_start, chunk_end, status, next_offset, rows_fetched
        FROM ops.ingestion_checkpoints
        WHERE chunk_start >= %s AND chunk_end <= %s AND status <> 'done'
        ORDER BY chunk_start, chunk_end
        LIMIT 1
        """,
        (window_start, window_end),
    ).fetchone()
    if row is None:
        return None
    checkpoint = Checkpoint(*row)
    logger.debug("Next open chunk is %s to %s", checkpoint.chunk_start, checkpoint.chunk_end)
    return checkpoint


def save_progress(
    conn: Connection,
    chunk_start: datetime,
    chunk_end: datetime,
    next_offset: int,
    rows_in_page: int,
    run_id: UUID,
) -> None:
    """Record page progress; the caller's transaction commits it with the bronze rows."""
    _require_transaction(conn, "save_progress")
    cursor = conn.execute(
        """
        UPDATE ops.ingestion_checkpoints
        SET status = 'in_progress',
            next_offset = %s,
            rows_fetched = rows_fetched + %s,
            run_id = %s,
            updated_at = now()
        WHERE chunk_start = %s AND chunk_end = %s AND status <> 'done'
        """,
        (next_offset, rows_in_page, run_id, chunk_start, chunk_end),
    )
    if cursor.rowcount != 1:
        raise PipelineError(f"No open checkpoint for chunk {chunk_start} to {chunk_end}")
    logger.debug("Saved progress for %s to %s at offset %s", chunk_start, chunk_end, next_offset)


def mark_done(conn: Connection, chunk_start: datetime, chunk_end: datetime, run_id: UUID) -> None:
    """Mark a chunk done, keeping its next_offset and rows_fetched."""
    _require_transaction(conn, "mark_done")
    cursor = conn.execute(
        """
        UPDATE ops.ingestion_checkpoints
        SET status = 'done', run_id = %s, updated_at = now()
        WHERE chunk_start = %s AND chunk_end = %s
        """,
        (run_id, chunk_start, chunk_end),
    )
    if cursor.rowcount != 1:
        raise PipelineError(f"No checkpoint for chunk {chunk_start} to {chunk_end}")
    logger.debug("Marked chunk %s to %s done", chunk_start, chunk_end)
