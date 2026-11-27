"""Integration tests for the checkpoint store, outside any pipeline run."""

from datetime import UTC, datetime
from uuid import UUID

import pytest

from quake_pipeline.errors import PipelineError
from quake_pipeline.ingestion.checkpoints import (
    Checkpoint,
    ensure_checkpoints,
    mark_done,
    next_open_chunk,
    save_progress,
)

pytestmark = pytest.mark.integration

RUN_ID = UUID("00000000-0000-0000-0000-000000000002")
T0 = datetime(2025, 1, 1, tzinfo=UTC)
T1 = datetime(2025, 1, 2, tzinfo=UTC)
T2 = datetime(2025, 1, 3, tzinfo=UTC)
T3 = datetime(2025, 1, 4, tzinfo=UTC)
CHUNKS = [(T0, T1), (T1, T2)]


def _row(db_conn) -> tuple:
    return db_conn.execute(
        "SELECT status, next_offset, rows_fetched FROM ops.ingestion_checkpoints"
    ).fetchone()


def test_planning_twice_creates_no_duplicates(db_conn) -> None:
    assert ensure_checkpoints(db_conn, CHUNKS, RUN_ID) == 2
    assert ensure_checkpoints(db_conn, CHUNKS, RUN_ID) == 0

    count = db_conn.execute("SELECT count(*) FROM ops.ingestion_checkpoints").fetchone()[0]
    assert count == 2


def test_new_checkpoint_has_defaults(db_conn) -> None:
    ensure_checkpoints(db_conn, [(T0, T1)], RUN_ID)

    assert _row(db_conn) == ("pending", 1, 0)


def test_in_progress_chunk_resumes_from_saved_offset(db_conn) -> None:
    ensure_checkpoints(db_conn, CHUNKS, RUN_ID)
    with db_conn.transaction():
        save_progress(db_conn, T0, T1, next_offset=1001, rows_in_page=1000, run_id=RUN_ID)
    with db_conn.transaction():
        save_progress(db_conn, T0, T1, next_offset=2001, rows_in_page=1000, run_id=RUN_ID)

    assert ensure_checkpoints(db_conn, CHUNKS, RUN_ID) == 0
    assert next_open_chunk(db_conn, T0, T2) == Checkpoint(T0, T1, "in_progress", 2001, 2000)


def test_done_chunks_are_skipped(db_conn) -> None:
    ensure_checkpoints(db_conn, CHUNKS, RUN_ID)
    with db_conn.transaction():
        mark_done(db_conn, T0, T1, RUN_ID)

    assert next_open_chunk(db_conn, T0, T2) == Checkpoint(T1, T2, "pending", 1, 0)

    with db_conn.transaction():
        mark_done(db_conn, T1, T2, RUN_ID)

    assert next_open_chunk(db_conn, T0, T2) is None


def test_next_open_chunk_ignores_chunks_outside_window(db_conn) -> None:
    ensure_checkpoints(db_conn, [(T0, T1), (T1, T2), (T2, T3)], RUN_ID)
    with db_conn.transaction():
        mark_done(db_conn, T0, T1, RUN_ID)
    with db_conn.transaction():
        mark_done(db_conn, T1, T2, RUN_ID)

    assert next_open_chunk(db_conn, T0, T2) is None
    assert next_open_chunk(db_conn, T2, T3) == Checkpoint(T2, T3, "pending", 1, 0)


def test_save_progress_rolls_back_with_the_transaction(db_conn) -> None:
    ensure_checkpoints(db_conn, [(T0, T1)], RUN_ID)

    with pytest.raises(RuntimeError):
        with db_conn.transaction():
            save_progress(db_conn, T0, T1, next_offset=2, rows_in_page=1, run_id=RUN_ID)
            raise RuntimeError("simulated crash")

    assert _row(db_conn) == ("pending", 1, 0)


def test_save_progress_outside_transaction_raises(db_conn) -> None:
    ensure_checkpoints(db_conn, [(T0, T1)], RUN_ID)

    with pytest.raises(RuntimeError):
        save_progress(db_conn, T0, T1, next_offset=2, rows_in_page=1, run_id=RUN_ID)
    with pytest.raises(RuntimeError):
        mark_done(db_conn, T0, T1, RUN_ID)

    assert _row(db_conn) == ("pending", 1, 0)


def test_save_progress_on_done_or_unknown_chunk_raises(db_conn) -> None:
    ensure_checkpoints(db_conn, [(T0, T1)], RUN_ID)
    with db_conn.transaction():
        mark_done(db_conn, T0, T1, RUN_ID)

    with db_conn.transaction():
        with pytest.raises(PipelineError):
            save_progress(db_conn, T0, T1, next_offset=2, rows_in_page=1, run_id=RUN_ID)
        with pytest.raises(PipelineError):
            save_progress(db_conn, T2, T3, next_offset=2, rows_in_page=1, run_id=RUN_ID)


def test_mark_done_on_pending_chunk(db_conn) -> None:
    ensure_checkpoints(db_conn, [(T0, T1)], RUN_ID)

    with db_conn.transaction():
        mark_done(db_conn, T0, T1, RUN_ID)

    assert _row(db_conn) == ("done", 1, 0)

    with db_conn.transaction():
        mark_done(db_conn, T0, T1, RUN_ID)
