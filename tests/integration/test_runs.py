import subprocess
import sys
import time
from datetime import UTC, datetime
from uuid import UUID

import pytest

from quake_pipeline.db.migrate import _connect_from_env
from quake_pipeline.errors import PipelineError
from quake_pipeline.runs import finish_run, run_lock, start_run

pytestmark = pytest.mark.integration

WINDOW_START = datetime(2025, 1, 1, tzinfo=UTC)
WINDOW_END = datetime(2025, 1, 2, tzinfo=UTC)


def test_successful_run_commits_start_and_all_counters(db_conn, monkeypatch):
    monkeypatch.setenv("GIT_SHA", "test-revision")
    metrics = {
        "rows_fetched": 10,
        "rows_bronze": 9,
        "rows_validated": 8,
        "rows_quarantined": 1,
        "rows_silver": 7,
        "rows_gold": 6,
        "scd2_versions_opened": 5,
    }

    with run_lock(db_conn), _connect_from_env() as observer:
        run_id = start_run(db_conn, "backfill", WINDOW_START, WINDOW_END)
        initial = observer.execute(
            "SELECT status, window_start, window_end, git_sha FROM ops.pipeline_runs WHERE run_id = %s",
            (run_id,),
        ).fetchone()
        assert initial == ("running", WINDOW_START, WINDOW_END, "test-revision")

        finish_run(db_conn, run_id, "succeeded", metrics)
        row = observer.execute(
            """
            SELECT status, finished_at >= started_at, error_message, rows_fetched, rows_bronze,
                   rows_validated, rows_quarantined, rows_silver, rows_gold
            FROM ops.pipeline_runs WHERE run_id = %s
            """,
            (run_id,),
        ).fetchone()

    assert row == ("succeeded", True, None, 10, 9, 8, 1, 7, 6)


def test_failure_records_error_and_keeps_completed_step_counts(db_conn):
    with run_lock(db_conn):
        run_id = start_run(db_conn, "incremental", WINDOW_START, WINDOW_END)
        try:
            raise PipelineError("ingestion failed")
        except PipelineError as error:
            finish_run(db_conn, run_id, "failed", {"rows_fetched": 3}, str(error))

    row = db_conn.execute(
        """
        SELECT status, finished_at IS NOT NULL, error_message, rows_fetched, rows_gold
        FROM ops.pipeline_runs WHERE run_id = %s
        """,
        (run_id,),
    ).fetchone()
    assert row == ("failed", True, "ingestion failed", 3, 0)


def test_next_start_recovers_a_killed_run(db_conn):
    script = """\
import time
from datetime import UTC, datetime

from quake_pipeline.db.migrate import _connect_from_env
from quake_pipeline.runs import run_lock, start_run

with _connect_from_env() as conn, run_lock(conn):
    run_id = start_run(conn, 'incremental', datetime(2025, 1, 1, tzinfo=UTC),
                       datetime(2025, 1, 2, tzinfo=UTC))
    print(run_id, conn.info.backend_pid, flush=True)
    time.sleep(30)
"""
    with subprocess.Popen(
        [sys.executable, "-c", script], stdout=subprocess.PIPE, text=True
    ) as child:
        try:
            assert child.stdout is not None
            identifier, backend_pid = child.stdout.readline().split()
            crashed_id = UUID(identifier)
            with pytest.raises(PipelineError, match="Another pipeline run"), run_lock(db_conn):
                pytest.fail("a second run acquired the lock")
        finally:
            child.kill()
            child.wait(timeout=5)

    deadline = time.monotonic() + 5
    while db_conn.execute(
        "SELECT 1 FROM pg_stat_activity WHERE pid = %s", (int(backend_pid),)
    ).fetchone():
        assert time.monotonic() < deadline, "PostgreSQL did not release the terminated session"
        time.sleep(0.05)

    with run_lock(db_conn):
        next_id = start_run(db_conn, "incremental", WINDOW_START, WINDOW_END)
        finish_run(db_conn, next_id, "succeeded", {})

    row = db_conn.execute(
        "SELECT status, finished_at IS NOT NULL, error_message FROM ops.pipeline_runs WHERE run_id = %s",
        (crashed_id,),
    ).fetchone()
    assert row == (
        "failed",
        True,
        "The previous pipeline process stopped before completing the run.",
    )
