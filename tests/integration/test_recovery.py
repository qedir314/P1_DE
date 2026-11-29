"""Exercise resumption after the run stops between committed ingestion pages."""

from datetime import UTC, datetime
from threading import Thread

import pytest

from mock_api.server import MockServer
from quake_pipeline.cli import run_pipeline
from quake_pipeline.config import get_settings
from quake_pipeline.ingestion.client import UsgsClient

pytestmark = pytest.mark.integration


def test_crashed_backfill_resumes_from_the_committed_page(db_conn, monkeypatch):
    window_start = datetime(2025, 1, 1, tzinfo=UTC)
    window_end = datetime(2025, 1, 6, tzinfo=UTC)
    crash_day = datetime(2025, 1, 3, tzinfo=UTC)
    fetch_page = UsgsClient.fetch_page
    requested = []

    def crash_on_second_page(client, start, end, limit, offset, updated_after):
        if start == crash_day and offset == 2:
            raise SystemExit(137)
        return fetch_page(client, start, end, limit, offset, updated_after)

    def record_page(client, start, end, limit, offset, updated_after):
        requested.append((start, offset))
        return fetch_page(client, start, end, limit, offset, updated_after)

    with MockServer("127.0.0.1", 0) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            monkeypatch.setenv("USGS_BASE_URL", f"http://127.0.0.1:{server.server_port}")
            monkeypatch.setenv("USGS_PAGE_SIZE", "1")
            monkeypatch.setenv("USGS_CHUNK_DAYS", "1")
            monkeypatch.setenv("USGS_MIN_REQUEST_INTERVAL_SECONDS", "0")
            get_settings.cache_clear()

            monkeypatch.setattr(UsgsClient, "fetch_page", crash_on_second_page)
            with pytest.raises(SystemExit, match="137"):
                run_pipeline(db_conn, "backfill", window_start, window_end)

            before = db_conn.execute(
                "SELECT chunk_start, status, next_offset FROM ops.ingestion_checkpoints "
                "ORDER BY chunk_start"
            ).fetchall()
            assert [state for _, state, _ in before] == [
                "done",
                "done",
                "in_progress",
                "pending",
                "pending",
            ]
            assert before[2] == (crash_day, "in_progress", 2)
            assert db_conn.execute("SELECT count(*) FROM bronze.earthquakes_raw").fetchone() == (2,)

            monkeypatch.setattr(UsgsClient, "fetch_page", record_page)
            assert run_pipeline(db_conn, "backfill", window_start, window_end) == 0
        finally:
            server.shutdown()
            thread.join()
            get_settings.cache_clear()

    assert requested[0] == (crash_day, 2)
    assert all(start >= crash_day for start, _ in requested)
    assert db_conn.execute(
        "SELECT status, rows_bronze FROM ops.pipeline_runs ORDER BY started_at"
    ).fetchall() == [("failed", 0), ("succeeded", 1)]
    expected = [("mock202501a",), ("mock202501b",), ("mock202501c",)]
    assert (
        db_conn.execute("SELECT event_id FROM bronze.earthquakes_raw ORDER BY event_id").fetchall()
        == expected
    )
    assert (
        db_conn.execute("SELECT event_id FROM silver.earthquakes ORDER BY event_id").fetchall()
        == expected
    )
    assert (
        db_conn.execute("SELECT event_id FROM gold.fact_earthquake ORDER BY event_id").fetchall()
        == expected
    )
