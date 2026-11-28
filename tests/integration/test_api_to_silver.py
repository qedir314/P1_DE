"""End-to-end tests for the first two pipeline steps against the mock USGS API.

Each test calls the real `ingest` and `build_silver` functions in order, against a
real PostgreSQL database and the in-process mock API. They prove the API-to-silver
path, a repeated run that changes nothing, revised events arriving through an
incremental run, quarantine of malformed records and the quality gate.
"""

from datetime import UTC, datetime
from decimal import Decimal
from threading import Thread
from uuid import uuid4

import pytest

from mock_api.server import MockServer
from quake_pipeline.config import get_settings
from quake_pipeline.errors import QualityGateError
from quake_pipeline.ingestion.ingest import ingest
from quake_pipeline.silver.transform import build_silver

pytestmark = pytest.mark.integration

WINDOW_START = datetime(2025, 1, 1, tzinfo=UTC)
WINDOW_END = datetime(2025, 1, 6, tzinfo=UTC)
FEBRUARY_START = datetime(2025, 2, 1, tzinfo=UTC)
FEBRUARY_END = datetime(2025, 2, 3, tzinfo=UTC)
FLOOR = datetime(2018, 1, 1, tzinfo=UTC)
INCREMENTAL_END = datetime(2025, 2, 1, tzinfo=UTC)
SEED_WATERMARK = datetime(2025, 1, 6, tzinfo=UTC)


@pytest.fixture
def pipeline(db_conn, monkeypatch):
    """Start the mock USGS API and point the settings at it for one test."""
    with MockServer("127.0.0.1", 0) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        monkeypatch.setenv("USGS_BASE_URL", f"http://127.0.0.1:{server.server_port}")
        monkeypatch.setenv("USGS_MIN_REQUEST_INTERVAL_SECONDS", "0")
        monkeypatch.setenv("USGS_PAGE_SIZE", "1000")
        monkeypatch.setenv("QUALITY_MAX_INVALID_RATIO", "0.05")
        get_settings.cache_clear()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join()
            get_settings.cache_clear()


def _settings(monkeypatch, **values: str) -> None:
    """Set pipeline settings for one test through the real environment variables."""
    for name, value in values.items():
        monkeypatch.setenv(name, value)
    get_settings.cache_clear()


def _run_steps(conn, mode: str, start: datetime, end: datetime) -> dict[str, int]:
    """Run ingest and build_silver with one shared run id and merge their metrics."""
    run_id = uuid4()
    metrics = ingest(conn, run_id, mode, start, end)
    metrics.update(build_silver(conn, run_id))
    return metrics


def _seed_incremental_watermark(conn, value: datetime) -> None:
    conn.execute(
        """
        INSERT INTO ops.watermarks (name, value, updated_at)
        VALUES ('incremental_updated_after', %s, now())
        ON CONFLICT (name) DO UPDATE
        SET value = EXCLUDED.value, updated_at = EXCLUDED.updated_at
        """,
        (value.isoformat(),),
    )


def _counts(conn) -> dict[str, int]:
    return {
        "bronze": conn.execute("SELECT count(*) FROM bronze.earthquakes_raw").fetchone()[0],
        "silver": conn.execute("SELECT count(*) FROM silver.earthquakes").fetchone()[0],
        "quarantine_rows": conn.execute("SELECT count(*) FROM silver.quarantine").fetchone()[0],
        "quarantined_records": conn.execute(
            "SELECT count(DISTINCT bronze_id) FROM silver.quarantine"
        ).fetchone()[0],
    }


def _snapshot(conn) -> list[list[tuple]]:
    """Capture the data rows that a repeated run must not change."""
    return [
        conn.execute(
            "SELECT bronze_id, payload_hash FROM bronze.earthquakes_raw ORDER BY bronze_id"
        ).fetchall(),
        conn.execute("SELECT * FROM silver.earthquakes ORDER BY event_id").fetchall(),
        conn.execute(
            "SELECT bronze_id, rule_code FROM silver.quarantine ORDER BY bronze_id, rule_code"
        ).fetchall(),
        conn.execute("SELECT name, value FROM ops.watermarks ORDER BY name").fetchall(),
        conn.execute(
            """
            SELECT chunk_start, chunk_end, status, next_offset, rows_fetched
            FROM ops.ingestion_checkpoints
            ORDER BY chunk_start, chunk_end
            """
        ).fetchall(),
    ]


def test_valid_fixture_reaches_bronze_and_silver(db_conn, pipeline, monkeypatch) -> None:
    _settings(monkeypatch, USGS_PAGE_SIZE="1")

    metrics = _run_steps(db_conn, "backfill", WINDOW_START, WINDOW_END)

    assert metrics == {
        "rows_fetched": 3,
        "rows_bronze": 3,
        "rows_validated": 3,
        "rows_quarantined": 0,
        "rows_silver": 3,
    }
    assert _counts(db_conn) == {
        "bronze": 3,
        "silver": 3,
        "quarantine_rows": 0,
        "quarantined_records": 0,
    }
    checkpoints = db_conn.execute(
        """
        SELECT chunk_start, chunk_end, status, next_offset, rows_fetched
        FROM ops.ingestion_checkpoints
        ORDER BY chunk_start
        """
    ).fetchall()
    assert checkpoints == [
        (WINDOW_START, datetime(2025, 1, 2, tzinfo=UTC), "done", 2, 1),
        (datetime(2025, 1, 2, tzinfo=UTC), WINDOW_END, "done", 3, 2),
    ]


def test_second_run_changes_nothing(db_conn, pipeline, monkeypatch) -> None:
    _settings(monkeypatch, USGS_PAGE_SIZE="1")
    _run_steps(db_conn, "backfill", WINDOW_START, WINDOW_END)
    before = _snapshot(db_conn)

    metrics = _run_steps(db_conn, "backfill", WINDOW_START, WINDOW_END)

    assert metrics == {
        "rows_fetched": 0,
        "rows_bronze": 0,
        "rows_validated": 0,
        "rows_quarantined": 0,
        "rows_silver": 0,
    }
    assert _snapshot(db_conn) == before


def test_revised_events_update_silver(db_conn, pipeline) -> None:
    _run_steps(db_conn, "backfill", WINDOW_START, WINDOW_END)
    loaded_before = dict(
        db_conn.execute("SELECT event_id, loaded_at FROM silver.earthquakes").fetchall()
    )
    pipeline.configure({"dataset": "revised"})
    _seed_incremental_watermark(db_conn, SEED_WATERMARK)

    metrics = _run_steps(db_conn, "incremental", FLOOR, INCREMENTAL_END)

    assert metrics == {
        "rows_fetched": 2,
        "rows_bronze": 2,
        "rows_validated": 2,
        "rows_quarantined": 0,
        "rows_silver": 2,
    }
    assert _counts(db_conn)["bronze"] == 5
    assert _counts(db_conn)["silver"] == 3

    a = db_conn.execute(
        "SELECT status, magnitude FROM silver.earthquakes WHERE event_id = 'mock202501a'"
    ).fetchone()
    assert a == ("reviewed", Decimal("2.70"))
    c = db_conn.execute(
        "SELECT status, place FROM silver.earthquakes WHERE event_id = 'mock202501c'"
    ).fetchone()
    assert c == ("reviewed", "East of Honshu, Japan")

    loaded_after = dict(
        db_conn.execute("SELECT event_id, loaded_at FROM silver.earthquakes").fetchall()
    )
    assert loaded_after["mock202501a"] > loaded_before["mock202501a"]
    assert loaded_after["mock202501c"] > loaded_before["mock202501c"]
    assert loaded_after["mock202501b"] == loaded_before["mock202501b"]

    b_status = db_conn.execute(
        "SELECT status FROM silver.earthquakes WHERE event_id = 'mock202501b'"
    ).fetchone()[0]
    assert b_status == "automatic"
    watermark = db_conn.execute(
        "SELECT value FROM ops.watermarks WHERE name = 'incremental_updated_after'"
    ).fetchone()[0]
    assert watermark == "2025-02-01T00:00:00+00:00"


def test_second_incremental_changes_nothing(db_conn, pipeline) -> None:
    _run_steps(db_conn, "backfill", WINDOW_START, WINDOW_END)
    pipeline.configure({"dataset": "revised"})
    _seed_incremental_watermark(db_conn, SEED_WATERMARK)
    _run_steps(db_conn, "incremental", FLOOR, INCREMENTAL_END)
    before = _snapshot(db_conn)

    metrics = _run_steps(db_conn, "incremental", FLOOR, INCREMENTAL_END)

    assert metrics == {
        "rows_fetched": 0,
        "rows_bronze": 0,
        "rows_validated": 0,
        "rows_quarantined": 0,
        "rows_silver": 0,
    }
    assert _snapshot(db_conn) == before


def test_malformed_records_are_quarantined_with_their_rule(db_conn, pipeline, monkeypatch) -> None:
    _settings(monkeypatch, QUALITY_MAX_INVALID_RATIO="1")
    pipeline.configure({"dataset": "malformed"})

    metrics = _run_steps(db_conn, "backfill", WINDOW_START, WINDOW_END)

    assert metrics == {
        "rows_fetched": 11,
        "rows_bronze": 10,
        "rows_validated": 10,
        "rows_quarantined": 10,
        "rows_silver": 0,
    }
    counts = _counts(db_conn)
    assert counts["quarantine_rows"] == 10
    assert counts["quarantined_records"] == 10
    rule_codes = [
        row[0]
        for row in db_conn.execute(
            "SELECT rule_code FROM silver.quarantine ORDER BY rule_code"
        ).fetchall()
    ]
    assert rule_codes == [f"R{number:03d}" for number in (*range(1, 7), *range(8, 12))]
    reasons = [row[0] for row in db_conn.execute("SELECT reason FROM silver.quarantine")]
    assert all(reasons)
    assert counts["silver"] == 0


def test_bad_batch_above_threshold_leaves_silver_untouched(db_conn, pipeline) -> None:
    _run_steps(db_conn, "backfill", WINDOW_START, WINDOW_END)
    silver_before = db_conn.execute("SELECT * FROM silver.earthquakes ORDER BY event_id").fetchall()
    watermark_before = db_conn.execute(
        "SELECT value FROM ops.watermarks WHERE name = 'silver_last_bronze_id'"
    ).fetchone()

    pipeline.configure({"dataset": "malformed"})
    run_id = uuid4()
    metrics = ingest(db_conn, run_id, "backfill", FEBRUARY_START, FEBRUARY_END)
    assert metrics == {"rows_fetched": 1, "rows_bronze": 1}
    with pytest.raises(QualityGateError) as raised:
        build_silver(db_conn, run_id)

    assert raised.value.invalid_ratio == 1.0
    assert raised.value.threshold == 0.05
    assert (
        db_conn.execute("SELECT * FROM silver.earthquakes ORDER BY event_id").fetchall()
        == silver_before
    )
    assert (
        db_conn.execute(
            "SELECT value FROM ops.watermarks WHERE name = 'silver_last_bronze_id'"
        ).fetchone()
        == watermark_before
    )
    quarantine = db_conn.execute("SELECT rule_code, event_id FROM silver.quarantine").fetchall()
    assert quarantine == [("R002", "mock-invalid-02")]


@pytest.mark.parametrize(
    ("threshold", "expect_error"),
    [("0.3", False), ("0.2", True)],
    ids=["passes-below-ratio", "fails-above-ratio"],
)
def test_gate_judges_the_whole_build(
    db_conn, pipeline, monkeypatch, threshold: str, expect_error: bool
) -> None:
    run_id = uuid4()
    ingest(db_conn, run_id, "backfill", WINDOW_START, WINDOW_END)
    pipeline.configure({"dataset": "malformed"})
    ingest(db_conn, run_id, "backfill", FEBRUARY_START, FEBRUARY_END)
    _settings(monkeypatch, QUALITY_MAX_INVALID_RATIO=threshold)

    if expect_error:
        with pytest.raises(QualityGateError) as raised:
            build_silver(db_conn, run_id)
        assert raised.value.invalid_ratio == pytest.approx(0.25)
        assert _counts(db_conn)["silver"] == 0
    else:
        metrics = build_silver(db_conn, run_id)
        assert metrics == {
            "rows_validated": 4,
            "rows_quarantined": 1,
            "rows_silver": 3,
        }
