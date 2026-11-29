"""Prove that loading the same data twice gives exactly the same result.

The tests call the real step functions `ingest`, `build_silver` and `load_gold` against the
in-process mock USGS API and a real PostgreSQL database, and compare one checksum per table
before and after a repeated run, a repeated backfill, a split backfill and incremental runs.
"""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Thread
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql

from mock_api.server import MockServer
from quake_pipeline.config import get_settings
from quake_pipeline.gold.facts import load_gold
from quake_pipeline.ingestion.ingest import WATERMARK_NAME as INCREMENTAL_WATERMARK
from quake_pipeline.ingestion.ingest import ingest
from quake_pipeline.silver.transform import build_silver

pytestmark = pytest.mark.integration

# The valid fixture holds events at noon on 1, 3 and 5 January 2025 (mock_api/README.md).
# RANGE_START to RANGE_END is what `--start 2025-01-01 --end 2025-01-05` builds. Range A,
# [RANGE_START, RANGE_SPLIT), holds the first two events and range B the last one.
RANGE_START = datetime(2025, 1, 1, tzinfo=UTC)
RANGE_SPLIT = datetime(2025, 1, 4, tzinfo=UTC)
RANGE_END = datetime(2025, 1, 6, tzinfo=UTC)
# The default BACKFILL_FLOOR_DATE, sent as starttime by incremental runs.
FLOOR = datetime(2018, 1, 1, tzinfo=UTC)
# The valid fixture was last updated on 5 January and the revised one on 7 and 8 January.
BEFORE_REVISIONS = datetime(2025, 1, 6, 12, 0, tzinfo=UTC)
AFTER_REVISIONS = datetime(2025, 2, 1, tzinfo=UTC)
# Fixed incremental end dates more than 30 days after the last fixture update, so even the first
# run's 30-day look-back finds nothing new, and each run's watermark is a known value.
QUIET_RUN_ENDS = (datetime(2025, 3, 1, tzinfo=UTC), datetime(2025, 3, 2, tzinfo=UTC))

VALID_FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "usgs_valid.json"
FIXTURE_TOTAL = len(json.loads(VALID_FIXTURE.read_text(encoding="utf-8"))["features"])

# Per compared table, the columns that are not business data: run ids, load times and
# surrogate keys, which may differ between two loads of the same data.
TECHNICAL_COLUMNS: dict[str, list[str]] = {
    "bronze.earthquakes_raw": ["bronze_id", "run_id", "ingested_at"],
    "silver.earthquakes": ["bronze_id", "run_id", "loaded_at"],
    "silver.quarantine": ["quarantine_id", "bronze_id", "run_id", "quarantined_at"],
    "gold.dim_network": ["network_key"],
    "gold.dim_magnitude_type": ["mag_type_key"],
    "gold.dim_event_type": ["event_type_key"],
    "gold.dim_earthquake": ["earthquake_key", "run_id"],
    "gold.fact_earthquake": [
        "earthquake_key",
        "network_key",
        "mag_type_key",
        "event_type_key",
        "run_id",
        "loaded_at",
    ],
}

# The fact's surrogate keys replaced by the natural values they point to, so the checksum still
# proves that every fact row points to the right dimension rows.
FACT_KEYS_QUERY = """
SELECT f.event_id, de.event_id AS dim_event_id, de.valid_from, de.is_current,
       dn.network_code, mt.mag_type, et.event_type
FROM gold.fact_earthquake AS f
LEFT JOIN gold.dim_earthquake AS de ON de.earthquake_key = f.earthquake_key
LEFT JOIN gold.dim_network AS dn ON dn.network_key = f.network_key
LEFT JOIN gold.dim_magnitude_type AS mt ON mt.mag_type_key = f.mag_type_key
LEFT JOIN gold.dim_event_type AS et ON et.event_type_key = f.event_type_key
"""

# One MD5 over the sorted MD5 of every row: independent of row order, and a duplicated row
# still changes the count.
_CHECKSUM = sql.SQL(
    "SELECT count(*), coalesce(md5(string_agg(row_hash, '' ORDER BY row_hash)), '')"
    " FROM (SELECT md5(q::text) AS row_hash FROM ({rows}) AS q) AS hashed"
)


def _identifier(table: str) -> sql.Identifier:
    return sql.Identifier(*table.split("."))


def table_checksums(conn: psycopg.Connection, business_only: bool = True) -> dict:
    """Return (row count, checksum) per compared table, plus the fact's natural keys."""
    checksums = {}
    for table, technical in TECHNICAL_COLUMNS.items():
        rows = sql.SQL("SELECT to_jsonb(t) - %s::text[] FROM {} AS t").format(_identifier(table))
        left_out = technical if business_only else []
        row = conn.execute(_CHECKSUM.format(rows=rows), [left_out]).fetchone()
        checksums[table] = (row[0], row[1])
    row = conn.execute(_CHECKSUM.format(rows=sql.SQL(FACT_KEYS_QUERY))).fetchone()
    checksums["gold.fact_earthquake.keys"] = (row[0], row[1])
    return checksums


def run_pipeline(
    conn: psycopg.Connection, mode: str, window_start: datetime, window_end: datetime
) -> dict[str, int]:
    """Run the three steps once, as one pipeline run would, and merge their metrics."""
    run_id = uuid4()
    metrics = ingest(conn, run_id, mode, window_start, window_end)
    metrics.update(build_silver(conn, run_id))
    metrics.update(load_gold(conn, run_id))
    return metrics


def reset_pipeline_tables(conn: psycopg.Connection) -> None:
    """Empty every table a run writes, so a second load starts from an empty database."""
    tables = [
        "ops.ingestion_checkpoints",
        "ops.watermarks",
        "ops.schema_drift_events",
        "silver.earthquakes_stage",
        *TECHNICAL_COLUMNS,
    ]
    conn.execute(
        sql.SQL("TRUNCATE TABLE {} RESTART IDENTITY").format(
            sql.SQL(", ").join(_identifier(table) for table in tables)
        )
    )


def count_rows(conn: psycopg.Connection, table: str) -> int:
    return conn.execute(sql.SQL("SELECT count(*) FROM {}").format(_identifier(table))).fetchone()[0]


@pytest.fixture
def mock_usgs(db_conn, monkeypatch):
    """Serve the fixture files from an in-process mock API and point the settings at it."""
    with MockServer("127.0.0.1", 0) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        monkeypatch.setenv("USGS_BASE_URL", f"http://127.0.0.1:{server.server_port}")
        monkeypatch.setenv("USGS_MIN_REQUEST_INTERVAL_SECONDS", "0")
        get_settings.cache_clear()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join()
            get_settings.cache_clear()


def test_checksum_changes_when_a_business_value_changes(db_conn):
    db_conn.execute("INSERT INTO gold.dim_network (network_code) VALUES ('ak')")
    before = table_checksums(db_conn)

    db_conn.execute("UPDATE gold.dim_network SET network_code = 'us'")
    after = table_checksums(db_conn)

    assert after["gold.dim_network"] != before["gold.dim_network"]
    assert {k: v for k, v in after.items() if k != "gold.dim_network"} == {
        k: v for k, v in before.items() if k != "gold.dim_network"
    }


def test_business_checksum_ignores_technical_columns(db_conn):
    db_conn.execute(
        """
        INSERT INTO bronze.earthquakes_raw (event_id, source_updated_at, payload, payload_hash, run_id)
        VALUES ('ak1', '2025-01-01 13:00+00', '{"id": "ak1"}', 'hash-ak1', %s)
        """,
        [uuid4()],
    )
    business_before = table_checksums(db_conn)
    whole_before = table_checksums(db_conn, business_only=False)

    db_conn.execute(
        "UPDATE bronze.earthquakes_raw SET run_id = %s, ingested_at = ingested_at + interval '1 day'",
        [uuid4()],
    )

    bronze = "bronze.earthquakes_raw"
    assert table_checksums(db_conn)[bronze] == business_before[bronze]
    assert table_checksums(db_conn, business_only=False)[bronze] != whole_before[bronze]


def _assert_loaded(conn: psycopg.Connection) -> None:
    """Guard against comparing empty tables, whose checksums would always be equal."""
    assert count_rows(conn, "bronze.earthquakes_raw") > 0
    assert count_rows(conn, "silver.earthquakes") > 0
    assert count_rows(conn, "gold.fact_earthquake") == count_rows(conn, "silver.earthquakes")


def test_full_run_twice_gives_identical_checksums(db_conn, mock_usgs):
    run_pipeline(db_conn, "backfill", RANGE_START, RANGE_END)
    _assert_loaded(db_conn)
    assert count_rows(db_conn, "bronze.earthquakes_raw") == FIXTURE_TOTAL
    before = table_checksums(db_conn, business_only=False)

    second = run_pipeline(db_conn, "backfill", RANGE_START, RANGE_END)

    assert table_checksums(db_conn, business_only=False) == before
    written = ("rows_bronze", "rows_silver", "rows_gold", "scd2_versions_opened")
    assert {name: second[name] for name in written} == dict.fromkeys(written, 0)


def test_backfill_of_loaded_range_changes_nothing(db_conn, mock_usgs):
    run_pipeline(db_conn, "backfill", RANGE_START, RANGE_END)
    _assert_loaded(db_conn)
    before = table_checksums(db_conn, business_only=False)

    # Without checkpoints the backfill really asks the API again instead of skipping done chunks.
    db_conn.execute("DELETE FROM ops.ingestion_checkpoints")
    again = run_pipeline(db_conn, "backfill", RANGE_START, RANGE_SPLIT)

    assert again["rows_fetched"] > 0
    assert (again["rows_bronze"], again["rows_silver"], again["rows_gold"]) == (0, 0, 0)
    assert table_checksums(db_conn, business_only=False) == before


def test_backfill_a_then_b_equals_backfill_a_plus_b(db_conn, mock_usgs):
    run_pipeline(db_conn, "backfill", RANGE_START, RANGE_SPLIT)
    assert 0 < count_rows(db_conn, "bronze.earthquakes_raw") < FIXTURE_TOTAL
    run_pipeline(db_conn, "backfill", RANGE_SPLIT, RANGE_END)
    _assert_loaded(db_conn)
    a_then_b = table_checksums(db_conn)

    reset_pipeline_tables(db_conn)
    run_pipeline(db_conn, "backfill", RANGE_START, RANGE_END)
    _assert_loaded(db_conn)

    # Other chunks, run ids and gold loads, but the same business data in every table.
    assert table_checksums(db_conn) == a_then_b


def _incremental_watermark(conn: psycopg.Connection) -> datetime | None:
    """Return the watermark the incremental ingest wrote, or None when there is none."""
    row = conn.execute(
        "SELECT value FROM ops.watermarks WHERE name = %s", [INCREMENTAL_WATERMARK]
    ).fetchone()
    return datetime.fromisoformat(row[0]) if row else None


def test_incremental_without_new_data_changes_nothing(db_conn, mock_usgs):
    run_pipeline(db_conn, "backfill", RANGE_START, RANGE_END)
    _assert_loaded(db_conn)
    before = table_checksums(db_conn, business_only=False)
    assert _incremental_watermark(db_conn) is None

    # The first run has no watermark and looks back 30 days; the second starts from the
    # watermark the first one wrote. Each run must store its own window end as the watermark.
    for window_end in QUIET_RUN_ENDS:
        metrics = run_pipeline(db_conn, "incremental", FLOOR, window_end)
        assert (metrics["rows_bronze"], metrics["rows_silver"], metrics["rows_gold"]) == (0, 0, 0)
        assert table_checksums(db_conn, business_only=False) == before
        assert _incremental_watermark(db_conn) == window_end


def test_revised_events_are_applied_once(db_conn, mock_usgs):
    run_pipeline(db_conn, "backfill", RANGE_START, RANGE_END)
    _assert_loaded(db_conn)
    loaded = table_checksums(db_conn, business_only=False)
    versions_before = count_rows(db_conn, "gold.dim_earthquake")

    # An incremental run that ends before the revisions changes nothing but sets the watermark.
    run_pipeline(db_conn, "incremental", FLOOR, BEFORE_REVISIONS)
    assert table_checksums(db_conn, business_only=False) == loaded
    assert _incremental_watermark(db_conn) == BEFORE_REVISIONS

    mock_usgs.configure({"dataset": "revised"})
    revised = run_pipeline(db_conn, "incremental", FLOOR, AFTER_REVISIONS)

    assert revised["rows_bronze"] > 0
    assert _incremental_watermark(db_conn) == AFTER_REVISIONS
    assert count_rows(db_conn, "gold.dim_earthquake") > versions_before
    current, events = db_conn.execute(
        "SELECT count(*) FILTER (WHERE is_current), count(DISTINCT event_id)"
        " FROM gold.dim_earthquake"
    ).fetchone()
    assert current == events
    assert count_rows(db_conn, "gold.fact_earthquake") == count_rows(db_conn, "silver.earthquakes")
    applied = table_checksums(db_conn, business_only=False)

    # Repeat both ways: an incremental run after the revisions, then a real re-fetch of the range.
    run_pipeline(db_conn, "incremental", FLOOR, AFTER_REVISIONS + timedelta(days=1))
    db_conn.execute("DELETE FROM ops.ingestion_checkpoints")
    run_pipeline(db_conn, "backfill", RANGE_START, RANGE_END)

    assert table_checksums(db_conn, business_only=False) == applied
