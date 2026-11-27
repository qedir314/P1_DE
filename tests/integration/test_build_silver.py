"""Integration tests for build_silver against a migrated database."""

from datetime import UTC, datetime
from uuid import UUID, uuid4

import pytest
from psycopg.types.json import Jsonb

from quake_pipeline.config import get_settings
from quake_pipeline.ingestion.hashing import payload_hash
from quake_pipeline.silver import transform
from quake_pipeline.silver.transform import build_silver, stage_bronze

pytestmark = pytest.mark.integration

RUN_ID = UUID("00000000-0000-0000-0000-000000000005")
NOW = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _high_quality_threshold(monkeypatch):
    monkeypatch.setenv("QUALITY_MAX_INVALID_RATIO", "1")
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


def make_feature(event_id: str = "event-1", updated_ms: int = 1755381252040) -> dict:
    return {
        "type": "Feature",
        "id": event_id,
        "properties": {
            "mag": 2,
            "place": "73 km NNW of Karluk, Alaska",
            "time": 1748736258346,
            "updated": updated_ms,
            "url": "https://example.test/event",
            "status": "reviewed",
            "tsunami": 0,
            "sig": 62,
            "net": "ak",
            "rms": 0.28,
            "magType": "ml",
            "type": "earthquake",
            "title": "M 2.0 - test",
        },
        "geometry": {"type": "Point", "coordinates": [-154.8489, 58.1946, 96.8]},
    }


def insert_bronze(conn, feature) -> int:
    event_id = feature.get("id") if isinstance(feature, dict) else None
    row = conn.execute(
        """
        INSERT INTO bronze.earthquakes_raw (event_id, payload, payload_hash, run_id)
        VALUES (%s, %s, %s, %s)
        RETURNING bronze_id
        """,
        (event_id, Jsonb(feature), payload_hash(feature), uuid4()),
    ).fetchone()
    return row[0]


def test_invalid_row_is_quarantined_once_per_rule(db_conn) -> None:
    feature = make_feature()
    feature["geometry"]["coordinates"][1] = 95.0
    feature["properties"]["mag"] = 12
    insert_bronze(db_conn, feature)

    result = stage_bronze(db_conn, RUN_ID, 0, NOW)

    assert result.rows_validated == 1
    assert result.rows_quarantined == 1
    rows = db_conn.execute(
        "SELECT rule_code, reason, payload, event_id FROM silver.quarantine"
    ).fetchall()
    assert {row[0] for row in rows} == {"R003", "R006"}
    assert all(row[1] for row in rows)
    assert all(row[2] == feature for row in rows)
    assert all(row[3] == feature["id"] for row in rows)
    staged = db_conn.execute("SELECT count(*) FROM silver.earthquakes_stage").fetchone()[0]
    assert staged == 0


def test_several_batches_give_the_same_result(db_conn) -> None:
    for index in range(3):
        insert_bronze(db_conn, make_feature(f"valid-{index}"))
    for index in range(2):
        broken = make_feature(f"invalid-{index}")
        broken["geometry"]["coordinates"][1] = 95.0
        insert_bronze(db_conn, broken)

    result = stage_bronze(db_conn, RUN_ID, 0, NOW, batch_size=2)

    assert result.rows_validated == 5
    staged = db_conn.execute("SELECT count(*) FROM silver.earthquakes_stage").fetchone()[0]
    quarantined = db_conn.execute(
        "SELECT count(DISTINCT bronze_id) FROM silver.quarantine"
    ).fetchone()[0]
    assert staged == 3
    assert quarantined == 2
    assert staged + quarantined == 5


def test_quarantine_keeps_null_event_id(db_conn) -> None:
    insert_bronze(db_conn, "not a feature")

    result = stage_bronze(db_conn, RUN_ID, 0, NOW)

    assert result.rows_validated == 1
    assert result.rows_quarantined == 1
    event_ids = [row[0] for row in db_conn.execute("SELECT event_id FROM silver.quarantine")]
    assert event_ids and all(event_id is None for event_id in event_ids)


def _count(db_conn, table: str) -> int:
    return db_conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0]


def _watermark(db_conn) -> str | None:
    row = db_conn.execute(
        "SELECT value FROM ops.watermarks WHERE name = 'silver_last_bronze_id'"
    ).fetchone()
    return None if row is None else row[0]


def _silver_rows(db_conn) -> list[tuple]:
    return db_conn.execute("SELECT * FROM silver.earthquakes ORDER BY event_id").fetchall()


def test_valid_rows_reach_silver(db_conn) -> None:
    bronze_ids = [insert_bronze(db_conn, make_feature(f"event-{index}")) for index in range(3)]

    metrics = build_silver(db_conn, RUN_ID)

    assert metrics == {"rows_validated": 3, "rows_quarantined": 0, "rows_silver": 3}
    assert _count(db_conn, "silver.earthquakes") == 3
    run_ids = {row[0] for row in db_conn.execute("SELECT run_id FROM silver.earthquakes")}
    assert run_ids == {RUN_ID}
    assert _watermark(db_conn) == str(max(bronze_ids))


def test_newest_version_wins_inside_one_build(db_conn) -> None:
    older = make_feature("event-1", updated_ms=1755381252040 - 100000)
    older["properties"]["title"] = "older"
    newer = make_feature("event-1", updated_ms=1755381252040)
    newer["properties"]["title"] = "newer"
    insert_bronze(db_conn, older)
    insert_bronze(db_conn, newer)

    metrics = build_silver(db_conn, RUN_ID)

    assert metrics["rows_silver"] == 1
    row = db_conn.execute("SELECT title FROM silver.earthquakes").fetchone()
    assert row[0] == "newer"


def test_older_version_arriving_later_does_not_overwrite(db_conn) -> None:
    insert_bronze(db_conn, make_feature("event-1", updated_ms=1755381252040))
    build_silver(db_conn, RUN_ID)
    before = _silver_rows(db_conn)

    older = make_feature("event-1", updated_ms=1755381252040 - 100000)
    older["properties"]["title"] = "older"
    insert_bronze(db_conn, older)
    metrics = build_silver(db_conn, RUN_ID)

    assert metrics["rows_silver"] == 0
    assert _silver_rows(db_conn) == before


def test_newer_version_updates_row_and_loaded_at(db_conn) -> None:
    insert_bronze(db_conn, make_feature("event-1", updated_ms=1755381252040))
    build_silver(db_conn, RUN_ID)
    loaded_before = db_conn.execute("SELECT loaded_at FROM silver.earthquakes").fetchone()[0]

    revised = make_feature("event-1", updated_ms=1755381252040 + 100000)
    revised["properties"]["status"] = "deleted"
    revised_bronze_id = insert_bronze(db_conn, revised)
    second_run_id = uuid4()
    metrics = build_silver(db_conn, second_run_id)

    assert metrics["rows_silver"] == 1
    status, loaded_after, bronze_id, run_id = db_conn.execute(
        "SELECT status, loaded_at, bronze_id, run_id FROM silver.earthquakes"
    ).fetchone()
    assert status == "deleted"
    assert loaded_after > loaded_before
    assert bronze_id == revised_bronze_id
    assert run_id == second_run_id


def test_newer_timestamp_with_same_values_is_a_no_op(db_conn) -> None:
    insert_bronze(db_conn, make_feature("event-1", updated_ms=1755381252040))
    build_silver(db_conn, RUN_ID)
    before = _silver_rows(db_conn)

    insert_bronze(db_conn, make_feature("event-1", updated_ms=1755381252040 + 100000))
    metrics = build_silver(db_conn, RUN_ID)

    assert metrics["rows_silver"] == 0
    assert _silver_rows(db_conn) == before


def test_second_build_changes_nothing(db_conn) -> None:
    for index in range(3):
        insert_bronze(db_conn, make_feature(f"event-{index}"))
    build_silver(db_conn, RUN_ID)
    rows_before = _silver_rows(db_conn)
    quarantine_before = _count(db_conn, "silver.quarantine")

    metrics = build_silver(db_conn, RUN_ID)

    assert metrics == {"rows_validated": 0, "rows_quarantined": 0, "rows_silver": 0}
    assert _silver_rows(db_conn) == rows_before
    assert _count(db_conn, "silver.quarantine") == quarantine_before


def test_rebuild_after_watermark_reset_changes_nothing(db_conn) -> None:
    for index in range(3):
        insert_bronze(db_conn, make_feature(f"event-{index}"))
    build_silver(db_conn, RUN_ID)
    rows_before = _silver_rows(db_conn)
    quarantine_before = _count(db_conn, "silver.quarantine")
    db_conn.execute("DELETE FROM ops.watermarks")

    metrics = build_silver(db_conn, RUN_ID)

    assert metrics["rows_silver"] == 0
    assert _silver_rows(db_conn) == rows_before
    assert _count(db_conn, "silver.quarantine") == quarantine_before


def test_publish_and_watermark_roll_back_together(db_conn, monkeypatch) -> None:
    insert_bronze(db_conn, make_feature("event-1"))

    def fail(*args, **kwargs):
        raise RuntimeError("watermark failure")

    monkeypatch.setattr(transform, "write_watermark", fail)

    with pytest.raises(RuntimeError):
        build_silver(db_conn, RUN_ID)

    assert _count(db_conn, "silver.earthquakes") == 0
    assert _watermark(db_conn) is None


def test_event_id_unique_and_no_rule_violated(db_conn) -> None:
    insert_bronze(db_conn, make_feature("valid", updated_ms=1755381252040))
    invalid = make_feature("invalid")
    invalid["geometry"]["coordinates"][1] = 95.0
    insert_bronze(db_conn, invalid)
    insert_bronze(db_conn, make_feature("valid", updated_ms=1755381252040 + 5000))

    build_silver(db_conn, RUN_ID)

    total, distinct = db_conn.execute(
        "SELECT count(*), count(DISTINCT event_id) FROM silver.earthquakes"
    ).fetchone()
    assert total == distinct
    bad = db_conn.execute(
        """
        SELECT count(*) FROM silver.earthquakes
        WHERE latitude NOT BETWEEN -90 AND 90
           OR longitude NOT BETWEEN -180 AND 180
           OR depth_km NOT BETWEEN -10 AND 800
           OR magnitude NOT BETWEEN -2 AND 10
        """
    ).fetchone()[0]
    assert bad == 0
    overlap = db_conn.execute(
        """
        SELECT count(*) FROM silver.earthquakes e
        JOIN silver.quarantine q USING (bronze_id)
        """
    ).fetchone()[0]
    assert overlap == 0


def test_no_new_bronze_rows_returns_zeros_and_keeps_watermark(db_conn) -> None:
    metrics = build_silver(db_conn, RUN_ID)

    assert metrics == {"rows_validated": 0, "rows_quarantined": 0, "rows_silver": 0}
    assert _watermark(db_conn) is None


def test_all_invalid_build_advances_watermark(db_conn) -> None:
    broken = make_feature("broken")
    broken["geometry"]["coordinates"][1] = 95.0
    bronze_id = insert_bronze(db_conn, broken)

    metrics = build_silver(db_conn, RUN_ID)

    assert metrics == {"rows_validated": 1, "rows_quarantined": 1, "rows_silver": 0}
    assert _count(db_conn, "silver.earthquakes") == 0
    assert _watermark(db_conn) == str(bronze_id)


def test_deleted_status_reaches_silver(db_conn) -> None:
    deleted = make_feature("event-1")
    deleted["properties"]["status"] = "deleted"
    insert_bronze(db_conn, deleted)

    metrics = build_silver(db_conn, RUN_ID)

    assert metrics["rows_silver"] == 1
    assert db_conn.execute("SELECT status FROM silver.earthquakes").fetchone()[0] == "deleted"


def test_staging_holds_only_the_latest_build(db_conn) -> None:
    insert_bronze(db_conn, make_feature("first"))
    build_silver(db_conn, RUN_ID)
    assert _count(db_conn, "silver.earthquakes_stage") == 1

    insert_bronze(db_conn, make_feature("second"))
    build_silver(db_conn, RUN_ID)

    event_ids = [
        row[0]
        for row in db_conn.execute(
            "SELECT event_id FROM silver.earthquakes_stage ORDER BY event_id"
        )
    ]
    assert event_ids == ["second"]
