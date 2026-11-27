"""Integration tests for build_silver against a migrated database."""

from datetime import UTC, datetime
from uuid import UUID, uuid4

import pytest
from psycopg.types.json import Jsonb

from quake_pipeline.ingestion.hashing import payload_hash
from quake_pipeline.silver.transform import stage_bronze

pytestmark = pytest.mark.integration

RUN_ID = UUID("00000000-0000-0000-0000-000000000005")
NOW = datetime(2026, 1, 1, tzinfo=UTC)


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
