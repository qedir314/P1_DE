"""Integration tests for the quality gate, its recovery and reconciliation."""

from uuid import UUID, uuid4

import pytest
from psycopg.types.json import Jsonb

from quake_pipeline.config import get_settings
from quake_pipeline.errors import QualityGateError
from quake_pipeline.ingestion.hashing import payload_hash
from quake_pipeline.silver.transform import (
    build_silver,
    read_watermark,
    reconcile_bronze,
    run_silver_build,
)

pytestmark = pytest.mark.integration

RUN_ID = UUID("00000000-0000-0000-0000-000000000006")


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


def insert_batch(conn, good: int, bad: int, prefix: str = "e") -> None:
    for index in range(good):
        insert_bronze(conn, make_feature(f"{prefix}-good-{index}"))
    for index in range(bad):
        feature = make_feature(f"{prefix}-bad-{index}")
        feature["geometry"]["coordinates"][1] = 95.0
        insert_bronze(conn, feature)


def _count(db_conn, table: str) -> int:
    return db_conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0]


def _snapshot(db_conn) -> list[tuple]:
    return db_conn.execute("SELECT * FROM silver.earthquakes ORDER BY event_id").fetchall()


def test_two_bad_of_100_passes(db_conn) -> None:
    insert_batch(db_conn, 98, 2)

    metrics = run_silver_build(db_conn, RUN_ID, 0.05)

    assert metrics == {"rows_validated": 100, "rows_quarantined": 2, "rows_silver": 98}
    assert _count(db_conn, "silver.earthquakes") == 98
    quarantined = db_conn.execute(
        "SELECT count(DISTINCT bronze_id) FROM silver.quarantine"
    ).fetchone()[0]
    assert quarantined == 2
    highest = db_conn.execute("SELECT max(bronze_id) FROM bronze.earthquakes_raw").fetchone()[0]
    assert read_watermark(db_conn) == highest


def test_thirty_bad_of_100_raises_and_leaves_silver_unchanged(db_conn) -> None:
    for index in range(3):
        insert_bronze(db_conn, make_feature(f"old-{index}"))
    run_silver_build(db_conn, RUN_ID, 0.05)
    snapshot = _snapshot(db_conn)
    watermark_before = read_watermark(db_conn)

    insert_batch(db_conn, 70, 30, prefix="new")

    with pytest.raises(QualityGateError) as raised:
        run_silver_build(db_conn, RUN_ID, 0.05)

    assert raised.value.invalid_ratio == pytest.approx(0.30)
    assert _snapshot(db_conn) == snapshot
    assert read_watermark(db_conn) == watermark_before
    quarantined = db_conn.execute(
        "SELECT count(DISTINCT bronze_id) FROM silver.quarantine"
    ).fetchone()[0]
    assert quarantined == 30
    reasons = [row[0] for row in db_conn.execute("SELECT reason FROM silver.quarantine")]
    assert all("95" in reason for reason in reasons)


def test_rerun_after_failed_gate_does_not_duplicate_quarantine(db_conn) -> None:
    insert_batch(db_conn, 70, 30)
    select = (
        "SELECT quarantine_id, bronze_id, rule_code, run_id, quarantined_at "
        "FROM silver.quarantine ORDER BY 1"
    )

    with pytest.raises(QualityGateError):
        run_silver_build(db_conn, uuid4(), 0.05)
    first = db_conn.execute(select).fetchall()

    with pytest.raises(QualityGateError):
        run_silver_build(db_conn, uuid4(), 0.05)

    assert db_conn.execute(select).fetchall() == first


def test_recovery_with_threshold_one_then_normal_run(db_conn) -> None:
    insert_batch(db_conn, 70, 30)
    with pytest.raises(QualityGateError):
        run_silver_build(db_conn, RUN_ID, 0.05)

    metrics = run_silver_build(db_conn, RUN_ID, 1.0)

    assert metrics["rows_silver"] == 70
    highest = db_conn.execute("SELECT max(bronze_id) FROM bronze.earthquakes_raw").fetchone()[0]
    assert read_watermark(db_conn) == highest
    assert run_silver_build(db_conn, RUN_ID, 0.05) == {
        "rows_validated": 0,
        "rows_quarantined": 0,
        "rows_silver": 0,
    }


def test_build_silver_uses_env_threshold(db_conn, monkeypatch) -> None:
    monkeypatch.setenv("QUALITY_MAX_INVALID_RATIO", "0.5")
    get_settings.cache_clear()
    try:
        insert_batch(db_conn, 6, 4, prefix="a")
        metrics = build_silver(db_conn, RUN_ID)
        assert metrics["rows_silver"] == 6

        insert_batch(db_conn, 4, 6, prefix="b")
        with pytest.raises(QualityGateError):
            build_silver(db_conn, RUN_ID)
    finally:
        monkeypatch.undo()
        get_settings.cache_clear()


def test_nothing_vanishes(db_conn) -> None:
    for index in range(5):
        insert_bronze(db_conn, make_feature(f"single-{index}"))
    for index in range(2):
        broken = make_feature(f"bad-{index}")
        broken["geometry"]["coordinates"][1] = 95.0
        insert_bronze(db_conn, broken)
    for step in range(3):
        insert_bronze(db_conn, make_feature("multi", updated_ms=1755381252040 + step * 1000))

    run_silver_build(db_conn, RUN_ID, 1.0)

    insert_bronze(db_conn, make_feature("single-0", updated_ms=1755381252040 + 100000))
    run_silver_build(db_conn, RUN_ID, 1.0)

    counts = reconcile_bronze(db_conn)

    assert counts == {
        "bronze_rows": 11,
        "silver_accepted": 6,
        "quarantined": 2,
        "superseded": 3,
        "unaccounted": 0,
    }


def test_reconcile_detects_a_lost_row(db_conn) -> None:
    for index in range(3):
        insert_bronze(db_conn, make_feature(f"single-{index}"))
    run_silver_build(db_conn, RUN_ID, 0.05)
    db_conn.execute("DELETE FROM silver.earthquakes WHERE event_id = 'single-0'")

    counts = reconcile_bronze(db_conn)

    assert counts["unaccounted"] == 1


def test_reconcile_ignores_pending_rows_after_failed_gate(db_conn) -> None:
    insert_batch(db_conn, 70, 30)
    with pytest.raises(QualityGateError):
        run_silver_build(db_conn, RUN_ID, 0.05)

    assert reconcile_bronze(db_conn) == {
        "bronze_rows": 0,
        "silver_accepted": 0,
        "quarantined": 0,
        "superseded": 0,
        "unaccounted": 0,
    }
