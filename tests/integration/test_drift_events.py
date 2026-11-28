"""Integration tests for the drift events that check_page stores."""

from datetime import UTC, datetime
from threading import Thread
from uuid import uuid4

import pytest

from mock_api.server import MockServer
from quake_pipeline.config import get_settings
from quake_pipeline.errors import SchemaDriftError
from quake_pipeline.ingestion.drift import check_page, read_last_seen_version
from quake_pipeline.ingestion.ingest import ingest, run_backfill

pytestmark = pytest.mark.integration

START = datetime(2025, 1, 1, tzinfo=UTC)
END = datetime(2025, 1, 2, tzinfo=UTC)


def make_feature() -> dict:
    return {
        "type": "Feature",
        "id": "ak0256zdpn9v",
        "properties": {
            "mag": 2,
            "place": "73 km NNW of Karluk, Alaska",
            "time": 1748736258346,
            "updated": 1755381252040,
            "tz": None,
            "url": "https://example.test/event",
            "detail": "https://example.test/detail",
            "felt": None,
            "cdi": None,
            "mmi": None,
            "alert": None,
            "status": "reviewed",
            "tsunami": 0,
            "sig": 62,
            "net": "ak",
            "code": "0256zdpn9v",
            "ids": ",us6000qh5y,ak0256zdpn9v,",
            "sources": ",us,ak,",
            "types": ",origin,phase-data,",
            "nst": None,
            "dmin": None,
            "rms": 0.28,
            "gap": None,
            "magType": "ml",
            "type": "earthquake",
            "title": "M 2.0 - 73 km NNW of Karluk, Alaska",
        },
        "geometry": {"type": "Point", "coordinates": [-154.8489, 58.1946, 96.8]},
    }


def make_page(count: int = 10, version: str = "2.8.4") -> dict:
    return {"features": [make_feature() for _ in range(count)], "metadata": {"api": version}}


def drift_rows(db_conn) -> list[tuple]:
    return db_conn.execute(
        "SELECT kind, field, expected, observed FROM ops.schema_drift_events ORDER BY drift_id"
    ).fetchall()


def drift_count(db_conn) -> int:
    return db_conn.execute("SELECT count(*) FROM ops.schema_drift_events").fetchone()[0]


def test_normal_page_writes_no_rows(db_conn) -> None:
    assert check_page(db_conn, uuid4(), make_page()) == []
    assert drift_count(db_conn) == 0


def test_same_finding_is_stored_once_per_run(db_conn) -> None:
    page = make_page()
    page["features"][0]["properties"]["foo"] = "bar"
    run_id = uuid4()

    first = check_page(db_conn, run_id, page)
    second = check_page(db_conn, run_id, page)
    check_page(db_conn, uuid4(), page)

    assert first == second
    assert drift_count(db_conn) == 2
    assert [row[0] for row in drift_rows(db_conn)] == ["field_added", "field_added"]


def test_version_change_is_recorded_once(db_conn) -> None:
    check_page(db_conn, uuid4(), make_page(version="2.9.0"))
    assert drift_rows(db_conn) == [("api_version_changed", "metadata.api", "2.8.4", "2.9.0")]
    assert read_last_seen_version(db_conn) == "2.9.0"

    check_page(db_conn, uuid4(), make_page(version="2.9.0"))
    assert drift_count(db_conn) == 1

    check_page(db_conn, uuid4(), make_page(version="2.8.4"))
    assert drift_rows(db_conn) == [
        ("api_version_changed", "metadata.api", "2.8.4", "2.9.0"),
        ("api_version_changed", "metadata.api", "2.9.0", "2.8.4"),
    ]


def test_missing_time_fails_with_field_name_and_keeps_the_row(db_conn) -> None:
    page = make_page()
    for feature in page["features"]:
        del feature["properties"]["time"]

    with pytest.raises(SchemaDriftError, match="properties.time"):
        check_page(db_conn, uuid4(), page)

    assert drift_rows(db_conn) == [("field_missing", "properties.time", "number", None)]


def test_error_count_ignores_non_object_entries(db_conn) -> None:
    page = make_page()
    for feature in page["features"]:
        del feature["properties"]["time"]
    page["features"].append("junk")

    with pytest.raises(SchemaDriftError) as raised:
        check_page(db_conn, uuid4(), page)

    assert "in all 10 records of the page" in str(raised.value)


def test_warning_findings_do_not_raise(db_conn) -> None:
    page = make_page(version="2.9.0")
    page["features"][0]["properties"]["foo"] = "bar"

    findings = check_page(db_conn, uuid4(), page)

    assert len(findings) == 2
    assert drift_count(db_conn) == 2
    assert {row[0] for row in drift_rows(db_conn)} == {"field_added", "api_version_changed"}


def test_blocking_page_is_not_stored_in_bronze(db_conn) -> None:
    page = make_page()
    for feature in page["features"]:
        del feature["properties"]["time"]

    offsets: list[int] = []

    def fetch_page(start, end, limit, offset, updated_after):
        offsets.append(offset)
        if offset != 1:
            return {"features": [], "metadata": {"api": "2.8.4"}}
        return {"features": page["features"], "metadata": {"api": "2.8.4"}}

    run_id = uuid4()

    def on_page(received: dict) -> None:
        check_page(db_conn, run_id, received)

    with pytest.raises(SchemaDriftError):
        run_backfill(
            db_conn,
            run_id,
            START,
            END,
            fetch_page,
            page_size=10,
            chunk_days=7,
            on_page=on_page,
        )

    assert offsets == [1]
    assert db_conn.execute("SELECT count(*) FROM bronze.earthquakes_raw").fetchone()[0] == 0
    status = db_conn.execute("SELECT status FROM ops.ingestion_checkpoints").fetchone()[0]
    assert status != "done"


def test_mock_run_through_ingest_records_the_fixture_gap(db_conn, monkeypatch) -> None:
    with MockServer("127.0.0.1", 0) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            monkeypatch.setenv("USGS_BASE_URL", f"http://127.0.0.1:{server.server_port}")
            monkeypatch.setenv("USGS_MIN_REQUEST_INTERVAL_SECONDS", "0")
            get_settings.cache_clear()
            run_id = uuid4()
            metrics = ingest(
                db_conn,
                run_id,
                "backfill",
                datetime(2025, 1, 1, tzinfo=UTC),
                datetime(2025, 1, 6, tzinfo=UTC),
            )
        finally:
            server.shutdown()
            thread.join()
            get_settings.cache_clear()

    assert metrics == {"rows_fetched": 3, "rows_bronze": 3}
    assert db_conn.execute("SELECT count(*) FROM bronze.earthquakes_raw").fetchone()[0] == 3
    rows = db_conn.execute(
        "SELECT kind, field FROM ops.schema_drift_events WHERE run_id = %s",
        (run_id,),
    ).fetchall()
    assert len(rows) == 16
    assert {kind for kind, _ in rows} == {"field_missing"}
