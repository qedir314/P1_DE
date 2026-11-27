"""Integration tests for the backfill ingest step against a fake page source."""

from copy import deepcopy
from datetime import UTC, datetime, timedelta
from threading import Thread
from uuid import UUID, uuid4

import pytest

from mock_api.server import MockServer
from quake_pipeline.config import get_settings
from quake_pipeline.ingestion import ingest as ingest_module
from quake_pipeline.ingestion.hashing import payload_hash
from quake_pipeline.ingestion.ingest import (
    FIRST_RUN_LOOKBACK,
    OVERLAP,
    WATERMARK_NAME,
    ingest,
    run_backfill,
    run_incremental,
)

pytestmark = pytest.mark.integration

RUN_ID = UUID("00000000-0000-0000-0000-000000000004")
START = datetime(2025, 1, 1, tzinfo=UTC)
END = datetime(2025, 1, 2, tzinfo=UTC)


def make_features(count: int = 45) -> list[dict]:
    features = []
    for index in range(count):
        moment = START + timedelta(minutes=index)
        milliseconds = int(moment.timestamp() * 1000)
        features.append(
            {
                "type": "Feature",
                "id": f"event-{index}",
                "properties": {
                    "time": milliseconds,
                    "updated": milliseconds + 60000,
                    "mag": 2.0,
                },
                "geometry": {"type": "Point", "coordinates": [0.0, 0.0, 10.0]},
            }
        )
    return features


def _event_time(feature: dict) -> datetime:
    return datetime.fromtimestamp(feature["properties"]["time"] / 1000, tz=UTC)


def _updated(feature: dict) -> datetime:
    return datetime.fromtimestamp(feature["properties"]["updated"] / 1000, tz=UTC)


class FakeApi:
    """Serve prepared features like one USGS page, and fail on demand."""

    def __init__(self, features: list[dict], fail_on_call: int | None = None) -> None:
        self.features = list(features)
        self.calls: list[tuple] = []
        self.fail_on_call = fail_on_call

    def __call__(self, start, end, limit, offset, updated_after):
        self.calls.append((start, end, limit, offset, updated_after))
        if self.fail_on_call is not None and len(self.calls) == self.fail_on_call:
            raise RuntimeError("API failure")
        selected = [feature for feature in self.features if start <= _event_time(feature) < end]
        if updated_after is not None:
            selected = [feature for feature in selected if _updated(feature) > updated_after]
        selected.sort(key=_event_time)
        return {"features": selected[offset - 1 : offset - 1 + limit]}


def _count(db_conn) -> int:
    return db_conn.execute("SELECT count(*) FROM bronze.earthquakes_raw").fetchone()[0]


def _hashes(db_conn) -> set[str]:
    rows = db_conn.execute("SELECT payload_hash FROM bronze.earthquakes_raw").fetchall()
    return {row[0] for row in rows}


def _checkpoint(db_conn) -> tuple:
    return db_conn.execute(
        "SELECT status, next_offset, rows_fetched FROM ops.ingestion_checkpoints"
    ).fetchone()


def _watermark(db_conn) -> str | None:
    row = db_conn.execute(
        "SELECT value FROM ops.watermarks WHERE name = %s", (WATERMARK_NAME,)
    ).fetchone()
    return None if row is None else row[0]


def test_backfill_loads_all_pages(db_conn) -> None:
    api = FakeApi(make_features())

    metrics = run_backfill(db_conn, RUN_ID, START, END, api, page_size=10, chunk_days=7)

    assert [call[3] for call in api.calls] == [1, 11, 21, 31, 41]
    assert metrics == {"rows_fetched": 45, "rows_bronze": 45}
    assert _count(db_conn) == 45
    status, _, rows_fetched = _checkpoint(db_conn)
    assert (status, rows_fetched) == ("done", 45)


def test_backfill_resumes_after_crash_on_page_3(db_conn) -> None:
    features = make_features()

    with pytest.raises(RuntimeError):
        run_backfill(
            db_conn,
            RUN_ID,
            START,
            END,
            FakeApi(features, fail_on_call=3),
            page_size=10,
            chunk_days=7,
        )

    assert _count(db_conn) == 20
    status, next_offset, _ = _checkpoint(db_conn)
    assert (status, next_offset) == ("in_progress", 21)

    resumed = FakeApi(features)
    metrics = run_backfill(db_conn, RUN_ID, START, END, resumed, page_size=10, chunk_days=7)

    assert [call[3] for call in resumed.calls] == [21, 31, 41]
    assert metrics == {"rows_fetched": 25, "rows_bronze": 25}
    assert _count(db_conn) == 45
    assert _hashes(db_conn) == {payload_hash(feature) for feature in features}
    assert _checkpoint(db_conn)[0] == "done"


def test_backfill_twice_adds_zero_rows(db_conn) -> None:
    run_backfill(db_conn, RUN_ID, START, END, FakeApi(make_features()), page_size=10, chunk_days=7)

    second = FakeApi(make_features())
    metrics = run_backfill(db_conn, RUN_ID, START, END, second, page_size=10, chunk_days=7)

    assert metrics == {"rows_fetched": 0, "rows_bronze": 0}
    assert second.calls == []
    assert _count(db_conn) == 45


def test_refetching_same_pages_adds_zero_rows(db_conn) -> None:
    run_backfill(db_conn, RUN_ID, START, END, FakeApi(make_features()), page_size=10, chunk_days=7)
    db_conn.execute("DELETE FROM ops.ingestion_checkpoints")

    again = FakeApi(make_features())
    metrics = run_backfill(db_conn, RUN_ID, START, END, again, page_size=10, chunk_days=7)

    assert metrics == {"rows_fetched": 45, "rows_bronze": 0}
    assert _count(db_conn) == 45


def test_page_and_checkpoint_roll_back_together(db_conn, monkeypatch) -> None:
    def fail(*args, **kwargs):
        raise RuntimeError("checkpoint failure")

    monkeypatch.setattr(ingest_module, "save_progress", fail)

    with pytest.raises(RuntimeError):
        run_backfill(
            db_conn, RUN_ID, START, END, FakeApi(make_features()), page_size=10, chunk_days=7
        )

    assert _count(db_conn) == 0
    assert _checkpoint(db_conn) == ("pending", 1, 0)


def test_empty_chunk_is_marked_done(db_conn) -> None:
    api = FakeApi([])

    metrics = run_backfill(db_conn, RUN_ID, START, END, api, page_size=10, chunk_days=7)

    assert metrics == {"rows_fetched": 0, "rows_bronze": 0}
    assert len(api.calls) == 1
    assert _checkpoint(db_conn) == ("done", 1, 0)


def test_record_without_id_lands_in_bronze(db_conn) -> None:
    feature = make_features(1)[0]
    del feature["id"]

    run_backfill(db_conn, RUN_ID, START, END, FakeApi([feature]), page_size=10, chunk_days=7)

    row = db_conn.execute("SELECT event_id, payload FROM bronze.earthquakes_raw").fetchone()
    assert row[0] is None
    assert row[1] == feature


def test_revised_event_is_second_bronze_row(db_conn) -> None:
    feature = make_features(1)[0]
    run_backfill(db_conn, RUN_ID, START, END, FakeApi([feature]), page_size=10, chunk_days=7)

    revised = deepcopy(feature)
    revised["properties"]["updated"] += 60000
    run_incremental(db_conn, RUN_ID, START, END, FakeApi([feature, revised]), page_size=10)

    count = db_conn.execute(
        "SELECT count(*) FROM bronze.earthquakes_raw WHERE event_id = %s", (feature["id"],)
    ).fetchone()[0]
    assert count == 2


def test_incremental_first_run_sets_watermark(db_conn) -> None:
    api = FakeApi(make_features(3))

    metrics = run_incremental(db_conn, RUN_ID, START, END, api, page_size=10)

    assert metrics == {"rows_fetched": 3, "rows_bronze": 3}
    assert api.calls[0][0] == START
    assert api.calls[0][4] == END - FIRST_RUN_LOOKBACK
    assert _watermark(db_conn) == END.isoformat()


def test_incremental_uses_watermark_minus_overlap(db_conn) -> None:
    watermark = datetime(2024, 12, 31, tzinfo=UTC)
    db_conn.execute(
        "INSERT INTO ops.watermarks (name, value) VALUES (%s, %s)",
        (WATERMARK_NAME, watermark.isoformat()),
    )
    api = FakeApi([])

    run_incremental(db_conn, RUN_ID, START, END, api, page_size=10)

    assert api.calls[0][4] == watermark - OVERLAP
    assert _watermark(db_conn) == END.isoformat()


def test_incremental_crash_keeps_old_watermark(db_conn) -> None:
    watermark = datetime(2024, 12, 31, tzinfo=UTC)
    db_conn.execute(
        "INSERT INTO ops.watermarks (name, value) VALUES (%s, %s)",
        (WATERMARK_NAME, watermark.isoformat()),
    )
    api = FakeApi(make_features(15), fail_on_call=2)

    with pytest.raises(RuntimeError):
        run_incremental(db_conn, RUN_ID, START, END, api, page_size=10)

    assert _watermark(db_conn) == watermark.isoformat()
    assert _count(db_conn) == 10


def test_ingest_backfill_uses_settings_and_client(db_conn, monkeypatch) -> None:
    with MockServer("127.0.0.1", 0) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            monkeypatch.setenv("USGS_BASE_URL", f"http://127.0.0.1:{server.server_port}")
            monkeypatch.setenv("USGS_MIN_REQUEST_INTERVAL_SECONDS", "0")
            get_settings.cache_clear()
            metrics = ingest(
                db_conn,
                uuid4(),
                "backfill",
                datetime(2025, 1, 1, tzinfo=UTC),
                datetime(2025, 1, 6, tzinfo=UTC),
            )
        finally:
            server.shutdown()
            thread.join()
            get_settings.cache_clear()

    assert metrics == {"rows_fetched": 3, "rows_bronze": 3}
    assert _count(db_conn) == 3
