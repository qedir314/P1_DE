"""Integration tests for the SCD Type 2 load of gold.dim_earthquake."""

from datetime import UTC, datetime
from itertools import count
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg.rows import dict_row

from quake_pipeline.gold import scd2
from quake_pipeline.gold.scd2 import OPEN_VALID_TO, load_dim_earthquake

pytestmark = pytest.mark.integration

T1 = datetime(2025, 6, 1, 10, 0, tzinfo=UTC)
T2 = datetime(2025, 6, 2, 10, 0, tzinfo=UTC)
T3 = datetime(2025, 6, 3, 10, 0, tzinfo=UTC)
SILVER_RUN_ID = UUID("00000000-0000-0000-0000-000000000021")
_bronze_ids = count(1)


def _put_silver_row(
    conn: psycopg.Connection,
    event_id: str,
    *,
    source_updated_at: datetime,
    title: str | None = "M 2.0 - 73 km NNW of Karluk, Alaska",
    place: str | None = "73 km NNW of Karluk, Alaska",
    region: str = "Alaska",
    status: str = "automatic",
    alert: str | None = None,
    tsunami: bool = False,
    url: str | None = None,
    magnitude: float | None = 2.0,
    loaded_at: datetime | None = None,
) -> None:
    """Insert a silver row, or update it, as silver does when it publishes a new version."""
    conn.execute(
        """
        INSERT INTO silver.earthquakes (
            event_id, event_time, source_updated_at, latitude, longitude, magnitude, place,
            region, event_type, status, network, alert, tsunami, title, url, record_hash,
            bronze_id, run_id, loaded_at
        )
        VALUES (%(event_id)s, '2025-06-01T00:00:00Z', %(source_updated_at)s, 58.0, -154.0,
                %(magnitude)s, %(place)s, %(region)s, 'earthquake', %(status)s, 'ak', %(alert)s,
                %(tsunami)s, %(title)s, %(url)s, 'silver-hash', %(bronze_id)s, %(run_id)s,
                COALESCE(%(loaded_at)s, clock_timestamp()))
        ON CONFLICT (event_id) DO UPDATE SET
            source_updated_at = EXCLUDED.source_updated_at, magnitude = EXCLUDED.magnitude,
            place = EXCLUDED.place, region = EXCLUDED.region, status = EXCLUDED.status,
            alert = EXCLUDED.alert, tsunami = EXCLUDED.tsunami, title = EXCLUDED.title,
            url = EXCLUDED.url, bronze_id = EXCLUDED.bronze_id, loaded_at = EXCLUDED.loaded_at
        """,
        {
            "event_id": event_id,
            "source_updated_at": source_updated_at,
            "magnitude": magnitude,
            "place": place,
            "region": region,
            "status": status,
            "alert": alert,
            "tsunami": tsunami,
            "title": title,
            "url": url,
            "bronze_id": next(_bronze_ids),
            "run_id": SILVER_RUN_ID,
            "loaded_at": loaded_at,
        },
    )


def _versions(conn: psycopg.Connection, event_id: str) -> list[dict]:
    with conn.cursor(row_factory=dict_row) as cursor:
        return cursor.execute(
            "SELECT * FROM gold.dim_earthquake WHERE event_id = %s ORDER BY valid_from",
            (event_id,),
        ).fetchall()


def _broken_chains(conn: psycopg.Connection) -> list[tuple]:
    """Events where a version's valid_to is not the next version's valid_from."""
    return conn.execute(
        """
        SELECT event_id FROM (
            SELECT event_id, valid_to,
                   LEAD(valid_from) OVER (PARTITION BY event_id ORDER BY valid_from) AS next_from
            FROM gold.dim_earthquake) AS v
        WHERE valid_to <> COALESCE(next_from, TIMESTAMPTZ '9999-12-31 00:00:00+00')
        """
    ).fetchall()


def _events_without_exactly_one_current(conn: psycopg.Connection) -> list[tuple]:
    return conn.execute(
        """
        SELECT event_id FROM gold.dim_earthquake
        GROUP BY event_id
        HAVING count(*) FILTER (WHERE is_current) <> 1
        """
    ).fetchall()


def test_new_event_gets_one_current_version(db_conn: psycopg.Connection) -> None:
    run_id = uuid4()
    _put_silver_row(db_conn, "event-1", source_updated_at=T1)

    opened = load_dim_earthquake(db_conn, run_id)

    assert opened == 1
    [version] = _versions(db_conn, "event-1")
    assert version["valid_from"] == T1
    assert version["valid_to"] == OPEN_VALID_TO
    assert version["is_current"] is True
    assert version["run_id"] == run_id
    assert len(version["record_hash"]) == 64


def test_changed_status_and_title_open_second_version(db_conn: psycopg.Connection) -> None:
    first_run, second_run = uuid4(), uuid4()
    _put_silver_row(db_conn, "event-1", source_updated_at=T1)
    load_dim_earthquake(db_conn, first_run)

    _put_silver_row(db_conn, "event-1", source_updated_at=T2, status="reviewed", title="M 2.1")
    opened = load_dim_earthquake(db_conn, second_run)

    assert opened == 1
    old, new = _versions(db_conn, "event-1")
    assert (old["valid_to"], old["is_current"], old["run_id"]) == (T2, False, first_run)
    assert old["status"] == "automatic"
    assert (new["valid_from"], new["valid_to"], new["is_current"]) == (T2, OPEN_VALID_TO, True)
    assert (new["status"], new["title"], new["run_id"]) == ("reviewed", "M 2.1", second_run)


def test_unchanged_data_creates_no_new_version(db_conn: psycopg.Connection) -> None:
    for event_id in ("event-1", "event-2", "event-3"):
        _put_silver_row(db_conn, event_id, source_updated_at=T1)
    load_dim_earthquake(db_conn, uuid4())
    before = db_conn.execute("SELECT * FROM gold.dim_earthquake ORDER BY event_id").fetchall()

    opened = load_dim_earthquake(db_conn, uuid4())

    assert opened == 0
    assert db_conn.execute("SELECT * FROM gold.dim_earthquake ORDER BY event_id").fetchall() == (
        before
    )


def test_three_versions_form_a_gapless_chain(db_conn: psycopg.Connection) -> None:
    for moment, status in ((T1, "automatic"), (T2, "reviewed"), (T3, "deleted")):
        _put_silver_row(db_conn, "event-1", source_updated_at=moment, status=status)
        load_dim_earthquake(db_conn, uuid4())

    versions = _versions(db_conn, "event-1")

    assert [v["status"] for v in versions] == ["automatic", "reviewed", "deleted"]
    assert [v["valid_from"] for v in versions] == [T1, T2, T3]
    assert [v["valid_to"] for v in versions] == [T2, T3, OPEN_VALID_TO]
    assert [v["is_current"] for v in versions] == [False, False, True]
    assert _broken_chains(db_conn) == []
    assert _events_without_exactly_one_current(db_conn) == []


def test_late_older_version_does_not_corrupt_chain(
    db_conn: psycopg.Connection, caplog: pytest.LogCaptureFixture
) -> None:
    _put_silver_row(db_conn, "event-1", source_updated_at=T1)
    load_dim_earthquake(db_conn, uuid4())
    _put_silver_row(db_conn, "event-1", source_updated_at=T3, status="reviewed")
    load_dim_earthquake(db_conn, uuid4())
    before = _versions(db_conn, "event-1")

    _put_silver_row(db_conn, "event-1", source_updated_at=T2, status="deleted")
    opened = load_dim_earthquake(db_conn, uuid4())

    assert opened == 0
    assert _versions(db_conn, "event-1") == before
    assert len(before) == 2
    assert "not newer than the current version" in caplog.text


def test_same_timestamp_with_different_attributes_is_skipped(
    db_conn: psycopg.Connection, caplog: pytest.LogCaptureFixture
) -> None:
    _put_silver_row(db_conn, "event-1", source_updated_at=T1)
    load_dim_earthquake(db_conn, uuid4())
    before = _versions(db_conn, "event-1")

    _put_silver_row(db_conn, "event-1", source_updated_at=T1, status="reviewed")
    opened = load_dim_earthquake(db_conn, uuid4())

    assert opened == 0
    assert _versions(db_conn, "event-1") == before
    assert "not newer than the current version" in caplog.text


def test_untracked_change_opens_no_version(db_conn: psycopg.Connection) -> None:
    _put_silver_row(db_conn, "event-1", source_updated_at=T1, magnitude=2.0)
    load_dim_earthquake(db_conn, uuid4())

    _put_silver_row(db_conn, "event-1", source_updated_at=T2, magnitude=3.5)
    opened = load_dim_earthquake(db_conn, uuid4())

    assert opened == 0
    [version] = _versions(db_conn, "event-1")
    assert version["valid_from"] == T1


def test_url_is_overwritten_on_all_versions(db_conn: psycopg.Connection) -> None:
    _put_silver_row(db_conn, "event-1", source_updated_at=T1, url="https://a.test")
    load_dim_earthquake(db_conn, uuid4())
    _put_silver_row(
        db_conn, "event-1", source_updated_at=T2, status="reviewed", url="https://a.test"
    )
    load_dim_earthquake(db_conn, uuid4())

    _put_silver_row(
        db_conn, "event-1", source_updated_at=T3, status="reviewed", url="https://b.test"
    )
    opened = load_dim_earthquake(db_conn, uuid4())

    assert opened == 0
    versions = _versions(db_conn, "event-1")
    assert len(versions) == 2
    assert [v["url"] for v in versions] == ["https://b.test", "https://b.test"]


def test_null_alert_change_is_detected(db_conn: psycopg.Connection) -> None:
    _put_silver_row(db_conn, "alerted", source_updated_at=T1, alert=None)
    _put_silver_row(db_conn, "quiet", source_updated_at=T1, alert=None)
    load_dim_earthquake(db_conn, uuid4())

    _put_silver_row(db_conn, "alerted", source_updated_at=T2, alert="green")
    _put_silver_row(db_conn, "quiet", source_updated_at=T2, alert=None)
    load_dim_earthquake(db_conn, uuid4())

    assert [v["alert"] for v in _versions(db_conn, "alerted")] == [None, "green"]
    assert len(_versions(db_conn, "quiet")) == 1


def test_reverted_attributes_open_third_version(db_conn: psycopg.Connection) -> None:
    for moment, status in ((T1, "automatic"), (T2, "reviewed"), (T3, "automatic")):
        _put_silver_row(db_conn, "event-1", source_updated_at=moment, status=status)
        load_dim_earthquake(db_conn, uuid4())

    assert [v["status"] for v in _versions(db_conn, "event-1")] == [
        "automatic",
        "reviewed",
        "automatic",
    ]


def test_loaded_after_limits_the_rows(db_conn: psycopg.Connection) -> None:
    _put_silver_row(
        db_conn, "older", source_updated_at=T1, loaded_at=datetime(2025, 1, 1, tzinfo=UTC)
    )
    _put_silver_row(
        db_conn, "newer", source_updated_at=T1, loaded_at=datetime(2025, 1, 3, tzinfo=UTC)
    )

    limited = load_dim_earthquake(db_conn, uuid4(), datetime(2025, 1, 2, tzinfo=UTC))

    assert limited == 1
    assert _versions(db_conn, "older") == []
    assert len(_versions(db_conn, "newer")) == 1

    full = load_dim_earthquake(db_conn, uuid4(), None)

    assert full == 1
    assert len(_versions(db_conn, "older")) == 1


def test_failure_between_close_and_open_rolls_back(
    db_conn: psycopg.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    _put_silver_row(db_conn, "event-1", source_updated_at=T1)
    load_dim_earthquake(db_conn, uuid4())
    _put_silver_row(db_conn, "event-1", source_updated_at=T2, status="reviewed")

    def fail(*args: object, **kwargs: object) -> int:
        raise RuntimeError("simulated crash after the close")

    monkeypatch.setattr(scd2, "_open_new_versions", fail)

    with pytest.raises(RuntimeError):
        load_dim_earthquake(db_conn, uuid4())

    [version] = _versions(db_conn, "event-1")
    assert (version["status"], version["is_current"]) == ("automatic", True)
    assert version["valid_to"] == OPEN_VALID_TO


def test_loader_joins_the_callers_transaction(db_conn: psycopg.Connection) -> None:
    _put_silver_row(db_conn, "event-1", source_updated_at=T1)

    with db_conn.transaction():
        load_dim_earthquake(db_conn, uuid4())
        raise psycopg.Rollback()

    assert db_conn.execute("SELECT count(*) FROM gold.dim_earthquake").fetchone()[0] == 0


def test_every_event_has_exactly_one_current_row(db_conn: psycopg.Connection) -> None:
    _put_silver_row(db_conn, "three", source_updated_at=T1)
    _put_silver_row(db_conn, "one", source_updated_at=T1)
    _put_silver_row(db_conn, "two", source_updated_at=T1)
    _put_silver_row(db_conn, "late", source_updated_at=T2)
    load_dim_earthquake(db_conn, uuid4())

    _put_silver_row(db_conn, "three", source_updated_at=T2, status="reviewed")
    _put_silver_row(db_conn, "two", source_updated_at=T2, title="M 2.4")
    _put_silver_row(db_conn, "late", source_updated_at=T1, status="reviewed")
    load_dim_earthquake(db_conn, uuid4())

    _put_silver_row(db_conn, "three", source_updated_at=T3, status="deleted")
    load_dim_earthquake(db_conn, uuid4())

    counts = dict(
        db_conn.execute(
            "SELECT event_id, count(*) FROM gold.dim_earthquake GROUP BY event_id"
        ).fetchall()
    )
    assert counts == {"three": 3, "one": 1, "two": 2, "late": 1}
    assert _events_without_exactly_one_current(db_conn) == []
    assert _broken_chains(db_conn) == []
