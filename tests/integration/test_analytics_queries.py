"""Run every analytics SQL file against a small gold dataset built by the real gold loader."""

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from itertools import count
from pathlib import Path
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.rows import dict_row

from quake_pipeline.gold.facts import load_gold

pytestmark = pytest.mark.integration

ANALYTICS_DIR = Path(__file__).resolve().parents[2] / "sql" / "analytics"
SQL_FILES = sorted(path.name for path in ANALYTICS_DIR.glob("*.sql"))
SILVER_RUN_ID = UUID("00000000-0000-0000-0000-000000000044")
FIRST_LOAD = datetime(2025, 4, 1, tzinfo=UTC)
SECOND_LOAD = datetime(2025, 4, 2, tzinfo=UTC)
_bronze_ids = count(1)

# event_id: (event_time, magnitude, region, network)
EVENTS = {
    "a1": (datetime(2025, 1, 10, 12, 0, tzinfo=UTC), Decimal("6.2"), "Alaska", "ak"),
    "a2": (datetime(2025, 1, 11, 12, 0, tzinfo=UTC), Decimal("3.0"), "Alaska", "ak"),
    "a3": (datetime(2025, 1, 16, 12, 0, tzinfo=UTC), Decimal("5.1"), "Alaska", "ak"),
    "a4": (datetime(2025, 1, 19, 12, 0, tzinfo=UTC), Decimal("2.5"), "Alaska", "ak"),
    "a5": (datetime(2025, 1, 31, 22, 0, tzinfo=UTC), Decimal("1.2"), "Alaska", "ak"),
    "a6": (datetime(2025, 3, 5, 12, 0, tzinfo=UTC), None, "Alaska", "ak"),
    "j1": (datetime(2025, 1, 12, 12, 0, tzinfo=UTC), Decimal("4.6"), "Japan", "us"),
    "j2": (datetime(2025, 2, 20, 12, 0, tzinfo=UTC), Decimal("5.4"), "Japan", "us"),
    "j3": (datetime(2025, 3, 2, 12, 0, tzinfo=UTC), Decimal("5.8"), "Japan", "us"),
    "j4": (datetime(2024, 12, 30, 12, 0, tzinfo=UTC), Decimal("4.4"), "Japan", "us"),
}


def _insert_silver_row(
    conn: psycopg.Connection,
    event_id: str,
    *,
    event_time: datetime,
    magnitude: Decimal | None,
    region: str,
    network: str,
    loaded_at: datetime,
    **overrides: object,
) -> None:
    """Insert one valid silver row with fixed values for every other NOT NULL column."""
    row = {
        "event_id": event_id,
        "event_time": event_time,
        "source_updated_at": event_time + timedelta(hours=1),
        "latitude": 50.0,
        "longitude": 150.0,
        "depth_km": 10.0,
        "magnitude": magnitude,
        "mag_type": "ml",
        "place": f"10 km N of Somewhere, {region}",
        "region": region,
        "event_type": "earthquake",
        "status": "automatic",
        "network": network,
        "tsunami": False,
        "title": f"M {magnitude} - 10 km N of Somewhere, {region}",
        "record_hash": f"hash-{event_id}",
        "bronze_id": next(_bronze_ids),
        "run_id": SILVER_RUN_ID,
        "loaded_at": loaded_at,
        **overrides,
    }
    query = sql.SQL("INSERT INTO silver.earthquakes ({}) VALUES ({})").format(
        sql.SQL(", ").join(map(sql.Identifier, row)),
        sql.SQL(", ").join(sql.Placeholder() * len(row)),
    )
    conn.execute(query, list(row.values()))


def _revise_silver_row(
    conn: psycopg.Connection,
    event_id: str,
    *,
    hours_later: int,
    loaded_at: datetime,
    **changes: object,
) -> None:
    """Replace a silver row by a newer version: the changes, a later timestamp and a new hash."""
    assignments = sql.SQL(", ").join(
        sql.SQL("{} = %s").format(sql.Identifier(column)) for column in changes
    )
    query = sql.SQL(
        "UPDATE silver.earthquakes SET {}, "
        "source_updated_at = source_updated_at + %s * interval '1 hour', "
        "record_hash = %s, loaded_at = %s WHERE event_id = %s"
    ).format(assignments)
    new_hash = f"hash-{event_id}-revised"
    conn.execute(query, [*changes.values(), hours_later, new_hash, loaded_at, event_id])


def _run_file(conn: psycopg.Connection, name: str) -> list[dict]:
    """Execute one analytics file exactly as it is on disk and return its rows as dicts."""
    text = (ANALYTICS_DIR / name).read_text(encoding="utf-8")
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(text)
        return cur.fetchall()


def _load_events(conn: psycopg.Connection, events: dict) -> None:
    """Insert the events into silver and run the real gold load once."""
    for minute, (event_id, (event_time, magnitude, region, network)) in enumerate(events.items()):
        _insert_silver_row(
            conn,
            event_id,
            event_time=event_time,
            magnitude=magnitude,
            region=region,
            network=network,
            loaded_at=FIRST_LOAD + timedelta(minutes=minute),
        )
    load_gold(conn, uuid4())


@pytest.fixture
def seeded_gold(db_conn):
    """Ten events in two gold loads, the second with three revisions, so history exists."""
    _load_events(db_conn, EVENTS)

    _revise_silver_row(
        db_conn, "a1", hours_later=48, loaded_at=SECOND_LOAD, status="reviewed", title="a1 v2"
    )
    _revise_silver_row(
        db_conn, "j2", hours_later=48, loaded_at=SECOND_LOAD, status="reviewed", title="j2 v2"
    )
    _revise_silver_row(db_conn, "a2", hours_later=24, loaded_at=SECOND_LOAD, title="a2 v2")
    load_gold(db_conn, uuid4())
    return db_conn


@pytest.mark.parametrize("name", SQL_FILES, ids=SQL_FILES)
def test_every_query_returns_rows(seeded_gold, name):
    assert _run_file(seeded_gold, name)


@pytest.mark.parametrize("name", SQL_FILES, ids=SQL_FILES)
def test_every_query_runs_on_empty_gold(db_conn, name):
    _run_file(db_conn, name)


def test_monthly_counts_and_change(seeded_gold):
    rows = _run_file(seeded_gold, "01_monthly_event_counts.sql")

    counts = {(row["year"], row["month"]): row["event_count"] for row in rows}
    assert counts == {(2024, 12): 1, (2025, 1): 6, (2025, 2): 1, (2025, 3): 2}
    assert rows[0]["change"] is None
    february = next(row for row in rows if (row["year"], row["month"]) == (2025, 2))
    assert february["change"] == -5


def test_monthly_counts_include_empty_months(db_conn):
    # Two events in January, none in February, one in March.
    _load_events(
        db_conn,
        {
            "g1": (datetime(2025, 1, 10, 12, 0, tzinfo=UTC), Decimal("2.0"), "Alaska", "ak"),
            "g2": (datetime(2025, 1, 20, 12, 0, tzinfo=UTC), Decimal("2.5"), "Alaska", "ak"),
            "g3": (datetime(2025, 3, 5, 12, 0, tzinfo=UTC), Decimal("3.0"), "Alaska", "ak"),
        },
    )

    rows = _run_file(db_conn, "01_monthly_event_counts.sql")

    columns = ("year", "month", "event_count", "prev_month_count", "change")
    assert [tuple(row[column] for column in columns) for row in rows] == [
        (2025, 1, 2, None, None),
        (2025, 2, 0, 2, -2),
        (2025, 3, 1, 0, 1),
    ]
    assert rows[1]["change_pct"] == -100
    # A change from a month with no events has no percentage.
    assert rows[2]["change_pct"] is None


def test_top3_skips_null_magnitude_and_keeps_three(seeded_gold):
    rows = _run_file(seeded_gold, "02_top3_strongest_per_region_year.sql")

    alaska_2025 = [
        row["event_id"] for row in rows if (row["region"], row["year"]) == ("Alaska", 2025)
    ]
    assert alaska_2025 == ["a1", "a3", "a2"]
    assert "a6" not in {row["event_id"] for row in rows}


def test_moving_average_counts_empty_days_as_zero(seeded_gold):
    rows = _run_file(seeded_gold, "03_daily_counts_moving_average.sql")

    by_day = {row["full_date"]: row["event_count"] for row in rows}
    assert by_day[date(2025, 1, 14)] == 0
    expected_days = (date(2025, 3, 5) - date(2024, 12, 30)).days + 1
    assert len(rows) == expected_days
    assert rows[0]["full_date"] == date(2024, 12, 30)
    assert rows[-1]["full_date"] == date(2025, 3, 5)


def test_m5_gap_per_region(seeded_gold):
    rows = _run_file(seeded_gold, "04_gap_between_m5_events_per_region.sql")

    by_region = {row["region"]: row for row in rows}
    assert by_region["Japan"]["m5_events"] == 2
    assert by_region["Japan"]["avg_gap_days"] == 10
    assert by_region["Alaska"]["m5_events"] == 2
    assert by_region["Alaska"]["avg_gap_days"] == 6


def test_aftershocks_within_seven_days_same_region(seeded_gold):
    rows = _run_file(seeded_gold, "06_aftershocks_after_m6.sql")

    assert [(row["event_id"], row["aftershock_count"]) for row in rows] == [("a1", 2)]


def test_unknown_region_has_no_aftershock_count(db_conn):
    # An Unknown-region M6+ event and an unrelated Unknown-region event in the same week,
    # next to an Alaska mainshock with one real follower.
    _load_events(
        db_conn,
        {
            "u1": (datetime(2025, 1, 10, 12, 0, tzinfo=UTC), Decimal("6.5"), "Unknown", "us"),
            "u2": (datetime(2025, 1, 12, 12, 0, tzinfo=UTC), Decimal("4.0"), "Unknown", "us"),
            "k1": (datetime(2025, 1, 10, 13, 0, tzinfo=UTC), Decimal("6.1"), "Alaska", "ak"),
            "k2": (datetime(2025, 1, 11, 12, 0, tzinfo=UTC), Decimal("3.0"), "Alaska", "ak"),
        },
    )

    rows = _run_file(db_conn, "06_aftershocks_after_m6.sql")

    # u2 is not counted for u1, and the unavailable count sorts after the real ones.
    assert [(row["event_id"], row["aftershock_count"]) for row in rows] == [
        ("k1", 1),
        ("u1", None),
    ]


def test_aftershock_window_ignores_daylight_saving(db_conn):
    # Anchorage moved its clocks forward on 9 March 2025. The follower is 167.5 hours after the
    # mainshock, inside the 7-day window in every session time zone.
    _load_events(
        db_conn,
        {
            "d1": (datetime(2025, 3, 7, 12, 0, tzinfo=UTC), Decimal("6.3"), "Alaska", "ak"),
            "d2": (datetime(2025, 3, 14, 11, 30, tzinfo=UTC), Decimal("3.1"), "Alaska", "ak"),
        },
    )

    in_utc = _run_file(db_conn, "06_aftershocks_after_m6.sql")
    with db_conn.transaction(force_rollback=True):
        db_conn.execute("SET LOCAL TIME ZONE 'America/Anchorage'")
        in_anchorage = _run_file(db_conn, "06_aftershocks_after_m6.sql")

    for rows in (in_utc, in_anchorage):
        assert [(row["event_id"], row["aftershock_count"]) for row in rows] == [("d1", 1)]


def test_magnitude_band_shares_sum_to_100(seeded_gold):
    rows = _run_file(seeded_gold, "07_magnitude_band_share_per_year.sql")

    for year in {row["year"] for row in rows}:
        total = sum(row["share_pct"] for row in rows if row["year"] == year)
        assert abs(total - 100) <= Decimal("0.05")
    unknown_2025 = [
        row for row in rows if (row["year"], row["magnitude_band"]) == (2025, "unknown")
    ]
    assert [row["event_count"] for row in unknown_2025] == [1]


def test_review_latency_per_network(seeded_gold):
    rows = _run_file(seeded_gold, "08_review_latency_per_network.sql")

    summary = {
        row["network_code"]: (row["events_reviewed"], row["avg_hours_to_review"]) for row in rows
    }
    assert summary == {"ak": (1, 48), "us": (1, 48)}


def test_attribute_changes_per_network(seeded_gold):
    rows = _run_file(seeded_gold, "09_attribute_changes_per_network.sql")

    columns = ("events", "versions", "events_with_history", "title_changes", "status_changes")
    summary = {row["network_code"]: tuple(row[column] for column in columns) for row in rows}
    assert summary == {"ak": (6, 8, 2, 2, 1), "us": (4, 5, 1, 1, 1)}


def test_calendar_queries_ignore_session_time_zone(seeded_gold):
    in_baku = {}
    for name in ("01_monthly_event_counts.sql", "03_daily_counts_moving_average.sql"):
        in_utc = _run_file(seeded_gold, name)
        # SET LOCAL lasts until the end of the transaction, and force_rollback ends it.
        with seeded_gold.transaction(force_rollback=True):
            seeded_gold.execute("SET LOCAL TIME ZONE 'Asia/Baku'")
            in_baku[name] = _run_file(seeded_gold, name)
        assert in_baku[name] == in_utc

    monthly = in_baku["01_monthly_event_counts.sql"]
    january = next(row for row in monthly if (row["year"], row["month"]) == (2025, 1))
    # a5 happens at 22:00 UTC on 31 January, which is already 1 February in Baku.
    assert january["event_count"] == 6
