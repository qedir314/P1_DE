"""The fact table partitioned by year (migration 011): routing, moved events and pruning."""

import re
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from itertools import count
from pathlib import Path
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql

from quake_pipeline.gold.facts import WATERMARK_NAME, load_gold

pytestmark = pytest.mark.integration

PERFORMANCE_DIR = Path(__file__).resolve().parents[2] / "sql" / "performance"
SILVER_RUN_ID = UUID("00000000-0000-0000-0000-000000000051")
FIRST_LOAD = datetime(2025, 7, 1, tzinfo=UTC)
_bronze_ids = count(1)
_loads = count(1)


def _next_loaded_at() -> datetime:
    """A later loaded_at for every write, so each gold load sees the rows written before it."""
    return FIRST_LOAD + timedelta(hours=next(_loads))


def _insert_silver_row(conn: psycopg.Connection, event_id: str, event_time: datetime) -> None:
    """Insert one valid silver row that load_gold can turn into a fact row."""
    row = {
        "event_id": event_id,
        "event_time": event_time,
        "source_updated_at": event_time + timedelta(hours=1),
        "latitude": 58.0,
        "longitude": -154.0,
        "depth_km": 10.0,
        "magnitude": Decimal("2.50"),
        "mag_type": "ml",
        "place": "10 km N of Karluk, Alaska",
        "region": "Alaska",
        "event_type": "earthquake",
        "status": "automatic",
        "network": "ak",
        "tsunami": False,
        "title": f"M 2.5 - {event_id}",
        "record_hash": f"hash-{event_id}",
        "bronze_id": next(_bronze_ids),
        "run_id": SILVER_RUN_ID,
        "loaded_at": _next_loaded_at(),
    }
    query = sql.SQL("INSERT INTO silver.earthquakes ({}) VALUES ({})").format(
        sql.SQL(", ").join(map(sql.Identifier, row)),
        sql.SQL(", ").join(sql.Placeholder() * len(row)),
    )
    conn.execute(query, list(row.values()))


def _move_event(conn: psycopg.Connection, event_id: str, event_time: datetime) -> None:
    """Publish a newer silver version of the event with another event_time."""
    conn.execute(
        """
        UPDATE silver.earthquakes
        SET event_time = %s, source_updated_at = source_updated_at + interval '1 day',
            record_hash = record_hash || '-moved', loaded_at = %s
        WHERE event_id = %s
        """,
        [event_time, _next_loaded_at(), event_id],
    )


def _fact_rows(conn: psycopg.Connection) -> list[tuple]:
    return conn.execute(
        "SELECT event_id, event_time, tableoid::regclass::text FROM gold.fact_earthquake"
        " ORDER BY event_id, event_time"
    ).fetchall()


def _run_query(conn: psycopg.Connection, path: Path) -> list[tuple]:
    return conn.execute(path.read_text(encoding="utf-8")).fetchall()


def test_fact_is_partitioned_by_year(db_conn):
    kind = db_conn.execute(
        "SELECT relkind FROM pg_class WHERE oid = 'gold.fact_earthquake'::regclass"
    ).fetchone()[0]
    assert kind == "p"

    _insert_silver_row(db_conn, "e2019", datetime(2019, 7, 4, 17, 33, tzinfo=UTC))
    load_gold(db_conn, uuid4())

    assert [row[2] for row in _fact_rows(db_conn)] == ["gold.fact_earthquake_2019"]


def test_revised_event_time_moves_to_other_partition(db_conn):
    _insert_silver_row(db_conn, "e1", datetime(2019, 12, 31, 23, 30, tzinfo=UTC))
    load_gold(db_conn, uuid4())

    new_time = datetime(2020, 1, 1, 0, 30, tzinfo=UTC)
    _move_event(db_conn, "e1", new_time)
    result = load_gold(db_conn, uuid4())

    assert _fact_rows(db_conn) == [("e1", new_time, "gold.fact_earthquake_2020")]
    assert result["rows_gold"] == 1


def test_revised_event_time_same_year(db_conn):
    _insert_silver_row(db_conn, "e1", datetime(2019, 3, 1, 12, 0, tzinfo=UTC))
    load_gold(db_conn, uuid4())

    new_time = datetime(2019, 3, 1, 12, 5, tzinfo=UTC)
    _move_event(db_conn, "e1", new_time)
    result = load_gold(db_conn, uuid4())

    assert _fact_rows(db_conn) == [("e1", new_time, "gold.fact_earthquake_2019")]
    assert result["rows_gold"] == 1


def test_load_gold_twice_changes_nothing(db_conn):
    _insert_silver_row(db_conn, "e1", datetime(2019, 3, 1, 12, 0, tzinfo=UTC))
    _insert_silver_row(db_conn, "e2", datetime(2024, 5, 6, 7, 8, tzinfo=UTC))
    assert load_gold(db_conn, uuid4())["rows_gold"] == 2
    before = _fact_rows(db_conn)

    # Without the watermark the second load reads all of silver again; the guard changes nothing.
    db_conn.execute("DELETE FROM ops.watermarks WHERE name = %s", [WATERMARK_NAME])
    assert load_gold(db_conn, uuid4())["rows_gold"] == 0
    assert _fact_rows(db_conn) == before


def test_event_id_stays_unique(db_conn):
    _insert_silver_row(db_conn, "e1", datetime(2019, 6, 1, tzinfo=UTC))
    _insert_silver_row(db_conn, "e2", datetime(2021, 6, 1, tzinfo=UTC))
    load_gold(db_conn, uuid4())
    for moved_to in (datetime(2020, 6, 1, tzinfo=UTC), datetime(2019, 6, 2, tzinfo=UTC)):
        _move_event(db_conn, "e1", moved_to)
        load_gold(db_conn, uuid4())

    total, distinct = db_conn.execute(
        "SELECT count(*), count(DISTINCT event_id) FROM gold.fact_earthquake"
    ).fetchone()
    assert (total, distinct) == (2, 2)


def test_rewrite_returns_same_rows(db_conn):
    # Both ends of 2024 in UTC, and one event on each side of the year.
    times = [
        datetime(2023, 12, 31, 23, 59, 59, tzinfo=UTC),
        datetime(2024, 1, 1, 0, 0, tzinfo=UTC),
        datetime(2024, 6, 15, 12, 0, tzinfo=UTC),
        datetime(2024, 12, 31, 23, 59, 59, tzinfo=UTC),
        datetime(2025, 1, 1, 0, 0, tzinfo=UTC),
    ]
    for number, event_time in enumerate(times):
        _insert_silver_row(db_conn, f"y{number}", event_time)
    load_gold(db_conn, uuid4())

    original = _run_query(db_conn, PERFORMANCE_DIR / "06_year_filter_function.sql")
    rewrite = _run_query(db_conn, PERFORMANCE_DIR / "rewrites" / "06_year_filter_function.sql")

    assert original == [(1, 1), (6, 1), (12, 1)]
    assert rewrite == original


def test_date_range_query_prunes_partitions(db_conn):
    query = (PERFORMANCE_DIR / "01_fact_date_range.sql").read_text(encoding="utf-8")
    plan = "\n".join(row[0] for row in db_conn.execute("EXPLAIN " + query).fetchall())

    # Partition names end in the year (or "default"); index names such as *_2019_pkey do not match.
    scanned = set(re.findall(r"\bfact_earthquake_(\d{4}|default)\b", plan))
    assert scanned == {"2019"}


_COPY_FACT_ROW = """
    INSERT INTO gold.fact_earthquake (
        event_id, earthquake_key, date_key, network_key, mag_type_key, event_type_key, event_time,
        latitude, longitude, depth_km, magnitude, significance, felt_reports, station_count, cdi,
        mmi, azimuthal_gap, rms, source_updated_at, run_id, loaded_at
    )
    SELECT event_id, earthquake_key, date_key, network_key, mag_type_key, event_type_key,
           event_time + %s::interval, latitude, longitude, depth_km, magnitude, significance,
           felt_reports, station_count, cdi, mmi, azimuthal_gap, rms, source_updated_at, run_id,
           loaded_at
    FROM gold.fact_earthquake
    WHERE event_id = %s
"""


def test_database_rejects_a_second_row_for_an_event(db_conn):
    _insert_silver_row(db_conn, "e1", datetime(2019, 3, 1, 12, 0, tzinfo=UTC))
    load_gold(db_conn, uuid4())

    # The same event a year later lands in another partition: gold.fact_event_time rejects it.
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        db_conn.execute(_COPY_FACT_ROW, ["1 year", "e1"])
    # The same event at the same time: the fact's primary key rejects it.
    with pytest.raises(psycopg.errors.UniqueViolation):
        db_conn.execute(_COPY_FACT_ROW, ["0 seconds", "e1"])

    assert len(_fact_rows(db_conn)) == 1


def test_event_time_table_matches_the_fact(db_conn):
    _insert_silver_row(db_conn, "e1", datetime(2019, 12, 31, 23, 0, tzinfo=UTC))
    _insert_silver_row(db_conn, "e2", datetime(2024, 5, 6, 7, 8, tzinfo=UTC))
    load_gold(db_conn, uuid4())
    _move_event(db_conn, "e1", datetime(2020, 1, 1, 1, 0, tzinfo=UTC))
    load_gold(db_conn, uuid4())

    times = db_conn.execute(
        "SELECT event_id, event_time FROM gold.fact_event_time ORDER BY event_id"
    ).fetchall()
    assert times == [(row[0], row[1]) for row in _fact_rows(db_conn)]
