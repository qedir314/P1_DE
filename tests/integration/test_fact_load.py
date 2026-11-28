"""Integration tests for load_gold: the fact load, its keys, revisions and the gold watermark."""

from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from itertools import count
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql

from quake_pipeline.gold import facts
from quake_pipeline.gold.facts import WATERMARK_NAME, load_gold

pytestmark = pytest.mark.integration

L1 = datetime(2025, 7, 1, tzinfo=UTC)
L2 = datetime(2025, 7, 2, tzinfo=UTC)
L3 = datetime(2025, 7, 3, tzinfo=UTC)
SILVER_RUN_ID = UUID("00000000-0000-0000-0000-000000000024")
_bronze_ids = count(1)

# Every NOT NULL column of silver.earthquakes plus the nullable ones the tests look at.
_SILVER_DEFAULTS = {
    "event_time": datetime(2025, 6, 1, 12, 0, tzinfo=UTC),
    "source_updated_at": datetime(2025, 6, 1, 13, 0, tzinfo=UTC),
    "latitude": 58.0,
    "longitude": -154.0,
    "depth_km": 10.0,
    "magnitude": Decimal("2.50"),
    "mag_type": "ml",
    "place": "73 km NNW of Karluk, Alaska",
    "region": "Alaska",
    "event_type": "earthquake",
    "status": "automatic",
    "network": "ak",
    "alert": None,
    "tsunami": False,
    "significance": 62,
    "felt_reports": None,
    "cdi": None,
    "mmi": None,
    "station_count": None,
    "azimuthal_gap": None,
    "rms": 0.28,
    "title": "M 2.5 - 73 km NNW of Karluk, Alaska",
}

# The fact columns that are copied from the silver column of the same name.
_COPIED_COLUMNS = [
    "event_time",
    "latitude",
    "longitude",
    "depth_km",
    "magnitude",
    "significance",
    "felt_reports",
    "station_count",
    "cdi",
    "mmi",
    "azimuthal_gap",
    "rms",
    "source_updated_at",
]

_DIMENSIONS = [
    ("earthquake_key", "dim_earthquake"),
    ("date_key", "dim_date"),
    ("network_key", "dim_network"),
    ("mag_type_key", "dim_magnitude_type"),
    ("event_type_key", "dim_event_type"),
]


def _insert_silver_row(
    conn: psycopg.Connection, event_id: str, *, loaded_at: datetime, **overrides: object
) -> None:
    """Insert one valid silver row; overrides replace the fixed default values."""
    row = {
        **_SILVER_DEFAULTS,
        **overrides,
        "event_id": event_id,
        "record_hash": f"hash-{event_id}",
        "bronze_id": next(_bronze_ids),
        "run_id": SILVER_RUN_ID,
        "loaded_at": loaded_at,
    }
    query = sql.SQL("INSERT INTO silver.earthquakes ({}) VALUES ({})").format(
        sql.SQL(", ").join(map(sql.Identifier, row)),
        sql.SQL(", ").join(sql.Placeholder() * len(row)),
    )
    conn.execute(query, list(row.values()))


def _revise_silver_row(
    conn: psycopg.Connection, event_id: str, *, loaded_at: datetime, **changes: object
) -> None:
    """Publish a new version of a silver row: the changes, a later timestamp and a new hash."""
    assignments = sql.SQL(", ").join(
        sql.SQL("{} = %s").format(sql.Identifier(column)) for column in changes
    )
    query = sql.SQL(
        "UPDATE silver.earthquakes SET {}, source_updated_at = source_updated_at + interval '1 hour',"
        " record_hash = record_hash || '-r', loaded_at = %s WHERE event_id = %s"
    ).format(assignments)
    conn.execute(query, [*changes.values(), loaded_at, event_id])


def _count(conn: psycopg.Connection, table: str) -> int:
    query = sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(*table.split(".")))
    return conn.execute(query).fetchone()[0]


def _fact(conn: psycopg.Connection, event_id: str) -> tuple:
    return conn.execute(
        "SELECT earthquake_key, magnitude, run_id, loaded_at FROM gold.fact_earthquake"
        " WHERE event_id = %s",
        (event_id,),
    ).fetchone()


def _watermark_row(conn: psycopg.Connection) -> tuple | None:
    return conn.execute(
        "SELECT value, updated_at FROM ops.watermarks WHERE name = %s", (WATERMARK_NAME,)
    ).fetchone()


def _current_key(conn: psycopg.Connection, event_id: str) -> int:
    return conn.execute(
        "SELECT earthquake_key FROM gold.dim_earthquake WHERE event_id = %s AND is_current",
        (event_id,),
    ).fetchone()[0]


def test_fact_count_equals_silver_count(db_conn: psycopg.Connection) -> None:
    for index in range(5):
        _insert_silver_row(db_conn, f"e{index}", loaded_at=L1, network="ak" if index < 3 else "us")

    result = load_gold(db_conn, uuid4())

    assert result["rows_gold"] == 5
    assert _count(db_conn, "gold.fact_earthquake") == _count(db_conn, "silver.earthquakes") == 5


def test_no_null_or_dangling_foreign_keys(db_conn: psycopg.Connection) -> None:
    for index in range(4):
        _insert_silver_row(db_conn, f"e{index}", loaded_at=L1, mag_type=None if index else "mb")
    load_gold(db_conn, uuid4())

    for column, table in _DIMENSIONS:
        query = sql.SQL(
            "SELECT count(*) FROM gold.fact_earthquake AS f"
            " LEFT JOIN {table} AS d ON d.{column} = f.{column}"
            " WHERE f.{column} IS NULL OR d.{column} IS NULL"
        ).format(table=sql.Identifier("gold", table), column=sql.Identifier(column))
        assert db_conn.execute(query).fetchone()[0] == 0, column


def test_fact_values_come_from_silver(db_conn: psycopg.Connection) -> None:
    late_evening = datetime(2025, 1, 1, 23, 30, tzinfo=timezone(timedelta(hours=-5)))
    _insert_silver_row(
        db_conn,
        "e1",
        loaded_at=L1,
        event_time=late_evening,
        magnitude=Decimal("4.20"),
        felt_reports=12,
        cdi=Decimal("3.10"),
        depth_km=None,
        rms=None,
    )

    load_gold(db_conn, uuid4())

    columns = sql.SQL(", ").join(map(sql.Identifier, _COPIED_COLUMNS))
    fact = db_conn.execute(
        sql.SQL("SELECT {} FROM gold.fact_earthquake WHERE event_id = 'e1'").format(columns)
    ).fetchone()
    silver = db_conn.execute(
        sql.SQL("SELECT {} FROM silver.earthquakes WHERE event_id = 'e1'").format(columns)
    ).fetchone()
    assert fact == silver
    assert dict(zip(_COPIED_COLUMNS, fact, strict=True))["depth_km"] is None
    date_key = db_conn.execute(
        "SELECT date_key FROM gold.fact_earthquake WHERE event_id = 'e1'"
    ).fetchone()[0]
    assert date_key == 20250102


def test_null_mag_type_points_to_unknown_row(db_conn: psycopg.Connection) -> None:
    _insert_silver_row(db_conn, "e1", loaded_at=L1, mag_type=None)

    load_gold(db_conn, uuid4())

    mag_type = db_conn.execute(
        "SELECT m.mag_type FROM gold.fact_earthquake AS f"
        " JOIN gold.dim_magnitude_type AS m USING (mag_type_key) WHERE f.event_id = 'e1'"
    ).fetchone()[0]
    assert mag_type == "unknown"


def test_earthquake_key_points_to_current_version(db_conn: psycopg.Connection) -> None:
    for index in range(3):
        _insert_silver_row(db_conn, f"e{index}", loaded_at=L1)
    load_gold(db_conn, uuid4())
    _revise_silver_row(db_conn, "e1", loaded_at=L2, status="reviewed")
    load_gold(db_conn, uuid4())

    not_current = db_conn.execute(
        "SELECT count(*) FROM gold.fact_earthquake AS f"
        " LEFT JOIN gold.dim_earthquake AS d"
        "   ON d.earthquake_key = f.earthquake_key AND d.event_id = f.event_id AND d.is_current"
        " WHERE d.earthquake_key IS NULL"
    ).fetchone()[0]
    assert not_current == 0


def test_revised_event_updates_fact_row_without_adding_one(db_conn: psycopg.Connection) -> None:
    _insert_silver_row(db_conn, "e1", loaded_at=L1)
    _insert_silver_row(db_conn, "e2", loaded_at=L1)
    load_gold(db_conn, uuid4())
    old_key = _fact(db_conn, "e1")[0]

    _revise_silver_row(
        db_conn, "e1", loaded_at=L2, status="reviewed", title="M 3.0", magnitude=Decimal("3.00")
    )
    result = load_gold(db_conn, uuid4())

    assert result == {"rows_gold": 1, "scd2_versions_opened": 1}
    assert _count(db_conn, "gold.fact_earthquake") == 2
    new_key, magnitude, _, _ = _fact(db_conn, "e1")
    assert magnitude == Decimal("3.00")
    assert new_key != old_key
    assert new_key == _current_key(db_conn, "e1")
    versions = db_conn.execute(
        "SELECT count(*) FROM gold.dim_earthquake WHERE event_id = 'e1'"
    ).fetchone()[0]
    assert versions == 2


def test_measure_only_revision_keeps_earthquake_key(db_conn: psycopg.Connection) -> None:
    _insert_silver_row(db_conn, "e1", loaded_at=L1)
    load_gold(db_conn, uuid4())
    old_key = _fact(db_conn, "e1")[0]

    _revise_silver_row(db_conn, "e1", loaded_at=L2, magnitude=Decimal("2.90"))
    result = load_gold(db_conn, uuid4())

    assert result == {"rows_gold": 1, "scd2_versions_opened": 0}
    key, magnitude, _, _ = _fact(db_conn, "e1")
    assert (key, magnitude) == (old_key, Decimal("2.90"))
    assert _count(db_conn, "gold.dim_earthquake") == 1


def test_second_load_without_new_silver_rows_changes_nothing(db_conn: psycopg.Connection) -> None:
    for index in range(3):
        _insert_silver_row(db_conn, f"e{index}", loaded_at=L1)
    load_gold(db_conn, uuid4())
    facts_before = db_conn.execute(
        "SELECT event_id, run_id, loaded_at FROM gold.fact_earthquake ORDER BY 1"
    ).fetchall()
    watermark_before = _watermark_row(db_conn)

    result = load_gold(db_conn, uuid4())

    assert result == {"rows_gold": 0, "scd2_versions_opened": 0}
    assert (
        db_conn.execute(
            "SELECT event_id, run_id, loaded_at FROM gold.fact_earthquake ORDER BY 1"
        ).fetchall()
        == facts_before
    )
    assert _watermark_row(db_conn) == watermark_before


def test_watermark_is_largest_silver_loaded_at(db_conn: psycopg.Connection) -> None:
    _insert_silver_row(db_conn, "e1", loaded_at=L1)
    _insert_silver_row(db_conn, "e2", loaded_at=L3)
    _insert_silver_row(db_conn, "e3", loaded_at=L2)

    load_gold(db_conn, uuid4())

    rows = db_conn.execute("SELECT name, value FROM ops.watermarks").fetchall()
    assert len(rows) == 1
    name, value = rows[0]
    assert (name, datetime.fromisoformat(value)) == (WATERMARK_NAME, L3)


def test_only_rows_above_watermark_are_processed(db_conn: psycopg.Connection) -> None:
    _insert_silver_row(db_conn, "old", loaded_at=L1, magnitude=Decimal("2.50"))
    load_gold(db_conn, uuid4())

    db_conn.execute("UPDATE silver.earthquakes SET magnitude = 4.00 WHERE event_id = 'old'")
    _insert_silver_row(db_conn, "new", loaded_at=L2)
    load_gold(db_conn, uuid4())

    assert _fact(db_conn, "new") is not None
    assert _fact(db_conn, "old")[1] == Decimal("2.50")


def test_full_reload_after_deleting_watermark_changes_nothing(db_conn: psycopg.Connection) -> None:
    for index in range(3):
        _insert_silver_row(db_conn, f"e{index}", loaded_at=L1)
    load_gold(db_conn, uuid4())
    loaded_before = db_conn.execute(
        "SELECT event_id, loaded_at FROM gold.fact_earthquake ORDER BY 1"
    ).fetchall()
    db_conn.execute("DELETE FROM ops.watermarks")

    result = load_gold(db_conn, uuid4())

    assert result == {"rows_gold": 0, "scd2_versions_opened": 0}
    assert (
        db_conn.execute(
            "SELECT event_id, loaded_at FROM gold.fact_earthquake ORDER BY 1"
        ).fetchall()
        == loaded_before
    )
    assert _count(db_conn, "gold.dim_earthquake") == 3
    assert _watermark_row(db_conn) is not None


def _fail(*args: object, **kwargs: object) -> None:
    raise RuntimeError("simulated crash inside load_gold")


def _gold_state(conn: psycopg.Connection) -> tuple:
    return (
        conn.execute("SELECT * FROM gold.dim_earthquake ORDER BY earthquake_key").fetchall(),
        conn.execute("SELECT * FROM gold.fact_earthquake ORDER BY event_id").fetchall(),
        _watermark_row(conn),
    )


def test_crash_on_first_load_leaves_gold_and_watermark_empty(
    db_conn: psycopg.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    for index in range(3):
        _insert_silver_row(db_conn, f"e{index}", loaded_at=L1)
    monkeypatch.setattr(facts, "_write_watermark", _fail)

    with pytest.raises(RuntimeError):
        load_gold(db_conn, uuid4())

    for table in (
        "gold.dim_network",
        "gold.dim_magnitude_type",
        "gold.dim_event_type",
        "gold.dim_earthquake",
        "gold.fact_earthquake",
        "ops.watermarks",
    ):
        assert _count(db_conn, table) == 0, table


def test_crash_during_revision_load_keeps_previous_state_then_recovers(
    db_conn: psycopg.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    _insert_silver_row(db_conn, "e1", loaded_at=L1)
    _insert_silver_row(db_conn, "e2", loaded_at=L1)
    load_gold(db_conn, uuid4())
    before = _gold_state(db_conn)

    _revise_silver_row(
        db_conn, "e1", loaded_at=L2, status="reviewed", title="M 3.0", magnitude=Decimal("3.00")
    )
    monkeypatch.setattr(facts, "upsert_facts", _fail)
    with pytest.raises(RuntimeError):
        load_gold(db_conn, uuid4())

    assert _gold_state(db_conn) == before
    current = db_conn.execute(
        "SELECT count(*) FROM gold.dim_earthquake WHERE event_id = 'e1' AND is_current"
    ).fetchone()[0]
    assert current == 1

    monkeypatch.undo()
    assert load_gold(db_conn, uuid4()) == {"rows_gold": 1, "scd2_versions_opened": 1}


def test_event_date_outside_dim_date_fails_the_whole_load(db_conn: psycopg.Connection) -> None:
    _insert_silver_row(db_conn, "e1", loaded_at=L1)
    _insert_silver_row(db_conn, "e2", loaded_at=L1, event_time=datetime(1999, 6, 1, tzinfo=UTC))
    _insert_silver_row(db_conn, "e3", loaded_at=L1)

    with pytest.raises(psycopg.errors.NotNullViolation):
        load_gold(db_conn, uuid4())

    assert _count(db_conn, "gold.fact_earthquake") == 0
    assert _watermark_row(db_conn) is None
