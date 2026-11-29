"""Check that migration 006 created the gold star schema the contract describes."""

from datetime import UTC, date, datetime
from uuid import UUID

import psycopg
import pytest

pytestmark = pytest.mark.integration

RUN_ID = UUID("00000000-0000-0000-0000-000000000018")
TIMESTAMPTZ = "timestamp with time zone"
DOUBLE = "double precision"

GOLD_TABLES = {
    "dim_date",
    "dim_network",
    "dim_magnitude_type",
    "dim_event_type",
    "dim_earthquake",
    "fact_earthquake",
    "fact_event_time",
}

# (column name, data type, is_nullable) in table order, as in contract section 7.
DIM_EARTHQUAKE_COLUMNS = [
    ("earthquake_key", "bigint", "NO"),
    ("event_id", "text", "NO"),
    ("title", "text", "YES"),
    ("place", "text", "YES"),
    ("region", "text", "NO"),
    ("status", "text", "NO"),
    ("alert", "text", "YES"),
    ("tsunami", "boolean", "NO"),
    ("url", "text", "YES"),
    ("valid_from", TIMESTAMPTZ, "NO"),
    ("valid_to", TIMESTAMPTZ, "NO"),
    ("is_current", "boolean", "NO"),
    ("record_hash", "text", "NO"),
    ("run_id", "uuid", "NO"),
]

FACT_EARTHQUAKE_COLUMNS = [
    ("event_id", "text", "NO"),
    ("earthquake_key", "bigint", "NO"),
    ("date_key", "integer", "NO"),
    ("network_key", "integer", "NO"),
    ("mag_type_key", "integer", "NO"),
    ("event_type_key", "integer", "NO"),
    ("event_time", TIMESTAMPTZ, "NO"),
    ("latitude", DOUBLE, "NO"),
    ("longitude", DOUBLE, "NO"),
    ("depth_km", DOUBLE, "YES"),
    ("magnitude", "numeric", "YES"),
    ("significance", "integer", "YES"),
    ("felt_reports", "integer", "YES"),
    ("station_count", "integer", "YES"),
    ("cdi", "numeric", "YES"),
    ("mmi", "numeric", "YES"),
    ("azimuthal_gap", DOUBLE, "YES"),
    ("rms", DOUBLE, "YES"),
    ("source_updated_at", TIMESTAMPTZ, "NO"),
    ("run_id", "uuid", "NO"),
    ("loaded_at", TIMESTAMPTZ, "NO"),
]


def _columns(conn: psycopg.Connection, table: str) -> list[tuple]:
    return conn.execute(
        """
        SELECT column_name, data_type, is_nullable, numeric_precision, numeric_scale
        FROM information_schema.columns
        WHERE table_schema = 'gold' AND table_name = %s
        ORDER BY ordinal_position
        """,
        (table,),
    ).fetchall()


def _insert_version(conn: psycopg.Connection, valid_from: datetime, is_current: bool) -> None:
    conn.execute(
        """
        INSERT INTO gold.dim_earthquake (event_id, region, status, tsunami, valid_from, valid_to,
                                         is_current, record_hash, run_id)
        VALUES ('event-1', 'Alaska', 'reviewed', false, %s, '9999-12-31', %s, 'hash', %s)
        """,
        (valid_from, is_current, RUN_ID),
    )


def test_gold_tables_exist(db_conn: psycopg.Connection) -> None:
    # The yearly partitions of fact_earthquake (migration 011) are parts of one table, not tables.
    rows = db_conn.execute(
        """
        SELECT c.relname
        FROM pg_class AS c
        JOIN pg_namespace AS n ON n.oid = c.relnamespace
        WHERE n.nspname = 'gold' AND c.relkind IN ('r', 'p') AND NOT c.relispartition
        """
    ).fetchall()

    assert {row[0] for row in rows} == GOLD_TABLES


@pytest.mark.parametrize(
    ("table", "expected"),
    [("dim_earthquake", DIM_EARTHQUAKE_COLUMNS), ("fact_earthquake", FACT_EARTHQUAKE_COLUMNS)],
)
def test_gold_columns_match_contract(
    db_conn: psycopg.Connection, table: str, expected: list[tuple[str, str, str]]
) -> None:
    assert [row[:3] for row in _columns(db_conn, table)] == expected


def test_fact_numeric_columns_are_four_by_two(db_conn: psycopg.Connection) -> None:
    numeric = {
        row[0]: (row[3], row[4])
        for row in _columns(db_conn, "fact_earthquake")
        if row[1] == "numeric"
    }

    assert numeric == {"magnitude": (4, 2), "cdi": (4, 2), "mmi": (4, 2)}


def test_dim_date_covers_2000_to_2035(db_conn: psycopg.Connection) -> None:
    row = db_conn.execute(
        "SELECT count(*), min(full_date), max(full_date), min(date_key), max(date_key)"
        " FROM gold.dim_date"
    ).fetchone()

    assert row == (13149, date(2000, 1, 1), date(2035, 12, 31), 20000101, 20351231)


def test_dim_date_attributes(db_conn: psycopg.Connection) -> None:
    query = (
        "SELECT year, quarter, month, month_name, day, day_of_week, is_weekend"
        " FROM gold.dim_date WHERE date_key = %s"
    )

    assert db_conn.execute(query, (20240229,)).fetchone() == (2024, 1, 2, "February", 29, 4, False)
    assert db_conn.execute(query, (20251227,)).fetchone()[5:] == (6, True)


def test_type1_natural_keys_are_unique(db_conn: psycopg.Connection) -> None:
    db_conn.execute("INSERT INTO gold.dim_network (network_code) VALUES ('us')")

    with pytest.raises(psycopg.errors.UniqueViolation):
        with db_conn.transaction():
            db_conn.execute("INSERT INTO gold.dim_network (network_code) VALUES ('us')")


def test_fact_has_five_dimension_keys_and_the_event_time_key(db_conn: psycopg.Connection) -> None:
    rows = db_conn.execute(
        """
        SELECT confrelid::regclass::text
        FROM pg_constraint
        WHERE conrelid = 'gold.fact_earthquake'::regclass AND contype = 'f'
        """
    ).fetchall()

    # Five dimensions, plus gold.fact_event_time, which keeps event_id unique (migration 012).
    assert sorted(row[0] for row in rows) == [
        "gold.dim_date",
        "gold.dim_earthquake",
        "gold.dim_event_type",
        "gold.dim_magnitude_type",
        "gold.dim_network",
        "gold.fact_event_time",
    ]


def test_only_one_current_row_per_event(db_conn: psycopg.Connection) -> None:
    _insert_version(db_conn, datetime(2025, 6, 1, tzinfo=UTC), is_current=True)

    with pytest.raises(psycopg.errors.UniqueViolation):
        with db_conn.transaction():
            _insert_version(db_conn, datetime(2025, 6, 2, tzinfo=UTC), is_current=True)

    _insert_version(db_conn, datetime(2025, 6, 3, tzinfo=UTC), is_current=False)
    count = db_conn.execute("SELECT count(*) FROM gold.dim_earthquake").fetchone()[0]
    assert count == 2
