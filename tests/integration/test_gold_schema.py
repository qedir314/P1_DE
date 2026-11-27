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
}

DIM_EARTHQUAKE_COLUMNS = [
    ("earthquake_key", "bigint"),
    ("event_id", "text"),
    ("title", "text"),
    ("place", "text"),
    ("region", "text"),
    ("status", "text"),
    ("alert", "text"),
    ("tsunami", "boolean"),
    ("url", "text"),
    ("valid_from", TIMESTAMPTZ),
    ("valid_to", TIMESTAMPTZ),
    ("is_current", "boolean"),
    ("record_hash", "text"),
    ("run_id", "uuid"),
]

FACT_EARTHQUAKE_COLUMNS = [
    ("event_id", "text"),
    ("earthquake_key", "bigint"),
    ("date_key", "integer"),
    ("network_key", "integer"),
    ("mag_type_key", "integer"),
    ("event_type_key", "integer"),
    ("event_time", TIMESTAMPTZ),
    ("latitude", DOUBLE),
    ("longitude", DOUBLE),
    ("depth_km", DOUBLE),
    ("magnitude", "numeric"),
    ("significance", "integer"),
    ("felt_reports", "integer"),
    ("station_count", "integer"),
    ("cdi", "numeric"),
    ("mmi", "numeric"),
    ("azimuthal_gap", DOUBLE),
    ("rms", DOUBLE),
    ("source_updated_at", TIMESTAMPTZ),
    ("run_id", "uuid"),
    ("loaded_at", TIMESTAMPTZ),
]


def _columns(conn: psycopg.Connection, table: str) -> list[tuple[str, str]]:
    return conn.execute(
        """
        SELECT column_name, data_type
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
    rows = db_conn.execute("SELECT tablename FROM pg_tables WHERE schemaname = 'gold'").fetchall()

    assert {row[0] for row in rows} == GOLD_TABLES


@pytest.mark.parametrize(
    ("table", "expected"),
    [("dim_earthquake", DIM_EARTHQUAKE_COLUMNS), ("fact_earthquake", FACT_EARTHQUAKE_COLUMNS)],
)
def test_gold_columns_match_contract(
    db_conn: psycopg.Connection, table: str, expected: list[tuple[str, str]]
) -> None:
    assert _columns(db_conn, table) == expected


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


def test_fact_has_five_foreign_keys(db_conn: psycopg.Connection) -> None:
    rows = db_conn.execute(
        """
        SELECT confrelid::regclass::text
        FROM pg_constraint
        WHERE conrelid = 'gold.fact_earthquake'::regclass AND contype = 'f'
        """
    ).fetchall()

    assert sorted(row[0] for row in rows) == [
        "gold.dim_date",
        "gold.dim_earthquake",
        "gold.dim_event_type",
        "gold.dim_magnitude_type",
        "gold.dim_network",
    ]


def test_only_one_current_row_per_event(db_conn: psycopg.Connection) -> None:
    _insert_version(db_conn, datetime(2025, 6, 1, tzinfo=UTC), is_current=True)

    with pytest.raises(psycopg.errors.UniqueViolation):
        with db_conn.transaction():
            _insert_version(db_conn, datetime(2025, 6, 2, tzinfo=UTC), is_current=True)

    _insert_version(db_conn, datetime(2025, 6, 3, tzinfo=UTC), is_current=False)
    count = db_conn.execute("SELECT count(*) FROM gold.dim_earthquake").fetchone()[0]
    assert count == 2
