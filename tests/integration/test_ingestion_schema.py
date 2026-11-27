"""Check that migrations 004 and 005 created the tables the contract describes."""

from datetime import UTC, datetime
from uuid import UUID

import psycopg
import pytest
from psycopg.types.json import Jsonb

pytestmark = pytest.mark.integration

TIMESTAMPTZ = "timestamp with time zone"
DOUBLE = "double precision"

RUN_ID = UUID("00000000-0000-0000-0000-000000000001")
CHUNK_START = datetime(2025, 1, 1, tzinfo=UTC)
CHUNK_END = datetime(2025, 1, 2, tzinfo=UTC)

OPS_TABLES = {
    "ops.ingestion_checkpoints": [
        ("chunk_start", TIMESTAMPTZ, "NO"),
        ("chunk_end", TIMESTAMPTZ, "NO"),
        ("status", "text", "NO"),
        ("next_offset", "integer", "NO"),
        ("rows_fetched", "bigint", "NO"),
        ("run_id", "uuid", "NO"),
        ("updated_at", TIMESTAMPTZ, "NO"),
    ],
    "ops.watermarks": [
        ("name", "text", "NO"),
        ("value", "text", "NO"),
        ("updated_at", TIMESTAMPTZ, "NO"),
    ],
    "ops.schema_drift_events": [
        ("drift_id", "bigint", "NO"),
        ("run_id", "uuid", "NO"),
        ("kind", "text", "NO"),
        ("field", "text", "YES"),
        ("expected", "text", "YES"),
        ("observed", "text", "YES"),
        ("detected_at", TIMESTAMPTZ, "NO"),
    ],
}

SILVER_EARTHQUAKES = [
    ("event_id", "text", "NO"),
    ("event_time", TIMESTAMPTZ, "NO"),
    ("source_updated_at", TIMESTAMPTZ, "NO"),
    ("latitude", DOUBLE, "NO"),
    ("longitude", DOUBLE, "NO"),
    ("depth_km", DOUBLE, "YES"),
    ("magnitude", "numeric", "YES"),
    ("mag_type", "text", "YES"),
    ("place", "text", "YES"),
    ("region", "text", "NO"),
    ("event_type", "text", "NO"),
    ("status", "text", "NO"),
    ("network", "text", "NO"),
    ("alert", "text", "YES"),
    ("tsunami", "boolean", "NO"),
    ("significance", "integer", "YES"),
    ("felt_reports", "integer", "YES"),
    ("cdi", "numeric", "YES"),
    ("mmi", "numeric", "YES"),
    ("station_count", "integer", "YES"),
    ("azimuthal_gap", DOUBLE, "YES"),
    ("min_station_distance", DOUBLE, "YES"),
    ("rms", DOUBLE, "YES"),
    ("title", "text", "YES"),
    ("url", "text", "YES"),
    ("record_hash", "text", "NO"),
    ("bronze_id", "bigint", "NO"),
    ("run_id", "uuid", "NO"),
    ("loaded_at", TIMESTAMPTZ, "NO"),
]

SILVER_TABLES = {
    "silver.earthquakes": SILVER_EARTHQUAKES,
    "silver.quarantine": [
        ("quarantine_id", "bigint", "NO"),
        ("bronze_id", "bigint", "NO"),
        ("event_id", "text", "YES"),
        ("rule_code", "text", "NO"),
        ("reason", "text", "NO"),
        ("payload", "jsonb", "NO"),
        ("run_id", "uuid", "NO"),
        ("quarantined_at", TIMESTAMPTZ, "NO"),
    ],
}

SILVER_ROW = {
    "event_id": "event-1",
    "event_time": datetime(2025, 6, 1, tzinfo=UTC),
    "source_updated_at": datetime(2025, 6, 1, tzinfo=UTC),
    "latitude": 58.0,
    "longitude": -154.0,
    "region": "Alaska",
    "event_type": "earthquake",
    "status": "reviewed",
    "network": "ak",
    "tsunami": False,
    "record_hash": "hash-1",
    "bronze_id": 1,
    "run_id": RUN_ID,
}


def _columns(conn: psycopg.Connection, table: str) -> list[tuple]:
    schema, name = table.split(".")
    return conn.execute(
        """
        SELECT column_name, data_type, is_nullable, numeric_precision, numeric_scale
        FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
        ORDER BY ordinal_position
        """,
        (schema, name),
    ).fetchall()


def _insert_silver(conn: psycopg.Connection, **overrides: object) -> None:
    row = {**SILVER_ROW, **overrides}
    columns = ", ".join(row)
    placeholders = ", ".join(["%s"] * len(row))
    conn.execute(
        f"INSERT INTO silver.earthquakes ({columns}) VALUES ({placeholders})",
        tuple(row.values()),
    )


def _stage_values(bronze_id: int, event_id: str) -> tuple:
    return (
        event_id,
        datetime(2025, 6, 1, tzinfo=UTC),
        datetime(2025, 6, 1, tzinfo=UTC),
        58.0,
        -154.0,
        "Alaska",
        "earthquake",
        "reviewed",
        "ak",
        False,
        f"hash-{bronze_id}",
        bronze_id,
        RUN_ID,
    )


@pytest.mark.parametrize(("table", "expected"), OPS_TABLES.items())
def test_ops_tables_have_contract_columns(
    db_conn: psycopg.Connection, table: str, expected: list[tuple]
) -> None:
    rows = _columns(db_conn, table)

    assert [(row[0], row[1], row[2]) for row in rows] == expected


@pytest.mark.parametrize(("table", "expected"), SILVER_TABLES.items())
def test_silver_tables_have_contract_columns(
    db_conn: psycopg.Connection, table: str, expected: list[tuple]
) -> None:
    rows = _columns(db_conn, table)

    assert [(row[0], row[1], row[2]) for row in rows] == expected


def test_silver_numeric_columns_are_four_by_two(db_conn: psycopg.Connection) -> None:
    rows = _columns(db_conn, "silver.earthquakes")
    numeric = {row[0]: (row[3], row[4]) for row in rows if row[1] == "numeric"}

    assert numeric == {"magnitude": (4, 2), "cdi": (4, 2), "mmi": (4, 2)}


def test_stage_has_same_columns_as_silver(db_conn: psycopg.Connection) -> None:
    silver = [(row[0], row[1], row[2]) for row in _columns(db_conn, "silver.earthquakes")]
    stage = [(row[0], row[1], row[2]) for row in _columns(db_conn, "silver.earthquakes_stage")]

    assert stage == silver


def test_stage_is_unlogged(db_conn: psycopg.Connection) -> None:
    persistence = db_conn.execute(
        "SELECT relpersistence FROM pg_class WHERE oid = 'silver.earthquakes_stage'::regclass"
    ).fetchone()[0]

    assert persistence == "u"


def test_checkpoint_status_check_rejects_unknown_value(db_conn: psycopg.Connection) -> None:
    with pytest.raises(psycopg.errors.CheckViolation):
        db_conn.execute(
            """
            INSERT INTO ops.ingestion_checkpoints (chunk_start, chunk_end, status, run_id)
            VALUES (%s, %s, %s, %s)
            """,
            (CHUNK_START, CHUNK_END, "bogus", RUN_ID),
        )


def test_silver_range_check_rejects_bad_latitude(db_conn: psycopg.Connection) -> None:
    with pytest.raises(psycopg.errors.CheckViolation):
        _insert_silver(db_conn, latitude=91.0)


def test_quarantine_is_unique_per_bronze_id_and_rule(db_conn: psycopg.Connection) -> None:
    statement = """
        INSERT INTO silver.quarantine (bronze_id, rule_code, reason, payload, run_id)
        VALUES (%s, %s, %s, %s, %s)
    """
    db_conn.execute(statement, (1, "R001", "first", Jsonb({}), RUN_ID))

    with pytest.raises(psycopg.errors.UniqueViolation):
        db_conn.execute(statement, (1, "R001", "second", Jsonb({}), RUN_ID))


def test_stage_is_keyed_by_bronze_id(db_conn: psycopg.Connection) -> None:
    statement = """
        INSERT INTO silver.earthquakes_stage (
            event_id, event_time, source_updated_at, latitude, longitude,
            region, event_type, status, network, tsunami, record_hash,
            bronze_id, run_id
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    """
    db_conn.execute(statement, _stage_values(1, "event-1"))
    db_conn.execute(statement, _stage_values(2, "event-1"))

    count = db_conn.execute("SELECT count(*) FROM silver.earthquakes_stage").fetchone()[0]
    assert count == 2

    with pytest.raises(psycopg.errors.UniqueViolation):
        db_conn.execute(statement, _stage_values(2, "event-2"))
