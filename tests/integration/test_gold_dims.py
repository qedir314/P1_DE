"""Integration tests for the Type 1 dimension loads from silver into gold."""

from datetime import UTC, datetime
from itertools import count
from uuid import UUID

import psycopg
import pytest
from psycopg import sql

from quake_pipeline.gold.dims import UNKNOWN_MAG_TYPE, load_type1_dims

pytestmark = pytest.mark.integration

RUN_ID = UUID("00000000-0000-0000-0000-000000000019")
_bronze_ids = count(1)


def _insert_silver_row(
    conn: psycopg.Connection,
    event_id: str,
    *,
    network: str = "us",
    mag_type: str | None = "ml",
    event_type: str = "earthquake",
    loaded_at: datetime | None = None,
) -> None:
    """Insert one valid silver row; every column not named here gets a fixed valid value."""
    conn.execute(
        """
        INSERT INTO silver.earthquakes (
            event_id, event_time, source_updated_at, latitude, longitude, mag_type, region,
            event_type, status, network, tsunami, record_hash, bronze_id, run_id, loaded_at
        )
        VALUES (%s, '2025-06-01T00:00:00Z', '2025-06-01T01:00:00Z', 58.0, -154.0, %s, 'Alaska',
                %s, 'reviewed', %s, false, %s, %s, %s, COALESCE(%s, now()))
        """,
        (
            event_id,
            mag_type,
            event_type,
            network,
            f"hash-{event_id}",
            next(_bronze_ids),
            RUN_ID,
            loaded_at,
        ),
    )


def _values(conn: psycopg.Connection, table: str, column: str) -> list[str]:
    query = sql.SQL("SELECT {} FROM {} ORDER BY 1").format(
        sql.Identifier(column), sql.Identifier("gold", table)
    )
    return [row[0] for row in conn.execute(query)]


def _all_dimension_rows(conn: psycopg.Connection) -> list[tuple]:
    return (
        conn.execute("SELECT network_key, network_code FROM gold.dim_network ORDER BY 1").fetchall()
        + conn.execute(
            "SELECT mag_type_key, mag_type FROM gold.dim_magnitude_type ORDER BY 1"
        ).fetchall()
        + conn.execute(
            "SELECT event_type_key, event_type FROM gold.dim_event_type ORDER BY 1"
        ).fetchall()
    )


def test_every_silver_value_has_exactly_one_dimension_row(db_conn: psycopg.Connection) -> None:
    _insert_silver_row(db_conn, "e1", network="us", mag_type="ml")
    _insert_silver_row(db_conn, "e2", network="us", mag_type="mb")
    _insert_silver_row(db_conn, "e3", network="ak", mag_type=None, event_type="quarry blast")
    _insert_silver_row(db_conn, "e4", network="ak", mag_type="ml")

    counts = load_type1_dims(db_conn)

    assert counts == {"dim_network": 2, "dim_magnitude_type": 3, "dim_event_type": 2}
    assert _values(db_conn, "dim_network", "network_code") == ["ak", "us"]
    assert _values(db_conn, "dim_magnitude_type", "mag_type") == ["mb", "ml", UNKNOWN_MAG_TYPE]
    assert _values(db_conn, "dim_event_type", "event_type") == ["earthquake", "quarry blast"]


def test_loading_twice_adds_no_rows(db_conn: psycopg.Connection) -> None:
    _insert_silver_row(db_conn, "e1", network="us", mag_type="ml")
    _insert_silver_row(db_conn, "e2", network="nc", mag_type=None)
    load_type1_dims(db_conn)
    before = _all_dimension_rows(db_conn)

    counts = load_type1_dims(db_conn)

    assert counts == {"dim_network": 0, "dim_magnitude_type": 0, "dim_event_type": 0}
    assert _all_dimension_rows(db_conn) == before


def test_null_mag_type_maps_to_unknown(db_conn: psycopg.Connection) -> None:
    _insert_silver_row(db_conn, "e1", mag_type=None)
    _insert_silver_row(db_conn, "e2", mag_type=UNKNOWN_MAG_TYPE)

    load_type1_dims(db_conn)

    assert _values(db_conn, "dim_magnitude_type", "mag_type") == [UNKNOWN_MAG_TYPE]


def test_unknown_row_exists_when_silver_is_empty(db_conn: psycopg.Connection) -> None:
    first = load_type1_dims(db_conn)
    second = load_type1_dims(db_conn)

    assert first == {"dim_network": 0, "dim_magnitude_type": 1, "dim_event_type": 0}
    assert second == {"dim_network": 0, "dim_magnitude_type": 0, "dim_event_type": 0}
    assert _values(db_conn, "dim_magnitude_type", "mag_type") == [UNKNOWN_MAG_TYPE]


def test_new_value_in_later_load_is_added(db_conn: psycopg.Connection) -> None:
    _insert_silver_row(db_conn, "e1", network="us")
    load_type1_dims(db_conn)
    us_key = db_conn.execute(
        "SELECT network_key FROM gold.dim_network WHERE network_code = 'us'"
    ).fetchone()[0]

    _insert_silver_row(db_conn, "e2", network="nc")
    counts = load_type1_dims(db_conn)

    assert counts["dim_network"] == 1
    assert _values(db_conn, "dim_network", "network_code") == ["nc", "us"]
    assert (
        db_conn.execute(
            "SELECT network_key FROM gold.dim_network WHERE network_code = 'us'"
        ).fetchone()[0]
        == us_key
    )


def test_loaded_after_limits_the_scan(db_conn: psycopg.Connection) -> None:
    _insert_silver_row(db_conn, "old", network="aa", loaded_at=datetime(2025, 1, 1, tzinfo=UTC))
    _insert_silver_row(db_conn, "new", network="bb", loaded_at=datetime(2025, 1, 3, tzinfo=UTC))

    limited = load_type1_dims(db_conn, loaded_after=datetime(2025, 1, 2, tzinfo=UTC))

    assert limited["dim_network"] == 1
    assert _values(db_conn, "dim_network", "network_code") == ["bb"]

    full = load_type1_dims(db_conn, loaded_after=None)

    assert full["dim_network"] == 1
    assert _values(db_conn, "dim_network", "network_code") == ["aa", "bb"]


def test_loader_does_not_commit(db_conn: psycopg.Connection) -> None:
    _insert_silver_row(db_conn, "e1", network="us", mag_type="ml")

    with db_conn.transaction():
        load_type1_dims(db_conn)
        raise psycopg.Rollback()

    assert _all_dimension_rows(db_conn) == []
