from datetime import UTC, datetime
from uuid import uuid4

import psycopg
import pytest
from psycopg.types.json import Jsonb

pytestmark = pytest.mark.integration

PLAIN_INSERT = (
    "INSERT INTO bronze.earthquakes_raw (event_id, source_updated_at, payload, payload_hash, run_id) "
    "VALUES (%s, %s, %s, %s, %s)"
)
# The idempotent insert the ingest step uses.
IDEMPOTENT_INSERT = PLAIN_INSERT + " ON CONFLICT (payload_hash) DO NOTHING"
UPDATED = datetime(2025, 8, 16, 21, 54, 12, tzinfo=UTC)


def _insert_row(
    conn,
    *,
    statement=IDEMPOTENT_INSERT,
    event_id="ak0256zdpn9v",
    source_updated_at=UPDATED,
    payload=None,
    payload_hash="hash-1",
    run_id=None,
):
    """Insert one bronze row with sensible defaults and return the cursor."""
    if payload is None:
        payload = {"type": "Feature", "id": event_id, "properties": {"mag": 2.0}}
    values = (event_id, source_updated_at, Jsonb(payload), payload_hash, run_id or uuid4())
    return conn.execute(statement, values)


def count_rows(conn):
    return conn.execute("SELECT count(*) FROM bronze.earthquakes_raw").fetchone()[0]


def constraint_names(conn, contype):
    rows = conn.execute(
        "SELECT conname FROM pg_constraint WHERE conrelid = %s::regclass AND contype = %s",
        ("bronze.earthquakes_raw", contype),
    ).fetchall()
    return [row[0] for row in rows]


def test_columns_match_contract(db_conn):
    columns = db_conn.execute(
        "SELECT column_name, data_type, is_nullable FROM information_schema.columns "
        "WHERE table_schema = 'bronze' AND table_name = 'earthquakes_raw' "
        "ORDER BY ordinal_position"
    ).fetchall()

    assert columns == [
        ("bronze_id", "bigint", "NO"),
        ("event_id", "text", "YES"),
        ("source_updated_at", "timestamp with time zone", "YES"),
        ("payload", "jsonb", "NO"),
        ("payload_hash", "text", "NO"),
        ("run_id", "uuid", "NO"),
        ("ingested_at", "timestamp with time zone", "NO"),
    ]


def test_bronze_id_is_identity_primary_key(db_conn):
    identity = db_conn.execute(
        "SELECT is_identity, identity_generation FROM information_schema.columns "
        "WHERE table_schema = 'bronze' AND table_name = 'earthquakes_raw' "
        "AND column_name = 'bronze_id'"
    ).fetchone()

    assert identity == ("YES", "ALWAYS")
    assert constraint_names(db_conn, "p") == ["earthquakes_raw_pkey"]


def test_payload_hash_has_unique_constraint(db_conn):
    assert constraint_names(db_conn, "u") == ["earthquakes_raw_payload_hash_key"]

    _insert_row(db_conn, statement=PLAIN_INSERT, payload_hash="same-hash")
    with pytest.raises(psycopg.errors.UniqueViolation):
        with db_conn.transaction():
            _insert_row(db_conn, statement=PLAIN_INSERT, payload_hash="same-hash")


def test_event_id_and_source_updated_at_may_be_null(db_conn):
    _insert_row(db_conn, event_id=None, source_updated_at=None, payload_hash="hash-a")
    _insert_row(db_conn, event_id=None, source_updated_at=None, payload_hash="hash-b")

    assert count_rows(db_conn) == 2


@pytest.mark.parametrize("column", ["payload", "payload_hash", "run_id", "ingested_at"])
def test_required_columns_reject_null(db_conn, column):
    values = {
        "payload": Jsonb({"type": "Feature"}),
        "payload_hash": "hash-null-test",
        "run_id": uuid4(),
        "ingested_at": datetime.now(UTC),
    }
    # Plain None is SQL NULL. Jsonb(None) would store the JSON value null instead.
    values[column] = None

    with pytest.raises(psycopg.errors.NotNullViolation):
        with db_conn.transaction():
            db_conn.execute(
                "INSERT INTO bronze.earthquakes_raw (payload, payload_hash, run_id, ingested_at) "
                "VALUES (%s, %s, %s, %s)",
                tuple(values.values()),
            )

    assert count_rows(db_conn) == 0


def test_payload_round_trips_and_ingested_at_defaults(db_conn):
    feature = {
        "type": "Feature",
        "id": "ak0256zdpn9v",
        "properties": {
            "mag": 2,
            "place": "73 km NNW of Karluk, Alaska",
            "time": 1748736258346,
            "updated": 1755381252040,
            "tz": None,
            "felt": None,
            "status": "reviewed",
            "ids": ",us6000qh5y,ak0256zdpn9v,",
            "magType": "ml",
        },
        "geometry": {"type": "Point", "coordinates": [-154.8489, 58.1946, 96.8]},
    }
    _insert_row(db_conn, payload=feature)

    payload, ingested_at = db_conn.execute(
        "SELECT payload, ingested_at FROM bronze.earthquakes_raw"
    ).fetchone()

    assert payload == feature
    assert ingested_at.tzinfo is not None


def test_explicit_bronze_id_is_rejected(db_conn):
    with pytest.raises(psycopg.errors.GeneratedAlways):
        with db_conn.transaction():
            db_conn.execute(
                "INSERT INTO bronze.earthquakes_raw (bronze_id, payload, payload_hash, run_id) "
                "VALUES (%s, %s, %s, %s)",
                (1, Jsonb({"type": "Feature"}), "hash-explicit-id", uuid4()),
            )

    assert count_rows(db_conn) == 0


def test_insert_same_payload_twice_adds_one_row(db_conn):
    run_id = uuid4()

    first = _insert_row(db_conn, payload_hash="hash-twice", run_id=run_id)
    second = _insert_row(db_conn, payload_hash="hash-twice", run_id=run_id)

    assert first.rowcount == 1
    assert second.rowcount == 0
    assert count_rows(db_conn) == 1


def test_revised_event_is_stored_as_second_row(db_conn):
    original = {"type": "Feature", "id": "ak0256zdpn9v", "properties": {"status": "automatic"}}
    revised = {"type": "Feature", "id": "ak0256zdpn9v", "properties": {"status": "reviewed"}}

    _insert_row(db_conn, payload=original, payload_hash="hash-original")
    _insert_row(db_conn, payload=revised, payload_hash="hash-revised")

    rows = db_conn.execute(
        "SELECT bronze_id, payload_hash FROM bronze.earthquakes_raw "
        "WHERE event_id = %s ORDER BY bronze_id",
        ("ak0256zdpn9v",),
    ).fetchall()
    assert [row[1] for row in rows] == ["hash-original", "hash-revised"]
    assert rows[1][0] > rows[0][0]
