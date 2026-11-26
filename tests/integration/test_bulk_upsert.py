from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from uuid import uuid4

import psycopg
import pytest
from psycopg.types.json import Jsonb

from quake_pipeline.db.bulk import bulk_upsert

pytestmark = pytest.mark.integration

TARGET = "pg_temp.bulk_target"
COLUMNS = ["key", "payload", "note", "happened_at", "amount"]
VALUE_COLUMNS = ["payload", "note", "happened_at", "amount"]
WHEN = datetime(2025, 1, 1, 12, tzinfo=UTC)


@pytest.fixture
def tables(db_conn):
    """Temporary targets: one with an identity key and a unique text key, one with a pair key."""
    db_conn.execute(
        "CREATE TEMP TABLE bulk_target ("
        " id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,"
        " key TEXT NOT NULL UNIQUE,"
        " payload JSONB,"
        " note TEXT,"
        " happened_at TIMESTAMPTZ,"
        " amount NUMERIC(4, 2))"
    )
    db_conn.execute(
        "CREATE TEMP TABLE bulk_pair (a TEXT NOT NULL, b INT NOT NULL, value TEXT, UNIQUE (a, b))"
    )
    yield db_conn
    db_conn.execute("DROP TABLE IF EXISTS bulk_target, bulk_pair")


def row(key, note="n", payload=None, happened_at=WHEN, amount=Decimal("1.00")):
    return (key, payload if payload is not None else {"key": key}, note, happened_at, amount)


def load(conn, rows, update_columns=None, table=TARGET, columns=COLUMNS, keys=("key",)):
    with conn.transaction():
        return bulk_upsert(conn, table, columns, rows, list(keys), update_columns)


def content(conn):
    return conn.execute(
        "SELECT id, key, payload, note, happened_at, amount FROM bulk_target ORDER BY id"
    ).fetchall()


def test_inserts_new_rows_and_returns_count(tables):
    assert load(tables, [row("a"), row("b"), row("c")]) == 3
    assert [r[1] for r in content(tables)] == ["a", "b", "c"]


def test_same_rows_twice_do_nothing_is_idempotent(tables):
    rows = [row("a"), row("b"), row("c")]
    load(tables, rows)
    before = content(tables)

    assert load(tables, rows) == 0
    assert content(tables) == before


def test_same_rows_twice_update_is_idempotent(tables):
    rows = [row("a"), row("b")]
    load(tables, rows, update_columns=VALUE_COLUMNS)
    before = content(tables)

    # Update mode counts every distinct key, also when nothing really changes.
    assert load(tables, rows, update_columns=VALUE_COLUMNS) == 2
    assert content(tables) == before


def test_update_changes_only_update_columns(tables):
    load(tables, [row("a", note="old", amount=Decimal("1.00"))])
    (row_id, _, payload, _, _, _) = content(tables)[0]

    load(
        tables, [row("a", note="new", payload={"changed": True}, amount=Decimal("9.99"))], ["note"]
    )

    assert content(tables) == [(row_id, "a", payload, "new", WHEN, Decimal("1.00"))]


def test_duplicate_keys_in_batch_do_nothing_keeps_first(tables):
    assert load(tables, [row("a", note="first"), row("a", note="second")]) == 1
    assert content(tables)[0][3] == "first"


def test_duplicate_keys_in_batch_update_keeps_last(tables):
    rows = [row("a", note="first"), row("a", note="second")]

    assert load(tables, rows, update_columns=VALUE_COLUMNS) == 1
    assert content(tables)[0][3] == "second"


def test_special_values_round_trip(tables):
    nested = {
        "nothing": None,
        "list": [1, "two", {"three": 3}],
        "quotes": 'it\'s "quoted"',
        "text": "Çay, ğ, ü, ş, ö — 地震 ✓",
    }
    awkward = "tab\there\nnew line\rreturn back\\slash 'single' \"double\""
    plus_four = datetime(2025, 1, 1, 16, tzinfo=timezone(timedelta(hours=4)))
    rows = [
        ("nested", nested, "", plus_four, Decimal("12.34")),
        ("json-list", Jsonb([1, 2, {"a": None}]), "\\N", None, None),
        ("nulls", None, awkward, None, None),
    ]

    load(tables, rows)

    stored = {r[1]: r[2:] for r in content(tables)}
    assert stored["nested"] == (nested, "", WHEN, Decimal("12.34"))
    assert stored["json-list"] == ([1, 2, {"a": None}], "\\N", None, None)
    assert stored["nulls"] == (None, awkward, None, None)


def test_empty_rows_returns_zero(tables):
    assert load(tables, []) == 0
    assert load(tables, iter(())) == 0
    assert content(tables) == []


def test_accepts_generator(tables):
    rows = (row(key) for key in ("a", "b", "c"))

    assert load(tables, rows) == 3
    assert next(rows, None) is None


def test_row_with_wrong_length_raises_value_error(tables):
    with pytest.raises(ValueError, match="Row 1 has 2 values, expected 5"):
        load(tables, [row("a"), ("b", {})])

    assert content(tables) == []


def test_null_conflict_key_raises_value_error(tables):
    with pytest.raises(ValueError, match="Row 1 has NULL in a conflict column"):
        load(tables, [row("a"), row(None)])

    assert content(tables) == []


def test_null_in_part_of_a_composite_key_raises_value_error(tables):
    pair = {"table": "pg_temp.bulk_pair", "columns": ["a", "b", "value"], "keys": ("a", "b")}

    with pytest.raises(ValueError, match="Row 1 has NULL in a conflict column"):
        load(tables, [("x", 1, "ok"), ("x", None, "bad")], **pair)

    assert tables.execute("SELECT count(*) FROM bulk_pair").fetchone()[0] == 0


def test_composite_conflict_key(tables):
    pair = {"table": "pg_temp.bulk_pair", "columns": ["a", "b", "value"], "keys": ("a", "b")}

    assert load(tables, [("x", 1, "one"), ("x", 2, "two"), ("x", 1, "again")], **pair) == 2
    assert load(tables, [("x", 1, "new")], update_columns=["value"], **pair) == 1
    stored = tables.execute("SELECT a, b, value FROM bulk_pair ORDER BY b").fetchall()
    assert stored == [("x", 1, "new"), ("x", 2, "two")]


def test_two_calls_in_one_transaction(tables):
    with tables.transaction():
        first = bulk_upsert(tables, TARGET, COLUMNS, [row("a"), row("b")], ["key"])
        second = bulk_upsert(tables, TARGET, COLUMNS, [row("b"), row("c")], ["key"])

    assert (first, second) == (2, 1)
    assert [r[1] for r in content(tables)] == ["a", "b", "c"]


def test_does_not_commit(tables):
    with pytest.raises(RuntimeError, match="caller failed"):
        with tables.transaction():
            bulk_upsert(tables, TARGET, COLUMNS, [row("a")], ["key"])
            raise RuntimeError("caller failed")

    assert content(tables) == []


def test_outside_transaction_raises_runtime_error(tables):
    assert tables.autocommit is True

    with pytest.raises(RuntimeError, match="transaction"):
        bulk_upsert(tables, TARGET, COLUMNS, [row("a")], ["key"])

    assert content(tables) == []


def test_unsafe_identifier_is_not_executed(tables):
    unsafe = "pg_temp.bulk_target; DROP TABLE bulk_target"

    with pytest.raises(psycopg.Error):
        load(tables, [row("a")], table=unsafe)

    assert tables.execute("SELECT to_regclass('pg_temp.bulk_target')").fetchone()[0] is not None


def test_permanent_table_with_the_staging_name_is_not_used(tables):
    # A permanent table with the staging name, found before pg_temp in the search path.
    tables.execute(
        "CREATE TABLE public._bulk_upsert_stage AS "
        "SELECT key, payload, note, happened_at, amount, 0::bigint AS _row_no FROM bulk_target"
    )
    try:
        tables.execute("INSERT INTO public._bulk_upsert_stage (key) VALUES ('old')")
        tables.execute("SET search_path = public, pg_temp")

        assert load(tables, [row("new")]) == 1

        assert [r[1] for r in content(tables)] == ["new"]
        kept = tables.execute("SELECT key FROM public._bulk_upsert_stage").fetchall()
        assert kept == [("old",)]
    finally:
        tables.execute("DROP TABLE IF EXISTS public._bulk_upsert_stage")


def test_bronze_same_page_twice_adds_nothing(db_conn):
    if db_conn.execute("SELECT to_regclass('bronze.earthquakes_raw')").fetchone()[0] is None:
        pytest.skip("bronze.earthquakes_raw does not exist (migration 003 not applied)")
    run_id = uuid4()
    features = [{"type": "Feature", "id": f"ev{i}", "properties": {"mag": i}} for i in range(3)]
    page = [(f["id"], WHEN, f, f"hash-{f['id']}", run_id) for f in features]
    columns = ["event_id", "source_updated_at", "payload", "payload_hash", "run_id"]

    counts = []
    for _ in range(2):
        with db_conn.transaction():
            counts.append(
                bulk_upsert(db_conn, "bronze.earthquakes_raw", columns, page, ["payload_hash"])
            )

    stored = db_conn.execute(
        "SELECT bronze_id, payload FROM bronze.earthquakes_raw ORDER BY bronze_id"
    ).fetchall()
    assert counts == [3, 0]
    assert len({bronze_id for bronze_id, _ in stored}) == 3
    assert [payload for _, payload in stored] == features
