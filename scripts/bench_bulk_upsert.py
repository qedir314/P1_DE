"""Compare bulk_upsert with one INSERT statement per row.

Run against a local database, for example: python scripts/bench_bulk_upsert.py --rows 100000
Each run creates its own table, public.bench_bulk_upsert_<random>, and drops only that table.
"""

import argparse
import time
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from psycopg import sql
from psycopg.types.json import Jsonb

from quake_pipeline.db.bulk import bulk_upsert
from quake_pipeline.db.connection import get_connection

COLUMNS = ["id", "event_id", "payload", "created_at"]


def build_rows(count: int) -> list[tuple]:
    """Deterministic rows, built before timing so both methods load the same list."""
    start = datetime(2025, 1, 1, tzinfo=UTC)
    return [
        (
            number,
            f"ev{number:07d}",
            Jsonb({"mag": number % 10, "place": f"{number} km N of Somewhere"}),
            start + timedelta(seconds=number),
        )
        for number in range(count)
    ]


def time_row_by_row(conn, table: sql.Identifier, rows: list[tuple]) -> float:
    """One execute per row in one transaction. executemany would batch, so it is not used."""
    statement = sql.SQL(
        "INSERT INTO {} (id, event_id, payload, created_at) "
        "VALUES (%s, %s, %s, %s) ON CONFLICT (id) DO NOTHING"
    ).format(table)
    started = time.perf_counter()
    with conn.transaction(), conn.cursor() as cursor:
        for row in rows:
            cursor.execute(statement, row)
    return time.perf_counter() - started


def time_bulk_upsert(conn, table_name: str, rows: list[tuple]) -> float:
    started = time.perf_counter()
    with conn.transaction():
        bulk_upsert(conn, f"public.{table_name}", COLUMNS, rows, ["id"])
    return time.perf_counter() - started


def count_rows(conn, table: sql.Identifier) -> int:
    return conn.execute(sql.SQL("SELECT count(*) FROM {}").format(table)).fetchone()[0]


def report(name: str, rows: int, seconds: float) -> None:
    print(f"{name:<12} {rows:>8} rows  {seconds:8.2f} s  {rows / seconds:>10,.0f} rows/s")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=100_000)
    args = parser.parse_args()

    # A name of its own, so no existing table is touched and two runs can't collide.
    table_name = f"bench_bulk_upsert_{uuid4().hex[:12]}"
    table = sql.Identifier("public", table_name)
    created = False
    conn = get_connection()
    try:
        conn.execute(
            sql.SQL(
                "CREATE TABLE {} "
                "(id BIGINT PRIMARY KEY, event_id TEXT, payload JSONB, created_at TIMESTAMPTZ)"
            ).format(table)
        )
        created = True
        rows = build_rows(args.rows)

        row_by_row = time_row_by_row(conn, table, rows)
        assert count_rows(conn, table) == args.rows
        conn.execute(sql.SQL("TRUNCATE {}").format(table))

        bulk = time_bulk_upsert(conn, table_name, rows)
        assert count_rows(conn, table) == args.rows

        version = conn.execute("SELECT version()").fetchone()[0]
    finally:
        if created:
            conn.execute(sql.SQL("DROP TABLE {}").format(table))
        conn.close()

    report("row by row", args.rows, row_by_row)
    report("bulk_upsert", args.rows, bulk)
    print(f"speed-up    {row_by_row / bulk:.1f}x")
    print(version)


if __name__ == "__main__":
    main()
