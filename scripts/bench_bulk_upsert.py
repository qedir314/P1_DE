"""Compare bulk_upsert with one INSERT statement per row.

Run against a local database, for example: python scripts/bench_bulk_upsert.py --rows 100000
The script creates public.bench_bulk_upsert and always drops it again.
"""

import argparse
import time
from datetime import UTC, datetime, timedelta

from psycopg.types.json import Jsonb

from quake_pipeline.db.bulk import bulk_upsert
from quake_pipeline.db.connection import get_connection

TABLE = "public.bench_bulk_upsert"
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


def time_row_by_row(conn, rows: list[tuple]) -> float:
    """One execute per row in one transaction. executemany would batch, so it is not used."""
    started = time.perf_counter()
    with conn.transaction(), conn.cursor() as cursor:
        for row in rows:
            cursor.execute(
                "INSERT INTO public.bench_bulk_upsert (id, event_id, payload, created_at) "
                "VALUES (%s, %s, %s, %s) ON CONFLICT (id) DO NOTHING",
                row,
            )
    return time.perf_counter() - started


def time_bulk_upsert(conn, rows: list[tuple]) -> float:
    started = time.perf_counter()
    with conn.transaction():
        bulk_upsert(conn, TABLE, COLUMNS, rows, ["id"])
    return time.perf_counter() - started


def count_rows(conn) -> int:
    return conn.execute("SELECT count(*) FROM public.bench_bulk_upsert").fetchone()[0]


def report(name: str, rows: int, seconds: float) -> None:
    print(f"{name:<12} {rows:>8} rows  {seconds:8.2f} s  {rows / seconds:>10,.0f} rows/s")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=100_000)
    args = parser.parse_args()

    conn = get_connection()
    try:
        conn.execute("DROP TABLE IF EXISTS public.bench_bulk_upsert")
        conn.execute(
            "CREATE TABLE public.bench_bulk_upsert "
            "(id BIGINT PRIMARY KEY, event_id TEXT, payload JSONB, created_at TIMESTAMPTZ)"
        )
        rows = build_rows(args.rows)

        row_by_row = time_row_by_row(conn, rows)
        assert count_rows(conn) == args.rows
        conn.execute("TRUNCATE public.bench_bulk_upsert")

        bulk = time_bulk_upsert(conn, rows)
        assert count_rows(conn) == args.rows

        version = conn.execute("SELECT version()").fetchone()[0]
    finally:
        conn.execute("DROP TABLE IF EXISTS public.bench_bulk_upsert")
        conn.close()

    report("row by row", args.rows, row_by_row)
    report("bulk_upsert", args.rows, bulk)
    print(f"speed-up    {row_by_row / bulk:.1f}x")
    print(version)


if __name__ == "__main__":
    main()
