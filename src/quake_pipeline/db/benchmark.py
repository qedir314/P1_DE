"""Measure the performance queries with EXPLAIN (ANALYZE, BUFFERS) and save their plans.

Nothing in the pipeline calls this module. It is the measuring tool of the performance report,
run from the repository root against the full database, for example:

    POSTGRES_HOST=localhost POSTGRES_DB=quakes python -m quake_pipeline.db.benchmark --label before

M2-11 runs the same command with `--label after`, so both sides are measured the same way.
"""

import argparse
import logging
import re
from datetime import UTC, datetime
from pathlib import Path

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from quake_pipeline.config import get_settings, setup_logging
from quake_pipeline.db.connection import get_connection

logger = logging.getLogger(__name__)

EXPLAIN_PREFIX = "EXPLAIN (ANALYZE, BUFFERS)\n"
TABLES = (
    "bronze.earthquakes_raw",
    "silver.earthquakes",
    "gold.dim_earthquake",
    "gold.fact_earthquake",
)
SETTINGS = (
    "shared_buffers",
    "work_mem",
    "maintenance_work_mem",
    "effective_cache_size",
    "random_page_cost",
    "max_parallel_workers_per_gather",
    "jit",
)
# EXPLAIN ANALYZE ends its output with a line such as "Execution Time: 123.456 ms".
_EXECUTION_TIME = re.compile(r"^\s*Execution Time: ([0-9.]+) ms\s*$", re.MULTILINE)


def load_queries(directory: Path) -> list[tuple[str, str]]:
    """Return (file stem, SQL text) for each .sql file directly in the folder, sorted by name."""
    paths = sorted(path for path in directory.glob("*.sql") if path.is_file())
    if not paths:
        raise ValueError(f"No .sql files in {directory}")
    return [(path.stem, path.read_text(encoding="utf-8")) for path in paths]


def parse_execution_time_ms(plan: str) -> float:
    """Return the Execution Time of a plan in milliseconds."""
    match = _EXECUTION_TIME.search(plan)
    if match is None:
        raise ValueError("The plan has no 'Execution Time' line")
    return float(match.group(1))


def pick_median(timed_plans: list[tuple[float, str]]) -> tuple[float, str]:
    """Return the middle run by time, so the median is a real run and its plan is the saved one."""
    if len(timed_plans) % 2 == 0:
        raise ValueError("The number of runs must be odd")
    ordered = sorted(timed_plans, key=lambda timed_plan: timed_plan[0])
    return ordered[len(ordered) // 2]


def explain_analyze(conn: psycopg.Connection, query: str) -> str:
    """Run EXPLAIN (ANALYZE, BUFFERS) on one query in a read-only transaction; return the plan."""
    # EXPLAIN ANALYZE really executes the statement, so a file that writes must fail here.
    with conn.transaction():
        conn.execute("SET TRANSACTION READ ONLY")
        # The file text is the whole statement and no value is formatted into it. Without
        # parameters psycopg sends the text as it is, so a % in it would need no escaping.
        rows = conn.execute(EXPLAIN_PREFIX + query).fetchall()
    return "\n".join(row[0] for row in rows)


def measure_query(conn: psycopg.Connection, query: str, runs: int = 5) -> dict:
    """Warm the cache with one run, then time `runs` runs and keep the plan of the median run."""
    explain_analyze(conn, query)
    timed_plans = []
    for _ in range(runs):
        plan = explain_analyze(conn, query)
        timed_plans.append((parse_execution_time_ms(plan), plan))
    median_ms, plan = pick_median(timed_plans)
    times = [milliseconds for milliseconds, _ in timed_plans]
    return {"median_ms": median_ms, "min_ms": min(times), "max_ms": max(times), "plan": plan}


def describe_environment(conn: psycopg.Connection) -> dict:
    """Collect what the numbers depend on: version, settings, table sizes and existing indexes."""
    version = conn.execute("SELECT version()").fetchone()[0]
    settings = {
        name: conn.execute("SELECT current_setting(%s)", [name]).fetchone()[0] for name in SETTINGS
    }
    tables = []
    for name in TABLES:
        table = sql.Identifier(*name.split("."))
        row_count = conn.execute(sql.SQL("SELECT count(*) FROM {}").format(table)).fetchone()[0]
        # A partitioned table stores nothing itself, so sum over the table and its partitions.
        # pg_partition_tree returns no rows for a plain table, hence the table itself in the UNION.
        table_size, index_size = conn.execute(
            "SELECT pg_size_pretty(sum(pg_table_size(relid))),"
            " pg_size_pretty(sum(pg_indexes_size(relid)))"
            " FROM (SELECT %s::regclass AS relid"
            " UNION SELECT relid FROM pg_partition_tree(%s::regclass)) AS tree",
            [name, name],
        ).fetchone()
        tables.append(
            {"table": name, "rows": row_count, "table_size": table_size, "index_size": index_size}
        )
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            "SELECT schemaname, tablename, indexname, indexdef FROM pg_indexes"
            " WHERE schemaname IN ('bronze', 'silver', 'gold')"
            " ORDER BY schemaname, tablename, indexname"
        )
        indexes = cur.fetchall()
    return {"version": version, "settings": settings, "tables": tables, "indexes": indexes}


def run_benchmark(
    conn: psycopg.Connection, queries_dir: Path, output_dir: Path, label: str, runs: int = 5
) -> list[dict]:
    """Measure every query, save each median plan and a summary.md, and return the times."""
    queries = load_queries(queries_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    started_at = datetime.now(UTC)
    results = []
    for name, query in queries:
        measured = measure_query(conn, query, runs)
        (output_dir / f"{name}.txt").write_text(
            measured["plan"] + "\n", encoding="utf-8", newline="\n"
        )
        logger.info(
            "%s: median %.3f ms, min %.3f ms, max %.3f ms",
            name,
            measured["median_ms"],
            measured["min_ms"],
            measured["max_ms"],
        )
        results.append(
            {
                "name": name,
                "median_ms": measured["median_ms"],
                "min_ms": measured["min_ms"],
                "max_ms": measured["max_ms"],
            }
        )
    environment = describe_environment(conn)
    summary = _summary_markdown(label, started_at, runs, environment, results)
    (output_dir / "summary.md").write_text(summary, encoding="utf-8", newline="\n")
    return results


def _summary_markdown(
    label: str, started_at: datetime, runs: int, environment: dict, results: list[dict]
) -> str:
    """Render the label, time, environment and results of one benchmark run as Markdown."""
    lines = [
        f"# Benchmark: {label}",
        "",
        f"- Started: {started_at:%Y-%m-%d %H:%M:%S} UTC",
        f"- Method: one warm-up run, then {runs} runs of EXPLAIN (ANALYZE, BUFFERS) per query;"
        " the median Execution Time is reported and the plan of the median run is saved.",
        f"- PostgreSQL: {environment['version']}",
        "",
        "## Results",
        "",
        "| query | median ms | min ms | max ms |",
        "| --- | ---: | ---: | ---: |",
    ]
    for result in results:
        lines.append(
            f"| {result['name']} | {result['median_ms']:.3f} | {result['min_ms']:.3f}"
            f" | {result['max_ms']:.3f} |"
        )
    lines += ["", "## Settings", "", "| setting | value |", "| --- | --- |"]
    for name, value in environment["settings"].items():
        lines.append(f"| {name} | {value} |")
    lines += [
        "",
        "## Tables",
        "",
        "| table | rows | table size | index size |",
        "| --- | ---: | ---: | ---: |",
    ]
    for table in environment["tables"]:
        lines.append(
            f"| {table['table']} | {table['rows']} | {table['table_size']}"
            f" | {table['index_size']} |"
        )
    lines += ["", "## Indexes", "", "| table | index | definition |", "| --- | --- | --- |"]
    for index in environment["indexes"]:
        lines.append(
            f"| {index['schemaname']}.{index['tablename']} | {index['indexname']}"
            f" | `{index['indexdef']}` |"
        )
    return "\n".join(lines) + "\n"


def _results_table(results: list[dict]) -> str:
    """Format the results as a plain text table for the terminal."""
    lines = [f"{'query':<32} {'median ms':>12} {'min ms':>12} {'max ms':>12}"]
    for result in results:
        lines.append(
            f"{result['name']:<32} {result['median_ms']:>12.3f}"
            f" {result['min_ms']:>12.3f} {result['max_ms']:>12.3f}"
        )
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    """Parse the options, measure every query against the configured database, print the times."""
    parser = argparse.ArgumentParser(
        prog="python -m quake_pipeline.db.benchmark",
        description="Run EXPLAIN (ANALYZE, BUFFERS) on the performance queries and save the plans.",
    )
    parser.add_argument("--label", required=True, choices=("before", "after"))
    parser.add_argument("--runs", type=int, default=5, help="measured runs per query, odd")
    parser.add_argument("--queries-dir", type=Path, default=Path("sql/performance"))
    parser.add_argument("--output-dir", type=Path, help="default: sql/performance/plans/<label>")
    args = parser.parse_args(argv)
    if args.runs < 1 or args.runs % 2 == 0:
        parser.error("--runs must be an odd number, so the median is one real run")
    output_dir = args.output_dir or Path("sql/performance/plans") / args.label

    setup_logging(get_settings())
    with get_connection() as conn:
        results = run_benchmark(conn, args.queries_dir, output_dir, args.label, args.runs)
    print(_results_table(results))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
