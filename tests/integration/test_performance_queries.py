"""Run the performance queries and the benchmark runner against the migrated test schema."""

from pathlib import Path

import psycopg
import pytest

from quake_pipeline.db.benchmark import (
    TABLES,
    describe_environment,
    explain_analyze,
    load_queries,
    run_benchmark,
)

pytestmark = pytest.mark.integration

QUERIES_DIR = Path(__file__).resolve().parents[2] / "sql" / "performance"
QUERIES = load_queries(QUERIES_DIR)


@pytest.mark.parametrize(("name", "query"), QUERIES, ids=[name for name, _ in QUERIES])
def test_every_performance_query_runs(db_conn, name, query):
    # The guard for M2-11: a migration that breaks one of these queries fails here.
    db_conn.execute(query).fetchall()


def test_there_are_at_least_four_queries():
    assert len(QUERIES) >= 4


def test_run_benchmark_writes_plans_and_summary(db_conn, tmp_path):
    results = run_benchmark(db_conn, QUERIES_DIR, tmp_path, "before", runs=3)

    names = [name for name, _ in QUERIES]
    assert [result["name"] for result in results] == names
    for name in names:
        assert "Execution Time" in (tmp_path / f"{name}.txt").read_text(encoding="utf-8")
    summary = (tmp_path / "summary.md").read_text(encoding="utf-8")
    assert all(name in summary for name in names)


def test_benchmark_cannot_modify_data(db_conn):
    db_conn.execute("INSERT INTO gold.dim_network (network_code) VALUES ('zz')")

    with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
        explain_analyze(db_conn, "DELETE FROM gold.dim_network")

    assert db_conn.execute("SELECT count(*) FROM gold.dim_network").fetchone()[0] == 1


def test_describe_environment_lists_tables_and_indexes(db_conn):
    environment = describe_environment(db_conn)

    assert [table["table"] for table in environment["tables"]] == list(TABLES)
    assert "uq_dim_earthquake_current" in {index["indexname"] for index in environment["indexes"]}
    assert environment["version"].startswith("PostgreSQL")
    # Plain tables and the partitioned fact both get a size, never an empty value.
    for table in environment["tables"]:
        assert table["table_size"] is not None, table
        assert table["index_size"] is not None, table
