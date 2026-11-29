"""Unit tests for the benchmark helpers: no database needed."""

import pytest

from quake_pipeline.db import benchmark
from quake_pipeline.db.benchmark import load_queries, parse_execution_time_ms, pick_median


def test_parse_execution_time_reads_milliseconds():
    plan = (
        "Seq Scan on fact_earthquake f  (cost=0.00..45804.94 rows=1471394 width=33)\n"
        "Planning Time: 0.210 ms\n"
        "Execution Time: 123.456 ms"
    )

    assert parse_execution_time_ms(plan) == 123.456


def test_parse_execution_time_without_line_raises():
    with pytest.raises(ValueError):
        parse_execution_time_ms("Seq Scan on fact_earthquake f\nPlanning Time: 0.210 ms")


def test_pick_median_returns_middle_run_and_its_plan():
    timed_plans = [(float(ms), f"p{ms}") for ms in (30, 10, 50, 20, 40)]

    assert pick_median(timed_plans) == (30.0, "p30")


def test_load_queries_sorted_by_file_name(tmp_path):
    for name in ("03_c.sql", "01_a.sql", "02_b.sql"):
        (tmp_path / name).write_text(f"SELECT '{name}';", encoding="utf-8")
    (tmp_path / "notes.txt").write_text("not a query", encoding="utf-8")
    (tmp_path / "plans").mkdir()
    (tmp_path / "plans" / "00_nested.sql").write_text("SELECT 0;", encoding="utf-8")

    queries = load_queries(tmp_path)

    assert [name for name, _ in queries] == ["01_a", "02_b", "03_c"]
    assert queries[0][1] == "SELECT '01_a.sql';"


def test_load_queries_empty_directory_raises(tmp_path):
    with pytest.raises(ValueError):
        load_queries(tmp_path)


def test_main_rejects_even_runs(monkeypatch):
    def fail_if_called():
        raise AssertionError("main must not connect when --runs is even")

    monkeypatch.setattr(benchmark, "get_connection", fail_if_called)

    with pytest.raises(SystemExit) as exit_info:
        benchmark.main(["--label", "before", "--runs", "4"])
    assert exit_info.value.code != 0
