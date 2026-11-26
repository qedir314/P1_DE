from contextlib import nullcontext
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest
from psycopg.pq import TransactionStatus

from quake_pipeline import cli
from quake_pipeline.errors import QualityGateError

WINDOW_START = datetime(2025, 1, 1, tzinfo=UTC)
WINDOW_END = datetime(2025, 1, 2, tzinfo=UTC)


@pytest.fixture
def pipeline(monkeypatch):
    conn = Mock()
    conn.info.transaction_status = TransactionStatus.IDLE
    stage_calls = Mock()
    stage_calls.ingest.return_value = {"rows_fetched": 4, "rows_bronze": 3}
    stage_calls.build_silver.return_value = {"rows_silver": 2}
    stage_calls.load_gold.return_value = {"rows_gold": 1}
    run_id = uuid4()
    monkeypatch.setattr(cli, "run_lock", Mock(return_value=nullcontext()))
    monkeypatch.setattr(cli, "start_run", Mock(return_value=run_id))
    monkeypatch.setattr(cli, "finish_run", stage_calls.finish_run)
    monkeypatch.setattr(cli, "ingest", stage_calls.ingest)
    monkeypatch.setattr(cli, "build_silver", stage_calls.build_silver)
    monkeypatch.setattr(cli, "load_gold", stage_calls.load_gold)
    return SimpleNamespace(conn=conn, calls=stage_calls, run_id=run_id)


@pytest.mark.parametrize("dates", [[], ["--start", "2025-01-01"], ["--end", "2025-01-02"]])
def test_backfill_requires_both_dates(dates, capsys):
    with pytest.raises(SystemExit) as error:
        cli.main(["run", "--mode", "backfill", *dates])

    assert error.value.code == 2
    message = capsys.readouterr().err
    assert "usage:" in message
    assert "backfill requires both --start and --end" in message


def test_migrate_delegates_to_the_existing_runner(monkeypatch):
    migrate = Mock(return_value=0)
    monkeypatch.setattr(cli, "migrate_main", migrate)

    assert cli.main(["migrate"]) == 0
    migrate.assert_called_once_with()


def test_run_passes_one_id_and_merges_metrics(pipeline):
    conn, calls, run_id = pipeline.conn, pipeline.calls, pipeline.run_id

    assert cli.run_pipeline(conn, "backfill", WINDOW_START, WINDOW_END) == 0

    assert [call[0] for call in calls.mock_calls] == [
        "ingest",
        "build_silver",
        "load_gold",
        "finish_run",
    ]
    calls.ingest.assert_called_once_with(conn, run_id, "backfill", WINDOW_START, WINDOW_END)
    calls.build_silver.assert_called_once_with(conn, run_id)
    calls.load_gold.assert_called_once_with(conn, run_id)
    calls.finish_run.assert_called_once_with(
        conn,
        run_id,
        "succeeded",
        {"rows_fetched": 4, "rows_bronze": 3, "rows_silver": 2, "rows_gold": 1},
        None,
    )


def test_quality_gate_failure_skips_gold(pipeline):
    conn, calls, run_id = pipeline.conn, pipeline.calls, pipeline.run_id
    error = QualityGateError(0.15, 0.05)
    calls.build_silver.side_effect = error

    assert cli.run_pipeline(conn, "incremental", WINDOW_START, WINDOW_END) == 2

    calls.load_gold.assert_not_called()
    calls.finish_run.assert_called_once_with(
        conn, run_id, "quality_failed", {"rows_fetched": 4, "rows_bronze": 3}, str(error)
    )


@pytest.mark.parametrize(
    ("step", "expected_metrics"),
    [
        ("ingest", {}),
        ("build_silver", {"rows_fetched": 4, "rows_bronze": 3}),
        ("load_gold", {"rows_fetched": 4, "rows_bronze": 3, "rows_silver": 2}),
    ],
)
def test_stage_exception_ends_run_as_failed(pipeline, step, expected_metrics):
    conn, calls, run_id = pipeline.conn, pipeline.calls, pipeline.run_id
    conn.info.transaction_status = TransactionStatus.INERROR
    getattr(calls, step).side_effect = RuntimeError("failed step")

    assert cli.run_pipeline(conn, "incremental", WINDOW_START, WINDOW_END) == 1

    conn.rollback.assert_called_once_with()
    calls.finish_run.assert_called_once_with(
        conn, run_id, "failed", expected_metrics, "failed step"
    )
