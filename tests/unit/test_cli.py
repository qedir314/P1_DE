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
    stage_calls.load_gold.return_value = {"rows_gold": 1, "scd2_versions_opened": 3}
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

    assert error.value.code == 1
    message = capsys.readouterr().err
    assert "usage:" in message
    assert "backfill requires both --start and --end" in message


@pytest.mark.parametrize(
    ("mode", "dates", "message"),
    [
        ("backfill", ["--start", "bad-date"], "invalid fromisoformat value"),
        (
            "backfill",
            ["--start", "2025-01-02", "--end", "2025-01-01"],
            "--start must be on or before --end",
        ),
        (
            "backfill",
            ["--start", "9999-01-01", "--end", "9999-01-02"],
            "--start must be today or earlier in UTC",
        ),
        ("incremental", ["--start", "2025-01-01"], "only available in backfill mode"),
    ],
)
def test_invalid_run_arguments_exit_one(mode, dates, message, capsys):
    with pytest.raises(SystemExit) as error:
        cli.main(["run", "--mode", mode, *dates])

    assert error.value.code == 1
    stderr = capsys.readouterr().err
    assert "usage:" in stderr
    assert message in stderr


@pytest.mark.parametrize(
    ("end_date", "exclusive_end"),
    [
        ("2025-01-07", datetime(2025, 1, 8, tzinfo=UTC)),
        ("2025-01-10", datetime(2025, 1, 10, 12, tzinfo=UTC)),
        ("9999-12-31", datetime(2025, 1, 10, 12, tzinfo=UTC)),
    ],
)
def test_backfill_uses_half_open_utc_window_capped_at_now(monkeypatch, end_date, exclusive_end):
    class FrozenDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2025, 1, 10, 12, tzinfo=tz)

    conn = Mock()
    run_pipeline = Mock(return_value=0)
    monkeypatch.setattr(cli, "datetime", FrozenDateTime)
    monkeypatch.setattr(cli, "get_settings", Mock())
    monkeypatch.setattr(cli, "setup_logging", Mock())
    monkeypatch.setattr(cli, "_connect", Mock(return_value=nullcontext(conn)))
    monkeypatch.setattr(cli, "run_pipeline", run_pipeline)

    assert cli.main(["run", "--mode", "backfill", "--start", "2025-01-01", "--end", end_date]) == 0
    run_pipeline.assert_called_once_with(conn, "backfill", WINDOW_START, exclusive_end)


@pytest.mark.parametrize(("configured", "expected"), [(0, 2), (3, 3), (60, 5)])
def test_fallback_connection_uses_bounded_timeout(monkeypatch, configured, expected):
    connect_from_env = Mock()
    monkeypatch.setattr(cli, "_optional_module", Mock(return_value=None))
    monkeypatch.setattr(
        cli,
        "get_settings",
        Mock(return_value=SimpleNamespace(db_connect_timeout_seconds=configured)),
    )
    monkeypatch.setattr(cli, "_connect_from_env", connect_from_env)

    assert cli._connect() is connect_from_env.return_value
    connect_from_env.assert_called_once_with(connect_timeout=expected)


def test_migrate_delegates_to_the_existing_runner(monkeypatch):
    migrate = Mock(return_value=0)
    monkeypatch.setattr(cli, "migrate_main", migrate)

    assert cli.main(["migrate"]) == 0
    migrate.assert_called_once_with()


def test_run_passes_one_id_and_merges_metrics(pipeline, caplog):
    conn, calls, run_id = pipeline.conn, pipeline.calls, pipeline.run_id
    caplog.set_level("INFO", logger=cli.__name__)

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
        {
            "rows_fetched": 4,
            "rows_bronze": 3,
            "rows_silver": 2,
            "rows_gold": 1,
            "scd2_versions_opened": 3,
        },
        None,
    )
    assert "'scd2_versions_opened': 3" in caplog.messages[-1]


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
