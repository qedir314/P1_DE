"""Command-line entry points for migrations and pipeline runs."""

import argparse
import logging
import sys
from collections.abc import Sequence
from datetime import UTC, date, datetime, time, timedelta
from importlib import import_module
from types import ModuleType
from typing import Never
from uuid import UUID

import psycopg
from psycopg.pq import TransactionStatus

from quake_pipeline.config import get_settings, set_run_id, setup_logging
from quake_pipeline.db.migrate import _connect_from_env
from quake_pipeline.db.migrate import main as migrate_main
from quake_pipeline.errors import PipelineError, QualityGateError
from quake_pipeline.runs import RunAlreadyActiveError, finish_run, run_lock, start_run

logger = logging.getLogger(__name__)


class _ArgumentParser(argparse.ArgumentParser):
    def error(self, message: str) -> Never:
        self.print_usage(sys.stderr)
        self.exit(1, f"{self.prog}: error: {message}\n")


def _optional_module(name: str) -> ModuleType | None:
    try:
        return import_module(name)
    except ModuleNotFoundError as error:
        if error.name != name:
            raise
        return None


def _connect() -> psycopg.Connection:
    module = _optional_module("quake_pipeline.db.connection")
    if module is not None:
        return module.get_connection()

    # Until M2-02 lands, bound the single fallback attempt per address.
    timeout = max(2, min(5, get_settings().db_connect_timeout_seconds))
    return _connect_from_env(connect_timeout=timeout)


def ingest(
    conn: psycopg.Connection, run_id: UUID, mode: str, window_start: datetime, window_end: datetime
) -> dict[str, int]:
    module = _optional_module("quake_pipeline.ingestion.ingest")
    if module is not None:
        return module.ingest(conn, run_id, mode, window_start, window_end)
    logger.warning("Using the ingestion stub")
    return {"rows_fetched": 0, "rows_bronze": 0}


def build_silver(conn: psycopg.Connection, run_id: UUID) -> dict[str, int]:
    module = _optional_module("quake_pipeline.silver.transform")
    if module is not None:
        return module.build_silver(conn, run_id)
    logger.warning("Using the silver transform stub")
    return {"rows_validated": 0, "rows_quarantined": 0, "rows_silver": 0}


def load_gold(conn: psycopg.Connection, run_id: UUID) -> dict[str, int]:
    module = _optional_module("quake_pipeline.gold.facts")
    if module is not None:
        return module.load_gold(conn, run_id)
    logger.warning("Using the gold load stub")
    return {"rows_gold": 0, "scd2_versions_opened": 0}


def run_pipeline(
    conn: psycopg.Connection, mode: str, window_start: datetime, window_end: datetime
) -> int:
    """Run the stages under one advisory lock and persist the outcome."""
    with run_lock(conn):
        run_id = start_run(conn, mode, window_start, window_end)
        set_run_id(run_id)
        try:
            logger.info("Starting %s run", mode)
            metrics = {}
            status, exit_code, message = "succeeded", 0, None
            try:
                metrics.update(ingest(conn, run_id, mode, window_start, window_end))
                metrics.update(build_silver(conn, run_id))
                metrics.update(load_gold(conn, run_id))
            except QualityGateError as error:
                status, exit_code, message = "quality_failed", 2, str(error)
            except Exception as error:
                status, exit_code, message = "failed", 1, str(error) or type(error).__name__

            if exit_code and conn.info.transaction_status != TransactionStatus.IDLE:
                conn.rollback()
            finish_run(conn, run_id, status, metrics, message)
            if exit_code:
                logger.error("Pipeline run ended with %s. %s. Metrics %s", status, message, metrics)
            else:
                logger.info("Pipeline run succeeded. Metrics %s", metrics)
            return exit_code
        finally:
            set_run_id(None)


def main(argv: Sequence[str] | None = None) -> int:
    parser = _ArgumentParser(prog="python -m quake_pipeline")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("migrate", help="apply pending database migrations")
    run = commands.add_parser("run", help="run the earthquake pipeline")
    run.add_argument("--mode", choices=("incremental", "backfill"), required=True)
    run.add_argument(
        "--start", type=date.fromisoformat, metavar="YYYY-MM-DD", help="first UTC date"
    )
    run.add_argument("--end", type=date.fromisoformat, metavar="YYYY-MM-DD", help="last UTC date")
    args = parser.parse_args(argv)
    if args.command == "migrate":
        return migrate_main()

    now = datetime.now(UTC)
    if args.mode == "backfill":
        if args.start is None or args.end is None:
            run.error("backfill requires both --start and --end")
        if args.start > args.end:
            run.error("--start must be on or before --end")
        if args.start > now.date():
            run.error("--start must be today or earlier in UTC")
    elif args.start is not None or args.end is not None:
        run.error("--start and --end are only available in backfill mode")

    try:
        settings = get_settings()
        setup_logging(settings)
        if args.mode == "backfill":
            window_start = datetime.combine(args.start, time.min, UTC)
            if args.end >= now.date():
                window_end = now
            else:
                window_end = datetime.combine(args.end + timedelta(days=1), time.min, UTC)
        else:
            window_start = datetime.combine(settings.backfill_floor_date, time.min, UTC)
            window_end = now

        with _connect() as conn:
            return run_pipeline(conn, args.mode, window_start, window_end)
    except RunAlreadyActiveError as error:
        logger.warning("Skipping pipeline run. %s", error)
        return 0
    except (PipelineError, psycopg.Error) as error:
        logger.error("Pipeline could not complete. %s", error)
        return 1
