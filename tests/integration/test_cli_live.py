import subprocess
import sys

import pytest

from quake_pipeline.runs import run_lock

pytestmark = pytest.mark.integration


def test_concurrent_cli_run_exits_without_creating_a_run_row(db_conn, monkeypatch):
    monkeypatch.setenv("LOG_LEVEL", "INFO")
    with run_lock(db_conn):
        result = subprocess.run(
            [sys.executable, "-m", "quake_pipeline", "run", "--mode", "incremental"],
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        count = db_conn.execute("SELECT count(*) FROM ops.pipeline_runs").fetchone()[0]

    assert result.returncode == 0
    assert (
        "WARNING quake_pipeline.cli Skipping pipeline run. Another pipeline run is active"
        in result.stderr
    )
    assert count == 0
