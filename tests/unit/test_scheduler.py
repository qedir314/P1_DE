from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from quake_pipeline import scheduler


def test_scheduler_launches_incremental_cli_at_configured_times(tmp_path, monkeypatch):
    crontab = tmp_path / "crontab"
    execute = Mock()
    monkeypatch.setattr(scheduler, "_CRONTAB", crontab)
    monkeypatch.setattr(
        scheduler, "get_settings", lambda: SimpleNamespace(schedule_cron="* * * * *")
    )
    monkeypatch.setattr(scheduler.os, "execv", execute)

    scheduler.main()

    assert crontab.read_text(encoding="ascii") == (
        "* * * * * exec python -m quake_pipeline run --mode incremental\n"
    )
    execute.assert_called_once_with(
        scheduler._SUPERCRONIC,
        [scheduler._SUPERCRONIC, "-overlapping", "-passthrough-logs", str(crontab)],
    )


@pytest.mark.parametrize("schedule", ["* * * *", "* * * * * *", "* * * * *;"])
def test_scheduler_rejects_an_invalid_crontab_field_layout(schedule, tmp_path, monkeypatch):
    crontab = tmp_path / "crontab"
    execute = Mock()
    monkeypatch.setattr(scheduler, "_CRONTAB", crontab)
    monkeypatch.setattr(scheduler, "get_settings", lambda: SimpleNamespace(schedule_cron=schedule))
    monkeypatch.setattr(scheduler.os, "execv", execute)

    with pytest.raises(SystemExit, match="SCHEDULE_CRON"):
        scheduler.main()

    assert not crontab.exists()
    execute.assert_not_called()
