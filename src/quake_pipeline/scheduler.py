"""Launch the container scheduler for incremental runs."""

import os
import re
from pathlib import Path

from quake_pipeline.config import SettingsError, get_settings

_CRONTAB = Path("/var/lib/quake-scheduler/crontab")
_SUPERCRONIC = "/usr/local/bin/supercronic"


def main() -> None:
    try:
        settings = get_settings()
    except SettingsError as error:
        raise SystemExit(str(error)) from None

    fields = settings.schedule_cron.split()
    if len(fields) != 5 or any(
        re.fullmatch(r"[A-Za-z0-9*/?,#-]+", field) is None for field in fields
    ):
        raise SystemExit("Invalid SCHEDULE_CRON. Expected a five-field cron expression.")

    schedule = " ".join(fields)
    _CRONTAB.write_text(
        f"{schedule} exec python -m quake_pipeline run --mode incremental\n", encoding="ascii"
    )
    # Let the CLI's advisory lock handle overlap and log any skipped run.
    os.execv(_SUPERCRONIC, [_SUPERCRONIC, "-overlapping", "-passthrough-logs", str(_CRONTAB)])


if __name__ == "__main__":
    main()
