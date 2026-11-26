from datetime import UTC, datetime, timedelta, timezone

import pytest

from quake_pipeline.ingestion.client import format_time


def test_format_time_converts_to_utc() -> None:
    eastern = timezone(timedelta(hours=4))
    moment = datetime(2025, 6, 1, 16, 0, 0, 500000, tzinfo=eastern)

    assert format_time(moment) == "2025-06-01T12:00:00.500"


def test_format_time_rejects_naive_datetime() -> None:
    with pytest.raises(ValueError):
        format_time(datetime(2025, 6, 1, 12, 0, 0))


def test_format_time_pads_milliseconds() -> None:
    assert format_time(datetime(2025, 6, 1, 12, 0, 0, tzinfo=UTC)) == "2025-06-01T12:00:00.000"
