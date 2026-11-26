import re
import subprocess
import sys
from datetime import date
from uuid import uuid4

import pytest

from quake_pipeline.config import Settings, SettingsError, load_settings


@pytest.fixture
def configured_environment(monkeypatch):
    for field in Settings.model_fields:
        monkeypatch.delenv(field.upper(), raising=False)
    credential = f"synthetic-{uuid4()}"
    monkeypatch.setenv("POSTGRES_USER", "quake_test")
    monkeypatch.setenv("POSTGRES_PASSWORD", credential)
    return credential


def test_contract_defaults(configured_environment):
    settings = load_settings()

    assert settings.model_dump(exclude={"postgres_password"}) == {
        "postgres_host": "postgres",
        "postgres_port": 5432,
        "postgres_db": "quakes",
        "postgres_user": "quake_test",
        "db_connect_timeout_seconds": 60,
        "usgs_base_url": "https://earthquake.usgs.gov/fdsnws/event/1",
        "usgs_page_size": 1000,
        "usgs_chunk_days": 7,
        "usgs_max_retries": 5,
        "usgs_min_request_interval_seconds": 0.5,
        "backfill_floor_date": date(2018, 1, 1),
        "quality_max_invalid_ratio": 0.05,
        "schedule_cron": "0 * * * *",
        "log_level": "INFO",
    }
    assert settings.postgres_password.get_secret_value() == configured_environment
    assert configured_environment not in repr(settings)


def test_environment_overrides(configured_environment, monkeypatch):
    monkeypatch.setenv("POSTGRES_HOST", "localhost")
    monkeypatch.setenv("POSTGRES_PORT", "5433")
    monkeypatch.setenv("USGS_BASE_URL", "http://mock-api:8080")
    monkeypatch.setenv("USGS_PAGE_SIZE", "50")
    monkeypatch.setenv("USGS_MIN_REQUEST_INTERVAL_SECONDS", "0.25")
    monkeypatch.setenv("BACKFILL_FLOOR_DATE", "2024-01-01")
    monkeypatch.setenv("QUALITY_MAX_INVALID_RATIO", "0.1")
    monkeypatch.setenv("SCHEDULE_CRON", "*/15 * * * *")
    monkeypatch.setenv("LOG_LEVEL", "debug")

    settings = load_settings()

    assert settings.postgres_host == "localhost"
    assert settings.postgres_port == 5433
    assert settings.usgs_base_url == "http://mock-api:8080"
    assert settings.usgs_page_size == 50
    assert settings.usgs_min_request_interval_seconds == 0.25
    assert settings.backfill_floor_date == date(2024, 1, 1)
    assert settings.quality_max_invalid_ratio == 0.1
    assert settings.schedule_cron == "*/15 * * * *"
    assert settings.log_level == "DEBUG"


@pytest.mark.parametrize("variable", ["POSTGRES_USER", "POSTGRES_PASSWORD"])
def test_missing_required_variable(configured_environment, monkeypatch, variable):
    monkeypatch.delenv(variable)

    with pytest.raises(SettingsError, match=rf"\b{variable} is required\b"):
        load_settings()


def test_empty_password_is_rejected(configured_environment, monkeypatch):
    monkeypatch.setenv("POSTGRES_PASSWORD", "")

    with pytest.raises(SettingsError, match="POSTGRES_PASSWORD"):
        load_settings()


def test_page_size_limit_rejects_unsafe_value(configured_environment, monkeypatch):
    monkeypatch.setenv("USGS_PAGE_SIZE", "1001")

    with pytest.raises(SettingsError, match="USGS_PAGE_SIZE") as error:
        load_settings()

    assert configured_environment not in str(error.value)


def test_startup_error_has_no_traceback(configured_environment, monkeypatch):
    monkeypatch.delenv("POSTGRES_PASSWORD")

    result = subprocess.run(
        [sys.executable, "-m", "quake_pipeline.config"], capture_output=True, text=True, check=False
    )

    assert result.returncode == 1
    assert result.stderr.splitlines() == [
        "Invalid environment configuration. POSTGRES_PASSWORD is required"
    ]


def test_logging_is_single_line_and_redacts_password(configured_environment):
    script = """\
import logging
from uuid import UUID

from quake_pipeline.config import load_settings, setup_logging

settings = load_settings()
setup_logging(settings)
logger = logging.getLogger('quake_pipeline.example')
logger.debug('filtered message')
logger.info('startup')
try:
    raise ValueError(settings.postgres_password.get_secret_value())
except ValueError:
    logger.exception(
        'failed\\nsecond line %s',
        settings.postgres_password.get_secret_value(),
        extra={'run_id': UUID(int=1)},
    )
"""
    result = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, check=True
    )

    assert configured_environment not in result.stderr
    startup, failure = result.stderr.splitlines()
    assert re.fullmatch(
        r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ INFO quake_pipeline.example startup", startup
    )
    assert r"ERROR quake_pipeline.example failed\nsecond line [REDACTED]" in failure
    assert "run_id=00000000-0000-0000-0000-000000000001" in failure
    assert "ValueError: [REDACTED]" in failure
