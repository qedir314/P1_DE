"""Environment configuration and logging for the pipeline."""

import logging
import os
import time
from datetime import date

from pydantic import BaseModel, ConfigDict, Field, SecretStr, ValidationError, field_validator


class SettingsError(ValueError):
    """The pipeline cannot start with the supplied environment."""


class Settings(BaseModel):
    model_config = ConfigDict(
        alias_generator=str.upper,
        populate_by_name=True,
        frozen=True,
        hide_input_in_errors=True,
    )

    postgres_host: str = "postgres"
    postgres_port: int = Field(default=5432, ge=1, le=65535)
    postgres_db: str = "quakes"
    postgres_user: str = Field(min_length=1)
    postgres_password: SecretStr = Field(min_length=1, repr=False)
    db_connect_timeout_seconds: int = Field(default=60, ge=0)

    usgs_base_url: str = "https://earthquake.usgs.gov/fdsnws/event/1"
    usgs_page_size: int = Field(default=1000, ge=1, le=1000)
    usgs_chunk_days: int = Field(default=7, ge=1)
    usgs_max_retries: int = Field(default=5, ge=0)
    usgs_min_request_interval_seconds: float = Field(default=0.5, ge=0, allow_inf_nan=False)
    backfill_floor_date: date = date(2018, 1, 1)

    quality_max_invalid_ratio: float = Field(default=0.05, ge=0, le=1)
    schedule_cron: str = "0 * * * *"
    log_level: str = "INFO"

    @field_validator("log_level")
    @classmethod
    def validate_log_level(cls, value: str) -> str:
        level = value.strip().upper()
        if level not in logging.getLevelNamesMapping():
            raise ValueError("must be a recognized logging level")
        return level


def load_settings() -> Settings:
    """Read and validate the process environment at startup."""
    variables = (field.upper() for field in Settings.model_fields)
    values = {name: value for name in variables if (value := os.getenv(name)) is not None}
    try:
        return Settings.model_validate(values)
    except ValidationError as error:
        problems = []
        for item in error.errors(include_input=False, include_context=False, include_url=False):
            detail = "is required" if item["type"] == "missing" else f"is invalid ({item['msg']})"
            problems.append(f"{item['loc'][0]} {detail}")

    raise SettingsError("Invalid environment configuration. " + ". ".join(problems))


class _PipelineFormatter(logging.Formatter):
    converter = time.gmtime

    def __init__(self, password: SecretStr) -> None:
        super().__init__("%(asctime)s %(levelname)s %(name)s %(message)s", "%Y-%m-%dT%H:%M:%SZ")
        raw = password.get_secret_value()
        self._passwords = {raw, repr(raw)[1:-1]}

    def formatMessage(self, record: logging.LogRecord) -> str:
        message = super().formatMessage(record)
        run_id = getattr(record, "run_id", None)
        if run_id is not None:
            message += f" run_id={run_id}"
        return message

    def format(self, record: logging.LogRecord) -> str:
        event = super().format(record)
        for password in self._passwords:
            event = event.replace(password, "[REDACTED]")
        return event.replace("\r", r"\r").replace("\n", r"\n")


def setup_logging(settings: Settings) -> None:
    """Write UTC, single-line events to stderr. Pass run_id through logging extra."""
    handler = logging.StreamHandler()
    handler.setFormatter(_PipelineFormatter(settings.postgres_password))
    logging.basicConfig(level=settings.log_level, handlers=[handler], force=True)


if __name__ == "__main__":
    try:
        setup_logging(load_settings())
    except SettingsError as error:
        raise SystemExit(str(error)) from None
