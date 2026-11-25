"""Validation rules for one USGS earthquake feature.

A record without a magnitude is incomplete, not malformed: its magnitude stays
``None`` and the gold magnitude-type dimension keeps an ``unknown`` row for it.
A record whose ``status`` is ``deleted`` is valid like any other, because a
deletion is a real state of the source and gold tracks status changes in its
SCD2 dimension. These decisions are the only ones the rules make about values.
"""

import math
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

MIN_LATITUDE = -90.0
MAX_LATITUDE = 90.0
MIN_LONGITUDE = -180.0
MAX_LONGITUDE = 180.0
MIN_DEPTH_KM = -10.0
MAX_DEPTH_KM = 800.0
MIN_MAGNITUDE = -2.0
MAX_MAGNITUDE = 10.0

REASON_VALUE_LIMIT = 100


@dataclass(frozen=True)
class RuleFailure:
    """One broken quality rule, ready to become a silver.quarantine row."""

    rule_code: str
    reason: str


@dataclass(frozen=True)
class ValidationResult:
    """The outcome for one feature: what failed, or the values silver needs."""

    failures: list[RuleFailure]
    cleaned: dict[str, Any] | None

    @property
    def is_valid(self) -> bool:
        """True when the record broke no rule."""
        return not self.failures


def _short(value: Any) -> str:
    """Return the repr of a bad value, cut so a reason stays readable."""
    return repr(value)[:REASON_VALUE_LIMIT]


def _is_object(value: Any) -> bool:
    """True for a JSON object, which a Python dict represents here."""
    return isinstance(value, dict)


def _is_missing(value: Any) -> bool:
    """True when a value is absent or null."""
    return value is None


def _is_blank(value: Any) -> bool:
    """True when a value is null, or text that is empty after strip()."""
    if value is None:
        return True
    return isinstance(value, str) and not value.strip()


def _is_number(value: Any) -> bool:
    """True for a finite int or float; a bool is excluded on purpose."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    try:
        return math.isfinite(value)
    except OverflowError:
        return False


def _is_integer(value: Any) -> bool:
    """True for a non-bool int, or a float with no fractional part."""
    if isinstance(value, bool):
        return False
    if isinstance(value, int):
        return True
    return isinstance(value, float) and value.is_integer()


def _timestamp(value: Any) -> datetime | None:
    """Convert USGS milliseconds to UTC, or return None when they are unusable."""
    if not _is_number(value) or value < 0:
        return None
    try:
        return datetime.fromtimestamp(value / 1000, tz=UTC)
    except (OverflowError, OSError, ValueError):
        return None


def _properties(feature: Any) -> dict[str, Any]:
    """Return the properties object, or an empty one when it is unusable."""
    if not _is_object(feature):
        return {}
    properties = feature.get("properties")
    return properties if _is_object(properties) else {}


def _coordinate(feature: Any, index: int) -> Any:
    """Return one geometry coordinate, or None when it cannot be reached."""
    if not _is_object(feature):
        return None
    geometry = feature.get("geometry")
    if not _is_object(geometry):
        return None
    coordinates = geometry.get("coordinates")
    if not isinstance(coordinates, list) or len(coordinates) <= index:
        return None
    return coordinates[index]


def check_r001(feature: dict) -> str | None:
    """R001: `id` is missing or empty."""
    event_id = feature.get("id") if _is_object(feature) else None
    if event_id is None:
        return "id is missing"
    if isinstance(event_id, str) and not event_id.strip():
        return f"id is empty: {_short(event_id)}"
    return None


def check_r002(feature: dict) -> str | None:
    """R002: `properties.time` is missing or not a valid timestamp."""
    time_value = _properties(feature).get("time")
    if time_value is None:
        return "properties.time is missing"
    if _timestamp(time_value) is None:
        return f"properties.time is not a valid timestamp: {_short(time_value)}"
    return None


def check_r007(feature: dict, now: datetime) -> str | None:
    """R007: `event_time` is in the future."""
    time_value = _properties(feature).get("time")
    event_time = _timestamp(time_value)
    if event_time is None or event_time <= now:
        return None
    return f"properties.time {_short(time_value)} is in the future"


def check_r008(feature: dict) -> str | None:
    """R008: `properties.updated` is missing or earlier than `time`."""
    properties = _properties(feature)
    updated_value = properties.get("updated")
    if updated_value is None:
        return "properties.updated is missing"
    updated = _timestamp(updated_value)
    if updated is None:
        return f"properties.updated is not a valid timestamp: {_short(updated_value)}"
    event_time = _timestamp(properties.get("time"))
    if event_time is not None and updated < event_time:
        return (
            f"properties.updated {_short(updated_value)} is earlier than"
            f" properties.time {_short(properties.get('time'))}"
        )
    return None


def validate_feature(feature: dict, now: datetime | None = None) -> ValidationResult:
    """Check every rule in code order and collect the reasons that failed."""
    if now is None:
        now = datetime.now(UTC)
    checks = (
        ("R001", check_r001(feature)),
        ("R002", check_r002(feature)),
        ("R007", check_r007(feature, now)),
        ("R008", check_r008(feature)),
    )
    failures = [RuleFailure(code, reason) for code, reason in checks if reason]
    if failures:
        return ValidationResult(failures, None)
    return ValidationResult([], None)
