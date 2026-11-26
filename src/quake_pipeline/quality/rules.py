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

_PROPERTY_FIELD_TYPES: dict[str, str] = {
    "place": "string",
    "url": "string",
    "alert": "string",
    "status": "string",
    "net": "string",
    "magType": "string",
    "type": "string",
    "title": "string",
    "mag": "number",
    "cdi": "number",
    "mmi": "number",
    "dmin": "number",
    "rms": "number",
    "gap": "number",
    "felt": "integer",
    "tsunami": "integer",
    "sig": "integer",
    "nst": "integer",
}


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


def _matches_type(value: Any, expected: str) -> bool:
    """True when a value has the JSON type its field is declared with."""
    if expected == "object":
        return _is_object(value)
    if expected == "string":
        return isinstance(value, str)
    if expected == "number":
        return _is_number(value)
    return _is_integer(value)


def _type_problem(field: str, expected: str, value: Any) -> str:
    """Describe one field that carries the wrong JSON type."""
    return f"{field} expected {expected}, got {type(value).__name__} {_short(value)}"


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


def check_r003(feature: dict) -> str | None:
    """R003: latitude is missing or outside -90 to 90."""
    latitude = _coordinate(feature, 1)
    if latitude is None:
        return "latitude is missing"
    if _is_number(latitude) and not MIN_LATITUDE <= latitude <= MAX_LATITUDE:
        return f"latitude {_short(latitude)} is outside -90 to 90"
    return None


def check_r004(feature: dict) -> str | None:
    """R004: longitude is missing or outside -180 to 180."""
    longitude = _coordinate(feature, 0)
    if longitude is None:
        return "longitude is missing"
    if _is_number(longitude) and not MIN_LONGITUDE <= longitude <= MAX_LONGITUDE:
        return f"longitude {_short(longitude)} is outside -180 to 180"
    return None


def check_r005(feature: dict) -> str | None:
    """R005: depth is outside -10 to 800 km."""
    depth = _coordinate(feature, 2)
    if _is_number(depth) and not MIN_DEPTH_KM <= depth <= MAX_DEPTH_KM:
        return f"depth {_short(depth)} is outside -10 to 800 km"
    return None


def check_r006(feature: dict) -> str | None:
    """R006: magnitude is outside -2 to 10."""
    magnitude = _properties(feature).get("mag")
    if _is_number(magnitude) and not MIN_MAGNITUDE <= magnitude <= MAX_MAGNITUDE:
        return f"properties.mag {_short(magnitude)} is outside -2 to 10"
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


def check_r009(feature: dict) -> str | None:
    """R009: `geometry` is missing or is not a 3-value Point."""
    if not _is_object(feature):
        return "geometry is missing"
    geometry = feature.get("geometry")
    if geometry is None:
        return "geometry is missing"
    if not _is_object(geometry):
        return f"geometry is not a JSON object: {_short(geometry)}"
    if geometry.get("type") != "Point":
        return f"geometry.type is not 'Point': {_short(geometry.get('type'))}"
    coordinates = geometry.get("coordinates")
    if not isinstance(coordinates, list) or len(coordinates) != 3:
        return f"geometry.coordinates is not a list of 3 values: {_short(coordinates)}"
    return None


def check_r010(feature: dict) -> str | None:
    """R010: a field has the wrong JSON type."""
    problems: list[str] = []
    if not _is_object(feature):
        problems.append(_type_problem("feature", "object", feature))
    else:
        properties = feature.get("properties")
        if not _is_missing(properties) and not _is_object(properties):
            problems.append(_type_problem("properties", "object", properties))
        event_id = feature.get("id")
        if not _is_missing(event_id) and not isinstance(event_id, str):
            problems.append(_type_problem("id", "string", event_id))
        for field, expected in _PROPERTY_FIELD_TYPES.items():
            value = _properties(feature).get(field)
            if not _is_missing(value) and not _matches_type(value, expected):
                problems.append(_type_problem(f"properties.{field}", expected, value))
    for index in range(3):
        coordinate = _coordinate(feature, index)
        if not _is_missing(coordinate) and not _is_number(coordinate):
            problems.append(_type_problem(f"geometry.coordinates[{index}]", "number", coordinate))
    if not problems:
        return None
    return "wrong JSON type: " + "; ".join(problems)


def check_r011(feature: dict) -> str | None:
    """R011: `status`, `type` or `net` is missing."""
    properties = _properties(feature)
    missing = [name for name in ("status", "type", "net") if _is_blank(properties.get(name))]
    if not missing:
        return None
    return "missing required properties: " + ", ".join(missing)


def _cleaned(feature: dict) -> dict[str, Any]:
    """Build the ten silver values from a record that passed every rule."""
    properties = _properties(feature)
    coordinates = feature["geometry"]["coordinates"]
    depth = coordinates[2]
    magnitude = properties.get("mag")
    return {
        "event_id": feature["id"],
        "event_time": _timestamp(properties["time"]),
        "source_updated_at": _timestamp(properties["updated"]),
        "latitude": float(coordinates[1]),
        "longitude": float(coordinates[0]),
        "depth_km": None if depth is None else float(depth),
        "magnitude": None if magnitude is None else float(magnitude),
        "status": properties["status"],
        "event_type": properties["type"],
        "network": properties["net"],
    }


def validate_feature(feature: dict, now: datetime | None = None) -> ValidationResult:
    """Check every rule in code order and collect the reasons that failed."""
    if now is None:
        now = datetime.now(UTC)
    checks = (
        ("R001", check_r001(feature)),
        ("R002", check_r002(feature)),
        ("R003", check_r003(feature)),
        ("R004", check_r004(feature)),
        ("R005", check_r005(feature)),
        ("R006", check_r006(feature)),
        ("R007", check_r007(feature, now)),
        ("R008", check_r008(feature)),
        ("R009", check_r009(feature)),
        ("R010", check_r010(feature)),
        ("R011", check_r011(feature)),
    )
    failures = [RuleFailure(code, reason) for code, reason in checks if reason]
    if failures:
        return ValidationResult(failures, None)
    return ValidationResult([], _cleaned(feature))
