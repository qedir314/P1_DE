"""Build silver from bronze: validate, stage, then publish the newest versions."""

import hashlib
from datetime import datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

from quake_pipeline.ingestion.hashing import canonical_json

WATERMARK_NAME = "silver_last_bronze_id"
BATCH_SIZE = 5000

BUSINESS_COLUMNS = [
    "event_id",
    "event_time",
    "source_updated_at",
    "latitude",
    "longitude",
    "depth_km",
    "magnitude",
    "mag_type",
    "place",
    "region",
    "event_type",
    "status",
    "network",
    "alert",
    "tsunami",
    "significance",
    "felt_reports",
    "cdi",
    "mmi",
    "station_count",
    "azimuthal_gap",
    "min_station_distance",
    "rms",
    "title",
    "url",
]
HASH_COLUMNS = [column for column in BUSINESS_COLUMNS if column != "source_updated_at"]
STAGE_COLUMNS = [*BUSINESS_COLUMNS, "record_hash", "bronze_id", "run_id"]
QUARANTINE_COLUMNS = ["bronze_id", "event_id", "rule_code", "reason", "payload", "run_id"]


def to_numeric_2dp(value: int | float | None) -> Decimal | None:
    """Round a number to the two decimals a NUMERIC(4,2) column stores."""
    if value is None:
        return None
    return Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def derive_region(place: str | None) -> str:
    """Return the text after the last ", " in place, or Unknown when there is none."""
    if place is None:
        return "Unknown"
    _, separator, region = place.rpartition(", ")
    if not separator or not region.strip():
        return "Unknown"
    return region.strip()


def _as_int(value: Any) -> int | None:
    return None if value is None else int(value)


def _as_float(value: Any) -> float | None:
    return None if value is None else float(value)


def to_silver_row(feature: dict, cleaned: dict) -> dict:
    """Combine the validated values with the remaining contract columns."""
    properties = feature.get("properties") or {}
    place = properties.get("place")
    mag_type = properties.get("magType")
    return {
        "event_id": cleaned["event_id"],
        "event_time": cleaned["event_time"],
        "source_updated_at": cleaned["source_updated_at"],
        "latitude": cleaned["latitude"],
        "longitude": cleaned["longitude"],
        "depth_km": cleaned["depth_km"],
        "magnitude": to_numeric_2dp(cleaned["magnitude"]),
        "mag_type": mag_type.lower() if isinstance(mag_type, str) else None,
        "place": place,
        "region": derive_region(place),
        "event_type": cleaned["event_type"],
        "status": cleaned["status"],
        "network": cleaned["network"],
        "alert": properties.get("alert"),
        "tsunami": properties.get("tsunami") == 1,
        "significance": _as_int(properties.get("sig")),
        "felt_reports": _as_int(properties.get("felt")),
        "cdi": to_numeric_2dp(properties.get("cdi")),
        "mmi": to_numeric_2dp(properties.get("mmi")),
        "station_count": _as_int(properties.get("nst")),
        "azimuthal_gap": _as_float(properties.get("gap")),
        "min_station_distance": _as_float(properties.get("dmin")),
        "rms": _as_float(properties.get("rms")),
        "title": properties.get("title"),
        "url": properties.get("url"),
    }


def compute_record_hash(row: dict) -> str:
    """Hash the business columns that silver stores, ignoring source_updated_at."""
    values = {}
    for column in HASH_COLUMNS:
        value = row[column]
        if isinstance(value, datetime):
            value = value.isoformat()
        elif isinstance(value, Decimal):
            value = str(value)
        values[column] = value
    return hashlib.sha256(canonical_json(values).encode("utf-8")).hexdigest()
