"""Ingest USGS features into bronze, resumably for backfills."""

import math
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import psycopg
from psycopg.types.json import Jsonb

from quake_pipeline.db.bulk import bulk_upsert
from quake_pipeline.ingestion.hashing import payload_hash

BRONZE_TABLE = "bronze.earthquakes_raw"
BRONZE_COLUMNS = ["event_id", "source_updated_at", "payload", "payload_hash", "run_id"]
WATERMARK_NAME = "incremental_updated_after"
OVERLAP = timedelta(minutes=10)
FIRST_RUN_LOOKBACK = timedelta(days=30)


def _timestamp(value: Any) -> datetime | None:
    """Convert USGS milliseconds to UTC, or None when they are unusable."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if value < 0 or not math.isfinite(value):
        return None
    try:
        return datetime.fromtimestamp(value / 1000, tz=UTC)
    except (OverflowError, OSError, ValueError):
        return None


def feature_to_row(feature: Any, run_id: UUID) -> tuple:
    """Return the bronze column values for one feature, without raising."""
    event_id = None
    source_updated_at = None
    if isinstance(feature, dict):
        raw_id = feature.get("id")
        if isinstance(raw_id, str) and raw_id:
            event_id = raw_id
        properties = feature.get("properties")
        if isinstance(properties, dict):
            source_updated_at = _timestamp(properties.get("updated"))
    return (event_id, source_updated_at, Jsonb(feature), payload_hash(feature), run_id)


def compute_updated_after(watermark: datetime | None, now: datetime) -> datetime:
    """Return the updatedafter to request: watermark minus overlap, or a 30-day lookback."""
    if watermark is None:
        return now - FIRST_RUN_LOOKBACK
    return watermark - OVERLAP


def store_page(conn: psycopg.Connection, features: list, run_id: UUID) -> int:
    """Insert one page of features into bronze; the caller's transaction commits it."""
    if not features:
        return 0
    rows = [feature_to_row(feature, run_id) for feature in features]
    return bulk_upsert(conn, BRONZE_TABLE, BRONZE_COLUMNS, rows, ["payload_hash"])
