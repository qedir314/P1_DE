"""Ingest USGS features into bronze, resumably for backfills."""

import logging
import math
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import psycopg
from psycopg.types.json import Jsonb

from quake_pipeline.config import get_settings
from quake_pipeline.db.bulk import bulk_upsert
from quake_pipeline.ingestion.checkpoints import (
    ensure_checkpoints,
    mark_done,
    next_open_chunk,
    save_progress,
)
from quake_pipeline.ingestion.chunks import split_into_chunks
from quake_pipeline.ingestion.client import MAX_PAGE_SIZE, UsgsClient
from quake_pipeline.ingestion.drift import check_page
from quake_pipeline.ingestion.hashing import payload_hash

logger = logging.getLogger(__name__)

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


def _check_page_size(page_size: int) -> None:
    if not 1 <= page_size <= MAX_PAGE_SIZE:
        raise ValueError(f"page_size must be between 1 and {MAX_PAGE_SIZE}")


def run_backfill(
    conn: psycopg.Connection,
    run_id: UUID,
    window_start: datetime,
    window_end: datetime,
    fetch_page: Callable[..., dict[str, Any]],
    page_size: int,
    chunk_days: int,
    on_page: Callable[[dict], None] | None = None,
) -> dict[str, int]:
    """Walk the window's chunks, storing every page and its checkpoint together."""
    _check_page_size(page_size)
    chunks = split_into_chunks(window_start, window_end, chunk_days)
    ensure_checkpoints(conn, chunks, run_id)

    rows_fetched = 0
    rows_bronze = 0
    while True:
        checkpoint = next_open_chunk(conn, window_start, window_end)
        if checkpoint is None:
            break
        offset = checkpoint.next_offset
        if offset > 1:
            logger.info(
                "Chunk %s to %s: resuming at offset %s",
                checkpoint.chunk_start,
                checkpoint.chunk_end,
                offset,
            )
        else:
            logger.info(
                "Chunk %s to %s: starting at offset 1",
                checkpoint.chunk_start,
                checkpoint.chunk_end,
            )
        while True:
            page = fetch_page(checkpoint.chunk_start, checkpoint.chunk_end, page_size, offset, None)
            if on_page is not None:
                on_page(page)
            features = page["features"]
            with conn.transaction():
                inserted = store_page(conn, features, run_id)
                save_progress(
                    conn,
                    checkpoint.chunk_start,
                    checkpoint.chunk_end,
                    offset + len(features),
                    len(features),
                    run_id,
                )
                if len(features) < page_size:
                    mark_done(conn, checkpoint.chunk_start, checkpoint.chunk_end, run_id)
            rows_fetched += len(features)
            rows_bronze += inserted
            logger.info(
                "Chunk %s to %s page at offset %s: fetched %s, inserted %s",
                checkpoint.chunk_start,
                checkpoint.chunk_end,
                offset,
                len(features),
                inserted,
            )
            if len(features) < page_size:
                break
            offset += len(features)
    return {"rows_fetched": rows_fetched, "rows_bronze": rows_bronze}


def _read_watermark(conn: psycopg.Connection) -> datetime | None:
    row = conn.execute(
        "SELECT value FROM ops.watermarks WHERE name = %s", (WATERMARK_NAME,)
    ).fetchone()
    if row is None:
        return None
    return datetime.fromisoformat(row[0])


def _write_watermark(conn: psycopg.Connection, value: datetime) -> None:
    conn.execute(
        """
        INSERT INTO ops.watermarks (name, value, updated_at)
        VALUES (%s, %s, now())
        ON CONFLICT (name) DO UPDATE
        SET value = EXCLUDED.value, updated_at = EXCLUDED.updated_at
        """,
        (WATERMARK_NAME, value.isoformat()),
    )


def run_incremental(
    conn: psycopg.Connection,
    run_id: UUID,
    window_start: datetime,
    window_end: datetime,
    fetch_page: Callable[..., dict[str, Any]],
    page_size: int,
    on_page: Callable[[dict], None] | None = None,
) -> dict[str, int]:
    """Fetch everything revised since the watermark and store it page by page."""
    _check_page_size(page_size)
    watermark = _read_watermark(conn)
    updated_after = compute_updated_after(watermark, window_end)

    rows_fetched = 0
    rows_bronze = 0
    offset = 1
    while True:
        page = fetch_page(window_start, window_end, page_size, offset, updated_after)
        if on_page is not None:
            on_page(page)
        features = page["features"]
        last_page = len(features) < page_size
        with conn.transaction():
            inserted = store_page(conn, features, run_id)
            if last_page:
                _write_watermark(conn, window_end)
        rows_fetched += len(features)
        rows_bronze += inserted
        logger.info(
            "Incremental page at offset %s: fetched %s, inserted %s",
            offset,
            len(features),
            inserted,
        )
        if last_page:
            break
        offset += len(features)
    return {"rows_fetched": rows_fetched, "rows_bronze": rows_bronze}


def ingest(
    conn: psycopg.Connection,
    run_id: UUID,
    mode: str,
    window_start: datetime,
    window_end: datetime,
) -> dict[str, int]:
    """Run the ingest step for one pipeline run, with the client always closed."""
    if mode not in ("incremental", "backfill"):
        raise ValueError(f"Unknown ingest mode {mode!r}")
    settings = get_settings()

    def on_page(page: dict) -> None:
        check_page(conn, run_id, page)

    with UsgsClient.from_settings(settings) as client:
        if mode == "backfill":
            return run_backfill(
                conn,
                run_id,
                window_start,
                window_end,
                client.fetch_page,
                settings.usgs_page_size,
                settings.usgs_chunk_days,
                on_page=on_page,
            )
        return run_incremental(
            conn,
            run_id,
            window_start,
            window_end,
            client.fetch_page,
            settings.usgs_page_size,
            on_page=on_page,
        )
