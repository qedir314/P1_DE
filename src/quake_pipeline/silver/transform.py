"""Build silver from bronze: validate, stage, then publish the newest versions."""

import hashlib
import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Any
from uuid import UUID

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

from quake_pipeline.config import get_settings
from quake_pipeline.db.bulk import bulk_upsert
from quake_pipeline.errors import QualityGateError
from quake_pipeline.ingestion.hashing import canonical_json
from quake_pipeline.quality.gate import check_quality_gate
from quake_pipeline.quality.rules import validate_feature

logger = logging.getLogger(__name__)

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


@dataclass(frozen=True)
class StageResult:
    """What one staging pass read and produced."""

    rows_validated: int
    rows_quarantined: int
    last_bronze_id: int


def read_watermark(conn: psycopg.Connection) -> int:
    """Return the last processed bronze_id, or 0 when no build ran yet."""
    row = conn.execute(
        "SELECT value FROM ops.watermarks WHERE name = %s", (WATERMARK_NAME,)
    ).fetchone()
    if row is None:
        return 0
    return int(row[0])


def write_watermark(conn: psycopg.Connection, bronze_id: int) -> None:
    """Store the last processed bronze_id; the caller owns the transaction."""
    conn.execute(
        """
        INSERT INTO ops.watermarks (name, value, updated_at)
        VALUES (%s, %s, now())
        ON CONFLICT (name) DO UPDATE
        SET value = EXCLUDED.value, updated_at = EXCLUDED.updated_at
        """,
        (WATERMARK_NAME, str(bronze_id)),
    )


def _stage_row(row: dict, bronze_id: int, run_id: UUID) -> tuple:
    return (
        *(row[column] for column in BUSINESS_COLUMNS),
        compute_record_hash(row),
        bronze_id,
        run_id,
    )


def stage_bronze(
    conn: psycopg.Connection,
    run_id: UUID,
    after_bronze_id: int,
    now: datetime,
    batch_size: int = BATCH_SIZE,
) -> StageResult:
    """Validate new bronze rows in batches, staging valid ones and quarantining the rest."""
    rows_validated = 0
    rows_quarantined = 0
    last_bronze_id = after_bronze_id

    with conn.transaction():
        conn.execute("TRUNCATE silver.earthquakes_stage")

    while True:
        batch = conn.execute(
            """
            SELECT bronze_id, event_id, payload
            FROM bronze.earthquakes_raw
            WHERE bronze_id > %s
            ORDER BY bronze_id
            LIMIT %s
            """,
            (last_bronze_id, batch_size),
        ).fetchall()
        if not batch:
            break

        stage_rows: list[tuple] = []
        quarantine_rows: list[tuple] = []
        for bronze_id, event_id, payload in batch:
            result = validate_feature(payload, now)
            if result.is_valid:
                stage_rows.append(
                    _stage_row(to_silver_row(payload, result.cleaned), bronze_id, run_id)
                )
            else:
                rows_quarantined += 1
                for failure in result.failures:
                    quarantine_rows.append(
                        (
                            bronze_id,
                            event_id,
                            failure.rule_code,
                            failure.reason,
                            Jsonb(payload),
                            run_id,
                        )
                    )
            rows_validated += 1
            last_bronze_id = bronze_id

        with conn.transaction():
            if stage_rows:
                bulk_upsert(
                    conn, "silver.earthquakes_stage", STAGE_COLUMNS, stage_rows, ["bronze_id"]
                )
            if quarantine_rows:
                bulk_upsert(
                    conn,
                    "silver.quarantine",
                    QUARANTINE_COLUMNS,
                    quarantine_rows,
                    ["bronze_id", "rule_code"],
                )
        logger.debug(
            "Staged batch up to bronze_id %s: %s valid, %s quarantined",
            last_bronze_id,
            len(stage_rows),
            len(quarantine_rows),
        )

    return StageResult(rows_validated, rows_quarantined, last_bronze_id)


def publish_stage(conn: psycopg.Connection, last_bronze_id: int) -> int:
    """Publish the newest staged version of each event and advance the watermark."""
    published_columns = [*BUSINESS_COLUMNS, "record_hash", "bronze_id", "run_id", "loaded_at"]
    insert_list = sql.SQL(", ").join(sql.Identifier(column) for column in published_columns)
    business_list = sql.SQL(", ").join(sql.Identifier(column) for column in BUSINESS_COLUMNS)
    assignments = sql.SQL(", ").join(
        sql.SQL("{} = EXCLUDED.{}").format(sql.Identifier(column), sql.Identifier(column))
        for column in published_columns
        if column != "event_id"
    )
    statement = sql.SQL(
        """
        INSERT INTO silver.earthquakes ({})
        SELECT DISTINCT ON (event_id) {}, record_hash, bronze_id, run_id, now()
        FROM silver.earthquakes_stage
        ORDER BY event_id, source_updated_at DESC, bronze_id DESC
        ON CONFLICT (event_id) DO UPDATE SET {}
        WHERE EXCLUDED.source_updated_at > silver.earthquakes.source_updated_at
          AND EXCLUDED.record_hash <> silver.earthquakes.record_hash
        """
    ).format(insert_list, business_list, assignments)

    with conn.transaction():
        rows = conn.execute(statement).rowcount
        write_watermark(conn, last_bronze_id)
    logger.debug("Published %s silver rows", rows)
    return rows


def reconcile_bronze(conn: psycopg.Connection) -> dict[str, int]:
    """Count where every processed bronze row ended up; unaccounted must stay 0."""
    watermark = read_watermark(conn)
    row = conn.execute(
        """
        SELECT count(*) AS bronze_rows,
               count(*) FILTER (WHERE s.bronze_id IS NOT NULL) AS silver_accepted,
               count(*) FILTER (WHERE q.bronze_id IS NOT NULL) AS quarantined,
               count(*) FILTER (WHERE s.bronze_id IS NULL AND q.bronze_id IS NULL
                                  AND e.event_id IS NOT NULL) AS superseded,
               count(*) FILTER (WHERE s.bronze_id IS NULL AND q.bronze_id IS NULL
                                  AND e.event_id IS NULL) AS unaccounted
        FROM bronze.earthquakes_raw b
        LEFT JOIN silver.earthquakes s ON s.bronze_id = b.bronze_id
        LEFT JOIN (SELECT DISTINCT bronze_id FROM silver.quarantine) q ON q.bronze_id = b.bronze_id
        LEFT JOIN silver.earthquakes e ON e.event_id = b.event_id
        WHERE b.bronze_id <= %s
        """,
        (watermark,),
    ).fetchone()
    keys = ("bronze_rows", "silver_accepted", "quarantined", "superseded", "unaccounted")
    counts = dict(zip(keys, row, strict=True))
    logger.debug("Reconciled bronze rows: %s", counts)
    return counts


def run_silver_build(
    conn: psycopg.Connection, run_id: UUID, max_invalid_ratio: float
) -> dict[str, int]:
    """Validate, gate, then publish silver; a failed gate leaves silver untouched."""
    now = datetime.now(UTC)
    watermark = read_watermark(conn)
    logger.info("Silver build starting after bronze_id %s", watermark)

    staged = stage_bronze(conn, run_id, watermark, now)
    if staged.rows_validated == 0:
        logger.info("Silver build found no new bronze rows")
        return {"rows_validated": 0, "rows_quarantined": 0, "rows_silver": 0}

    try:
        ratio = check_quality_gate(
            staged.rows_validated, staged.rows_quarantined, max_invalid_ratio
        )
    except QualityGateError as error:
        logger.warning(
            "Quality gate failed: %s of %s bronze rows invalid (ratio %.4f above threshold %.4f)",
            staged.rows_quarantined,
            staged.rows_validated,
            error.invalid_ratio,
            error.threshold,
        )
        raise
    logger.info("Quality gate passed with invalid ratio %.4f", ratio)

    rows_silver = publish_stage(conn, staged.last_bronze_id)
    logger.info(
        "Silver build validated %s rows, quarantined %s, published %s",
        staged.rows_validated,
        staged.rows_quarantined,
        rows_silver,
    )
    return {
        "rows_validated": staged.rows_validated,
        "rows_quarantined": staged.rows_quarantined,
        "rows_silver": rows_silver,
    }


def build_silver(conn: psycopg.Connection, run_id: UUID) -> dict[str, int]:
    """Run the silver build with the configured gate; raises QualityGateError."""
    settings = get_settings()
    return run_silver_build(conn, run_id, settings.quality_max_invalid_ratio)
