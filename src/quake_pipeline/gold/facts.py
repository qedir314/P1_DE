"""Load gold from silver: the gold step of a pipeline run.

load_gold takes the silver rows that changed since the previous gold load (loaded_at above the
watermark gold_last_silver_loaded_at) and, in one transaction, loads the Type 1 dimensions, applies
the SCD2 changes to dim_earthquake, upserts fact_earthquake (one row per earthquake event) and moves
the watermark. Every statement is set-based and reads silver in the database; no rows travel
through Python.

fact_earthquake is partitioned by the year of event_time (migration 011), so its primary key is
(event_id, event_time). gold.fact_event_time (migration 012) keeps one allowed event_time per
event_id, and the fact's foreign key to it makes the database reject a second row for an event.
An event whose event_time was revised is deleted at its old time first, then its time is updated.
"""

import logging
from datetime import datetime
from uuid import UUID

import psycopg

from quake_pipeline.gold.dims import UNKNOWN_MAG_TYPE, load_type1_dims
from quake_pipeline.gold.scd2 import load_dim_earthquake

logger = logging.getLogger(__name__)

WATERMARK_NAME = "gold_last_silver_loaded_at"

# The LEFT JOINs make a missing dimension row fail the load (the key columns are NOT NULL) instead
# of silently dropping the event, as an inner join would. The WHERE of DO UPDATE leaves a row whose
# business values are all equal untouched, so its run_id and loaded_at stay as they were.
# IS DISTINCT FROM treats two NULLs as equal, where <> would give NULL.
_UPSERT_FACTS = """
    INSERT INTO gold.fact_earthquake AS f (
        event_id, earthquake_key, date_key, network_key, mag_type_key, event_type_key,
        event_time, latitude, longitude, depth_km, magnitude, significance, felt_reports,
        station_count, cdi, mmi, azimuthal_gap, rms, source_updated_at, run_id, loaded_at
    )
    SELECT s.event_id, de.earthquake_key, dd.date_key, dn.network_key, mt.mag_type_key,
           et.event_type_key, s.event_time, s.latitude, s.longitude, s.depth_km, s.magnitude,
           s.significance, s.felt_reports, s.station_count, s.cdi, s.mmi, s.azimuthal_gap, s.rms,
           s.source_updated_at, %(run_id)s, now()
    FROM silver.earthquakes AS s
    LEFT JOIN gold.dim_earthquake AS de ON de.event_id = s.event_id AND de.is_current
    LEFT JOIN gold.dim_date AS dd ON dd.full_date = (s.event_time AT TIME ZONE 'UTC')::date
    LEFT JOIN gold.dim_network AS dn ON dn.network_code = s.network
    LEFT JOIN gold.dim_magnitude_type AS mt ON mt.mag_type = COALESCE(s.mag_type, %(unknown)s)
    LEFT JOIN gold.dim_event_type AS et ON et.event_type = s.event_type
    WHERE %(loaded_after)s::timestamptz IS NULL OR s.loaded_at > %(loaded_after)s
    ON CONFLICT (event_id, event_time) DO UPDATE SET
        earthquake_key = EXCLUDED.earthquake_key,
        date_key = EXCLUDED.date_key,
        network_key = EXCLUDED.network_key,
        mag_type_key = EXCLUDED.mag_type_key,
        event_type_key = EXCLUDED.event_type_key,
        latitude = EXCLUDED.latitude,
        longitude = EXCLUDED.longitude,
        depth_km = EXCLUDED.depth_km,
        magnitude = EXCLUDED.magnitude,
        significance = EXCLUDED.significance,
        felt_reports = EXCLUDED.felt_reports,
        station_count = EXCLUDED.station_count,
        cdi = EXCLUDED.cdi,
        mmi = EXCLUDED.mmi,
        azimuthal_gap = EXCLUDED.azimuthal_gap,
        rms = EXCLUDED.rms,
        source_updated_at = EXCLUDED.source_updated_at,
        run_id = EXCLUDED.run_id,
        loaded_at = EXCLUDED.loaded_at
    WHERE (f.earthquake_key, f.date_key, f.network_key, f.mag_type_key, f.event_type_key,
           f.latitude, f.longitude, f.depth_km, f.magnitude, f.significance,
           f.felt_reports, f.station_count, f.cdi, f.mmi, f.azimuthal_gap, f.rms,
           f.source_updated_at)
          IS DISTINCT FROM
          (EXCLUDED.earthquake_key, EXCLUDED.date_key, EXCLUDED.network_key,
           EXCLUDED.mag_type_key, EXCLUDED.event_type_key,
           EXCLUDED.latitude, EXCLUDED.longitude, EXCLUDED.depth_km, EXCLUDED.magnitude,
           EXCLUDED.significance, EXCLUDED.felt_reports, EXCLUDED.station_count, EXCLUDED.cdi,
           EXCLUDED.mmi, EXCLUDED.azimuthal_gap, EXCLUDED.rms, EXCLUDED.source_updated_at)
"""

# An event whose event_time was revised has its old row under another primary key, maybe in
# another partition. Deleting it first keeps one fact row per event_id; the upsert then inserts
# the row at its new time.
_DELETE_MOVED_FACTS = """
    DELETE FROM gold.fact_earthquake AS f
    USING silver.earthquakes AS s
    WHERE f.event_id = s.event_id
      AND f.event_time <> s.event_time
      AND (%(loaded_after)s::timestamptz IS NULL OR s.loaded_at > %(loaded_after)s)
"""

# gold.fact_event_time holds the one allowed event_time per event (migration 012); the fact's
# foreign key points to it. A moved event's old fact row is already deleted, so its time can change.
_UPSERT_EVENT_TIMES = """
    INSERT INTO gold.fact_event_time AS t (event_id, event_time)
    SELECT s.event_id, s.event_time
    FROM silver.earthquakes AS s
    WHERE %(loaded_after)s::timestamptz IS NULL OR s.loaded_at > %(loaded_after)s
    ON CONFLICT (event_id) DO UPDATE SET event_time = EXCLUDED.event_time
    WHERE t.event_time IS DISTINCT FROM EXCLUDED.event_time
"""


def upsert_facts(
    conn: psycopg.Connection, run_id: UUID, loaded_after: datetime | None = None
) -> int:
    """Insert or update the fact row of every silver event in scope; return rows changed.

    A moved event counts once: its old row is deleted and its new row inserted.
    """
    params = {"run_id": run_id, "loaded_after": loaded_after, "unknown": UNKNOWN_MAG_TYPE}
    moved = conn.execute(_DELETE_MOVED_FACTS, params).rowcount
    conn.execute(_UPSERT_EVENT_TIMES, params)
    rows = conn.execute(_UPSERT_FACTS, params).rowcount
    logger.debug("fact_earthquake: %s rows inserted or changed, %s moved", rows, moved)
    return rows


def _read_watermark(conn: psycopg.Connection) -> datetime | None:
    """Return the loaded_at of the newest silver row the previous gold load processed."""
    row = conn.execute(
        "SELECT value FROM ops.watermarks WHERE name = %s", (WATERMARK_NAME,)
    ).fetchone()
    return None if row is None else datetime.fromisoformat(row[0])


def _max_silver_loaded_at(
    conn: psycopg.Connection, loaded_after: datetime | None
) -> datetime | None:
    """Return the largest loaded_at of the silver rows in scope, or None when there are none."""
    return conn.execute(
        """
        SELECT max(s.loaded_at)
        FROM silver.earthquakes AS s
        WHERE %(loaded_after)s::timestamptz IS NULL OR s.loaded_at > %(loaded_after)s
        """,
        {"loaded_after": loaded_after},
    ).fetchone()[0]


def _write_watermark(conn: psycopg.Connection, value: datetime) -> None:
    """Store the new gold watermark; the caller's transaction commits it with the data."""
    conn.execute(
        """
        INSERT INTO ops.watermarks (name, value, updated_at)
        VALUES (%s, %s, now())
        ON CONFLICT (name) DO UPDATE
        SET value = EXCLUDED.value, updated_at = EXCLUDED.updated_at
        """,
        (WATERMARK_NAME, value.isoformat()),
    )


def load_gold(conn: psycopg.Connection, run_id: UUID) -> dict[str, int]:
    """Load the changed silver rows into gold in one transaction; return the run metrics.

    Reading the old watermark first and using it for every step is safe because the CLI run lock
    allows only one run at a time, and in a run silver is published before gold is loaded.
    """
    with conn.transaction():
        loaded_after = _read_watermark(conn)
        new_watermark = _max_silver_loaded_at(conn, loaded_after)
        if new_watermark is None:
            logger.info("Gold load found no silver rows after %s", loaded_after)
            return {"rows_gold": 0, "scd2_versions_opened": 0}

        dims = load_type1_dims(conn, loaded_after)
        versions = load_dim_earthquake(conn, run_id, loaded_after)
        rows = upsert_facts(conn, run_id, loaded_after)
        _write_watermark(conn, new_watermark)

    logger.info(
        "Gold load: type 1 dimensions %s, %s SCD2 versions opened, %s fact rows; watermark %s -> %s",
        dims,
        versions,
        rows,
        loaded_after,
        new_watermark,
    )
    return {"rows_gold": rows, "scd2_versions_opened": versions}
