"""Load gold.fact_earthquake from silver: one row per earthquake event.

The fact row of an event is inserted once and updated when the event changes, with all five
dimension keys looked up in the same statement. The statement is set-based and reads silver in the
database; no rows travel through Python.
"""

import logging
from datetime import datetime
from uuid import UUID

import psycopg

from quake_pipeline.gold.dims import UNKNOWN_MAG_TYPE

logger = logging.getLogger(__name__)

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
    ON CONFLICT (event_id) DO UPDATE SET
        earthquake_key = EXCLUDED.earthquake_key,
        date_key = EXCLUDED.date_key,
        network_key = EXCLUDED.network_key,
        mag_type_key = EXCLUDED.mag_type_key,
        event_type_key = EXCLUDED.event_type_key,
        event_time = EXCLUDED.event_time,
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
           f.event_time, f.latitude, f.longitude, f.depth_km, f.magnitude, f.significance,
           f.felt_reports, f.station_count, f.cdi, f.mmi, f.azimuthal_gap, f.rms,
           f.source_updated_at)
          IS DISTINCT FROM
          (EXCLUDED.earthquake_key, EXCLUDED.date_key, EXCLUDED.network_key,
           EXCLUDED.mag_type_key, EXCLUDED.event_type_key, EXCLUDED.event_time,
           EXCLUDED.latitude, EXCLUDED.longitude, EXCLUDED.depth_km, EXCLUDED.magnitude,
           EXCLUDED.significance, EXCLUDED.felt_reports, EXCLUDED.station_count, EXCLUDED.cdi,
           EXCLUDED.mmi, EXCLUDED.azimuthal_gap, EXCLUDED.rms, EXCLUDED.source_updated_at)
"""


def upsert_facts(
    conn: psycopg.Connection, run_id: UUID, loaded_after: datetime | None = None
) -> int:
    """Insert or update the fact row of every silver event in scope; return rows changed."""
    params = {"run_id": run_id, "loaded_after": loaded_after, "unknown": UNKNOWN_MAG_TYPE}
    rows = conn.execute(_UPSERT_FACTS, params).rowcount
    logger.debug("fact_earthquake: %s rows inserted or changed", rows)
    return rows
