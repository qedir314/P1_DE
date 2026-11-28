"""Copy new network codes, magnitude types and event types from silver into gold.

The three dimensions are Type 1: a new value gets a new row, and nothing is versioned. Each load
is one `INSERT ... SELECT DISTINCT ... ON CONFLICT DO NOTHING` on the natural key, so running it
again adds nothing. No function here commits or opens a transaction: `load_gold` calls them inside
its own transaction, together with the SCD2 and fact loads.
"""

import logging
from datetime import datetime

import psycopg

logger = logging.getLogger(__name__)

# The fact needs a magnitude type key for every event, also when silver has no magType.
UNKNOWN_MAG_TYPE = "unknown"

# In every WHERE below, loaded_after None means "every silver row" and a datetime means
# "only silver rows loaded after it".

_INSERT_NETWORKS = """
    INSERT INTO gold.dim_network (network_code)
    SELECT DISTINCT s.network
    FROM silver.earthquakes AS s
    WHERE %(loaded_after)s::timestamptz IS NULL OR s.loaded_at > %(loaded_after)s
    ON CONFLICT (network_code) DO NOTHING
"""

_INSERT_EVENT_TYPES = """
    INSERT INTO gold.dim_event_type (event_type)
    SELECT DISTINCT s.event_type
    FROM silver.earthquakes AS s
    WHERE %(loaded_after)s::timestamptz IS NULL OR s.loaded_at > %(loaded_after)s
    ON CONFLICT (event_type) DO NOTHING
"""

_INSERT_UNKNOWN_MAG_TYPE = """
    INSERT INTO gold.dim_magnitude_type (mag_type)
    VALUES (%(unknown)s)
    ON CONFLICT (mag_type) DO NOTHING
"""

_INSERT_MAG_TYPES = """
    INSERT INTO gold.dim_magnitude_type (mag_type)
    SELECT DISTINCT COALESCE(s.mag_type, %(unknown)s)
    FROM silver.earthquakes AS s
    WHERE %(loaded_after)s::timestamptz IS NULL OR s.loaded_at > %(loaded_after)s
    ON CONFLICT (mag_type) DO NOTHING
"""


def load_dim_network(conn: psycopg.Connection, loaded_after: datetime | None = None) -> int:
    """Insert network codes not yet in gold; return how many rows were inserted."""
    inserted = conn.execute(_INSERT_NETWORKS, {"loaded_after": loaded_after}).rowcount
    logger.debug("dim_network: %s new rows", inserted)
    return inserted


def load_dim_event_type(conn: psycopg.Connection, loaded_after: datetime | None = None) -> int:
    """Insert event types not yet in gold; return how many rows were inserted."""
    inserted = conn.execute(_INSERT_EVENT_TYPES, {"loaded_after": loaded_after}).rowcount
    logger.debug("dim_event_type: %s new rows", inserted)
    return inserted


def load_dim_magnitude_type(conn: psycopg.Connection, loaded_after: datetime | None = None) -> int:
    """Insert the unknown row and new magnitude types; NULL in silver maps to unknown."""
    params = {"loaded_after": loaded_after, "unknown": UNKNOWN_MAG_TYPE}
    inserted = conn.execute(_INSERT_UNKNOWN_MAG_TYPE, params).rowcount
    inserted += conn.execute(_INSERT_MAG_TYPES, params).rowcount
    logger.debug("dim_magnitude_type: %s new rows", inserted)
    return inserted


def load_type1_dims(
    conn: psycopg.Connection, loaded_after: datetime | None = None
) -> dict[str, int]:
    """Load the three Type 1 dimensions; the caller owns the transaction."""
    counts = {
        "dim_network": load_dim_network(conn, loaded_after),
        "dim_magnitude_type": load_dim_magnitude_type(conn, loaded_after),
        "dim_event_type": load_dim_event_type(conn, loaded_after),
    }
    logger.info(
        "Type 1 dimensions: %s networks, %s magnitude types, %s event types inserted",
        counts["dim_network"],
        counts["dim_magnitude_type"],
        counts["dim_event_type"],
    )
    return counts
