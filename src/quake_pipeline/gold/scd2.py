"""Keep the version history of each earthquake in gold.dim_earthquake (SCD Type 2).

A new event gets its first version. When one of the tracked attributes of an event changes, its
current version is closed (valid_to = the new source_updated_at, is_current = false) and a new
current version is opened from that same timestamp, so the versions form a chain with no gaps.
Every statement is set-based SQL over silver; no rows travel through Python. Nothing here commits:
the work runs in its own transaction block, which becomes a savepoint inside load_gold's.
"""

import logging
from datetime import UTC, datetime
from uuid import UUID

import psycopg
from psycopg import sql

logger = logging.getLogger(__name__)

# A change in one of these opens a new version. url is not tracked: it is overwritten.
TRACKED_COLUMNS = ("title", "place", "region", "status", "alert", "tsunami")

# valid_to of every current version.
OPEN_VALID_TO = datetime(9999, 12, 31, tzinfo=UTC)

# The one expression that hashes the tracked columns of the silver row aliased s. Every statement
# below uses it, so the stored hash and the compared hash cannot differ. jsonb_build_array keeps
# NULL apart from an empty string and needs no separator between the values.
TRACKED_HASH_SQL = sql.SQL(
    "encode(sha256(convert_to("
    "jsonb_build_array(s.title, s.place, s.region, s.status, s.alert, s.tsunami)::text,"
    " 'UTF8')), 'hex')"
)

# Silver rows whose tracked values differ from the current version but that are not newer than it.
# They cannot be placed in the chain without rewriting it, so the load skips them and logs them.
_COUNT_LATE_VERSIONS = sql.SQL("""
    SELECT count(*)
    FROM silver.earthquakes AS s
    JOIN gold.dim_earthquake AS d ON d.event_id = s.event_id AND d.is_current
    WHERE (%(loaded_after)s::timestamptz IS NULL OR s.loaded_at > %(loaded_after)s)
      AND s.source_updated_at <= d.valid_from
      AND d.record_hash <> {hash}
""").format(hash=TRACKED_HASH_SQL)

_CLOSE_CHANGED_VERSIONS = sql.SQL("""
    UPDATE gold.dim_earthquake AS d
    SET valid_to = s.source_updated_at, is_current = false
    FROM silver.earthquakes AS s
    WHERE d.event_id = s.event_id AND d.is_current
      AND (%(loaded_after)s::timestamptz IS NULL OR s.loaded_at > %(loaded_after)s)
      AND s.source_updated_at > d.valid_from
      AND d.record_hash <> {hash}
""").format(hash=TRACKED_HASH_SQL)

_OPEN_NEW_VERSIONS = sql.SQL("""
    INSERT INTO gold.dim_earthquake
        (event_id, title, place, region, status, alert, tsunami, url,
         valid_from, valid_to, is_current, record_hash, run_id)
    SELECT s.event_id, s.title, s.place, s.region, s.status, s.alert, s.tsunami, s.url,
           s.source_updated_at, %(open_valid_to)s, true, {hash}, %(run_id)s
    FROM silver.earthquakes AS s
    WHERE (%(loaded_after)s::timestamptz IS NULL OR s.loaded_at > %(loaded_after)s)
      AND NOT EXISTS (SELECT 1 FROM gold.dim_earthquake AS d
                      WHERE d.event_id = s.event_id AND d.is_current)
""").format(hash=TRACKED_HASH_SQL)


# url is Type 1 inside this Type 2 dimension: a corrected link is not history, so every version of
# the event gets the new value and no version is opened.
_OVERWRITE_URL = """
    UPDATE gold.dim_earthquake AS d
    SET url = s.url
    FROM silver.earthquakes AS s
    WHERE d.event_id = s.event_id
      AND (%(loaded_after)s::timestamptz IS NULL OR s.loaded_at > %(loaded_after)s)
      AND d.url IS DISTINCT FROM s.url
"""


def _count_late_versions(conn: psycopg.Connection, loaded_after: datetime | None) -> int:
    """Count changed silver rows that are not newer than the current version."""
    return conn.execute(_COUNT_LATE_VERSIONS, {"loaded_after": loaded_after}).fetchone()[0]


def _close_changed_versions(conn: psycopg.Connection, loaded_after: datetime | None) -> int:
    """Close the current version of every event whose tracked attributes changed."""
    return conn.execute(_CLOSE_CHANGED_VERSIONS, {"loaded_after": loaded_after}).rowcount


def _open_new_versions(
    conn: psycopg.Connection, run_id: UUID, loaded_after: datetime | None
) -> int:
    """Open a current version for every event in scope that has none: new or just closed."""
    params = {"loaded_after": loaded_after, "run_id": run_id, "open_valid_to": OPEN_VALID_TO}
    return conn.execute(_OPEN_NEW_VERSIONS, params).rowcount


def _overwrite_url(conn: psycopg.Connection, loaded_after: datetime | None) -> int:
    """Copy a changed url onto every version of the event."""
    return conn.execute(_OVERWRITE_URL, {"loaded_after": loaded_after}).rowcount


def load_dim_earthquake(
    conn: psycopg.Connection, run_id: UUID, loaded_after: datetime | None = None
) -> int:
    """Apply the SCD2 changes from silver; return how many versions were opened now."""
    with conn.transaction():
        late = _count_late_versions(conn, loaded_after)
        if late:
            logger.warning(
                "dim_earthquake: skipped %s silver rows that are not newer than the current version",
                late,
            )
        closed = _close_changed_versions(conn, loaded_after)
        opened = _open_new_versions(conn, run_id, loaded_after)
        urls = _overwrite_url(conn, loaded_after)
    logger.info(
        "dim_earthquake: %s versions closed, %s versions opened, %s urls overwritten",
        closed,
        opened,
        urls,
    )
    return opened
