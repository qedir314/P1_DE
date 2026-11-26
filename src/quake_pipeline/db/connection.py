"""Open PostgreSQL connections, waiting for a database that is still starting."""

import logging
import math
import socket
import time

import psycopg

from quake_pipeline.config import get_settings
from quake_pipeline.errors import PipelineError

logger = logging.getLogger(__name__)

_INITIAL_DELAY_SECONDS = 0.5
_MAX_DELAY_SECONDS = 5.0
_ATTEMPT_TIMEOUT_SECONDS = 5
# libpq treats a connect_timeout below 2 seconds as 2 seconds.
_MIN_ATTEMPT_TIMEOUT_SECONDS = 2


def get_connection() -> psycopg.Connection:
    """Open a new autocommit UTC connection from the settings. The caller closes it."""
    settings = get_settings()
    return connect_with_retry(
        host=settings.postgres_host,
        port=settings.postgres_port,
        dbname=settings.postgres_db,
        user=settings.postgres_user,
        password=settings.postgres_password.get_secret_value(),
        timeout_seconds=settings.db_connect_timeout_seconds,
    )


def connect_with_retry(
    host: str, port: int, dbname: str, user: str, password: str, timeout_seconds: float
) -> psycopg.Connection:
    """Connect, retrying with growing waits until the database answers or the timeout passes.

    The waits are 0.5, 1, 2, 4, 5, 5, ... seconds, and the last one is cut to the time left.
    Inside one attempt libpq tries every address the host resolves to (two for localhost,
    IPv6 and IPv4), each with its own connect_timeout. So each address gets an equal share of
    the time left, 5 seconds at most and 2 at least (the libpq minimum). The function ends at
    most about 2 seconds per address after the deadline. Raises PipelineError when the time is
    up.
    """
    started = time.monotonic()
    deadline = started + timeout_seconds
    delay = _INITIAL_DELAY_SECONDS
    attempt = 0
    while True:
        attempt += 1
        logger.info(
            "Connecting to PostgreSQL at %s:%s, database %s, user %s (attempt %d)",
            host,
            port,
            dbname,
            user,
            attempt,
        )
        addresses = _address_count(host, port)
        remaining = deadline - time.monotonic()
        share = math.ceil(remaining / addresses)
        attempt_timeout = max(_MIN_ATTEMPT_TIMEOUT_SECONDS, min(_ATTEMPT_TIMEOUT_SECONDS, share))
        try:
            conn = psycopg.connect(
                host=host,
                port=port,
                dbname=dbname,
                user=user,
                password=password,
                autocommit=True,
                connect_timeout=attempt_timeout,
                options="-c timezone=UTC",
            )
        except psycopg.OperationalError as exc:
            error_text = _safe_error_text(exc, password)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                # Chain a masked copy, not the driver error itself: a logged traceback prints
                # the cause, and the original text could contain the password.
                raise PipelineError(
                    f"Could not connect to PostgreSQL at {host}:{port}, database {dbname}, "
                    f"user {user} after {attempt} attempts in {timeout_seconds} seconds "
                    f"(DB_CONNECT_TIMEOUT_SECONDS). Last error: {error_text}"
                ) from psycopg.OperationalError(error_text)
            wait = min(delay, remaining)
            # A message only: no stack trace while the database is still starting.
            logger.info("Database not ready: %s. Retrying in %.1f s", error_text, wait)
            time.sleep(wait)
            delay = min(delay * 2, _MAX_DELAY_SECONDS)
        else:
            elapsed = time.monotonic() - started
            logger.info("Connected to PostgreSQL after %d attempts in %.1f s", attempt, elapsed)
            return conn


def _address_count(host: str, port: int) -> int:
    """Count the addresses libpq will try for a host, or a comma-separated list of hosts."""
    count = 0
    for name in host.split(","):
        try:
            infos = socket.getaddrinfo(name.strip(), port, type=socket.SOCK_STREAM)
        except OSError:
            # Not resolvable yet, or a socket directory: libpq makes a single attempt.
            count += 1
            continue
        count += len({info[4][0] for info in infos})
    return max(count, 1)


def _safe_error_text(exc: Exception, password: str) -> str:
    """Return the driver error on one line, with the password masked."""
    text = " ".join(str(exc).split())
    if password:
        text = text.replace(password, "***")
    return text
