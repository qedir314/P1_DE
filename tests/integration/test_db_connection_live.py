import socket
from datetime import timedelta

import psycopg
import pytest

from quake_pipeline.config import get_settings
from quake_pipeline.db.connection import connect_with_retry, get_connection
from quake_pipeline.errors import PipelineError

pytestmark = pytest.mark.integration


@pytest.fixture
def short_timeout(monkeypatch):
    """Fail in 5 seconds instead of 60 when the database is not reachable."""
    monkeypatch.setenv("DB_CONNECT_TIMEOUT_SECONDS", "5")
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def test_get_connection_is_utc_and_autocommit(short_timeout):
    with get_connection() as conn:
        assert conn.execute("SELECT 1").fetchone()[0] == 1
        assert conn.execute("SHOW TimeZone").fetchone()[0] == "UTC"
        assert conn.autocommit is True
        now = conn.execute("SELECT now()").fetchone()[0]
        assert now.utcoffset() == timedelta(0)


def test_each_call_opens_a_new_connection(short_timeout):
    with get_connection() as first, get_connection() as second:
        first_pid = first.execute("SELECT pg_backend_pid()").fetchone()[0]
        second_pid = second.execute("SELECT pg_backend_pid()").fetchone()[0]

    assert first_pid != second_pid


def test_real_driver_error_is_retried_until_timeout():
    with pytest.raises(PipelineError) as error:
        connect_with_retry(
            host="127.0.0.1",
            port=free_port(),
            dbname="quakes_test",
            user="nobody",
            password="not-used",  # pragma: allowlist secret
            timeout_seconds=1,
        )

    assert isinstance(error.value.__cause__, psycopg.OperationalError)
