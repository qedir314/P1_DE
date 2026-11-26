import logging
import traceback

import psycopg
import pytest

from quake_pipeline.config import get_settings
from quake_pipeline.db import connection
from quake_pipeline.errors import PipelineError

ARGS = {
    "host": "db.example",
    "port": 5432,
    "dbname": "quakes",
    "user": "quake",
    "password": "pw",  # pragma: allowlist secret
}


class FakeDriver:
    """Fake clock, sleep and connect: time moves only when the code sleeps or an attempt hangs."""

    def __init__(self):
        self.now = 1000.0
        self.waits = []
        self.connect_calls = []
        self.connect_times = []
        self.outcomes = []
        # True: every attempt uses its whole connect_timeout, like a server that never answers.
        self.hang = False
        # How many addresses the host resolves to; libpq waits connect_timeout for each one.
        self.addresses = 1
        # Real sleeps wake up a little late; this adds that delay to every sleep.
        self.late_by = 0.0

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.waits.append(seconds)
        self.now += seconds + self.late_by

    def connect(self, **kwargs):
        # Outcomes are used in order, and the last one repeats.
        self.connect_calls.append(kwargs)
        self.connect_times.append(self.now)
        if self.hang:
            self.now += kwargs["connect_timeout"] * self.addresses
        outcome = self.outcomes.pop(0) if len(self.outcomes) > 1 else self.outcomes[0]
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


@pytest.fixture
def driver(monkeypatch):
    fake = FakeDriver()
    monkeypatch.setattr(connection, "time", fake)
    monkeypatch.setattr(connection.psycopg, "connect", fake.connect)
    # No real name lookup in unit tests.
    monkeypatch.setattr(connection, "_address_count", lambda host, port: fake.addresses)
    return fake


def failure(text="connection refused"):
    return psycopg.OperationalError(text)


def test_returns_connection_after_two_failures(driver):
    conn = object()
    driver.outcomes = [failure(), failure(), conn]

    assert connection.connect_with_retry(**ARGS, timeout_seconds=60) is conn
    assert len(driver.connect_calls) == 3
    assert len(driver.waits) == 2


def test_waits_double_and_are_capped(driver):
    driver.outcomes = [failure()] * 6 + [object()]

    connection.connect_with_retry(**ARGS, timeout_seconds=60)

    assert driver.waits == [0.5, 1, 2, 4, 5, 5]


def test_last_wait_ends_at_the_deadline_without_a_new_attempt(driver):
    driver.outcomes = [failure()]

    with pytest.raises(PipelineError):
        connection.connect_with_retry(**ARGS, timeout_seconds=3)

    assert driver.waits == [0.5, 1, 1.5]
    assert len(driver.connect_calls) == 3
    assert driver.now - 1000.0 == 3


def test_no_attempt_starts_after_a_late_wake_up(driver):
    driver.late_by = 0.01
    driver.outcomes = [failure(), failure(), object()]

    # Attempts at 0.00 and 0.51 s; the last wait wakes at 1.01 s, after the 1-second deadline.
    with pytest.raises(PipelineError):
        connection.connect_with_retry(**ARGS, timeout_seconds=1)

    assert len(driver.connect_calls) == 2


def test_slow_address_lookup_does_not_start_a_late_attempt(driver, monkeypatch):
    lookups = []

    def slow_lookup(host, port):
        # Instant the first time, 0.6 s on every later lookup.
        driver.now += 0.6 if lookups else 0.0
        lookups.append(host)
        return 1

    monkeypatch.setattr(connection, "_address_count", slow_lookup)
    driver.outcomes = [failure(), failure(), object()]

    with pytest.raises(PipelineError):
        connection.connect_with_retry(**ARGS, timeout_seconds=1)

    assert len(lookups) == 1
    assert driver.connect_times == [1000.0, 1000.5]


@pytest.mark.parametrize(
    ("timeout", "addresses", "attempt_timeouts", "elapsed"),
    [
        (1, 1, [2], 2),
        (7, 1, [5, 2], 7.5),
        (60, 1, [5] * 7 + [3], 60.5),
        # Two addresses, such as localhost: they share the time left.
        (5, 2, [3], 6),
        (60, 2, [5] * 5, 60),
    ],
)
def test_attempts_use_only_the_time_left(driver, timeout, addresses, attempt_timeouts, elapsed):
    driver.hang = True
    driver.addresses = addresses
    driver.outcomes = [failure("connection timeout expired")]

    with pytest.raises(PipelineError):
        connection.connect_with_retry(**ARGS, timeout_seconds=timeout)

    assert [call["connect_timeout"] for call in driver.connect_calls] == attempt_timeouts
    assert driver.now - 1000.0 == elapsed
    assert elapsed <= timeout + 2 * addresses


def test_address_count_covers_every_host_and_address(monkeypatch):
    def fake_getaddrinfo(name, port, type):
        if name == "nowhere":
            raise connection.socket.gaierror("name not known")
        addresses = {"localhost": ["::1", "127.0.0.1"], "db": ["10.0.0.5", "10.0.0.5"]}[name]
        return [(None, type, 0, "", (address, port)) for address in addresses]

    monkeypatch.setattr(connection.socket, "getaddrinfo", fake_getaddrinfo)

    assert connection._address_count("localhost", 5432) == 2
    assert connection._address_count("db", 5432) == 1
    assert connection._address_count("localhost,db", 5432) == 3
    assert connection._address_count("nowhere", 5432) == 1


def test_raises_pipeline_error_after_timeout(driver):
    driver.outcomes = [failure()]

    with pytest.raises(PipelineError) as error:
        connection.connect_with_retry(**ARGS, timeout_seconds=10)

    message = str(error.value)
    assert "db.example" in message
    assert "quakes" in message
    assert "DB_CONNECT_TIMEOUT_SECONDS" in message
    assert isinstance(error.value.__cause__, psycopg.OperationalError)
    assert sum(driver.waits) <= 10


def test_zero_timeout_makes_one_attempt(driver):
    driver.outcomes = [failure()]

    with pytest.raises(PipelineError):
        connection.connect_with_retry(**ARGS, timeout_seconds=0)

    assert len(driver.connect_calls) == 1
    assert driver.waits == []


def test_other_exceptions_are_not_retried(driver):
    driver.outcomes = [ValueError("bad input")]

    with pytest.raises(ValueError):
        connection.connect_with_retry(**ARGS, timeout_seconds=60)

    assert len(driver.connect_calls) == 1


def test_connect_arguments(driver):
    driver.outcomes = [object()]

    connection.connect_with_retry(**ARGS, timeout_seconds=60)

    kwargs = driver.connect_calls[0]
    assert kwargs["host"] == "db.example"
    assert kwargs["port"] == 5432
    assert kwargs["dbname"] == "quakes"
    assert kwargs["user"] == "quake"
    assert kwargs["password"] == "pw"  # pragma: allowlist secret
    assert kwargs["autocommit"] is True
    assert kwargs["connect_timeout"] == 5
    assert "timezone=UTC" in kwargs["options"]


def test_logs_each_attempt_at_info(driver, caplog):
    caplog.set_level(logging.INFO, logger="quake_pipeline.db.connection")
    driver.outcomes = [failure(), failure(), object()]

    connection.connect_with_retry(**ARGS, timeout_seconds=60)

    messages = [record.getMessage() for record in caplog.records]
    attempts = [message for message in messages if message.startswith("Connecting")]
    assert [message[-11:] for message in attempts] == ["(attempt 1)", "(attempt 2)", "(attempt 3)"]
    assert sum(message.startswith("Connected") for message in messages) == 1
    assert all(record.levelno == logging.INFO for record in caplog.records)
    assert all(record.exc_info is None for record in caplog.records)


def test_password_never_in_logs_or_error(driver, caplog):
    caplog.set_level(logging.DEBUG)
    password = "s3cret-do-not-log"  # pragma: allowlist secret
    driver.outcomes = [failure(f"password {password} rejected\nsecond line")]

    with pytest.raises(PipelineError) as error:
        connection.connect_with_retry(**{**ARGS, "password": password}, timeout_seconds=1)

    assert password not in caplog.text
    assert password not in str(error.value)
    assert "password *** rejected second line" in str(error.value)


def test_password_never_in_logged_traceback(driver, caplog):
    password = "s3cret-do-not-log"  # pragma: allowlist secret
    driver.outcomes = [failure(f"password {password} rejected")]

    with pytest.raises(PipelineError) as error:
        connection.connect_with_retry(**{**ARGS, "password": password}, timeout_seconds=0)
    # What a caller's logger.exception() would print: the error and its cause.
    logging.getLogger("caller").error("startup failed", exc_info=error.value)

    rendered = "".join(traceback.format_exception(error.value))
    assert password not in rendered
    assert password not in caplog.text
    assert "psycopg.OperationalError: password *** rejected" in rendered
    assert isinstance(error.value.__cause__, psycopg.OperationalError)


@pytest.fixture
def fresh_settings():
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


def test_get_connection_uses_settings(monkeypatch, fresh_settings):
    monkeypatch.setenv("POSTGRES_HOST", "db.example")
    monkeypatch.setenv("POSTGRES_PORT", "5433")
    monkeypatch.setenv("POSTGRES_DB", "quakes_test")
    monkeypatch.setenv("POSTGRES_USER", "quake")
    monkeypatch.setenv("POSTGRES_PASSWORD", "pw-from-env")
    monkeypatch.setenv("DB_CONNECT_TIMEOUT_SECONDS", "7")
    received = {}
    conn = object()

    def record(**kwargs):
        received.update(kwargs)
        return conn

    monkeypatch.setattr(connection, "connect_with_retry", record)

    assert connection.get_connection() is conn
    assert received == {
        "host": "db.example",
        "port": 5433,
        "dbname": "quakes_test",
        "user": "quake",
        "password": "pw-from-env",  # pragma: allowlist secret
        "timeout_seconds": 7,
    }
    assert type(received["password"]) is str
