"""HTTP client for the USGS FDSN event service.

The client asks the service for a row count, fetches one page of events, walks
all pages of a window with a growing offset, keeps a minimum interval between
requests and retries short-lived failures with exponential backoff. It does HTTP
only: it never touches the database and never reads the environment, so callers
pass their settings in and the one bridge to the settings is ``from_settings``.
"""

import logging
import math
import random
import time
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from typing import Any

import httpx

from quake_pipeline.errors import PipelineError

MAX_PAGE_SIZE = 1000
REQUEST_TIMEOUT_SECONDS = 30.0
BACKOFF_BASE_SECONDS = 1.0
BACKOFF_CAP_SECONDS = 60.0
MAX_RETRY_AFTER_SECONDS = 120.0
MAX_BODY_CHARS = 500

_SHORT_LIVED_ERRORS = (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError)

logger = logging.getLogger(__name__)


class UsgsApiError(PipelineError):
    """A request to the USGS service failed."""

    def __init__(self, message: str, status_code: int | None = None, body: str = "") -> None:
        super().__init__(message)
        self.status_code = status_code
        self.body = body


def format_time(dt: datetime) -> str:
    """Format an aware datetime as UTC with milliseconds, as USGS expects."""
    if dt.tzinfo is None:
        raise ValueError("format_time needs a timezone-aware datetime")
    utc = dt.astimezone(UTC)
    return utc.strftime("%Y-%m-%dT%H:%M:%S.") + f"{utc.microsecond // 1000:03d}"


def backoff_delay(
    retry_number: int,
    base: float = BACKOFF_BASE_SECONDS,
    cap: float = BACKOFF_CAP_SECONDS,
) -> float:
    """Return the exponential backoff for a retry, with up to 25 % jitter."""
    delay = min(cap, base * 2 ** (retry_number - 1))
    return delay * (1 + random.uniform(0, 0.25))


def parse_retry_after(value: str | None) -> float | None:
    """Read a Retry-After header in seconds; None for dates or unusable values."""
    if value is None:
        return None
    try:
        seconds = float(value)
    except ValueError:
        return None
    if not math.isfinite(seconds) or seconds < 0:
        return None
    return seconds


def _json_body(response: httpx.Response, endpoint: str) -> dict[str, Any]:
    """Parse a JSON object body, or raise UsgsApiError with the body text."""
    body = response.text[:MAX_BODY_CHARS]
    try:
        payload = response.json()
    except ValueError:
        raise UsgsApiError(
            f"GET {endpoint} returned a body that is not JSON: {body}",
            status_code=response.status_code,
            body=body,
        ) from None
    if not isinstance(payload, dict):
        raise UsgsApiError(
            f"GET {endpoint} returned a JSON body that is not an object: {body}",
            status_code=response.status_code,
            body=body,
        )
    return payload


class UsgsClient:
    """Client for one USGS FDSN endpoint, with throttling and retries."""

    def __init__(
        self,
        base_url: str,
        max_retries: int = 5,
        min_request_interval: float = 0.5,
        timeout: float = REQUEST_TIMEOUT_SECONDS,
        transport: httpx.BaseTransport | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.max_retries = max_retries
        self.min_request_interval = min_request_interval
        self._sleep = sleep
        self._clock = clock
        self._last_request_at: float | None = None
        self._client = httpx.Client(timeout=timeout, transport=transport)

    @classmethod
    def from_settings(cls, settings: Any) -> "UsgsClient":
        """Build a client from the frozen settings object."""
        return cls(
            base_url=settings.usgs_base_url,
            max_retries=settings.usgs_max_retries,
            min_request_interval=settings.usgs_min_request_interval_seconds,
        )

    def close(self) -> None:
        """Close the underlying HTTP connection pool."""
        self._client.close()

    def __enter__(self) -> "UsgsClient":
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    def _throttle(self) -> None:
        """Wait until the minimum interval since the last request has passed."""
        if self._last_request_at is not None:
            elapsed = self._clock() - self._last_request_at
            if elapsed < self.min_request_interval:
                self._sleep(self.min_request_interval - elapsed)
        self._last_request_at = self._clock()

    def _get(self, endpoint: str, params: dict[str, Any]) -> httpx.Response:
        """Send one request, retrying short-lived failures with backoff."""
        url = self.base_url + endpoint
        attempts = self.max_retries + 1
        last_problem = ""
        last_status: int | None = None
        last_error: Exception | None = None
        for attempt in range(1, attempts + 1):
            self._throttle()
            logger.debug("GET %s offset=%s attempt=%s", endpoint, params.get("offset"), attempt)
            response: httpx.Response | None = None
            try:
                response = self._client.get(url, params=params)
            except _SHORT_LIVED_ERRORS as error:
                last_problem = f"{type(error).__name__}: {error}"
                last_status = None
                last_error = error
            except httpx.HTTPError as error:
                raise UsgsApiError(f"GET {endpoint} failed: {error}") from error
            else:
                if response.status_code == 200:
                    return response
                if response.status_code == 429 or 500 <= response.status_code <= 599:
                    last_problem = f"HTTP {response.status_code}"
                    last_status = response.status_code
                    last_error = None
                else:
                    body = response.text[:MAX_BODY_CHARS]
                    raise UsgsApiError(
                        f"GET {endpoint} returned HTTP {response.status_code}: {body}",
                        status_code=response.status_code,
                        body=body,
                    )
            if attempt == attempts:
                break
            delay = backoff_delay(attempt)
            if response is not None:
                retry_after = parse_retry_after(response.headers.get("Retry-After"))
                if retry_after is not None:
                    delay = min(max(delay, retry_after), MAX_RETRY_AFTER_SECONDS)
            logger.warning(
                "GET %s attempt %s failed (%s); retrying in %.2f s",
                endpoint,
                attempt,
                last_problem,
                delay,
            )
            self._sleep(delay)
        message = f"GET {endpoint} failed after {attempts} requests: {last_problem}"
        if last_error is not None:
            raise UsgsApiError(message) from last_error
        raise UsgsApiError(message, status_code=last_status)

    def fetch_page(
        self,
        start: datetime,
        end: datetime,
        limit: int,
        offset: int = 1,
        updated_after: datetime | None = None,
    ) -> dict[str, Any]:
        """Fetch one page of events for the window, newest versions included."""
        if not 1 <= limit <= MAX_PAGE_SIZE:
            raise ValueError(f"limit must be between 1 and {MAX_PAGE_SIZE}")
        if offset < 1:
            raise ValueError("offset starts at 1")
        start_time = format_time(start)
        end_time = format_time(end)
        if start_time >= end_time:
            raise ValueError("start must be before end")
        params: dict[str, Any] = {
            "format": "geojson",
            "starttime": start_time,
            "endtime": end_time,
            "orderby": "time-asc",
            "limit": limit,
            "offset": offset,
        }
        if updated_after is not None:
            params["updatedafter"] = format_time(updated_after)
        response = self._get("/query", params)
        payload = _json_body(response, "/query")
        if not isinstance(payload.get("features"), list):
            body = response.text[:MAX_BODY_CHARS]
            raise UsgsApiError(
                f"GET /query returned no features list: {body}",
                status_code=response.status_code,
                body=body,
            )
        return payload

    def count(
        self,
        start: datetime,
        end: datetime,
        updated_after: datetime | None = None,
    ) -> int:
        """Return how many events match, from `{"count": n, "maxAllowed": n}`."""
        start_time = format_time(start)
        end_time = format_time(end)
        if start_time >= end_time:
            raise ValueError("start must be before end")
        params = {
            "format": "geojson",
            "starttime": start_time,
            "endtime": end_time,
        }
        if updated_after is not None:
            params["updatedafter"] = format_time(updated_after)
        response = self._get("/count", params)
        payload = _json_body(response, "/count")
        count = payload.get("count")
        if not isinstance(count, int) or isinstance(count, bool):
            body = response.text[:MAX_BODY_CHARS]
            raise UsgsApiError(
                f"GET /count returned no integer count: {body}",
                status_code=response.status_code,
                body=body,
            )
        return count

    def iter_pages(
        self,
        start: datetime,
        end: datetime,
        page_size: int = MAX_PAGE_SIZE,
        start_offset: int = 1,
        updated_after: datetime | None = None,
    ) -> Iterator[tuple[int, dict[str, Any]]]:
        """Yield each page and the offset it was requested with, until a short page."""
        offset = start_offset
        while True:
            page = self.fetch_page(
                start,
                end,
                limit=page_size,
                offset=offset,
                updated_after=updated_after,
            )
            yield offset, page
            if len(page["features"]) < page_size:
                return
            offset += page_size
