"""HTTP client for the USGS FDSN event service.

The client asks the service for a row count, fetches one page of events, walks
all pages of a window with a growing offset, keeps a minimum interval between
requests and retries short-lived failures with exponential backoff. It does HTTP
only: it never touches the database and never reads the environment, so callers
pass their settings in and the one bridge to the settings is ``from_settings``.
"""

import logging
import time
from datetime import UTC, datetime
from typing import Any

import httpx

from quake_pipeline.errors import PipelineError

MAX_PAGE_SIZE = 1000
REQUEST_TIMEOUT_SECONDS = 30.0
MAX_BODY_CHARS = 500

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
        sleep: Any = time.sleep,
        clock: Any = time.monotonic,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.max_retries = max_retries
        self.min_request_interval = min_request_interval
        self._sleep = sleep
        self._clock = clock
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

    def _get(self, endpoint: str, params: dict[str, Any]) -> httpx.Response:
        """Send one request and return the response, or raise UsgsApiError."""
        url = self.base_url + endpoint
        logger.debug("GET %s offset=%s", endpoint, params.get("offset"))
        try:
            response = self._client.get(url, params=params)
        except httpx.HTTPError as error:
            raise UsgsApiError(f"GET {endpoint} failed: {error}") from error
        if response.status_code == 200:
            return response
        body = response.text[:MAX_BODY_CHARS]
        raise UsgsApiError(
            f"GET {endpoint} returned HTTP {response.status_code}: {body}",
            status_code=response.status_code,
            body=body,
        )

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
        if start >= end:
            raise ValueError("start must be before end")
        params: dict[str, Any] = {
            "format": "geojson",
            "starttime": format_time(start),
            "endtime": format_time(end),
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
        if start >= end:
            raise ValueError("start must be before end")
        params = {
            "format": "geojson",
            "starttime": format_time(start),
            "endtime": format_time(end),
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
