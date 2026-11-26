"""HTTP client for the USGS FDSN event service.

The client asks the service for a row count, fetches one page of events, walks
all pages of a window with a growing offset, keeps a minimum interval between
requests and retries short-lived failures with exponential backoff. It does HTTP
only: it never touches the database and never reads the environment, so callers
pass their settings in and the one bridge to the settings is ``from_settings``.
"""

from datetime import UTC, datetime

from quake_pipeline.errors import PipelineError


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
