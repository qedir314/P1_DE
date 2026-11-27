"""Split a backfill window into fixed-length chunks on one shared UTC grid."""

from datetime import UTC, datetime, timedelta

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def split_into_chunks(
    window_start: datetime, window_end: datetime, chunk_days: int
) -> list[tuple[datetime, datetime]]:
    """Return half-open chunks that cover [window_start, window_end) exactly.

    The grid is anchored at EPOCH, so the same range always produces the same
    chunk boundaries and a re-run finds the checkpoints it wrote before.
    """
    if window_start.tzinfo is None or window_end.tzinfo is None:
        raise ValueError("window_start and window_end must be timezone-aware")
    if chunk_days < 1:
        raise ValueError("chunk_days must be at least 1")
    if window_start > window_end:
        raise ValueError("window_start must not be after window_end")

    start = window_start.astimezone(UTC)
    end = window_end.astimezone(UTC)
    if start == end:
        return []

    step = timedelta(days=chunk_days)
    grid_line = EPOCH + ((start - EPOCH) // step) * step
    chunks: list[tuple[datetime, datetime]] = []
    while grid_line < end:
        chunks.append((max(grid_line, start), min(grid_line + step, end)))
        grid_line += step
    return chunks
