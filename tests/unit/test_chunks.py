from datetime import UTC, datetime, timedelta, timezone

import pytest

from quake_pipeline.ingestion.chunks import split_into_chunks

WINDOW_START = datetime(2025, 1, 1, tzinfo=UTC)
WINDOW_END = datetime(2025, 1, 15, tzinfo=UTC)


def test_range_divisible_by_chunk_size() -> None:
    chunks = split_into_chunks(
        datetime(2025, 1, 2, tzinfo=UTC), datetime(2025, 1, 16, tzinfo=UTC), 7
    )

    assert chunks == [
        (datetime(2025, 1, 2, tzinfo=UTC), datetime(2025, 1, 9, tzinfo=UTC)),
        (datetime(2025, 1, 9, tzinfo=UTC), datetime(2025, 1, 16, tzinfo=UTC)),
    ]


def test_range_not_divisible_by_chunk_size() -> None:
    chunks = split_into_chunks(WINDOW_START, WINDOW_END, 7)

    assert chunks == [
        (datetime(2025, 1, 1, tzinfo=UTC), datetime(2025, 1, 2, tzinfo=UTC)),
        (datetime(2025, 1, 2, tzinfo=UTC), datetime(2025, 1, 9, tzinfo=UTC)),
        (datetime(2025, 1, 9, tzinfo=UTC), datetime(2025, 1, 15, tzinfo=UTC)),
    ]


@pytest.mark.parametrize(
    ("start", "end", "chunk_days"),
    [
        (datetime(2025, 1, 1, tzinfo=UTC), datetime(2025, 1, 15, tzinfo=UTC), 1),
        (datetime(2025, 1, 1, tzinfo=UTC), datetime(2025, 3, 1, tzinfo=UTC), 7),
        (datetime(2024, 2, 29, tzinfo=UTC), datetime(2024, 4, 15, tzinfo=UTC), 30),
    ],
)
def test_chunks_cover_range_without_gaps_or_overlaps(
    start: datetime, end: datetime, chunk_days: int
) -> None:
    chunks = split_into_chunks(start, end, chunk_days)

    assert chunks[0][0] == start
    assert chunks[-1][1] == end
    for (_, first_end), (second_start, _) in zip(chunks[:-1], chunks[1:], strict=True):
        assert first_end == second_start
    for chunk_start, chunk_end in chunks:
        assert chunk_start < chunk_end
        assert chunk_end - chunk_start <= timedelta(days=chunk_days)


def test_same_range_gives_same_chunks() -> None:
    assert split_into_chunks(WINDOW_START, WINDOW_END, 7) == split_into_chunks(
        WINDOW_START, WINDOW_END, 7
    )


def test_shared_grid_between_ranges() -> None:
    overlap_start = datetime(2025, 1, 9, tzinfo=UTC)
    overlap_end = datetime(2025, 2, 6, tzinfo=UTC)
    first = split_into_chunks(datetime(2025, 1, 1, tzinfo=UTC), overlap_end, 7)
    second = split_into_chunks(overlap_start, datetime(2025, 2, 10, tzinfo=UTC), 7)

    inside_first = [
        chunk for chunk in first if chunk[0] >= overlap_start and chunk[1] <= overlap_end
    ]
    inside_second = [
        chunk for chunk in second if chunk[0] >= overlap_start and chunk[1] <= overlap_end
    ]

    assert inside_first
    assert inside_first == inside_second


def test_window_inside_one_cell() -> None:
    start = datetime(2025, 1, 3, 6, tzinfo=UTC)
    end = datetime(2025, 1, 3, 18, tzinfo=UTC)

    assert split_into_chunks(start, end, 7) == [(start, end)]


def test_empty_window_returns_empty_list() -> None:
    assert split_into_chunks(WINDOW_START, WINDOW_START, 7) == []


def test_non_utc_offset_is_normalised() -> None:
    plus_four = timezone(timedelta(hours=4))
    start = datetime(2025, 1, 1, 4, tzinfo=plus_four)
    end = datetime(2025, 1, 2, 4, tzinfo=plus_four)

    chunks = split_into_chunks(start, end, 7)

    assert chunks == [(datetime(2025, 1, 1, tzinfo=UTC), datetime(2025, 1, 2, tzinfo=UTC))]


@pytest.mark.parametrize(
    ("start", "end", "chunk_days"),
    [
        (datetime(2025, 1, 1), WINDOW_END, 7),
        (WINDOW_START, datetime(2025, 1, 15), 7),
        (WINDOW_START, WINDOW_END, 0),
        (WINDOW_END, WINDOW_START, 7),
    ],
)
def test_invalid_input_raises(start: datetime, end: datetime, chunk_days: int) -> None:
    with pytest.raises(ValueError):
        split_into_chunks(start, end, chunk_days)
