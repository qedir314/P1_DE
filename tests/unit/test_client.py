import time
from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from quake_pipeline.ingestion.client import (
    BACKOFF_CAP_SECONDS,
    UsgsApiError,
    UsgsClient,
    backoff_delay,
    format_time,
    parse_retry_after,
)

START = datetime(2025, 6, 1, tzinfo=UTC)
END = datetime(2025, 6, 2, tzinfo=UTC)


def make_client(
    responses: list[object],
    *,
    max_retries: int = 5,
    min_request_interval: float = 0.0,
    base_url: str = "http://usgs.test",
    sleep: Any = None,
    clock: Any = None,
) -> tuple[UsgsClient, list[httpx.Request], list[float]]:
    requests: list[httpx.Request] = []
    sleeps: list[float] = []
    queue = list(responses)

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        result = queue.pop(0)
        if isinstance(result, Exception):
            raise result
        assert isinstance(result, httpx.Response)
        return result

    def record_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    client = UsgsClient(
        base_url=base_url,
        max_retries=max_retries,
        min_request_interval=min_request_interval,
        transport=httpx.MockTransport(handler),
        sleep=sleep or record_sleep,
        clock=clock or time.monotonic,
    )
    return client, requests, sleeps


def test_format_time_converts_to_utc() -> None:
    eastern = timezone(timedelta(hours=4))
    moment = datetime(2025, 6, 1, 16, 0, 0, 500000, tzinfo=eastern)

    assert format_time(moment) == "2025-06-01T12:00:00.500"


def test_format_time_rejects_naive_datetime() -> None:
    with pytest.raises(ValueError):
        format_time(datetime(2025, 6, 1, 12, 0, 0))


def test_format_time_pads_milliseconds() -> None:
    assert format_time(datetime(2025, 6, 1, 12, 0, 0, tzinfo=UTC)) == "2025-06-01T12:00:00.000"


def test_fetch_page_sends_expected_params() -> None:
    client, requests, _ = make_client([httpx.Response(200, json={"features": []})])

    page = client.fetch_page(START, END, limit=5)

    assert page == {"features": []}
    assert len(requests) == 1
    url = requests[0].url
    assert (url.scheme, url.host, url.path) == ("http", "usgs.test", "/query")
    params = url.params
    assert params["format"] == "geojson"
    assert params["starttime"] == "2025-06-01T00:00:00.000"
    assert params["endtime"] == "2025-06-02T00:00:00.000"
    assert params["orderby"] == "time-asc"
    assert params["limit"] == "5"
    assert params["offset"] == "1"
    assert "updatedafter" not in params.keys()


def test_fetch_page_sends_updatedafter_when_given() -> None:
    client, requests, _ = make_client([httpx.Response(200, json={"features": []})])

    client.fetch_page(START, END, limit=5, updated_after=datetime(2025, 5, 1, tzinfo=UTC))

    assert requests[0].url.params["updatedafter"] == "2025-05-01T00:00:00.000"


def test_fetch_page_rejects_bad_arguments() -> None:
    cases = (
        {"limit": 0},
        {"limit": 1001},
        {"limit": 5, "offset": 0},
        {"limit": 5, "start": END, "end": START},
        {"limit": 5, "start": datetime(2025, 6, 1), "end": datetime(2025, 6, 2)},
    )
    for case in cases:
        client, requests, _ = make_client([])
        kwargs = {"limit": 5, "start": START, "end": END, **case}
        with pytest.raises(ValueError):
            client.fetch_page(**kwargs)
        assert requests == []


def test_fetch_page_handles_trailing_slash_in_base_url() -> None:
    client, requests, _ = make_client(
        [httpx.Response(200, json={"features": []})], base_url="http://usgs.test/"
    )

    client.fetch_page(START, END, limit=5)

    assert str(requests[0].url).startswith("http://usgs.test/query?")


def test_http_400_raises_immediately_with_body() -> None:
    body = "Error 400: Bad Request\nBad offset value"
    client, requests, _ = make_client([httpx.Response(400, text=body)])

    with pytest.raises(UsgsApiError) as raised:
        client.fetch_page(START, END, limit=5)

    assert raised.value.status_code == 400
    assert raised.value.body == body
    assert "Error 400" in str(raised.value)
    assert len(requests) == 1


def test_invalid_body_raises() -> None:
    not_json, requests, _ = make_client([httpx.Response(200, text="not json")])
    with pytest.raises(UsgsApiError):
        not_json.fetch_page(START, END, limit=5)
    assert len(requests) == 1

    no_features, requests, _ = make_client([httpx.Response(200, json={})])
    with pytest.raises(UsgsApiError):
        no_features.fetch_page(START, END, limit=5)
    assert len(requests) == 1


def test_count_returns_integer() -> None:
    client, requests, _ = make_client(
        [httpx.Response(200, json={"count": 288, "maxAllowed": 20000})]
    )

    assert client.count(START, END) == 288
    assert requests[0].url.path == "/count"
    assert requests[0].url.params["format"] == "geojson"


def test_count_rejects_bad_body() -> None:
    client, requests, _ = make_client([httpx.Response(200, json={"count": "288"})])

    with pytest.raises(UsgsApiError):
        client.count(START, END)
    assert len(requests) == 1


def test_from_settings_reads_usgs_values() -> None:
    settings = SimpleNamespace(
        usgs_base_url="http://usgs.test",
        usgs_max_retries=3,
        usgs_min_request_interval_seconds=0.25,
    )

    client = UsgsClient.from_settings(settings)
    try:
        assert client.base_url == "http://usgs.test"
        assert client.max_retries == 3
        assert client.min_request_interval == 0.25
    finally:
        client.close()


def test_backoff_delay_grows_and_is_capped() -> None:
    assert 1.0 <= backoff_delay(1) <= 1.25
    assert 2.0 <= backoff_delay(2) <= 2.5
    assert backoff_delay(20) <= BACKOFF_CAP_SECONDS * 1.25


def test_parse_retry_after() -> None:
    assert parse_retry_after("7") == 7.0
    for value in (None, "-1", "abc", "nan", "inf", "Wed, 21 Oct 2015 07:28:00 GMT"):
        assert parse_retry_after(value) is None


def test_two_429_then_success_waits_grow() -> None:
    client, requests, sleeps = make_client(
        [
            httpx.Response(429),
            httpx.Response(429),
            httpx.Response(200, json={"features": []}),
        ]
    )

    page = client.fetch_page(START, END, limit=5)

    assert page == {"features": []}
    assert len(requests) == 3
    assert len(sleeps) == 2
    assert sleeps[1] > sleeps[0]


def test_retry_after_header_is_respected() -> None:
    client, requests, sleeps = make_client(
        [
            httpx.Response(429, headers={"Retry-After": "7"}),
            httpx.Response(200, json={"features": []}),
        ]
    )

    client.fetch_page(START, END, limit=5)

    assert sleeps == [7.0]
    assert len(requests) == 2


def test_retry_after_is_capped() -> None:
    client, _, sleeps = make_client(
        [
            httpx.Response(429, headers={"Retry-After": "3600"}),
            httpx.Response(200, json={"features": []}),
        ]
    )

    client.fetch_page(START, END, limit=5)

    assert sleeps == [120.0]


def test_permanent_500_raises_after_max_retries() -> None:
    client, requests, sleeps = make_client([httpx.Response(500, text="boom")] * 4, max_retries=3)

    with pytest.raises(UsgsApiError) as raised:
        client.fetch_page(START, END, limit=5)

    assert raised.value.status_code == 500
    assert len(requests) == 4
    assert len(sleeps) == 3


def test_timeout_is_retried() -> None:
    client, requests, _ = make_client(
        [httpx.ConnectTimeout("boom"), httpx.Response(200, json={"features": []})]
    )

    page = client.fetch_page(START, END, limit=5)

    assert page == {"features": []}
    assert len(requests) == 2


def test_connection_error_gives_up_with_cause() -> None:
    second = httpx.ConnectError("boom again")
    client, requests, _ = make_client(
        [httpx.ConnectError("boom"), second],
        max_retries=1,
    )

    with pytest.raises(UsgsApiError) as raised:
        client.fetch_page(START, END, limit=5)

    assert raised.value.status_code is None
    assert raised.value.__cause__ is second
    assert len(requests) == 2


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def test_min_interval_between_requests() -> None:
    clock = FakeClock()
    sleeps: list[float] = []

    def sleep(seconds: float) -> None:
        sleeps.append(seconds)
        clock.now += seconds

    client, requests, _ = make_client(
        [
            httpx.Response(200, json={"features": []}),
            httpx.Response(200, json={"features": []}),
        ],
        min_request_interval=0.5,
        sleep=sleep,
        clock=clock,
    )

    client.fetch_page(START, END, limit=5)
    client.fetch_page(START, END, limit=5)

    assert len(requests) == 2
    assert sleeps == [0.5]


def page(*event_ids: str) -> httpx.Response:
    return httpx.Response(
        200,
        json={"features": [{"id": event_id} for event_id in event_ids]},
    )


def test_iter_pages_combines_three_pages_in_order() -> None:
    client, requests, _ = make_client([page("a", "b"), page("c", "d"), page("e")])

    pages = list(client.iter_pages(START, END, page_size=2))

    assert [offset for offset, _ in pages] == [1, 3, 5]
    ids = [feature["id"] for _, body in pages for feature in body["features"]]
    assert ids == ["a", "b", "c", "d", "e"]
    assert len(requests) == 3


def test_iter_pages_stops_after_empty_page() -> None:
    client, requests, _ = make_client([page("a", "b"), page()])

    pages = list(client.iter_pages(START, END, page_size=2))

    assert len(pages) == 2
    assert len(requests) == 2


def test_iter_pages_starts_at_given_offset() -> None:
    client, requests, _ = make_client([page("a")])

    list(client.iter_pages(START, END, page_size=2, start_offset=3))

    assert requests[0].url.params["offset"] == "3"


def test_mixed_aware_and_naive_datetimes_raise_value_error() -> None:
    client, requests, _ = make_client([])
    naive = datetime(2025, 6, 2)

    with pytest.raises(ValueError):
        client.fetch_page(START, naive, limit=5)
    with pytest.raises(ValueError):
        client.count(naive, END)

    assert requests == []


def test_proxy_error_is_wrapped_once() -> None:
    blocked = httpx.ProxyError("blocked")
    client, requests, sleeps = make_client([blocked], max_retries=3)

    with pytest.raises(UsgsApiError) as raised:
        client.fetch_page(START, END, limit=5)

    assert raised.value.status_code is None
    assert raised.value.__cause__ is blocked
    assert len(requests) == 1
    assert sleeps == []
