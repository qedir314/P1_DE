from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace

import httpx
import pytest

from quake_pipeline.ingestion.client import UsgsApiError, UsgsClient, format_time

START = datetime(2025, 6, 1, tzinfo=UTC)
END = datetime(2025, 6, 2, tzinfo=UTC)


def make_client(
    responses: list[object],
    *,
    max_retries: int = 5,
    min_request_interval: float = 0.0,
    base_url: str = "http://usgs.test",
) -> tuple[UsgsClient, list[httpx.Request]]:
    requests: list[httpx.Request] = []
    queue = list(responses)

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        result = queue.pop(0)
        if isinstance(result, Exception):
            raise result
        assert isinstance(result, httpx.Response)
        return result

    client = UsgsClient(
        base_url=base_url,
        max_retries=max_retries,
        min_request_interval=min_request_interval,
        transport=httpx.MockTransport(handler),
    )
    return client, requests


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
    client, requests = make_client([httpx.Response(200, json={"features": []})])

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
    client, requests = make_client([httpx.Response(200, json={"features": []})])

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
        client, requests = make_client([])
        kwargs = {"limit": 5, "start": START, "end": END, **case}
        with pytest.raises(ValueError):
            client.fetch_page(**kwargs)
        assert requests == []


def test_fetch_page_handles_trailing_slash_in_base_url() -> None:
    client, requests = make_client(
        [httpx.Response(200, json={"features": []})], base_url="http://usgs.test/"
    )

    client.fetch_page(START, END, limit=5)

    assert str(requests[0].url).startswith("http://usgs.test/query?")


def test_http_400_raises_immediately_with_body() -> None:
    body = "Error 400: Bad Request\nBad offset value"
    client, requests = make_client([httpx.Response(400, text=body)])

    with pytest.raises(UsgsApiError) as raised:
        client.fetch_page(START, END, limit=5)

    assert raised.value.status_code == 400
    assert raised.value.body == body
    assert "Error 400" in str(raised.value)
    assert len(requests) == 1


def test_invalid_body_raises() -> None:
    not_json, requests = make_client([httpx.Response(200, text="not json")])
    with pytest.raises(UsgsApiError):
        not_json.fetch_page(START, END, limit=5)
    assert len(requests) == 1

    no_features, requests = make_client([httpx.Response(200, json={})])
    with pytest.raises(UsgsApiError):
        no_features.fetch_page(START, END, limit=5)
    assert len(requests) == 1


def test_count_returns_integer() -> None:
    client, requests = make_client([httpx.Response(200, json={"count": 288, "maxAllowed": 20000})])

    assert client.count(START, END) == 288
    assert requests[0].url.path == "/count"
    assert requests[0].url.params["format"] == "geojson"


def test_count_rejects_bad_body() -> None:
    client, requests = make_client([httpx.Response(200, json={"count": "288"})])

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
