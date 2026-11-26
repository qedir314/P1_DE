from datetime import UTC, datetime
from threading import Thread

import httpx
import pytest

from mock_api.server import MockServer
from quake_pipeline.quality.rules import validate_feature

pytestmark = pytest.mark.integration


@pytest.fixture
def mock_api():
    with MockServer("127.0.0.1", 0) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            with httpx.Client(
                base_url=f"http://127.0.0.1:{server.server_port}", trust_env=False
            ) as client:
                yield client
        finally:
            server.shutdown()
            thread.join()


def test_query_paginates_time_range_and_count_covers_matches(mock_api):
    params = {
        "starttime": "2025-01-01",
        "endtime": "2025-01-04",
        "orderby": "time-asc",
        "limit": 1,
        "offset": 2,
    }
    response = mock_api.get("/query", params=params)
    assert response.status_code == 200
    assert response.json()["metadata"] == {"api": "2.8.4", "count": 1}
    assert [feature["id"] for feature in response.json()["features"]] == ["mock202501b"]
    assert mock_api.get("/count", params=params).text == "2"
    assert mock_api.get("/count", params={**params, "format": "geojson"}).json()["count"] == 2
    assert mock_api.get("/query", params={"offset": 0}).status_code == 400


def test_revised_fixture_returns_recent_updates(mock_api):
    assert mock_api.post("/control", json={"dataset": "revised"}).status_code == 200
    updated = mock_api.get("/query", params={"updatedafter": "2025-01-07"}).json()["features"]
    assert [feature["id"] for feature in updated] == ["mock202501c"]
    assert updated[0]["properties"]["status"] == "reviewed"


def test_switchable_failures_and_delay(mock_api, monkeypatch):
    assert mock_api.post("/control", json={"rate_limit": 2, "fail": True}).status_code == 200
    for endpoint in ("/query", "/count"):
        response = mock_api.get(endpoint)
        assert response.status_code == 429
        assert response.headers["Retry-After"] == "1"
    assert mock_api.get("/query").status_code == 500
    assert mock_api.post("/control", json={"fail": False, "delay_seconds": 0.05}).status_code == 200
    delays = []
    monkeypatch.setattr("mock_api.server.sleep", delays.append)
    assert mock_api.get("/count").status_code == 200
    assert delays == [0.05]


def test_fixture_quality_coverage(mock_api):
    now = datetime(2026, 1, 1, tzinfo=UTC)
    valid = mock_api.get("/query").json()["features"]
    assert valid and all(validate_feature(feature, now).is_valid for feature in valid)

    assert mock_api.post("/control", json={"dataset": "malformed"}).status_code == 200
    malformed = mock_api.get("/query").json()["features"]
    failures = {
        failure.rule_code
        for feature in malformed
        for failure in validate_feature(feature, now).failures
    }
    assert {f"R{rule:03}" for rule in range(1, 12)} <= failures
