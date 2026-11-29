"""Fixture-backed HTTP server for offline USGS tests and demos."""

import argparse
import json
import math
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Lock
from time import sleep
from urllib.parse import parse_qsl, urlsplit

_FIXTURES = Path(__file__).resolve().parents[1] / "tests" / "fixtures"
_DATASETS = ("valid", "revised", "malformed")
_MAX_LIMIT = 20_000


@dataclass(frozen=True)
class Behavior:
    dataset: str = "valid"
    rate_limit: int = 0
    fail: bool = False
    delay_seconds: float = 0.0


class MockServer(ThreadingHTTPServer):
    def __init__(self, host: str, port: int) -> None:
        self.datasets = {
            name: json.loads((_FIXTURES / f"usgs_{name}.json").read_text(encoding="utf-8"))[
                "features"
            ]
            for name in _DATASETS
        }
        # One known invalid record alongside all three valid records for the gate demo.
        bad = next(
            feature
            for feature in self.datasets["malformed"]
            if feature.get("id") == "mock-invalid-03"
        )
        self.datasets["mixed"] = [*self.datasets["valid"], bad]
        self.behavior = Behavior()
        self.lock = Lock()
        super().__init__((host, port), MockHandler)

    def configure(self, changes: dict) -> Behavior:
        with self.lock:
            behavior = replace(self.behavior, **changes)
            if behavior.dataset not in self.datasets:
                raise ValueError(f"dataset must be one of: {', '.join(self.datasets)}")
            if type(behavior.rate_limit) is not int or behavior.rate_limit < 0:
                raise ValueError("rate_limit must be a non-negative integer")
            if not isinstance(behavior.fail, bool):
                raise ValueError("fail must be a boolean")
            delay = behavior.delay_seconds
            if type(delay) not in (int, float) or not math.isfinite(delay) or delay < 0:
                raise ValueError("delay_seconds must be a finite, non-negative number")
            self.behavior = behavior
            return behavior

    def next_behavior(self) -> Behavior:
        with self.lock:
            behavior = self.behavior
            if behavior.rate_limit:
                self.behavior = replace(behavior, rate_limit=behavior.rate_limit - 1)
            return behavior


def _milliseconds(value: str) -> int:
    instant = datetime.fromisoformat(value)
    if instant.tzinfo is None:
        instant = instant.replace(tzinfo=UTC)
    return int(instant.timestamp() * 1000)


def _timestamp(value: object) -> float | None:
    return value if type(value) in (int, float) else None


def _filter_features(features: list[dict], params: dict[str, str]) -> list[dict]:
    start = _milliseconds(params["starttime"]) if "starttime" in params else -math.inf
    end = _milliseconds(params["endtime"]) if "endtime" in params else math.inf
    updated_after = _milliseconds(params["updatedafter"]) if "updatedafter" in params else -math.inf
    if start > end:
        raise ValueError("starttime must be at or before endtime")
    matched = []
    for feature in features:
        fields = feature["properties"]
        event_time = _timestamp(fields.get("time"))
        updated = _timestamp(fields.get("updated"))
        # Include records with unreadable timestamps so the pipeline can quarantine them.
        if (event_time is None or start <= event_time <= end) and (
            updated is None or updated > updated_after
        ):
            matched.append(feature)
    return matched


class MockHandler(BaseHTTPRequestHandler):
    server: MockServer

    def _reply(self, status: int, body: str | dict) -> None:
        if isinstance(body, str):
            payload = body.encode("utf-8")
            content_type = "text/plain; charset=utf-8"
        else:
            payload = json.dumps(body).encode("utf-8")
            content_type = "application/json"
        self.send_response(status)
        if status == 429:
            self.send_header("Retry-After", "1")
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_POST(self) -> None:
        if self.path != "/control":
            self._reply(404, "Unknown endpoint")
            return
        try:
            length = int(self.headers.get("Content-Length", 0))
            if not 1 <= length <= 4096:
                raise ValueError("control body must contain 1 to 4096 bytes")
            changes = json.loads(self.rfile.read(length))
            behavior = self.server.configure(changes)
        except (ValueError, TypeError, OverflowError) as error:
            self._reply(400, str(error))
            return
        self._reply(200, asdict(behavior))

    def do_GET(self) -> None:
        url = urlsplit(self.path)
        if url.path not in ("/query", "/count"):
            self._reply(404, "Unknown endpoint")
            return
        behavior = self.server.next_behavior()
        if behavior.rate_limit:
            self._reply(429, "Too many requests")
            return
        if behavior.fail:
            self._reply(500, "Simulated service error")
            return
        if behavior.delay_seconds:
            sleep(behavior.delay_seconds)

        params = dict(parse_qsl(url.query, keep_blank_values=True))
        try:
            limit = int(params.get("limit", _MAX_LIMIT))
            offset = int(params.get("offset", 1))
            if not 1 <= limit <= _MAX_LIMIT or offset < 1:
                raise ValueError("limit must be between 1 and 20000 and offset must be at least 1")
            features = _filter_features(self.server.datasets[behavior.dataset], params)
        except (ValueError, OverflowError, OSError) as error:
            self._reply(400, str(error))
            return
        if url.path == "/count":
            count = len(features)
            result = {"count": count, "maxAllowed": _MAX_LIMIT}
            self._reply(200, result if params.get("format") == "geojson" else str(count))
            return

        order = params.get("orderby", "time")
        features.sort(key=_event_time, reverse=order == "time")
        page = features[offset - 1 : offset - 1 + limit]
        self._reply(
            200,
            {
                "type": "FeatureCollection",
                "metadata": {"api": "2.8.4", "count": len(page)},
                "features": page,
            },
        )


def _event_time(feature: dict) -> float:
    timestamp = _timestamp(feature["properties"].get("time"))
    return timestamp if timestamp is not None else -math.inf


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()
    with MockServer(args.host, args.port) as server:
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
