from copy import deepcopy
from datetime import UTC, datetime

NOW = datetime(2026, 1, 1, tzinfo=UTC)


def make_feature() -> dict:
    """Return a fresh copy of the valid sample feature from the contract."""
    return deepcopy(
        {
            "type": "Feature",
            "id": "ak0256zdpn9v",
            "properties": {
                "mag": 2,
                "place": "73 km NNW of Karluk, Alaska",
                "time": 1748736258346,
                "updated": 1755381252040,
                "tz": None,
                "url": "https://earthquake.usgs.gov/earthquakes/eventpage/ak0256zdpn9v",
                "detail": (
                    "https://earthquake.usgs.gov/fdsnws/event/1/query"
                    "?eventid=ak0256zdpn9v&format=geojson"
                ),
                "felt": None,
                "cdi": None,
                "mmi": None,
                "alert": None,
                "status": "reviewed",
                "tsunami": 0,
                "sig": 62,
                "net": "ak",
                "code": "0256zdpn9v",
                "ids": ",us6000qh5y,ak0256zdpn9v,",
                "sources": ",us,ak,",
                "types": ",origin,phase-data,",
                "nst": None,
                "dmin": None,
                "rms": 0.28,
                "gap": None,
                "magType": "ml",
                "type": "earthquake",
                "title": "M 2.0 - 73 km NNW of Karluk, Alaska",
            },
            "geometry": {
                "type": "Point",
                "coordinates": [-154.8489, 58.1946, 96.8],
            },
        }
    )


def test_make_feature_returns_independent_copies() -> None:
    first = make_feature()
    second = make_feature()

    first["properties"]["mag"] = 9

    assert second["properties"]["mag"] == 2
