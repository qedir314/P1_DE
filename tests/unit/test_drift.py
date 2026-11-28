from quake_pipeline.ingestion.expected_schema import EXPECTED_FIELDS


def make_feature() -> dict:
    """A fresh copy of the sample feature in contract section 2."""
    return {
        "type": "Feature",
        "id": "ak0256zdpn9v",
        "properties": {
            "mag": 2,
            "place": "73 km NNW of Karluk, Alaska",
            "time": 1748736258346,
            "updated": 1755381252040,
            "tz": None,
            "url": "https://earthquake.usgs.gov/earthquakes/eventpage/ak0256zdpn9v",
            "detail": "https://earthquake.usgs.gov/fdsnws/event/1/query?eventid=ak0256zdpn9v",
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
        "geometry": {"type": "Point", "coordinates": [-154.8489, 58.1946, 96.8]},
    }


def paths_of(feature: dict) -> set[str]:
    paths = set(feature)
    paths |= {f"properties.{key}" for key in feature["properties"]}
    paths |= {f"geometry.{key}" for key in feature["geometry"]}
    return paths


def test_expected_schema_matches_contract_sample() -> None:
    feature = make_feature()

    assert paths_of(feature) == set(EXPECTED_FIELDS)
    assert len(EXPECTED_FIELDS) == 32

    required = {path for path, spec in EXPECTED_FIELDS.items() if spec.required}
    assert required == {
        "id",
        "properties",
        "geometry",
        "geometry.coordinates",
        "properties.time",
        "properties.updated",
        "properties.status",
        "properties.type",
        "properties.net",
    }


def test_optional_fields_allow_null() -> None:
    for path, spec in EXPECTED_FIELDS.items():
        if not spec.required:
            assert "null" in spec.types, path
