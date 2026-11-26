from copy import deepcopy
from datetime import UTC, datetime

import pytest

from quake_pipeline.quality.rules import (
    ValidationResult,
    check_r001,
    check_r002,
    check_r003,
    check_r004,
    check_r005,
    check_r006,
    check_r007,
    check_r008,
    check_r009,
    check_r010,
    check_r011,
    validate_feature,
)

NOW = datetime(2026, 1, 1, tzinfo=UTC)
ABSENT = object()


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


def codes(result: ValidationResult) -> list[str]:
    return [failure.rule_code for failure in result.failures]


@pytest.mark.parametrize(
    "event_id",
    [ABSENT, None, "", "   "],
    ids=["absent", "null", "empty", "blank"],
)
def test_r001_missing_or_empty_id(event_id: object) -> None:
    feature = make_feature()
    if event_id is ABSENT:
        del feature["id"]
    else:
        feature["id"] = event_id

    assert "R001" in codes(validate_feature(feature, NOW))


@pytest.mark.parametrize(
    "bad_time",
    [ABSENT, None, "2025-06-01", True, -1, 10**400],
    ids=["absent", "null", "text", "bool", "negative", "huge"],
)
def test_r002_invalid_time(bad_time: object) -> None:
    feature = make_feature()
    if bad_time is ABSENT:
        del feature["properties"]["time"]
    else:
        feature["properties"]["time"] = bad_time

    assert "R002" in codes(validate_feature(feature, NOW))


def test_r007_future_event() -> None:
    at_now = make_feature()
    at_now["properties"]["time"] = 1767225600000
    at_now["properties"]["updated"] = 1767225600000
    assert validate_feature(at_now, NOW).is_valid

    future = make_feature()
    future["properties"]["time"] = 1767225601000
    future["properties"]["updated"] = 1767225601000
    assert codes(validate_feature(future, NOW)) == ["R007"]


def test_r008_updated() -> None:
    absent = make_feature()
    del absent["properties"]["updated"]
    assert "R008" in codes(validate_feature(absent, NOW))

    null = make_feature()
    null["properties"]["updated"] = None
    assert "R008" in codes(validate_feature(null, NOW))

    equal = make_feature()
    equal["properties"]["updated"] = equal["properties"]["time"]
    assert validate_feature(equal, NOW).is_valid

    earlier = make_feature()
    earlier["properties"]["updated"] = earlier["properties"]["time"] - 1
    assert codes(validate_feature(earlier, NOW)) == ["R008"]


@pytest.mark.parametrize(
    ("latitude", "fails"),
    [(90, False), (-90, False), (90.01, True), (-90.01, True), (None, True)],
)
def test_r003_latitude_boundaries(latitude: object, fails: bool) -> None:
    feature = make_feature()
    feature["geometry"]["coordinates"][1] = latitude

    result = validate_feature(feature, NOW)

    assert ("R003" in codes(result)) is fails


@pytest.mark.parametrize(
    ("longitude", "fails"),
    [(180, False), (-180, False), (180.01, True), (-180.01, True)],
)
def test_r004_longitude_boundaries(longitude: object, fails: bool) -> None:
    feature = make_feature()
    feature["geometry"]["coordinates"][0] = longitude

    result = validate_feature(feature, NOW)

    assert ("R004" in codes(result)) is fails


@pytest.mark.parametrize(
    ("depth", "fails"),
    [(-10, False), (800, False), (None, False), (-10.01, True), (800.01, True)],
)
def test_r005_depth_boundaries(depth: object, fails: bool) -> None:
    feature = make_feature()
    feature["geometry"]["coordinates"][2] = depth

    result = validate_feature(feature, NOW)

    assert ("R005" in codes(result)) is fails


@pytest.mark.parametrize(
    ("magnitude", "fails"),
    [(-2, False), (10, False), (None, False), (-2.01, True), (10.01, True)],
)
def test_r006_magnitude_boundaries(magnitude: object, fails: bool) -> None:
    feature = make_feature()
    feature["properties"]["mag"] = magnitude

    result = validate_feature(feature, NOW)

    assert ("R006" in codes(result)) is fails


def test_r009_geometry_shape() -> None:
    absent = make_feature()
    del absent["geometry"]
    assert "R009" in codes(validate_feature(absent, NOW))

    null = make_feature()
    null["geometry"] = None
    assert "R009" in codes(validate_feature(null, NOW))

    text = make_feature()
    text["geometry"] = "Point"
    assert "R009" in codes(validate_feature(text, NOW))

    polygon = make_feature()
    polygon["geometry"]["type"] = "Polygon"
    assert "R009" in codes(validate_feature(polygon, NOW))

    two_coordinates = make_feature()
    two_coordinates["geometry"]["coordinates"] = [-154.8, 58.2]
    assert "R009" in codes(validate_feature(two_coordinates, NOW))

    four_coordinates = make_feature()
    four_coordinates["geometry"]["coordinates"] = [-154.8, 58.2, 10.0, 1.0]
    assert "R009" in codes(validate_feature(four_coordinates, NOW))

    text_coordinates = make_feature()
    text_coordinates["geometry"]["coordinates"] = "abc"
    assert "R009" in codes(validate_feature(text_coordinates, NOW))


def test_r010_wrong_types() -> None:
    for field, value in (("mag", "5.1"), ("felt", "many"), ("tsunami", True)):
        feature = make_feature()
        feature["properties"][field] = value
        assert codes(validate_feature(feature, NOW)) == ["R010"], field

    bad_id = make_feature()
    bad_id["id"] = 123
    assert codes(validate_feature(bad_id, NOW)) == ["R010"]

    bad_latitude = make_feature()
    bad_latitude["geometry"]["coordinates"][1] = "58.1"
    assert codes(validate_feature(bad_latitude, NOW)) == ["R010"]

    bad_properties = make_feature()
    bad_properties["properties"] = "not an object"
    assert "R010" in codes(validate_feature(bad_properties, NOW))


def test_r010_lists_every_wrong_field_in_one_failure() -> None:
    feature = make_feature()
    feature["properties"]["mag"] = "5.1"
    feature["properties"]["felt"] = "many"

    result = validate_feature(feature, NOW)
    r010 = [failure for failure in result.failures if failure.rule_code == "R010"]

    assert len(r010) == 1
    assert "properties.mag" in r010[0].reason
    assert "properties.felt" in r010[0].reason


@pytest.mark.parametrize("field", ["status", "type", "net"])
def test_r011_missing_status_type_net(field: str) -> None:
    absent = make_feature()
    del absent["properties"][field]
    assert "R011" in codes(validate_feature(absent, NOW))

    null = make_feature()
    null["properties"][field] = None
    assert "R011" in codes(validate_feature(null, NOW))

    empty = make_feature()
    empty["properties"][field] = ""
    assert "R011" in codes(validate_feature(empty, NOW))


def test_r011_names_all_three_fields() -> None:
    feature = make_feature()
    for field in ("status", "type", "net"):
        del feature["properties"][field]

    result = validate_feature(feature, NOW)
    r011 = [failure for failure in result.failures if failure.rule_code == "R011"]

    assert len(r011) == 1
    assert "status" in r011[0].reason
    assert "type" in r011[0].reason
    assert "net" in r011[0].reason


def test_valid_feature_returns_cleaned_values() -> None:
    result = validate_feature(make_feature(), NOW)

    assert result.is_valid
    assert result.failures == []
    assert result.cleaned is not None

    cleaned = result.cleaned

    assert set(cleaned) == {
        "event_id",
        "event_time",
        "source_updated_at",
        "latitude",
        "longitude",
        "depth_km",
        "magnitude",
        "status",
        "event_type",
        "network",
    }
    assert cleaned["event_id"] == "ak0256zdpn9v"
    assert cleaned["event_time"] == datetime.fromtimestamp(1748736258346 / 1000, tz=UTC)
    assert cleaned["source_updated_at"] == datetime.fromtimestamp(1755381252040 / 1000, tz=UTC)
    assert cleaned["latitude"] == 58.1946
    assert cleaned["longitude"] == -154.8489
    assert cleaned["depth_km"] == 96.8
    assert cleaned["magnitude"] == 2.0
    assert cleaned["status"] == "reviewed"
    assert cleaned["event_type"] == "earthquake"
    assert cleaned["network"] == "ak"
    assert isinstance(cleaned["latitude"], float)
    assert isinstance(cleaned["longitude"], float)
    assert isinstance(cleaned["depth_km"], float)
    assert isinstance(cleaned["magnitude"], float)


def test_each_rule_passes_on_valid_feature() -> None:
    feature = make_feature()

    for check in (
        check_r001,
        check_r002,
        check_r003,
        check_r004,
        check_r005,
        check_r006,
        check_r008,
        check_r009,
        check_r010,
        check_r011,
    ):
        assert check(feature) is None

    assert check_r007(feature, NOW) is None


def test_three_failed_rules_report_three_reasons() -> None:
    feature = make_feature()
    feature["id"] = ""
    feature["geometry"]["coordinates"][1] = 90.01
    feature["properties"]["mag"] = 11

    result = validate_feature(feature, NOW)

    assert codes(result) == ["R001", "R003", "R006"]
    assert result.cleaned is None

    reasons = [failure.reason for failure in result.failures]
    assert any("90.01" in reason for reason in reasons)
    assert any("11" in reason for reason in reasons)


@pytest.mark.parametrize(
    "feature",
    [
        None,
        42,
        "text",
        [],
        {},
        {"properties": None, "geometry": None},
        {"properties": [], "geometry": {"coordinates": "abc"}},
    ],
)
def test_never_raises_on_bad_input(feature: object) -> None:
    result = validate_feature(feature, NOW)

    assert isinstance(result, ValidationResult)
    assert result.failures

    result_codes = codes(result)
    assert result_codes == sorted(result_codes)
    assert len(result_codes) == len(set(result_codes))


def test_null_magnitude_is_valid() -> None:
    feature = make_feature()
    feature["properties"]["mag"] = None

    result = validate_feature(feature, NOW)

    assert result.failures == []
    assert result.cleaned is not None
    assert result.cleaned["magnitude"] is None


def test_deleted_status_is_valid() -> None:
    feature = make_feature()
    feature["properties"]["status"] = "deleted"

    result = validate_feature(feature, NOW)

    assert result.failures == []
    assert result.cleaned is not None
    assert result.cleaned["status"] == "deleted"


def test_input_is_not_modified() -> None:
    valid = make_feature()
    before_valid = deepcopy(valid)
    validate_feature(valid, NOW)
    assert valid == before_valid

    invalid = make_feature()
    invalid["id"] = ""
    invalid["properties"]["mag"] = "5.1"
    before_invalid = deepcopy(invalid)
    validate_feature(invalid, NOW)
    assert invalid == before_invalid


def test_now_defaults_to_current_time() -> None:
    feature = make_feature()
    feature["properties"]["time"] = 4102444800000
    feature["properties"]["updated"] = 4102444800000 + 60000

    result = validate_feature(feature)

    assert codes(result) == ["R007"]
