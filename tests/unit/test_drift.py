import json
from pathlib import Path

import pytest

from quake_pipeline.ingestion.drift import (
    API_VERSION_FIELD,
    KIND_API_VERSION_CHANGED,
    KIND_FIELD_ADDED,
    KIND_FIELD_MISSING,
    KIND_TYPE_CHANGED,
    check_api_version,
    check_features,
    json_type,
)
from quake_pipeline.ingestion.expected_schema import EXPECTED_FIELDS

FIXTURES = Path(__file__).resolve().parents[2] / "tests" / "fixtures"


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


def make_page(count: int = 10) -> list[dict]:
    return [make_feature() for _ in range(count)]


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, "null"),
        (True, "boolean"),
        (3, "number"),
        (2.5, "number"),
        ("a", "string"),
        ([], "array"),
        ({}, "object"),
    ],
)
def test_json_type_names(value: object, expected: str) -> None:
    assert json_type(value) == expected


def test_normal_page_has_no_findings() -> None:
    assert check_features(make_page()) == []


def test_added_field_is_reported_not_blocking() -> None:
    features = make_page()
    features[0]["properties"]["foo"] = "bar"

    [finding] = check_features(features)

    assert (finding.kind, finding.field, finding.expected, finding.observed, finding.blocking) == (
        KIND_FIELD_ADDED,
        "properties.foo",
        None,
        "string",
        False,
    )


def test_added_top_level_field_is_reported() -> None:
    features = make_page()
    features[0]["foo"] = 1

    [finding] = check_features(features)

    assert (finding.kind, finding.field, finding.observed, finding.blocking) == (
        KIND_FIELD_ADDED,
        "foo",
        "number",
        False,
    )


def test_missing_required_field_is_blocking() -> None:
    features = make_page()
    for feature in features:
        del feature["properties"]["time"]

    [finding] = check_features(features)

    assert (finding.kind, finding.field, finding.expected, finding.blocking) == (
        KIND_FIELD_MISSING,
        "properties.time",
        "number",
        True,
    )


def test_missing_optional_field_is_not_blocking() -> None:
    features = make_page()
    for feature in features:
        del feature["properties"]["tz"]

    [finding] = check_features(features)

    assert (finding.kind, finding.field, finding.blocking) == (
        KIND_FIELD_MISSING,
        "properties.tz",
        False,
    )


def test_field_missing_in_some_records_is_not_drift() -> None:
    features = make_page()
    del features[0]["properties"]["tz"]

    assert check_features(features) == []


def test_type_changed_on_required_field_is_blocking() -> None:
    features = make_page()
    for feature in features:
        feature["properties"]["time"] = "2025-06-01"

    [finding] = check_features(features)

    assert (finding.kind, finding.field, finding.observed, finding.blocking) == (
        KIND_TYPE_CHANGED,
        "properties.time",
        "string",
        True,
    )


def test_type_changed_on_optional_field_is_not_blocking() -> None:
    features = make_page()
    for feature in features:
        feature["properties"]["mag"] = "5.1"

    [finding] = check_features(features)

    assert (finding.kind, finding.field, finding.blocking) == (
        KIND_TYPE_CHANGED,
        "properties.mag",
        False,
    )


def test_null_in_required_field_everywhere_is_type_changed() -> None:
    features = make_page()
    for feature in features:
        feature["properties"]["time"] = None

    [finding] = check_features(features)

    assert (finding.kind, finding.field, finding.observed, finding.blocking) == (
        KIND_TYPE_CHANGED,
        "properties.time",
        "null",
        True,
    )


def test_single_wrong_type_among_valid_is_not_drift() -> None:
    features = make_page()
    features[3]["properties"]["mag"] = "5.1"

    assert check_features(features) == []


def test_missing_parent_reports_only_the_parent() -> None:
    features = make_page()
    for feature in features:
        del feature["properties"]

    findings = check_features(features)

    assert [(finding.kind, finding.field, finding.blocking) for finding in findings] == [
        (KIND_FIELD_MISSING, "properties", True)
    ]


def test_non_object_features_are_ignored() -> None:
    assert check_features([None, "text", [], 3, make_feature()]) == []


def test_empty_page_has_no_findings() -> None:
    assert check_features([]) == []


def test_small_page_never_blocks() -> None:
    features = make_page(3)
    for feature in features:
        del feature["properties"]["time"]

    [finding] = check_features(features)

    assert (finding.kind, finding.field, finding.blocking) == (
        KIND_FIELD_MISSING,
        "properties.time",
        False,
    )


def test_api_version_changed() -> None:
    finding = check_api_version("2.9.0", "2.8.4")

    assert finding is not None
    assert (finding.kind, finding.field, finding.expected, finding.observed) == (
        KIND_API_VERSION_CHANGED,
        API_VERSION_FIELD,
        "2.8.4",
        "2.9.0",
    )
    assert finding.blocking is False


@pytest.mark.parametrize("observed", ["2.8.4", None, 7, ""])
def test_api_version_same_or_unreadable_gives_none(observed: object) -> None:
    assert check_api_version(observed, "2.8.4") is None


FIXTURE_GAP = {
    "properties.alert",
    "properties.cdi",
    "properties.code",
    "properties.detail",
    "properties.dmin",
    "properties.felt",
    "properties.gap",
    "properties.ids",
    "properties.mmi",
    "properties.nst",
    "properties.rms",
    "properties.sources",
    "properties.title",
    "properties.types",
    "properties.tz",
    "properties.url",
}


@pytest.mark.parametrize("name", ["usgs_valid.json", "usgs_revised.json", "usgs_malformed.json"])
def test_mock_fixtures_only_miss_optional_fields(name: str) -> None:
    payload = json.loads((FIXTURES / name).read_text(encoding="utf-8"))

    findings = check_features(payload["features"])

    assert len(findings) == 16
    assert {finding.kind for finding in findings} == {KIND_FIELD_MISSING}
    assert not any(finding.blocking for finding in findings)
    assert {finding.field for finding in findings} == FIXTURE_GAP


def test_findings_are_sorted() -> None:
    features = make_page()
    for feature in features:
        del feature["properties"]["tz"]
        del feature["properties"]["time"]
    features[0]["properties"]["foo"] = 1

    findings = check_features(features)

    keys = [(finding.kind, finding.field) for finding in findings]
    assert keys == sorted(keys)
