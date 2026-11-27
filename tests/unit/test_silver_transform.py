from copy import deepcopy
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from quake_pipeline.quality.rules import validate_feature
from quake_pipeline.silver.transform import (
    BUSINESS_COLUMNS,
    compute_record_hash,
    derive_region,
    to_numeric_2dp,
    to_silver_row,
)

NOW = datetime(2026, 1, 1, tzinfo=UTC)


def make_feature() -> dict:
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


def silver_row_for(feature: dict) -> dict:
    result = validate_feature(feature, NOW)
    assert result.is_valid
    return to_silver_row(feature, result.cleaned)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (2, Decimal("2.00")),
        (2.675, Decimal("2.68")),
        (0.949999988, Decimal("0.95")),
        (9.995, Decimal("10.00")),
        (None, None),
    ],
)
def test_to_numeric_2dp(value: object, expected: Decimal | None) -> None:
    assert to_numeric_2dp(value) == expected


@pytest.mark.parametrize(
    ("place", "expected"),
    [
        ("73 km NNW of Karluk, Alaska", "Alaska"),
        ("5 km S of Tres Pinos, San Benito, CA", "CA"),
        ("South of the Fiji Islands", "Unknown"),
        (None, "Unknown"),
        ("", "Unknown"),
        ("Somewhere, ", "Unknown"),
    ],
)
def test_derive_region(place: str | None, expected: str) -> None:
    assert derive_region(place) == expected


def test_to_silver_row_maps_contract_example() -> None:
    row = silver_row_for(make_feature())

    assert row["event_id"] == "ak0256zdpn9v"
    assert row["event_time"] == datetime.fromtimestamp(1748736258346 / 1000, tz=UTC)
    assert row["source_updated_at"] == datetime.fromtimestamp(1755381252040 / 1000, tz=UTC)
    assert row["latitude"] == 58.1946
    assert row["longitude"] == -154.8489
    assert row["depth_km"] == 96.8
    assert row["magnitude"] == Decimal("2.00")
    assert row["mag_type"] == "ml"
    assert row["place"] == "73 km NNW of Karluk, Alaska"
    assert row["region"] == "Alaska"
    assert row["event_type"] == "earthquake"
    assert row["status"] == "reviewed"
    assert row["network"] == "ak"
    assert row["alert"] is None
    assert row["tsunami"] is False
    assert row["significance"] == 62
    assert row["felt_reports"] is None
    assert row["cdi"] is None
    assert row["mmi"] is None
    assert row["station_count"] is None
    assert row["azimuthal_gap"] is None
    assert row["min_station_distance"] is None
    assert row["rms"] == 0.28
    assert row["title"] == "M 2.0 - 73 km NNW of Karluk, Alaska"
    assert row["url"].startswith("https://earthquake.usgs.gov/earthquakes/eventpage/")


def test_to_silver_row_has_exactly_the_business_columns() -> None:
    assert set(silver_row_for(make_feature())) == set(BUSINESS_COLUMNS)
    assert len(BUSINESS_COLUMNS) == 25


def test_to_silver_row_keeps_nulls() -> None:
    feature = make_feature()
    feature["properties"]["mag"] = None
    feature["properties"]["place"] = None
    feature["properties"]["magType"] = None
    feature["geometry"]["coordinates"][2] = None

    row = silver_row_for(feature)

    assert row["magnitude"] is None
    assert row["place"] is None
    assert row["mag_type"] is None
    assert row["depth_km"] is None
    assert row["region"] == "Unknown"


def test_mag_type_is_lower_cased() -> None:
    feature = make_feature()
    feature["properties"]["magType"] = "ML"

    assert silver_row_for(feature)["mag_type"] == "ml"


@pytest.mark.parametrize(("tsunami", "expected"), [(0, False), (1, True)])
def test_tsunami_is_true_only_for_1(tsunami: int, expected: bool) -> None:
    feature = make_feature()
    feature["properties"]["tsunami"] = tsunami

    assert silver_row_for(feature)["tsunami"] is expected


def test_whole_float_becomes_int() -> None:
    feature = make_feature()
    feature["properties"]["felt"] = 3.0

    row = silver_row_for(feature)

    assert row["felt_reports"] == 3
    assert isinstance(row["felt_reports"], int)


def test_inputs_are_not_modified() -> None:
    feature = make_feature()
    result = validate_feature(feature, NOW)
    feature_before = deepcopy(feature)
    cleaned_before = deepcopy(result.cleaned)

    to_silver_row(feature, result.cleaned)

    assert feature == feature_before
    assert result.cleaned == cleaned_before


def test_record_hash_is_stable() -> None:
    row = silver_row_for(make_feature())

    assert compute_record_hash(row) == compute_record_hash(deepcopy(row))
    assert len(compute_record_hash(row)) == 64

    whole = make_feature()
    whole["properties"]["mag"] = 2.0
    assert compute_record_hash(silver_row_for(whole)) == compute_record_hash(row)


def test_record_hash_changes_with_a_business_column() -> None:
    row = silver_row_for(make_feature())
    changed = dict(row, status="deleted")

    assert compute_record_hash(changed) != compute_record_hash(row)


def test_record_hash_ignores_source_updated_at() -> None:
    row = silver_row_for(make_feature())
    later = make_feature()
    later["properties"]["updated"] += 60000
    newer = silver_row_for(later)

    assert newer["source_updated_at"] != row["source_updated_at"]
    assert compute_record_hash(newer) == compute_record_hash(row)
