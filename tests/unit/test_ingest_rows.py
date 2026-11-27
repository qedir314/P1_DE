from copy import deepcopy
from datetime import UTC, datetime
from uuid import UUID

import pytest
from psycopg.types.json import Jsonb

from quake_pipeline.ingestion.ingest import (
    FIRST_RUN_LOOKBACK,
    OVERLAP,
    compute_updated_after,
    feature_to_row,
    ingest,
)

RUN_ID = UUID("00000000-0000-0000-0000-000000000003")
NOW = datetime(2026, 1, 1, tzinfo=UTC)
ABSENT = object()


def make_feature() -> dict:
    return {
        "type": "Feature",
        "id": "ak0256zdpn9v",
        "properties": {
            "mag": 2,
            "time": 1748736258346,
            "updated": 1755381252040,
            "place": "Pāhala, Hawaii",
        },
        "geometry": {"type": "Point", "coordinates": [-154.8489, 58.1946, 96.8]},
    }


def test_feature_to_row_reads_id_and_updated() -> None:
    feature = make_feature()

    row = feature_to_row(feature, RUN_ID)

    assert row[0] == "ak0256zdpn9v"
    assert row[1] == datetime.fromtimestamp(1755381252040 / 1000, tz=UTC)
    assert isinstance(row[2], Jsonb)
    assert row[2].obj == feature
    assert isinstance(row[3], str) and len(row[3]) == 64
    assert row[4] == RUN_ID


@pytest.mark.parametrize("bad_id", [ABSENT, "", 123], ids=["absent", "empty", "number"])
def test_feature_to_row_without_id_gives_null_event_id(bad_id: object) -> None:
    feature = make_feature()
    if bad_id is ABSENT:
        del feature["id"]
    else:
        feature["id"] = bad_id

    assert feature_to_row(feature, RUN_ID)[0] is None


@pytest.mark.parametrize("feature", ["text", None])
def test_feature_to_row_accepts_non_object_feature(feature: object) -> None:
    row = feature_to_row(feature, RUN_ID)

    assert row[0] is None
    assert row[1] is None
    assert isinstance(row[2], Jsonb)
    assert row[2].obj == feature


@pytest.mark.parametrize("properties", [ABSENT, None], ids=["absent", "null"])
def test_feature_to_row_without_properties_gives_null(properties: object) -> None:
    feature = make_feature()
    if properties is ABSENT:
        del feature["properties"]
    else:
        feature["properties"] = properties

    assert feature_to_row(feature, RUN_ID)[1] is None


@pytest.mark.parametrize("bad_updated", ["abc", True, -1, 1e30])
def test_feature_to_row_unreadable_updated_gives_null(bad_updated: object) -> None:
    feature = make_feature()
    feature["properties"]["updated"] = bad_updated

    assert feature_to_row(feature, RUN_ID)[1] is None


def test_missing_updated_key_gives_null() -> None:
    feature = make_feature()
    del feature["properties"]["updated"]

    assert feature_to_row(feature, RUN_ID)[1] is None


def test_compute_updated_after_subtracts_overlap() -> None:
    watermark = datetime(2025, 6, 1, 12, tzinfo=UTC)

    assert compute_updated_after(watermark, NOW) == watermark - OVERLAP


def test_compute_updated_after_first_run_looks_back_30_days() -> None:
    assert compute_updated_after(None, NOW) == NOW - FIRST_RUN_LOOKBACK


def test_revised_feature_changes_the_hash() -> None:
    feature = make_feature()
    revised = deepcopy(feature)
    revised["properties"]["updated"] += 1000

    assert feature_to_row(feature, RUN_ID)[3] != feature_to_row(revised, RUN_ID)[3]


def test_ingest_rejects_unknown_mode() -> None:
    with pytest.raises(ValueError):
        ingest(None, RUN_ID, "weekly", NOW, NOW)
