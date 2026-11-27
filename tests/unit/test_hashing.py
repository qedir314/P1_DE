from copy import deepcopy

from quake_pipeline.ingestion.hashing import canonical_json, payload_hash

SAMPLE_HASH = "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"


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


def test_canonical_json_sorts_keys_and_has_no_spaces() -> None:
    assert canonical_json({"b": 1, "a": [1, 2]}) == '{"a":[1,2],"b":1}'


def test_canonical_json_keeps_non_ascii() -> None:
    assert canonical_json({"place": "Pāhala, Hawaii"}) == '{"place":"Pāhala, Hawaii"}'


def test_payload_hash_known_value() -> None:
    assert payload_hash({}) == SAMPLE_HASH


def test_payload_hash_ignores_key_order() -> None:
    assert payload_hash({"a": 1, "b": 2}) == payload_hash({"b": 2, "a": 1})


def test_payload_hash_changes_when_updated_changes() -> None:
    feature = make_feature()
    revised = deepcopy(feature)
    revised["properties"]["updated"] += 1

    assert payload_hash(feature) != payload_hash(revised)
