import pytest

from quake_pipeline.db.bulk import _validate_arguments

COLUMNS = ["event_id", "payload", "payload_hash"]


def test_valid_arguments_return_schema_and_name():
    result = _validate_arguments("bronze.earthquakes_raw", COLUMNS, ["payload_hash"], None)

    assert result == ("bronze", "earthquakes_raw")


@pytest.mark.parametrize(
    ("table", "columns", "conflict_columns", "update_columns", "message"),
    [
        ("nodot", COLUMNS, ["payload_hash"], None, "table"),
        ("a.b.c", COLUMNS, ["payload_hash"], None, "table"),
        (".x", COLUMNS, ["payload_hash"], None, "table"),
        ("s.t", [], ["payload_hash"], None, "columns"),
        ("s.t", ["a", "a"], ["a"], None, "duplicate"),
        ("s.t", COLUMNS, [], None, "conflict_columns"),
        ("s.t", COLUMNS, ["missing"], None, "conflict_columns"),
        ("s.t", COLUMNS, ["payload_hash"], [], "update_columns"),
        ("s.t", COLUMNS, ["payload_hash"], ["missing"], "update_columns"),
        ("s.t", COLUMNS, ["payload_hash"], ["payload_hash"], "conflict column"),
    ],
)
def test_invalid_arguments_raise_value_error(
    table, columns, conflict_columns, update_columns, message
):
    with pytest.raises(ValueError, match=message):
        _validate_arguments(table, columns, conflict_columns, update_columns)
