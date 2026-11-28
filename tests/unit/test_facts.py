"""Unit tests for the order and the result of load_gold, with every step replaced."""

from datetime import UTC, datetime
from unittest.mock import MagicMock
from uuid import uuid4

import pytest

from quake_pipeline.gold import facts

OLD_WATERMARK = datetime(2025, 6, 1, tzinfo=UTC)
NEW_WATERMARK = datetime(2025, 6, 2, tzinfo=UTC)


@pytest.fixture
def calls(monkeypatch: pytest.MonkeyPatch) -> list[tuple]:
    """Replace every step of load_gold with a recorder; return the list of recorded calls."""
    recorded: list[tuple] = []

    def record(name: str, result: object):
        def step(*args: object) -> object:
            recorded.append((name, *args[1:]))
            return result

        return step

    monkeypatch.setattr(facts, "_read_watermark", record("read_watermark", OLD_WATERMARK))
    monkeypatch.setattr(facts, "_max_silver_loaded_at", record("max_loaded_at", NEW_WATERMARK))
    monkeypatch.setattr(facts, "load_type1_dims", record("type1", {"dim_network": 1}))
    monkeypatch.setattr(facts, "load_dim_earthquake", record("scd2", 4))
    monkeypatch.setattr(facts, "upsert_facts", record("facts", 7))
    monkeypatch.setattr(facts, "_write_watermark", record("write_watermark", None))
    return recorded


def test_load_gold_runs_steps_in_order(calls: list[tuple]) -> None:
    run_id = uuid4()

    facts.load_gold(MagicMock(), run_id)

    assert calls == [
        ("read_watermark",),
        ("max_loaded_at", OLD_WATERMARK),
        ("type1", OLD_WATERMARK),
        ("scd2", run_id, OLD_WATERMARK),
        ("facts", run_id, OLD_WATERMARK),
        ("write_watermark", NEW_WATERMARK),
    ]


def test_load_gold_returns_contract_metrics(calls: list[tuple]) -> None:
    assert facts.load_gold(MagicMock(), uuid4()) == {"rows_gold": 7, "scd2_versions_opened": 4}


def test_load_gold_without_new_rows_writes_nothing(
    calls: list[tuple], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(facts, "_max_silver_loaded_at", lambda conn, loaded_after: None)

    result = facts.load_gold(MagicMock(), uuid4())

    assert result == {"rows_gold": 0, "scd2_versions_opened": 0}
    assert calls == [("read_watermark",)]


def test_load_gold_does_not_write_watermark_when_fact_upsert_fails(
    calls: list[tuple], monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(*args: object) -> int:
        raise RuntimeError("simulated failure in the fact upsert")

    monkeypatch.setattr(facts, "upsert_facts", fail)

    # MagicMock's __exit__ returns False, so the context manager does not swallow the error.
    with pytest.raises(RuntimeError):
        facts.load_gold(MagicMock(), uuid4())

    assert "write_watermark" not in [call[0] for call in calls]
