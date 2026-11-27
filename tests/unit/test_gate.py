from types import SimpleNamespace
from uuid import uuid4

import pytest

from quake_pipeline.errors import QualityGateError
from quake_pipeline.quality.gate import check_quality_gate, invalid_ratio
from quake_pipeline.silver import transform
from quake_pipeline.silver.transform import StageResult


@pytest.mark.parametrize(
    ("rows_validated", "rows_quarantined", "expected"),
    [(100, 2, 0.02), (100, 30, 0.30), (3, 3, 1.0), (0, 0, 0.0)],
)
def test_invalid_ratio_values(rows_validated: int, rows_quarantined: int, expected: float) -> None:
    assert invalid_ratio(rows_validated, rows_quarantined) == pytest.approx(expected)


@pytest.mark.parametrize(
    ("rows_validated", "rows_quarantined"),
    [(-1, 0), (10, -1), (10, 11)],
)
def test_invalid_ratio_rejects_impossible_counts(
    rows_validated: int, rows_quarantined: int
) -> None:
    with pytest.raises(ValueError):
        invalid_ratio(rows_validated, rows_quarantined)


def test_gate_passes_below_threshold() -> None:
    assert check_quality_gate(100, 2, 0.05) == pytest.approx(0.02)


def test_gate_passes_at_threshold() -> None:
    check_quality_gate(100, 5, 0.05)


def test_gate_raises_above_threshold() -> None:
    with pytest.raises(QualityGateError) as raised:
        check_quality_gate(100, 30, 0.05)

    assert raised.value.invalid_ratio == pytest.approx(0.30)
    assert raised.value.threshold == 0.05


def test_gate_with_threshold_one_never_raises() -> None:
    assert check_quality_gate(100, 100, 1.0) == 1.0


def test_gate_with_threshold_zero_raises_on_one_bad_row() -> None:
    with pytest.raises(QualityGateError):
        check_quality_gate(100, 1, 0.0)


def test_failed_gate_skips_publish(monkeypatch) -> None:
    published = []
    monkeypatch.setattr(transform, "read_watermark", lambda conn: 0)
    monkeypatch.setattr(
        transform, "stage_bronze", lambda *args, **kwargs: StageResult(100, 30, 500)
    )
    monkeypatch.setattr(transform, "publish_stage", lambda *args, **kwargs: published.append(args))

    with pytest.raises(QualityGateError):
        transform.run_silver_build(None, uuid4(), 0.05)

    assert published == []


def test_build_silver_reads_threshold_from_settings(monkeypatch) -> None:
    captured = {}

    def fake_run(conn, run_id, max_invalid_ratio):
        captured["max_invalid_ratio"] = max_invalid_ratio
        return {"rows_validated": 1, "rows_quarantined": 0, "rows_silver": 1}

    monkeypatch.setattr(
        transform, "get_settings", lambda: SimpleNamespace(quality_max_invalid_ratio=0.25)
    )
    monkeypatch.setattr(transform, "run_silver_build", fake_run)

    result = transform.build_silver(None, uuid4())

    assert captured["max_invalid_ratio"] == 0.25
    assert result == {"rows_validated": 1, "rows_quarantined": 0, "rows_silver": 1}
