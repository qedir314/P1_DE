import pytest

from quake_pipeline.errors import QualityGateError
from quake_pipeline.quality.gate import check_quality_gate, invalid_ratio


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
