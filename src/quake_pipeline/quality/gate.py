"""Quality gate: a build whose invalid ratio exceeds the threshold fails.

The ratio is the number of bronze records with at least one failed rule divided by
the bronze records validated in this run (contract section 8). "Above" means
strictly greater, so a ratio equal to the threshold passes. Recovery after a
failed gate is described in ``docs/quality-gate.md``.
"""

from quake_pipeline.errors import QualityGateError


def invalid_ratio(rows_validated: int, rows_quarantined: int) -> float:
    """Return the share of bronze records that failed at least one rule."""
    if rows_validated < 0 or rows_quarantined < 0 or rows_quarantined > rows_validated:
        raise ValueError(
            f"Impossible counts: {rows_quarantined} quarantined of {rows_validated} validated"
        )
    if rows_validated == 0:
        return 0.0
    return rows_quarantined / rows_validated


def check_quality_gate(
    rows_validated: int, rows_quarantined: int, max_invalid_ratio: float
) -> float:
    """Return the invalid ratio, or raise QualityGateError when it is above the threshold."""
    ratio = invalid_ratio(rows_validated, rows_quarantined)
    if ratio > max_invalid_ratio:
        raise QualityGateError(ratio, max_invalid_ratio)
    return ratio
