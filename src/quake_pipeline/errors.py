"""Exceptions shared by the pipeline stages."""


class PipelineError(Exception):
    """Base exception for pipeline failures."""

    def __init__(self, message: str) -> None:
        super().__init__(message)


class QualityGateError(PipelineError):
    """The share of invalid rows exceeded the configured threshold."""

    def __init__(self, invalid_ratio: float, threshold: float) -> None:
        self.invalid_ratio = invalid_ratio
        self.threshold = threshold
        super().__init__(
            f"Invalid row ratio {invalid_ratio} exceeds quality gate threshold {threshold}"
        )


class SchemaDriftError(PipelineError):
    """The source schema changed in a way the pipeline cannot handle."""
