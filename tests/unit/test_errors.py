from quake_pipeline.errors import PipelineError, QualityGateError, SchemaDriftError


def test_error_hierarchy():
    assert issubclass(QualityGateError, PipelineError)
    assert issubclass(SchemaDriftError, PipelineError)


def test_quality_gate_error_keeps_ratios():
    error = QualityGateError(invalid_ratio=0.12, threshold=0.05)

    assert error.invalid_ratio == 0.12
    assert error.threshold == 0.05
    assert "0.12" in str(error)
    assert "0.05" in str(error)


def test_pipeline_and_schema_drift_errors_keep_message():
    message = "Source schema changed"

    assert str(PipelineError(message)) == message
    assert str(SchemaDriftError(message)) == message
