CREATE TABLE ops.pipeline_runs (
    run_id UUID PRIMARY KEY,
    run_type TEXT NOT NULL CHECK (run_type IN ('incremental', 'backfill')),
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('running', 'succeeded', 'failed', 'quality_failed')),
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ,
    rows_fetched BIGINT NOT NULL DEFAULT 0,
    rows_bronze BIGINT NOT NULL DEFAULT 0,
    rows_validated BIGINT NOT NULL DEFAULT 0,
    rows_quarantined BIGINT NOT NULL DEFAULT 0,
    rows_silver BIGINT NOT NULL DEFAULT 0,
    rows_gold BIGINT NOT NULL DEFAULT 0,
    error_message TEXT,
    git_sha TEXT
);
