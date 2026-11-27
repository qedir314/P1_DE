-- Ingestion state: one checkpoint per planned time chunk, the shared watermarks,
-- and one row per detected change in the USGS response shape.
-- The chunk grid is fixed in Python (chunks.py), so a crash and a re-run find the
-- same primary keys and resume instead of starting over.

CREATE TABLE ops.ingestion_checkpoints (
    chunk_start  TIMESTAMPTZ NOT NULL,
    chunk_end    TIMESTAMPTZ NOT NULL,
    status       TEXT NOT NULL DEFAULT 'pending',
    next_offset  INT NOT NULL DEFAULT 1,
    rows_fetched BIGINT NOT NULL DEFAULT 0,
    run_id       UUID NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT ingestion_checkpoints_pkey PRIMARY KEY (chunk_start, chunk_end),
    CONSTRAINT ingestion_checkpoints_chunk_order_check CHECK (chunk_end > chunk_start),
    CONSTRAINT ingestion_checkpoints_status_check
        CHECK (status IN ('pending', 'in_progress', 'done')),
    CONSTRAINT ingestion_checkpoints_next_offset_check CHECK (next_offset >= 1),
    CONSTRAINT ingestion_checkpoints_rows_fetched_check CHECK (rows_fetched >= 0)
);

CREATE TABLE ops.watermarks (
    name       TEXT PRIMARY KEY,
    value      TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE ops.schema_drift_events (
    drift_id    BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id      UUID NOT NULL,
    kind        TEXT NOT NULL,
    field       TEXT,
    expected    TEXT,
    observed    TEXT,
    detected_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT schema_drift_events_kind_check CHECK (
        kind IN ('field_added', 'field_missing', 'type_changed', 'api_version_changed')
    )
);

CREATE INDEX schema_drift_events_run_id_idx ON ops.schema_drift_events (run_id);

COMMENT ON TABLE ops.ingestion_checkpoints IS
    'One row per planned time chunk: its status, next page offset and rows fetched.';
COMMENT ON TABLE ops.watermarks IS
    'One row per named pipeline watermark, stored as text.';
COMMENT ON TABLE ops.schema_drift_events IS
    'One row per detected change in the USGS response shape.';
