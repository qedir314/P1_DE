-- Bronze landing table: every USGS feature exactly as it was received.
-- Insert-only: rows are never updated or deleted, so a revised event becomes a new row.
-- payload_hash (SHA-256 of the canonical JSON, computed in Python) is the idempotency key:
-- writers insert with ON CONFLICT (payload_hash) DO NOTHING.

CREATE TABLE bronze.earthquakes_raw (
    bronze_id         BIGINT GENERATED ALWAYS AS IDENTITY,
    event_id          TEXT,
    source_updated_at TIMESTAMPTZ,
    payload           JSONB NOT NULL,
    payload_hash      TEXT NOT NULL,
    run_id            UUID NOT NULL,
    ingested_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT earthquakes_raw_pkey PRIMARY KEY (bronze_id),
    CONSTRAINT earthquakes_raw_payload_hash_key UNIQUE (payload_hash)
);

COMMENT ON TABLE bronze.earthquakes_raw IS
    'One row per distinct version of an event as received, never updated, never deleted.';
