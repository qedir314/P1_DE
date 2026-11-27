-- Silver tables: one row per event with its latest valid version, one row per
-- failed rule per bronze record, and an unlogged staging table that a silver build
-- fills before publishing. The range checks repeat quality rules R003 to R006 as a
-- last line of defence; validation itself stays in Python (quality/rules.py).

CREATE TABLE silver.earthquakes (
    event_id             TEXT PRIMARY KEY,
    event_time           TIMESTAMPTZ NOT NULL,
    source_updated_at    TIMESTAMPTZ NOT NULL,
    latitude             DOUBLE PRECISION NOT NULL,
    longitude            DOUBLE PRECISION NOT NULL,
    depth_km             DOUBLE PRECISION,
    magnitude            NUMERIC(4, 2),
    mag_type             TEXT,
    place                TEXT,
    region               TEXT NOT NULL,
    event_type           TEXT NOT NULL,
    status               TEXT NOT NULL,
    network              TEXT NOT NULL,
    alert                TEXT,
    tsunami              BOOLEAN NOT NULL,
    significance         INT,
    felt_reports         INT,
    cdi                  NUMERIC(4, 2),
    mmi                  NUMERIC(4, 2),
    station_count        INT,
    azimuthal_gap        DOUBLE PRECISION,
    min_station_distance DOUBLE PRECISION,
    rms                  DOUBLE PRECISION,
    title                TEXT,
    url                  TEXT,
    record_hash          TEXT NOT NULL,
    bronze_id            BIGINT NOT NULL,
    run_id               UUID NOT NULL,
    loaded_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT earthquakes_latitude_check CHECK (latitude BETWEEN -90 AND 90),
    CONSTRAINT earthquakes_longitude_check CHECK (longitude BETWEEN -180 AND 180),
    CONSTRAINT earthquakes_depth_check CHECK (depth_km BETWEEN -10 AND 800),
    CONSTRAINT earthquakes_magnitude_check CHECK (magnitude BETWEEN -2 AND 10)
);

-- The gold load reads rows with loaded_at above its watermark.
CREATE INDEX earthquakes_loaded_at_idx ON silver.earthquakes (loaded_at);

CREATE TABLE silver.quarantine (
    quarantine_id  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    bronze_id      BIGINT NOT NULL,
    event_id       TEXT,
    rule_code      TEXT NOT NULL,
    reason         TEXT NOT NULL,
    payload        JSONB NOT NULL,
    run_id         UUID NOT NULL,
    quarantined_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT quarantine_bronze_rule_key UNIQUE (bronze_id, rule_code)
);

CREATE INDEX quarantine_run_id_idx ON silver.quarantine (run_id);

-- Rebuilt by every silver build, so it is UNLOGGED. It is keyed by bronze_id,
-- because one build may stage several bronze rows that are versions of the same
-- event, so event_id cannot be the key.
CREATE UNLOGGED TABLE silver.earthquakes_stage (
    LIKE silver.earthquakes INCLUDING DEFAULTS
);
ALTER TABLE silver.earthquakes_stage ADD PRIMARY KEY (bronze_id);

COMMENT ON TABLE silver.earthquakes IS
    'One row per earthquake event: the latest valid version received from USGS.';
COMMENT ON TABLE silver.quarantine IS
    'One row per failed quality rule per bronze record, with the reason and payload.';
COMMENT ON TABLE silver.earthquakes_stage IS
    'Unlogged staging table that one silver build fills before publishing.';
