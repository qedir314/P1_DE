-- Gold star schema. Grain of the fact: one row per earthquake event.
-- Three Type 1 dimensions (network, magnitude type, event type), one SCD Type 2 dimension
-- (dim_earthquake, one row per version of an event) and the date dimension, which is filled once
-- at the end of this file. Gold references nothing outside the gold schema, so this file depends
-- only on 001_schemas.sql, which creates that schema, and not on 002 to 005.

CREATE TABLE gold.dim_date (
    date_key    INT PRIMARY KEY,
    full_date   DATE NOT NULL UNIQUE,
    year        INT NOT NULL,
    quarter     INT NOT NULL,
    month       INT NOT NULL,
    month_name  TEXT NOT NULL,
    day         INT NOT NULL,
    day_of_week INT NOT NULL,
    is_weekend  BOOLEAN NOT NULL
);

CREATE TABLE gold.dim_network (
    network_key  INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    network_code TEXT NOT NULL UNIQUE
);

CREATE TABLE gold.dim_magnitude_type (
    mag_type_key INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    mag_type     TEXT NOT NULL UNIQUE
);

CREATE TABLE gold.dim_event_type (
    event_type_key INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_type     TEXT NOT NULL UNIQUE
);

CREATE TABLE gold.dim_earthquake (
    earthquake_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id       TEXT NOT NULL,
    title          TEXT,
    place          TEXT,
    region         TEXT NOT NULL,
    status         TEXT NOT NULL,
    alert          TEXT,
    tsunami        BOOLEAN NOT NULL,
    url            TEXT,
    valid_from     TIMESTAMPTZ NOT NULL,
    valid_to       TIMESTAMPTZ NOT NULL,
    is_current     BOOLEAN NOT NULL,
    record_hash    TEXT NOT NULL,
    run_id         UUID NOT NULL,
    CONSTRAINT dim_earthquake_event_id_valid_from_key UNIQUE (event_id, valid_from),
    CHECK (valid_from < valid_to)
);

-- At most one current version per event. A plain UNIQUE (event_id) would forbid the history rows.
CREATE UNIQUE INDEX uq_dim_earthquake_current ON gold.dim_earthquake (event_id) WHERE is_current;

CREATE TABLE gold.fact_earthquake (
    event_id          TEXT PRIMARY KEY,
    earthquake_key    BIGINT NOT NULL REFERENCES gold.dim_earthquake (earthquake_key),
    date_key          INT NOT NULL REFERENCES gold.dim_date (date_key),
    network_key       INT NOT NULL REFERENCES gold.dim_network (network_key),
    mag_type_key      INT NOT NULL REFERENCES gold.dim_magnitude_type (mag_type_key),
    event_type_key    INT NOT NULL REFERENCES gold.dim_event_type (event_type_key),
    event_time        TIMESTAMPTZ NOT NULL,
    latitude          DOUBLE PRECISION NOT NULL,
    longitude         DOUBLE PRECISION NOT NULL,
    depth_km          DOUBLE PRECISION,
    magnitude         NUMERIC(4, 2),
    significance      INT,
    felt_reports      INT,
    station_count     INT,
    cdi               NUMERIC(4, 2),
    mmi               NUMERIC(4, 2),
    azimuthal_gap     DOUBLE PRECISION,
    rms               DOUBLE PRECISION,
    source_updated_at TIMESTAMPTZ NOT NULL,
    run_id            UUID NOT NULL,
    loaded_at         TIMESTAMPTZ NOT NULL
);

COMMENT ON TABLE gold.dim_date IS
    'One row per calendar day from 2000-01-01 to 2035-12-31, keyed by yyyymmdd.';
COMMENT ON TABLE gold.dim_network IS
    'Type 1: one row per USGS network code.';
COMMENT ON TABLE gold.dim_magnitude_type IS
    'Type 1: one row per magnitude type, with an unknown row for a missing magType.';
COMMENT ON TABLE gold.dim_event_type IS
    'Type 1: one row per USGS event type, for example earthquake or quarry blast.';
COMMENT ON TABLE gold.dim_earthquake IS
    'SCD Type 2: one row per version of an earthquake event, valid from valid_from to valid_to.';
COMMENT ON TABLE gold.fact_earthquake IS
    'One row per earthquake event, pointing to the current version in dim_earthquake.';

-- One row per day. date_key is yyyymmdd; day_of_week is ISO (1 Monday to 7 Sunday); FMMonth gives
-- the English month name without the padding that the plain Month pattern adds. Only the TM prefix
-- would translate it by lc_time, so the names are English on every server.
INSERT INTO gold.dim_date (date_key, full_date, year, quarter, month, month_name, day, day_of_week,
                           is_weekend)
SELECT to_char(d, 'YYYYMMDD')::int,
       d::date,
       EXTRACT(YEAR FROM d)::int,
       EXTRACT(QUARTER FROM d)::int,
       EXTRACT(MONTH FROM d)::int,
       to_char(d, 'FMMonth'),
       EXTRACT(DAY FROM d)::int,
       EXTRACT(ISODOW FROM d)::int,
       EXTRACT(ISODOW FROM d) IN (6, 7)
FROM generate_series(TIMESTAMP '2000-01-01', TIMESTAMP '2035-12-31', INTERVAL '1 day') AS g(d);
