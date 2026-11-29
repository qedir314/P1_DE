-- Rebuild gold.fact_earthquake as a table partitioned by the UTC year of event_time, so a query on
-- a date range reads only the partitions of that range. PostgreSQL requires the partition key in
-- every unique constraint, so the primary key becomes (event_id, event_time); load_gold keeps one
-- row per event_id by moving an event whose event_time was revised (gold/facts.py).

ALTER TABLE gold.fact_earthquake RENAME TO fact_earthquake_unpartitioned;
ALTER INDEX gold.fact_earthquake_pkey RENAME TO fact_earthquake_unpartitioned_pkey;

CREATE TABLE gold.fact_earthquake (
    event_id          TEXT NOT NULL,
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
    loaded_at         TIMESTAMPTZ NOT NULL,
    CONSTRAINT fact_earthquake_pkey PRIMARY KEY (event_id, event_time)
) PARTITION BY RANGE (event_time);

-- One partition per UTC year that gold.dim_date covers, plus a default partition as a safety net.
DO $$
BEGIN
    FOR partition_year IN 2000..2035 LOOP
        EXECUTE format(
            'CREATE TABLE gold.%I PARTITION OF gold.fact_earthquake FOR VALUES FROM (%L) TO (%L)',
            'fact_earthquake_' || partition_year,
            partition_year || '-01-01 00:00:00+00',
            (partition_year + 1) || '-01-01 00:00:00+00'
        );
    END LOOP;
END
$$;

CREATE TABLE gold.fact_earthquake_default PARTITION OF gold.fact_earthquake DEFAULT;

INSERT INTO gold.fact_earthquake (
    event_id, earthquake_key, date_key, network_key, mag_type_key, event_type_key, event_time,
    latitude, longitude, depth_km, magnitude, significance, felt_reports, station_count, cdi, mmi,
    azimuthal_gap, rms, source_updated_at, run_id, loaded_at
)
SELECT event_id, earthquake_key, date_key, network_key, mag_type_key, event_type_key, event_time,
       latitude, longitude, depth_km, magnitude, significance, felt_reports, station_count, cdi,
       mmi, azimuthal_gap, rms, source_updated_at, run_id, loaded_at
FROM gold.fact_earthquake_unpartitioned;

DO $$
DECLARE
    copied BIGINT := (SELECT count(*) FROM gold.fact_earthquake);
    original BIGINT := (SELECT count(*) FROM gold.fact_earthquake_unpartitioned);
BEGIN
    IF copied <> original THEN
        RAISE EXCEPTION 'Copied % fact rows but the old table has %', copied, original;
    END IF;
END
$$;

DROP TABLE gold.fact_earthquake_unpartitioned;

-- 02_region_magnitude: rows in the order of its ORDER BY, so the LIMIT stops early.
CREATE INDEX fact_earthquake_magnitude_idx ON gold.fact_earthquake (magnitude DESC, event_id);

COMMENT ON TABLE gold.fact_earthquake IS
    'One row per earthquake event, pointing to the current version in dim_earthquake; '
    'partitioned by the UTC year of event_time.';
