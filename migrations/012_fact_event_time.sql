-- Database-enforced uniqueness of event_id in the partitioned fact. A unique constraint on a
-- partitioned table must contain the partition key (011), so event_id alone cannot be unique there.
-- This unpartitioned table allows exactly one event_time per event_id, and the foreign key makes
-- every fact row match it: a second fact row for the same event either has another event_time
-- (rejected by the foreign key) or the same one (rejected by the fact's primary key).

CREATE TABLE gold.fact_event_time (
    event_id   TEXT PRIMARY KEY,
    event_time TIMESTAMPTZ NOT NULL,
    CONSTRAINT fact_event_time_event_id_event_time_key UNIQUE (event_id, event_time)
);

-- Fails with a primary key violation if the fact already holds two rows for one event.
INSERT INTO gold.fact_event_time (event_id, event_time)
SELECT event_id, event_time
FROM gold.fact_earthquake;

ALTER TABLE gold.fact_earthquake
    ADD CONSTRAINT fact_earthquake_event_id_event_time_fkey
    FOREIGN KEY (event_id, event_time) REFERENCES gold.fact_event_time (event_id, event_time);

COMMENT ON TABLE gold.fact_event_time IS
    'One row per event in gold.fact_earthquake: its one allowed event_time, so the database keeps '
    'event_id unique across the partitions of the fact.';
