-- Indexes for the slow queries of the performance baseline (docs/performance-baseline.md).
-- The fact table gets its index in 011, after it is rebuilt as a partitioned table.

-- 03_current_unreviewed: only the current automatic versions, small enough for an index-only scan.
CREATE INDEX dim_earthquake_current_automatic_region_idx
    ON gold.dim_earthquake (region)
    WHERE is_current AND status = 'automatic';

-- 05_bronze_jsonb_filter: jsonb_path_ops supports the containment operator @> on the payload.
CREATE INDEX earthquakes_raw_payload_path_idx
    ON bronze.earthquakes_raw USING gin (payload jsonb_path_ops);
