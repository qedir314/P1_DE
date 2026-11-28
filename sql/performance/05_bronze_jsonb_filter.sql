-- Question: How many raw records in bronze are quarry blasts, and when was the latest one stored?
-- Why slow today: bronze has no index on payload, so the containment test runs on the JSONB of
-- every row of the largest table.
-- Literals: properties.type 'quarry blast' matches 12,168 of 1,471,580 bronze rows (under 1
-- percent).
SELECT count(*) AS records, max(b.ingested_at) AS last_ingested_at
FROM bronze.earthquakes_raw AS b
WHERE b.payload @> '{"properties": {"type": "quarry blast"}}'::jsonb;
