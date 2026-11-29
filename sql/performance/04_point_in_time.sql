-- Question: How many events of 2024 had each status, as the dimension knew them at 2025-01-01 00:00 UTC?
-- Why slow today: the year filter has no index on event_time, so the whole fact is read, and the
-- planner joins it to a full scan of gold.dim_earthquake instead of using the unique index on
-- (event_id, valid_from).
-- Literals: 2024 holds 155,840 events; 142,095 of them have a stored version valid at the moment,
-- the others were first stored with a version that starts later.
SELECT d.status, count(*) AS events
FROM gold.fact_earthquake AS f
JOIN gold.dim_earthquake AS d
  ON d.event_id = f.event_id
 AND d.valid_from <= TIMESTAMPTZ '2025-01-01 00:00:00+00'
 AND d.valid_to > TIMESTAMPTZ '2025-01-01 00:00:00+00'
WHERE f.event_time >= TIMESTAMPTZ '2024-01-01 00:00:00+00'
  AND f.event_time < TIMESTAMPTZ '2025-01-01 00:00:00+00'
GROUP BY d.status
ORDER BY events DESC;
