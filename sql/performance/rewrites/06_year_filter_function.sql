-- Question: How many events happened in each month of 2024?
-- Rewrite of sql/performance/06_year_filter_function.sql: the same rows, but the year is a
-- half-open UTC range on the bare column event_time, so the planner can prune to the 2024
-- partition (and could use an index on event_time), which a function around the column prevents.
SELECT EXTRACT(MONTH FROM f.event_time AT TIME ZONE 'UTC')::int AS month, count(*) AS events
FROM gold.fact_earthquake AS f
WHERE f.event_time >= TIMESTAMPTZ '2024-01-01 00:00:00+00'
  AND f.event_time < TIMESTAMPTZ '2025-01-01 00:00:00+00'
GROUP BY month
ORDER BY month;
