-- Question: How many events happened in each month of 2024?
-- Why slow today: the filter wraps event_time in EXTRACT, so no index on event_time and no
-- partition by event_time could be used; every row is read and the function computed for each.
-- Literals: the year 2024 (155,840 events). The function on the column is deliberate: it is the
-- query-rewrite example of the performance report.
SELECT EXTRACT(MONTH FROM f.event_time AT TIME ZONE 'UTC')::int AS month, count(*) AS events
FROM gold.fact_earthquake AS f
WHERE EXTRACT(YEAR FROM f.event_time AT TIME ZONE 'UTC') = 2024
GROUP BY month
ORDER BY month;
