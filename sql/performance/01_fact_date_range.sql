-- Question: How many events happened on each UTC day of July 2019, and how strong were they on average?
-- Why slow today: gold.fact_earthquake has no index on event_time, so the whole fact is read to
-- keep one month of it.
-- Literals: July 2019 is the busiest month of the full dataset (39,666 events, under 3 percent of
-- the fact); the bounds are a half-open month in UTC.
SELECT f.date_key,
       count(*) AS events,
       round(avg(f.magnitude), 2) AS avg_magnitude
FROM gold.fact_earthquake AS f
WHERE f.event_time >= TIMESTAMPTZ '2019-07-01 00:00:00+00'
  AND f.event_time < TIMESTAMPTZ '2019-08-01 00:00:00+00'
GROUP BY f.date_key
ORDER BY f.date_key;
