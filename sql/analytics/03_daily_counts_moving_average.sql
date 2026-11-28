-- Question: What is the 7-day moving average of the daily event count?
-- Technique: CTE + AVG with a ROWS window frame
-- Tables: gold.fact_earthquake, gold.dim_date
-- Limit: the first six days of the range average over fewer than seven days.
WITH bounds AS (
    SELECT MIN(date_key) AS first_key, MAX(date_key) AS last_key
    FROM gold.fact_earthquake
),
daily AS (
    SELECT dd.full_date, COUNT(f.event_id) AS event_count
    FROM gold.dim_date AS dd
    JOIN bounds AS b ON dd.date_key BETWEEN b.first_key AND b.last_key
    LEFT JOIN gold.fact_earthquake AS f ON f.date_key = dd.date_key
    GROUP BY dd.full_date
)
SELECT full_date,
       event_count,
       ROUND(AVG(event_count) OVER (
           ORDER BY full_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
       ), 2) AS moving_avg_7d
FROM daily
ORDER BY full_date;
