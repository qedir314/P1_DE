-- Question: How many events were there per month, and how did that change from the month before?
-- Technique: CTE + LAG over a gap-free calendar of months
-- Tables: gold.fact_earthquake, gold.dim_date
-- Limit: a month without events is a row with 0, and a change from such a month has no percentage.
WITH bounds AS (
    SELECT MIN(date_key) AS first_key, MAX(date_key) AS last_key
    FROM gold.fact_earthquake
),
calendar AS (
    SELECT DISTINCT dd.year, dd.month
    FROM gold.dim_date AS dd
    JOIN bounds AS b ON dd.date_key BETWEEN b.first_key AND b.last_key
),
counts AS (
    SELECT dd.year, dd.month, COUNT(*) AS event_count
    FROM gold.fact_earthquake AS f
    JOIN gold.dim_date AS dd ON dd.date_key = f.date_key
    GROUP BY dd.year, dd.month
),
monthly AS (
    SELECT c.year, c.month, COALESCE(n.event_count, 0) AS event_count
    FROM calendar AS c
    LEFT JOIN counts AS n ON n.year = c.year AND n.month = c.month
),
with_previous AS (
    SELECT year, month, event_count,
           LAG(event_count) OVER (ORDER BY year, month) AS prev_month_count
    FROM monthly
)
SELECT year,
       month,
       event_count,
       prev_month_count,
       event_count - prev_month_count AS change,
       ROUND(100.0 * (event_count - prev_month_count) / NULLIF(prev_month_count, 0), 2) AS change_pct
FROM with_previous
ORDER BY year, month;
