-- Question: How many events were there per month, and how did that change from the month before?
-- Technique: CTE + LAG
-- Tables: gold.fact_earthquake, gold.dim_date
-- Limit: a month without any event has no row, so LAG then compares with the last month that had one.
WITH monthly AS (
    SELECT dd.year, dd.month, COUNT(*) AS event_count
    FROM gold.fact_earthquake AS f
    JOIN gold.dim_date AS dd ON dd.date_key = f.date_key
    GROUP BY dd.year, dd.month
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
