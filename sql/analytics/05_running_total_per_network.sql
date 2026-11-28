-- Question: How does each network's event count build up month by month within a year?
-- Technique: CTE + SUM as a running total window
-- Tables: gold.fact_earthquake, gold.dim_network, gold.dim_date
WITH monthly AS (
    SELECT n.network_code, dd.year, dd.month, COUNT(*) AS event_count
    FROM gold.fact_earthquake AS f
    JOIN gold.dim_network AS n ON n.network_key = f.network_key
    JOIN gold.dim_date AS dd ON dd.date_key = f.date_key
    GROUP BY n.network_code, dd.year, dd.month
)
SELECT network_code,
       year,
       month,
       event_count,
       SUM(event_count) OVER (PARTITION BY network_code, year ORDER BY month) AS running_total
FROM monthly
ORDER BY network_code, year, month;
