-- Question: What share of each year's events falls into each magnitude band?
-- Technique: CTE + SUM over a PARTITION BY window as the divisor
-- Tables: gold.fact_earthquake, gold.dim_date
WITH banded AS (
    SELECT dd.year,
           CASE
               WHEN f.magnitude IS NULL THEN 'unknown'
               WHEN f.magnitude < 2 THEN 'below 2'
               WHEN f.magnitude < 4 THEN '2 to 3.99'
               WHEN f.magnitude < 6 THEN '4 to 5.99'
               ELSE '6 and above'
           END AS magnitude_band,
           CASE
               WHEN f.magnitude IS NULL THEN 5
               WHEN f.magnitude < 2 THEN 1
               WHEN f.magnitude < 4 THEN 2
               WHEN f.magnitude < 6 THEN 3
               ELSE 4
           END AS band_order
    FROM gold.fact_earthquake AS f
    JOIN gold.dim_date AS dd ON dd.date_key = f.date_key
),
band_counts AS (
    SELECT year, magnitude_band, band_order, COUNT(*) AS event_count
    FROM banded
    GROUP BY year, magnitude_band, band_order
)
SELECT year,
       magnitude_band,
       event_count,
       ROUND(100.0 * event_count / SUM(event_count) OVER (PARTITION BY year), 2) AS share_pct
FROM band_counts
ORDER BY year, band_order;
