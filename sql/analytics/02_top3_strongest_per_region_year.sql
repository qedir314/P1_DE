-- Question: Which were the 3 strongest events per year in each of the 10 regions with the most events?
-- Technique: CTE + ROW_NUMBER
-- Tables: gold.fact_earthquake, gold.dim_earthquake, gold.dim_date
WITH region_counts AS (
    SELECT d.region, COUNT(*) AS event_count
    FROM gold.fact_earthquake AS f
    JOIN gold.dim_earthquake AS d ON d.earthquake_key = f.earthquake_key
    GROUP BY d.region
),
top_regions AS (
    SELECT region
    FROM region_counts
    ORDER BY event_count DESC, region
    LIMIT 10
),
ranked AS (
    SELECT d.region,
           dd.year,
           f.magnitude,
           f.event_time,
           d.title,
           f.event_id,
           ROW_NUMBER() OVER (
               PARTITION BY d.region, dd.year
               ORDER BY f.magnitude DESC, f.event_time, f.event_id
           ) AS rank_in_region_year
    FROM gold.fact_earthquake AS f
    JOIN gold.dim_earthquake AS d ON d.earthquake_key = f.earthquake_key
    JOIN gold.dim_date AS dd ON dd.date_key = f.date_key
    JOIN top_regions AS t ON t.region = d.region
    WHERE f.magnitude IS NOT NULL
)
SELECT region, year, rank_in_region_year, magnitude, event_time, title, event_id
FROM ranked
WHERE rank_in_region_year <= 3
ORDER BY region, year, rank_in_region_year;
