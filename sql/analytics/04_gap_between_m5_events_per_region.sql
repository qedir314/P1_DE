-- Question: How long does a region wait between two magnitude 5+ events?
-- Technique: CTE + LAG
-- Tables: gold.fact_earthquake, gold.dim_earthquake
WITH m5_events AS (
    SELECT d.region, f.event_id, f.event_time
    FROM gold.fact_earthquake AS f
    JOIN gold.dim_earthquake AS d ON d.earthquake_key = f.earthquake_key
    WHERE f.magnitude >= 5
),
gaps AS (
    SELECT region,
           event_time - LAG(event_time) OVER (
               PARTITION BY region ORDER BY event_time, event_id
           ) AS gap
    FROM m5_events
)
SELECT region,
       COUNT(*) AS m5_events,
       ROUND(EXTRACT(EPOCH FROM AVG(gap)) / 86400, 2) AS avg_gap_days,
       ROUND(EXTRACT(EPOCH FROM MAX(gap)) / 86400, 2) AS longest_gap_days
FROM gaps
GROUP BY region
HAVING COUNT(*) >= 2
ORDER BY m5_events DESC, region;
