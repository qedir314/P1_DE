-- Question: How long does it take from the first version we stored of an event until its reviewed version, per network?
-- Technique: CTE + ROW_NUMBER + aggregates with FILTER, over the SCD Type 2 history
-- Tables: gold.dim_earthquake, gold.fact_earthquake, gold.dim_network
-- Limit: the dimension keeps only the version current at each gold load, so a version replaced between two loads is never seen.
WITH versions AS (
    SELECT event_id,
           status,
           valid_from,
           ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY valid_from) AS version_number
    FROM gold.dim_earthquake
),
per_event AS (
    SELECT event_id,
           MIN(valid_from) AS first_valid_from,
           MIN(status) FILTER (WHERE version_number = 1) AS first_status,
           MIN(valid_from) FILTER (WHERE status = 'reviewed') AS first_reviewed_from
    FROM versions
    GROUP BY event_id
),
reviewed_later AS (
    SELECT event_id,
           EXTRACT(EPOCH FROM first_reviewed_from - first_valid_from) / 3600 AS hours_to_review
    FROM per_event
    WHERE first_status <> 'reviewed'
      AND first_reviewed_from IS NOT NULL
)
SELECT n.network_code,
       COUNT(*) AS events_reviewed,
       ROUND(AVG(r.hours_to_review), 2) AS avg_hours_to_review,
       ROUND(MIN(r.hours_to_review), 2) AS min_hours_to_review,
       ROUND(MAX(r.hours_to_review), 2) AS max_hours_to_review
FROM reviewed_later AS r
JOIN gold.fact_earthquake AS f ON f.event_id = r.event_id
JOIN gold.dim_network AS n ON n.network_key = f.network_key
GROUP BY n.network_code
ORDER BY n.network_code;
