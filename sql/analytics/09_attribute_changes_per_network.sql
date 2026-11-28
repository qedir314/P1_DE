-- Question: How often did the title or the status of an event change, per network, and how long did a replaced version stay valid?
-- Technique: CTE + LAG and ROW_NUMBER + aggregates with FILTER, over the SCD Type 2 history
-- Tables: gold.dim_earthquake, gold.fact_earthquake, gold.dim_network
-- Limit: the dimension keeps only the version current at each gold load, so a version replaced between two loads is never seen.
WITH versions AS (
    SELECT event_id,
           title,
           status,
           valid_from,
           valid_to,
           is_current,
           ROW_NUMBER() OVER by_event AS version_number,
           LAG(title) OVER by_event AS previous_title,
           LAG(status) OVER by_event AS previous_status
    FROM gold.dim_earthquake
    WINDOW by_event AS (PARTITION BY event_id ORDER BY valid_from)
),
flagged AS (
    SELECT n.network_code,
           v.version_number,
           v.is_current,
           v.valid_to - v.valid_from AS valid_for,
           v.version_number > 1 AND v.title IS DISTINCT FROM v.previous_title AS title_changed,
           v.version_number > 1 AND v.status IS DISTINCT FROM v.previous_status AS status_changed
    FROM versions AS v
    JOIN gold.fact_earthquake AS f ON f.event_id = v.event_id
    JOIN gold.dim_network AS n ON n.network_key = f.network_key
)
SELECT network_code,
       COUNT(*) FILTER (WHERE version_number = 1) AS events,
       COUNT(*) AS versions,
       COUNT(*) FILTER (WHERE version_number = 2) AS events_with_history,
       COUNT(*) FILTER (WHERE title_changed) AS title_changes,
       COUNT(*) FILTER (WHERE status_changed) AS status_changes,
       ROUND(AVG(EXTRACT(EPOCH FROM valid_for) / 3600) FILTER (WHERE NOT is_current), 2)
           AS avg_closed_version_hours
FROM flagged
GROUP BY network_code
ORDER BY network_code;
