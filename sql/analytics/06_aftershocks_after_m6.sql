-- Question: How many events followed each magnitude 6+ event in the same region within 7 days?
-- Technique: CTE + LEFT JOIN on a time range + COUNT
-- Tables: gold.fact_earthquake, gold.dim_earthquake
-- Limit: "same region" is the text after the last comma of the place, not a distance; USGS names its largest events in place ("2025 Kamchatka Peninsula, Russia Earthquake"), so such an event forms a region of its own and shows few or no aftershocks.
-- Limit: region 'Unknown' (a place without a comma) groups unrelated events, so those mainshocks are not matched and their aftershock_count is NULL, meaning unavailable.
WITH events AS (
    SELECT f.event_id, f.event_time, f.magnitude, d.region, d.title
    FROM gold.fact_earthquake AS f
    JOIN gold.dim_earthquake AS d ON d.earthquake_key = f.earthquake_key
),
mainshocks AS (
    SELECT event_id, event_time, region, magnitude, title
    FROM events
    WHERE magnitude >= 6
)
SELECT m.event_id,
       m.event_time,
       m.region,
       m.magnitude,
       m.title,
       CASE WHEN m.region = 'Unknown' THEN NULL ELSE COUNT(a.event_id) END AS aftershock_count
FROM mainshocks AS m
LEFT JOIN events AS a
       ON a.region = m.region
      AND m.region <> 'Unknown'
      AND a.event_id <> m.event_id
      AND a.event_time > m.event_time
      -- 168 hours is always 7 x 24 hours; '7 days' would follow the session time zone across a
      -- daylight-saving change and give 167 or 169 hours.
      AND a.event_time <= m.event_time + INTERVAL '168 hours'
GROUP BY m.event_id, m.event_time, m.region, m.magnitude, m.title
ORDER BY aftershock_count DESC NULLS LAST, m.event_time, m.event_id;
