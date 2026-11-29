-- Question: Which 20 regions have the most events whose current version is still automatic, not reviewed?
-- Why slow today: the only index that knows is_current is the partial unique index on event_id,
-- which cannot find rows by status, so the whole dimension is read.
-- Literals: status 'automatic' keeps 182,141 of 1,471,469 current versions (about 12 percent,
-- slightly above the 10 percent guideline for the other queries).
SELECT d.region, count(*) AS events
FROM gold.dim_earthquake AS d
WHERE d.is_current
  AND d.status = 'automatic'
GROUP BY d.region
ORDER BY events DESC, d.region
LIMIT 20;
