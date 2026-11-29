-- Question: Which are the 100 strongest events of magnitude 4 or more in Indonesia?
-- Why slow today: region lives only in gold.dim_earthquake and no index covers region or
-- magnitude, so both large tables are read in full and joined before the filters keep a few rows.
-- Literals: Indonesia holds 15,078 events (about 1 percent of the fact), almost all of magnitude
-- 4 or more, so the result is a full 100 rows.
-- Order: event_id breaks ties; 27 events share magnitude 6.00 at the cutoff and only 20 of them
-- fit, so without it another plan could return other events and before and after would differ.
SELECT f.event_id, f.event_time, f.magnitude, d.place
FROM gold.fact_earthquake AS f
JOIN gold.dim_earthquake AS d ON d.earthquake_key = f.earthquake_key
WHERE d.region = 'Indonesia'
  AND f.magnitude >= 4.0
ORDER BY f.magnitude DESC, f.event_id
LIMIT 100;
