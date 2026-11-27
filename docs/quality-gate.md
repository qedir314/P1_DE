# Quality gate

## What the gate does

Every silver build computes the invalid ratio of the run:

```
invalid ratio = distinct quarantined bronze rows / bronze rows validated in this run
```

The build fails when the ratio is **above** `QUALITY_MAX_INVALID_RATIO` (default `0.05`).
"Above" means strictly greater, so a ratio equal to the threshold passes, and
`QUALITY_MAX_INVALID_RATIO=1` always passes. A build that validates no rows has a ratio of
`0.0` and is not gated.

## What a `quality_failed` run leaves behind

- **Kept:** the bronze rows, the quarantine rows already committed per batch, and the staging
  table, which stays filled for inspection.
- **Unchanged:** `silver.earthquakes`, everything in gold, and the watermark
  `ops.watermarks.silver_last_bronze_id`.
- **The run:** exit code `2`, and a row in `ops.pipeline_runs` with status `quality_failed` whose
  `error_message` contains the ratio and the threshold. Its silver counts stay `0`, because
  `build_silver` raised before it could return metrics; the real counts are in the WARNING log line
  of the failed build.

## How to look at the damage

Quarantine rows per rule code, for the bronze rows the silver step has not published yet
(`0` covers a database whose first build failed, when no watermark row exists yet):

```sql
SELECT q.rule_code, count(*)
FROM silver.quarantine q
WHERE q.bronze_id > COALESCE(
    (SELECT value::bigint FROM ops.watermarks WHERE name = 'silver_last_bronze_id'), 0)
GROUP BY q.rule_code
ORDER BY count(*) DESC;
```

A few examples with their reasons:

```sql
SELECT rule_code, reason
FROM silver.quarantine
ORDER BY quarantined_at DESC
LIMIT 10;
```

## Recovery A: the data really is bad

Repeat the command that failed with the gate disabled, then go back to the normal threshold. For a
failed backfill that is the same backfill: its chunks are already `done`, so it fetches nothing new
and only validates the pending bronze rows again.

```sh
QUALITY_MAX_INVALID_RATIO=1 python -m quake_pipeline run --mode backfill --start 2025-06-01 --end 2025-06-03
```

For an incremental run the command is:

```sh
QUALITY_MAX_INVALID_RATIO=1 python -m quake_pipeline run --mode incremental
```

With Compose, add the variable to the same run:

```sh
docker compose run --rm -e QUALITY_MAX_INVALID_RATIO=1 pipeline run --mode incremental
```

That is safe because the invalid records are still kept out of silver: they remain in
`silver.quarantine` with their reasons, and only the run is allowed to finish. The watermark moves
forward, so the next normal run does not validate the same bad rows again.

## Recovery B: a rule was wrong

Fix the rule in a normal pull request, remove the quarantine rows for the pending bronze rows, then
run normally:

```sql
DELETE FROM silver.quarantine
WHERE bronze_id > COALESCE(
    (SELECT value::bigint FROM ops.watermarks WHERE name = 'silver_last_bronze_id'), 0);
```

The delete is safe because those bronze rows are validated again on the next run; it is needed
because the old quarantine rows would otherwise stay next to records that are now valid.

## What happens if nobody does anything

Every later run validates the same pending bronze rows again, together with any new ones. No row is
lost and no quarantine row is duplicated (the table is unique on `bronze_id, rule_code`), but every
run keeps failing while the bad share stays above the threshold.

## The reconciliation

The counts must always satisfy

```
bronze rows processed = silver-accepted rows + quarantined rows + superseded versions
```

where a superseded version is a valid bronze row that is neither the row silver points to nor
quarantined, while its event is present in silver through another version. Call
`quake_pipeline.silver.transform.reconcile_bronze(conn)`; it returns `bronze_rows`,
`silver_accepted`, `quarantined`, `superseded` and `unaccounted`, and `unaccounted` must stay `0`.
