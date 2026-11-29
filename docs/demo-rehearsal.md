# End-to-end demo rehearsal (S-03)

This run starts with a fresh clone and a separate Compose project. Use the commands in the
[README](../README.md) from the repository root. Copy `.env.example` to `.env` and set local
database credentials. Choose a free `POSTGRES_HOST_PORT` if the default port is occupied.

Compose names the project after the folder. A clone in a folder named `P1_DE` gets the project
`p1_de` and the volume `p1_de_pgdata`, the same as an existing checkout, so it would use that
checkout's database, and the README's reset (`docker compose down -v`) would delete it. Before the
first `docker compose` command, add this line to the clone's `.env`:

```sh
COMPOSE_PROJECT_NAME=quake-rehearsal
```

The first line of `docker compose config` then reads `name: quake-rehearsal`, and the database
lives in the volume `quake-rehearsal_pgdata`.

## Live demo order

| Step | Run | What to show |
| --- | --- | --- |
| 1 | [Start Compose, check service status and inspect the migration logs](../README.md#how-to-run). | PostgreSQL is healthy and the migration service exits successfully. |
| 2 | Run the README backfill for `2025-01-01` through `2025-01-05`, inclusive. | A small historical sample reaches silver and gold. |
| 3 | Run the README incremental command and capture the silver and gold counts below. | The first incremental run uses the default 30-day lookback on a fresh database. |
| 4 | Run the same incremental command again and compare counts. Optionally repeat the original backfill. | With no new upstream events or revisions, the counts match and repeated backfill chunks are skipped. |
| 5 | Run [monthly event counts and magnitude 6+ aftershocks](../README.md#analytics-queries) using `01_monthly_event_counts.sql` and `06_aftershocks_after_m6.sql`. | Both queries return rows. Counts vary with USGS revisions and the date of the demo. |
| 6 | Run `bash scripts/demo/db_not_ready.sh`. | The client retries until the database comes up. The second scenario times out with exit code 1. |
| 7 | Run `bash scripts/demo/kill_container.sh`. | The next run records the interrupted run as `failed`, skips completed chunks, and reaches the same counts as an uninterrupted run. |
| 8 | Run `bash scripts/demo/malformed_batch.sh`. | The mixed batch quarantines the invalid row. The malformed batch exits 2 and leaves published checksums unchanged. The recovery run publishes the valid rows. |
| 9 | Show the [run history](../README.md#run-history) of the rehearsal project. | The rehearsal's backfill and incremental runs show their statuses and row metrics. |

Capture counts after each incremental run using the PostgreSQL prompt from the README's
[Run history](../README.md#run-history) section.

```sql
SELECT
    (SELECT count(*) FROM silver.earthquakes) AS silver_events,
    (SELECT count(*) FROM gold.dim_earthquake) AS earthquake_versions,
    (SELECT count(*) FROM gold.fact_earthquake) AS gold_events;
```

If the repeat receives new USGS data, record the run metrics and repeat the comparison when the
source is quiet. Use the [failure and recovery section](../README.md#failure-and-recovery) to
interpret the three demo outputs. The demos use their own disposable Compose projects.

## Recorded rehearsal

`qedir314` ran the README from a fresh clone of [`02f84b3`](https://github.com/qedir314/P1_DE/commit/02f84b37da2b109cbb7faed1e4aac78779531c66)
on November 29, 2026. The end-to-end commands took **4 minutes 38 seconds**. The backfill produced
2,093 events and the first incremental run brought silver, the earthquake dimension and the fact
to 19,311 rows each. The second incremental command and a repeat of the backfill preserved those
counts. Both analytics queries returned rows and all three failure demos produced their expected
results. [Full rehearsal log and per-step timings](https://github.com/qedir314/P1_DE/issues/56#issuecomment-7261062328).

A separate check from a fresh clone of [`16ed8bd`](https://github.com/qedir314/P1_DE/commit/16ed8bd94ea8da7f0ba2850c0d2c0a154f0fb08e)
used the native CLI and PostgreSQL 16 because the local Docker daemon was unavailable. The live
USGS backfill and two incremental runs took 52.30 seconds including migrations and both analytics
queries. All three counts above stayed at 19,302 on the repeated incremental run, which fetched
four overlapping records and wrote zero rows. The analytics queries returned 107 and 72 rows.

The assignment gives no demo time limit. Compare the measured time with the slot confirmed by the
teacher. S-03 also requires an independent run by a team member who did not write the README. That
member should record their name, the tested commit, whether they needed guidance, the before and
after counts, the demo outcomes and the total time on [issue #56](https://github.com/qedir314/P1_DE/issues/56).
