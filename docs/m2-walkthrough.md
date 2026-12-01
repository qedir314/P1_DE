# M2 walkthrough speaker notes

Use the full dataset and the saved plans for the examples. Before the walkthrough, open the README
data model, the migration runner, the bulk loader, `gold/scd2.py`, `gold/facts.py`, and the
before and after plans of query 01.

## 0:00–2:00 · Schema and loading

Open the migrations folder, then `run_migrations()` and `bulk_upsert()`.
[Migration runner](../src/quake_pipeline/db/migrate.py) · [Migrations](../migrations/) · [Bulk loader](../src/quake_pipeline/db/bulk.py)

> My part is the database: the schema and its migrations, bulk loading, the gold star schema with
> its SCD Type 2 dimension, performance tuning and the SQL analytics.
>
> Every schema change is a numbered SQL file. The runner takes an advisory lock, applies the files
> that are not recorded yet in name order, and commits each file together with its row and SHA-256
> checksum in `ops.schema_migrations`. PostgreSQL rolls DDL back too, so a failing file leaves
> nothing half-built. An applied file is never edited: the runner refuses a changed checksum, and a
> change goes into a new file, as 010, 011 and 012 did.
>
> Bronze, the silver staging table and quarantine are written with `bulk_upsert`. It streams the
> rows with `COPY` into a temporary table and moves them with one `INSERT ... ON CONFLICT`. That
> wrote 100,000 rows in 0.6 s, against 38 s with one `INSERT` per row. It does not commit: the
> caller decides the transaction.

Point to `_apply()` with its one transaction per file, and to the `ON CONFLICT` columns that
`bulk_upsert()` receives from each caller.

## 2:00–4:00 · One fact per event, one dimension row per version

Open the star schema and the SCD2 example. [Data model](../README.md#data-model) · [SCD2 example](../README.md#example-one-event-with-two-versions) · [SCD2 code](../src/quake_pipeline/gold/scd2.py)

> The fact has one row per earthquake event, with the measures and five integer keys. The
> dimension `gold.dim_earthquake` has one row per version of an event's descriptive attributes.
> `valid_from` is the USGS `updated` time of the version, `valid_to` the start of the next one, and
> `is_current` marks the open version; a partial unique index allows only one current row per
> event.
>
> Six columns are tracked: title, place, region, status, alert and tsunami. A change in one of them
> closes the current version and opens a new one. A corrected `url` is copied onto every version,
> and the measures live in the fact, so they open no version. Event `ci41580808` shows it on real
> data: loaded as `automatic` by the backfill, `reviewed` after the first incremental run, and the
> fact row points to the current version.

Point to `TRACKED_COLUMNS` and to the two versions of `ci41580808` in the README.

## 4:00–6:00 · The gold load and a crash in the middle

Open `load_gold()` and `upsert_facts()`. [Gold load](../src/quake_pipeline/gold/facts.py) · [Event time table](../migrations/012_fact_event_time.sql)

> The whole gold load is one transaction: the Type 1 dimensions, the SCD2 changes, the fact and the
> watermark `gold_last_silver_loaded_at`. It reads only silver rows loaded after that watermark.
> The fact upsert updates a row only when a value really differs, by `IS DISTINCT FROM`, so a
> reload of unchanged data changes nothing.
>
> If gold stops after closing an old version but before writing the fact, the transaction rolls
> back all of it, the watermark included. The next load reads the same silver rows from the old
> watermark and repeats the work.
>
> Since the fact is partitioned by year, its key is `(event_id, event_time)`. The table
> `gold.fact_event_time` holds the one allowed time per event, and the fact has a foreign key to
> it, so the database still rejects a second row for an event. When USGS moves an event's time,
> the load deletes the old row, updates the time, then inserts the row into its new partition.

Point to the order in `upsert_facts()`, the delete before the time update, and to
`test_crash_during_revision_load_keeps_previous_state_then_recovers` and
`test_database_rejects_a_second_row_for_an_event`.
[Fact load tests](../tests/integration/test_fact_load.py) · [Partition tests](../tests/integration/test_partitioned_fact.py)

## 6:00–8:00 · Performance with proof

Open the before and after plans of query 01, then the summary table of the report.
[Before](../sql/performance/plans/before/01_fact_date_range.txt) · [After](../sql/performance/plans/after/01_fact_date_range.txt) · [Performance report](performance-report.md)

> I measured six slow queries on 1,471,469 rows with `EXPLAIN (ANALYZE, BUFFERS)`: one warm-up,
> five runs, the median. Query 01 asks for July 2019. Before, it scanned the whole 243 MB fact and
> threw away 1.43 million rows. After partitioning by year, the plan scans only
> `fact_earthquake_2019`, every page already in PostgreSQL's cache, in 14 ms instead of 97 ms.
>
> The other techniques: an index on `(magnitude DESC, event_id)` made query 02 61 times faster, a
> partial index made query 03 7 times faster, and a GIN index on the bronze JSON made query 05 22
> times faster. Query 06 filters on a function of the time, which blocks pruning; rewritten as a
> date range it got 4.3 times faster.
>
> It has a price. The GIN index is 540 MB, and a full reload of gold takes 168 s instead of 80 s,
> mostly for keeping `event_id` unique. These timings cover full reloads. Routine incremental runs
> process fewer rows, so we expect less overhead for those runs.

Point to `Seq Scan on fact_earthquake_2019` and `shared hit` in the after plan.

## 8:00–10:00 · Analytics, idempotency and questions

> Eight of the nine analytics queries use window functions on gold, including `LAG` for month-on-month
> change over a calendar from `gold.dim_date`, so an empty month counts as zero; `ROW_NUMBER` for
> the three strongest events per region and year; a seven-row frame for a moving average. The
> aftershock query uses a time-range join and aggregation. Its window is `INTERVAL '168 hours'`, because `'7 days'` follows the session time zone
> across daylight-saving changes.
>
> Idempotency is checked by tests that run the same load twice and compare checksums of the
> published data: bronze, silver, quarantine, the four dimensions a run writes and the fact. The full backfill
> proved it on real data: a second run made no request and changed no count.

Open one analytics file and the idempotency evidence, then take a question from each teammate.
[Analytics queries](../README.md#analytics-queries) · [Idempotency](../README.md#idempotency)

| If asked | Answer |
| --- | --- |
| Why surrogate keys in the fact? | They are small fixed-width integers, so the 1.47 million fact rows and their joins stay compact, and a code is stored once in its dimension. |
| Why is the fact's key `(event_id, event_time)`? | PostgreSQL needs the partition key in every unique constraint. `gold.fact_event_time` and the foreign key keep `event_id` unique anyway, without a trigger that would search every partition. |
| What does a `url`-only revision report? | `rows_gold` 1 and `scd2_versions_opened` 0. `url` is not tracked, but USGS moves `source_updated_at` with every revision, and the fact stores it. |
| How do we rebuild gold from silver? | Empty the fact, `gold.fact_event_time` and the dimensions except `gold.dim_date` in one `TRUNCATE`, and delete the gold watermark. It loses the SCD2 history, because silver keeps only the newest version. |
| What did the full backfill take? | 31 minutes for 1,471,388 records, mostly the API's request spacing; 91 were quarantined. A second run took 0.4 s and changed nothing. |

**Design decision.** The SCD Type 2 dimension is `gold.dim_earthquake`. A small `dim_network` fed
from a seed file was the alternative, but its changes could only be simulated; the earthquake
dimension versions real USGS revisions. [Shared contract](contract.md#gold)

## Pull requests to review before presenting

| Area | Pull requests |
| --- | --- |
| Migrations, connection, bronze, bulk loading | [Migration runner #30](https://github.com/qedir314/P1_DE/pull/30) · [Connection #31](https://github.com/qedir314/P1_DE/pull/31) · [Bronze #32](https://github.com/qedir314/P1_DE/pull/32) · [Bulk loader #40](https://github.com/qedir314/P1_DE/pull/40) |
| Gold star schema and SCD2 | [Star schema #66](https://github.com/qedir314/P1_DE/pull/66) · [SCD2 and fact load #67](https://github.com/qedir314/P1_DE/pull/67) |
| Analytics and performance | [Analytics #70](https://github.com/qedir314/P1_DE/pull/70) · [Baseline #71](https://github.com/qedir314/P1_DE/pull/71) · [Partitioning and indexes #77](https://github.com/qedir314/P1_DE/pull/77) |
| Idempotency, backfill and README | [Idempotency tests #72](https://github.com/qedir314/P1_DE/pull/72) · [Full backfill record #43](https://github.com/qedir314/P1_DE/issues/43) · [Data model README #78](https://github.com/qedir314/P1_DE/pull/78) |

After presenting, record the date, the two attendees, one recovery question you answered, and
your SCD2 design decision on [issue #57](https://github.com/qedir314/P1_DE/issues/57).
