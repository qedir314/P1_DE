# Performance report

What the optimizations of migrations 010 and 011 and one query rewrite did to the six slow queries
of the [performance baseline](performance-baseline.md), measured the same way on the same data,
and what they cost.

## Method

- Machine, PostgreSQL 16.16 and its settings are those of the baseline page: Intel Core i7-14650HX,
  31.6 GB RAM, NVMe SSD, Windows 11 Pro, Docker Desktop 29.5.3; the PostgreSQL container is limited
  to 2 GB with `shared_buffers=512MB`, `work_mem=16MB`, `max_parallel_workers_per_gather=2`, `jit=on`.
  No setting was changed.
- Dataset: the full backfill plus two incremental runs, 1,471,469 rows in `gold.fact_earthquake`,
  the same rows before and after. After the migrations, `count(*)` and `count(DISTINCT event_id)` of
  the fact are both 1,471,469, equal to `silver.earthquakes`.
- The six query files of `sql/performance/` are unchanged. The rewrite of query 06 is a separate
  file in `sql/performance/rewrites/`.
- After applying 010 and 011 with the `migrate` command, the four tables were vacuumed and analyzed
  exactly as for the baseline (`VACUUM (ANALYZE, PARALLEL 0)`).
- Migration 012 (`gold.fact_event_time`, see "Keeping `event_id` unique") was added after these
  measurements. None of the six queries reads that table, so the query times were not measured
  again; its cost is in "Cost".
- Each query: one warm-up run, then five runs of `EXPLAIN (ANALYZE, BUFFERS)` in a read-only
  transaction; the median `Execution Time` is reported and the plan of the median run is saved. The
  benchmark ran three times in a row; the committed plans are from run 2, as for the baseline.

```bash
POSTGRES_HOST=localhost POSTGRES_DB=quakes python -m quake_pipeline migrate
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "VACUUM (ANALYZE, PARALLEL 0) bronze.earthquakes_raw, silver.earthquakes, gold.dim_earthquake, gold.fact_earthquake"'
POSTGRES_HOST=localhost POSTGRES_DB=quakes python -m quake_pipeline.db.benchmark --label after
POSTGRES_HOST=localhost POSTGRES_DB=quakes python -m quake_pipeline.db.benchmark --label after --queries-dir sql/performance/rewrites --output-dir sql/performance/plans/after/rewrites
```

## Summary

| query | technique | before ms | after ms | speed-up | before plan | after plan |
| --- | --- | ---: | ---: | ---: | --- | --- |
| 01 date range on the fact | partitioning (pruning) | 96.966 | 14.066 | 6.9× | [before](../sql/performance/plans/before/01_fact_date_range.txt) | [after](../sql/performance/plans/after/01_fact_date_range.txt) |
| 02 region and magnitude | index `(magnitude DESC, event_id)` | 153.054 | 2.493 | 61.4× | [before](../sql/performance/plans/before/02_region_magnitude.txt) | [after](../sql/performance/plans/after/02_region_magnitude.txt) |
| 03 current automatic versions | partial index | 116.089 | 16.903 | 6.9× | [before](../sql/performance/plans/before/03_current_unreviewed.txt) | [after](../sql/performance/plans/after/03_current_unreviewed.txt) |
| 04 point in time | partitioning (pruning, fact side only) | 302.651 | 143.303 | 2.1× | [before](../sql/performance/plans/before/04_point_in_time.txt) | [after](../sql/performance/plans/after/04_point_in_time.txt) |
| 05 JSONB filter on bronze | GIN index `jsonb_path_ops` | 357.052 | 16.164 | 22.1× | [before](../sql/performance/plans/before/05_bronze_jsonb_filter.txt) | [after](../sql/performance/plans/after/05_bronze_jsonb_filter.txt) |
| 06 year filter, original | partitioning: no pruning (see below) | 181.759 | 108.402 | 1.7× | [before](../sql/performance/plans/before/06_year_filter_function.txt) | [after](../sql/performance/plans/after/06_year_filter_function.txt) |
| 06 year filter, rewritten | query rewrite to a range + pruning | 181.759 | 42.456 | 4.3× | [before](../sql/performance/plans/before/06_year_filter_function.txt) | [after](../sql/performance/plans/after/rewrites/06_year_filter_function.txt) |

Medians of the three after runs, against the three baseline runs, show that the gains are larger
than the run-to-run spread of this laptop (up to 1.7 times, see the baseline page):

| query | before runs | after runs |
| --- | --- | --- |
| 01 | 55.787, 96.966, 70.495 | 15.632, 14.066, 14.035 |
| 02 | 153.736, 153.054, 149.593 | 3.823, 2.493, 2.404 |
| 03 | 126.828, 116.089, 83.972 | 17.611, 16.903, 17.927 |
| 04 | 303.939, 302.651, 217.836 | 134.861, 143.303, 136.431 |
| 05 | 333.937, 357.052, 371.774 | 15.502, 16.164, 14.743 |
| 06 original | 266.427, 181.759, 171.597 | 102.527, 108.402, 105.675 |
| 06 rewritten | (same as 06) | 43.586, 42.456, 40.765 |

One effect runs through several queries. Each yearly partition of the fact (about 25 to 35 MB) is
smaller than a quarter of `shared_buffers`, so a sequential scan of it keeps its pages in
PostgreSQL's cache; the whole 243 MB table scanned at once went through a small ring of buffers and
was read from the operating system's cache every time. After the change the fact pages show up as
`shared hit` instead of `read`. That makes every scan of the fact cheaper, also where nothing was
pruned.

## Per query

### 01 · Date range on the fact

Before, `Parallel Seq Scan on fact_earthquake` read all 31,091 pages and threw away about 1.43
million rows to keep July 2019. After, the plan contains only `Seq Scan on fact_earthquake_2019`:
the planner removed the other 36 partitions because the `WHERE` compares the partition key with
constants. It reads 3,984 pages, all from the cache (`shared hit=3984`), and removes 149,248 rows
of 2019 outside July. No parallel workers are needed any more. 96.966 ms → 14.066 ms.

### 02 · Region and magnitude

Before, the whole fact was scanned and about 139,000 rows were sorted by
`magnitude DESC, event_id` before the first one could be joined. The new index
`fact_earthquake_magnitude_idx (magnitude DESC, event_id)` has exactly the order of the
`ORDER BY`. The plan now is a `Merge Append` of one `Index Scan` per partition, which hands the rows
out already sorted, and the `Nested Loop` to `dim_earthquake` stops when the `Limit` has its 100
Indonesian rows: 1,132 fact rows are read instead of all of them, with 5,730 buffer hits.
153.054 ms → 2.493 ms. The brief proposed an index on `dim_earthquake (region)` instead; the plan
spent its time scanning and sorting the fact, and the fact has no index on `earthquake_key`, so
starting from the region would still have needed a full scan of the fact for the join.

### 03 · Current automatic versions

The partial index `dim_earthquake_current_automatic_region_idx` on `(region)` contains only the
rows with `is_current AND status = 'automatic'`, about 182,000 of 1.47 million versions, in
1,248 kB. The plan is a `Parallel Index Only Scan` on it: the region is in the index and the
visibility map is set after `VACUUM`, so the table is not touched. 174 buffer hits instead of
56,225 pages. 116.089 ms → 16.903 ms; most of the remaining time is the start of the parallel
workers.

### 04 · Point in time

The fact side is pruned to `fact_earthquake_2024` and takes about 5 ms per process instead of about
60 ms. The dimension side does not change: `Parallel Seq Scan on dim_earthquake` still reads the
whole table (48,123 pages read) and keeps 385,196 rows per process, and the planner still does not
use the unique index on `(event_id, valid_from)`. With the smaller cost estimate, JIT compilation
(27 ms before) no longer starts. 302.651 ms → 143.303 ms, so this query is only half solved; see
"What did not help".

### 05 · JSONB filter on bronze

The GIN index `earthquakes_raw_payload_path_idx` with the `jsonb_path_ops` operator class supports
`@>`. The plan is a `Bitmap Index Scan` on it that finds the 12,168 quarry blasts, then a
`Bitmap Heap Scan` that visits only their pages: 11,755 buffer hits instead of 194,337 pages.
357.052 ms → 16.164 ms. It is also the most expensive index of this change (see "Cost").

### 06 · Year filter through a function

The original query is unchanged on purpose and shows what partitioning cannot do: its filter
`EXTRACT(year FROM (event_time AT TIME ZONE 'UTC')) = 2024` is not a comparison of the partition key
with a constant, so no partition is removed. The plan is a `Parallel Append` over all 37 partitions
that still reads all 31,208 pages; it is faster (181.759 ms → 108.402 ms) only because those pages
are now cache hits.

The rewrite in `sql/performance/rewrites/06_year_filter_function.sql` asks the same question with
`event_time >= TIMESTAMPTZ '2024-01-01 00:00:00+00' AND event_time < TIMESTAMPTZ '2025-01-01
00:00:00+00'`. It returns the same rows (`test_rewrite_returns_same_rows`), and its plan is a single
`Seq Scan on fact_earthquake_2024`: 3,294 pages, 42.456 ms.

## What did not help

- **Partitioning for the original query 06.** As described above, a function around the partition
  key prevents pruning. The time fell only through the cache effect; the rewrite is the real fix.
- **Query 04 is only half faster.** Pruning shrank the fact side, but the time is now in the full
  scan of `gold.dim_earthquake` for the point-in-time condition, and the planner still prefers a
  hash join over probing the `(event_id, valid_from)` index for 155,840 events. A further gain
  would need a different access path for the dimension (for example an index that starts with
  `valid_from`), which was not added because no other query needs it.
- **Measuring the load after `ANALYZE` of emptied tables.** While preparing the load-time
  measurement, the tables were emptied and analyzed before `load_gold`. With statistics saying
  `dim_earthquake` has 0 rows, the planner chose a plan for the SCD2 insert that rescans the growing
  table for every silver row; the load was cancelled after 43 minutes. Without that `ANALYZE` the
  planner uses a hash anti join and the same load takes about 80 seconds. A real run never analyzes
  an empty dimension before its first load, but whoever empties gold by hand should not analyze it
  before reloading.

## Keeping `event_id` unique

PostgreSQL requires the partition key in every unique constraint, so the partitioned fact's
primary key is `(event_id, event_time)` and could no longer reject a second row for the same event
in another year. Migration 012 restores the guarantee in the database: `gold.fact_event_time` holds
one row per event with its one allowed `event_time` (primary key `event_id`), and the fact has a
foreign key on `(event_id, event_time)` to it. A second fact row for an event is rejected by that
foreign key when its time differs and by the fact's primary key when it is the same
(`test_database_rejects_a_second_row_for_an_event`). When USGS revises an event's time,
`load_gold` deletes the old fact row, updates the event's time in `gold.fact_event_time` and
inserts the new row, in one transaction.

## Cost

Migration time on the full database: `010_performance_indexes.sql` 46.2 s,
`011_partition_fact.sql` 55.0 s (the copy of 1,471,469 rows into the partitions and both fact
indexes), `012_fact_event_time.sql` 12.0 s (1,471,469 rows and the foreign key check).

Sizes in `quakes`, from the `summary.md` of the before and after runs (partitions summed); the
new table was measured after migration 012:

| table | table before | table after | indexes before | indexes after |
| --- | ---: | ---: | ---: | ---: |
| bronze.earthquakes_raw | 1519 MB | 1519 MB | 206 MB | 746 MB |
| silver.earthquakes | 562 MB | 562 MB | 53 MB | 53 MB |
| gold.dim_earthquake | 439 MB | 439 MB | 133 MB | 134 MB |
| gold.fact_earthquake | 243 MB | 244 MB | 58 MB | 128 MB |
| gold.fact_event_time (new, 012) | — | 73 MB | — | 135 MB |

The GIN index alone is 540 MB, about a third of the bronze table it indexes, and every bronze
insert now also updates it. It pays off only while queries like 05 search the raw payload; if they
are rare, it is the first index to drop. The partial index costs 1,248 kB. On the fact, the primary
key on two columns and the magnitude index (54 MB) add 70 MB. `gold.fact_event_time` costs 73 MB
plus 135 MB for its two unique indexes, the price of keeping `event_id` unique in the database.

Load time was measured on `quakes_perf`, a restore of the M2-09 dump with 1,471,297 silver rows,
never on `quakes`. Before each run `gold.fact_earthquake`, `gold.dim_earthquake` and the watermark
`gold_last_silver_loaded_at` were emptied; then one `load_gold` loaded all of silver. Three runs
each, median:

| code and schema | runs | median |
| --- | --- | ---: |
| before: `main` without 010 to 012 | 78.4 s, 79.8 s, 88.1 s | 79.8 s |
| with 010 and 011 (indexes, partitioning) | 92.0 s, 87.5 s, 110.3 s | 92.0 s |
| with 010 to 012 (plus `gold.fact_event_time`) | 168.1 s, 153.4 s, 170.5 s | 168.1 s |

Partitioning and the new indexes made a full gold load about 15 percent slower: every fact row is
routed to its partition, the fact has a second index to maintain, moved events are looked up and
deleted first, and `dim_earthquake` maintains the new partial index. Keeping `event_id` unique in
the database roughly doubles the time again: every event also writes a row of
`gold.fact_event_time` with its two unique indexes, and every fact row passes a foreign key check.
A full reload of all of silver now takes about 2.1 times as long as before; an incremental run
loads a few hundred rows, where these costs are small. Each run produced 1,471,297 fact rows with as many
distinct `event_id`s. After these loads the fact has 146 MB of indexes (58 MB before),
`dim_earthquake` 160 MB (159 MB before) and `gold.fact_event_time` 73 MB with 127 MB of indexes;
indexes filled row by row during a load are larger than the ones `CREATE INDEX` builds in
`quakes`. The extra cost of the GIN index on bronze inserts was not
measured.

## Bulk loading

Bronze, the silver staging table and quarantine are written with `bulk_upsert` (M2-04,
pull request #40): one `COPY` into a temporary table and one `INSERT ... SELECT ... ON CONFLICT`.
Its benchmark of 100,000 rows in one transaction on PostgreSQL 16.16 in Docker:

| method | default `postgres:16` | Compose memory settings |
| --- | ---: | ---: |
| one `INSERT` per row | 37.87 s (2,641 rows/s) | 37.55 s |
| `bulk_upsert` (COPY) | 0.60 s (167,569 rows/s) | 0.61 s |
| speed-up | 63.5× | 61.5× |

The full backfill of 1,471,388 records then took 23 minutes 54 seconds of ingest for 1,684 API
pages, which is dominated by the API and its 0.5 s request spacing, not by the database
([issue #43](https://github.com/qedir314/P1_DE/issues/43#issuecomment-7242748209)).
