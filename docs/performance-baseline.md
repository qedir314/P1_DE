# Performance baseline

The "before" state of six slow queries on the full dataset, measured before any performance
migration exists. The performance report (M2-11) measures the same queries the same way with
`--label after` and compares against this page.

## Method

- Dataset: the full backfill of 2018-01-01 to 2026-11-27 plus two incremental runs, with
  1,471,469 rows in `gold.fact_earthquake`. Migrations `001` to `006` only, none numbered `010`
  or above.
- The scheduler and every pipeline container were stopped; nothing else used the database.
- Statistics were refreshed once before measuring. The plain `VACUUM (ANALYZE)` failed with
  `could not resize shared memory segment ... No space left on device`: a parallel vacuum asks for
  a shared memory segment of about `maintenance_work_mem` (256 MB), and the container's `/dev/shm`
  is 256 MB (`shm_size` in `compose.yaml`). `PARALLEL 0` cleans the indexes in one process and
  needs no such segment; the result of the vacuum is the same.
- For each query: one warm-up run, then five runs of `EXPLAIN (ANALYZE, BUFFERS)`. The time is
  the `Execution Time` line of the plan, the reported value is the median of the five, and the
  saved plan is the plan of the median run. Every run is a read-only transaction.
- No planner setting was changed for the measurement.
- Query 02 was measured again on 2026-11-29, with the same command and method, after a review of
  this baseline: 27 events tie at magnitude 6.00 at its cutoff and only 20 of them fit into the
  100 rows, so `f.event_id` was added as a tie-breaker to its `ORDER BY`. Without it a different
  plan after an optimization could return other events. Its row, its plan and its spread below
  come from that re-measurement; the other five queries did not change.

```bash
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "VACUUM (ANALYZE, PARALLEL 0) bronze.earthquakes_raw, silver.earthquakes, gold.dim_earthquake, gold.fact_earthquake"'
set -a; . ./.env; set +a
POSTGRES_HOST=localhost POSTGRES_DB=quakes python -m quake_pipeline.db.benchmark --label before
```

## Environment

Machine: Intel Core i7-14650HX (16 cores, 24 threads), 31.6 GB RAM, NVMe SSD, Windows 11 Pro.
Docker Desktop 29.5.3 gives its VM 24 CPUs and 15.4 GiB of memory. The PostgreSQL container is
limited to 2 GB of memory (`mem_limit: 2g`) with a 256 MB `/dev/shm`.

PostgreSQL 16.16 (Debian 16.16-1.pgdg13+1) on x86_64-pc-linux-gnu, from
[`summary.md`](../sql/performance/plans/before/summary.md):

| setting | value |
| --- | --- |
| shared_buffers | 512MB |
| work_mem | 16MB |
| maintenance_work_mem | 256MB |
| effective_cache_size | 1536MB |
| random_page_cost | 4 |
| max_parallel_workers_per_gather | 2 |
| jit | on |

| table | rows | table size | index size |
| --- | ---: | ---: | ---: |
| bronze.earthquakes_raw | 1,471,580 | 1519 MB | 206 MB |
| silver.earthquakes | 1,471,469 | 562 MB | 53 MB |
| gold.dim_earthquake | 1,471,476 | 439 MB | 133 MB |
| gold.fact_earthquake | 1,471,469 | 243 MB | 58 MB |

Existing indexes on the tables these queries read:

- `bronze.earthquakes_raw`: the primary key on `bronze_id` and the unique index on `payload_hash`.
- `gold.fact_earthquake`: the primary key on `event_id` only. Nothing on `event_time`,
  `magnitude` or the dimension keys.
- `gold.dim_earthquake`: the primary key on `earthquake_key`, the unique index on
  `(event_id, valid_from)` and the partial unique index `uq_dim_earthquake_current` on `event_id`
  `WHERE is_current`.
- The other indexes (the small dimensions, silver) are listed in `summary.md`.

## Results

| query | question | median ms | min ms | max ms | SQL | plan |
| --- | --- | ---: | ---: | ---: | --- | --- |
| 01 | events and average magnitude per day of July 2019 | 96.966 | 92.480 | 107.257 | [sql](../sql/performance/01_fact_date_range.sql) | [plan](../sql/performance/plans/before/01_fact_date_range.txt) |
| 02 | 100 strongest magnitude 4+ events in Indonesia | 153.054 | 143.986 | 156.025 | [sql](../sql/performance/02_region_magnitude.sql) | [plan](../sql/performance/plans/before/02_region_magnitude.txt) |
| 03 | top 20 regions by current automatic events | 116.089 | 111.235 | 140.337 | [sql](../sql/performance/03_current_unreviewed.sql) | [plan](../sql/performance/plans/before/03_current_unreviewed.txt) |
| 04 | status of 2024 events as known at 2025-01-01 | 302.651 | 284.330 | 314.516 | [sql](../sql/performance/04_point_in_time.sql) | [plan](../sql/performance/plans/before/04_point_in_time.txt) |
| 05 | quarry blasts in bronze (JSONB containment) | 357.052 | 354.085 | 770.160 | [sql](../sql/performance/05_bronze_jsonb_filter.sql) | [plan](../sql/performance/plans/before/05_bronze_jsonb_filter.txt) |
| 06 | events per month of 2024, year filter through a function | 181.759 | 172.277 | 188.103 | [sql](../sql/performance/06_year_filter_function.sql) | [plan](../sql/performance/plans/before/06_year_filter_function.txt) |

All six plans read the whole table that dominates their time with a parallel sequential scan
(two workers plus the leader, shown as `loops=3`; row numbers per node are averages per process).

### Spread between runs

The benchmark was run three times in a row, a few seconds apart, with the same data and settings.
The committed plans are from run 2. For query 02 the three runs are those of its re-measurement
with the tie-breaker, run the same way. The medians:

| query | run 1 | run 2 (committed) | run 3 |
| --- | ---: | ---: | ---: |
| 01 | 55.787 | 96.966 | 70.495 |
| 02 | 153.736 | 153.054 | 149.593 |
| 03 | 126.828 | 116.089 | 83.972 |
| 04 | 303.939 | 302.651 | 217.836 |
| 05 | 333.937 | 357.052 | 371.774 |
| 06 | 266.427 | 181.759 | 171.597 |

The plans were the same in all runs; only the times moved, by up to 1.7 times. Two causes are
visible in the plans and the setup. First, even in a warm run most pages are `read`, not `hit`: a
sequential scan of a table larger than a quarter of `shared_buffers` uses a small ring of buffers,
so its pages do not stay in PostgreSQL's cache and come from the operating system's cache each
time. That cache lives inside the container's 2 GB limit, which cannot hold the whole 3.2 GB
database, so it depends on what was read just before. Second, the laptop's CPU has fast and slow
cores, and the operating system decides where each worker runs. An improvement in M2-11 therefore
only counts when it is much larger than this spread, and the "after" run must use the same method.

## Why each query is slow

### 01 · Date range on the fact

The time goes into `Parallel Seq Scan on fact_earthquake f`. Each of the three processes keeps
13,222 rows (39,666 in total, the month of July 2019) and removes 477,268 rows by the filter on
`event_time`, so about 1.43 million rows are read only to be thrown away. The scan touches all
31,091 pages of the table (3,521 hit, 27,570 read) and ends after about 84 ms of the 96.966 ms;
the grouping of 31 days afterwards is cheap. M2-11 could add a B-tree index on
`gold.fact_earthquake (event_time)` or partition the fact by `event_time`, so only July 2019 is
read.

### 02 · Region and magnitude

`Parallel Seq Scan on fact_earthquake f` with the filter `magnitude >= 4.0` keeps 46,229 rows per
process (about 139,000 in total) and removes 444,261 per process, reading all 31,091 pages (2,370
hit, 28,721 read). Each process then sorts its rows by `magnitude DESC, event_id` (quicksort,
about 4.4 MB); rows with the same magnitude are also compared by the text `event_id`.
`Gather Merge` hands the rows over in that order to a `Nested Loop`, which looks each one up
with `Index Scan using dim_earthquake_pkey` and keeps it only if `region = 'Indonesia'`: 1,132
lookups (`loops=1132`, 4,528 buffer hits) give the 100 rows. In this plan the scan ends at about
50 ms and the sort at about 140 ms of the 153.054 ms, so the sort takes most of the time. M2-11
could add an index on `gold.fact_earthquake (magnitude DESC, event_id)`, in the same order as the
`ORDER BY`, so the rows come out already sorted and the `Limit` stops after about a thousand of
them instead of scanning and sorting the whole table.

### 03 · Current automatic versions

`Parallel Seq Scan on dim_earthquake d` with the filter `is_current AND status = 'automatic'`
keeps 60,714 rows per process (about 182,100 in total) and removes 429,778 per process. It reads all
56,225 pages of the dimension (13,046 hit, 43,179 read) and ends after about 99 ms of the
116.089 ms; the group by region and the sort of 16 regions are cheap. This filter keeps about 12
percent of the current versions, more than the other queries keep. A partial index on
`gold.dim_earthquake (region) WHERE is_current AND status = 'automatic'` would still let
PostgreSQL read about 182,000 small index entries instead of the whole 439 MB table.

### 04 · Point in time

This plan does not use the unique index on `(event_id, valid_from)`: the planner estimates a
`Parallel Hash Join` of two full scans as cheaper than probing that index once for each 2024
event. The fact side,
`Parallel Seq Scan on fact_earthquake f` for 2024, keeps 51,947 rows per process (about 155,800
in total) and removes 438,543 per process; it builds a 9.4 MB hash table. The dimension side,
`Parallel Seq Scan on dim_earthquake d`, keeps 385,196 rows per process that are valid at the
moment and removes 105,296, reading all 56,225 pages of the dimension (13,910 hit, 42,315 read)
in about 98 ms per process. The join returns 47,365 rows per process (142,095 in total), and JIT
compilation adds 27.286 ms of the 302.651 ms. In total the query touches 87,332 pages (18,695 hit,
68,637 read). M2-11 could make the fact side small first, with an index on `event_time` or a
partition for 2024; with far fewer fact rows a nested loop over the `(event_id, valid_from)` index
may become cheaper than scanning the whole dimension.

### 05 · JSONB filter on bronze

`Parallel Seq Scan on earthquakes_raw b` applies the containment filter to every row: it keeps
4,056 rows per process (12,168 in total) and removes 486,471 per process. It reads all 194,337
pages of the largest table (37,095 hit, 157,242 read, about 1.5 GB) and ends after about 334 ms
of the 357.052 ms; JIT compilation adds 16.073 ms. One of the five runs took 770 ms, which the
median ignores. M2-11 could add a GIN index on `payload` with the `jsonb_path_ops` operator
class, which supports `@>`, so only the matching rows are visited.

### 06 · Year filter through a function

`Parallel Seq Scan on fact_earthquake f` computes
`EXTRACT(year FROM (event_time AT TIME ZONE 'UTC'))` for every row, keeps 51,947 rows per process
and removes 438,543 per process, over all 31,091 pages (5,345 hit, 25,746 read); the scan ends
after about 151 ms of the 181.759 ms. The planner has no statistics for the expression and
estimates 3,066 rows per process instead of 51,947. The kept rows are then sorted by the month
expression (1.5 MB per process) for the grouping. Because the column is wrapped in a function,
neither an index on `event_time` nor a partition by `event_time` could be used even if they
existed. M2-11 rewrites the filter as the range
`event_time >= '2024-01-01 00:00:00+00' AND event_time < '2025-01-01 00:00:00+00'`, which both
can use.
