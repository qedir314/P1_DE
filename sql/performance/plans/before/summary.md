# Benchmark: before

- Started: 2026-11-28 17:52:18 UTC
- Method: one warm-up run, then 5 runs of EXPLAIN (ANALYZE, BUFFERS) per query; the median Execution Time is reported and the plan of the median run is saved.
- PostgreSQL: PostgreSQL 16.16 (Debian 16.16-1.pgdg13+1) on x86_64-pc-linux-gnu, compiled by gcc (Debian 14.2.0-19) 14.2.0, 64-bit

## Results

| query | median ms | min ms | max ms |
| --- | ---: | ---: | ---: |
| 01_fact_date_range | 96.966 | 92.480 | 107.257 |
| 02_region_magnitude | 153.054 | 143.986 | 156.025 |
| 03_current_unreviewed | 116.089 | 111.235 | 140.337 |
| 04_point_in_time | 302.651 | 284.330 | 314.516 |
| 05_bronze_jsonb_filter | 357.052 | 354.085 | 770.160 |
| 06_year_filter_function | 181.759 | 172.277 | 188.103 |

Query 02 was measured again on 2026-11-29 at 15:41 UTC, with the same command and method, after `f.event_id` was added as a tie-breaker to its ORDER BY; its row and its plan come from that run, the other five rows from the run above.

## Settings

| setting | value |
| --- | --- |
| shared_buffers | 512MB |
| work_mem | 16MB |
| maintenance_work_mem | 256MB |
| effective_cache_size | 1536MB |
| random_page_cost | 4 |
| max_parallel_workers_per_gather | 2 |
| jit | on |

## Tables

| table | rows | table size | index size |
| --- | ---: | ---: | ---: |
| bronze.earthquakes_raw | 1471580 | 1519 MB | 206 MB |
| silver.earthquakes | 1471469 | 562 MB | 53 MB |
| gold.dim_earthquake | 1471476 | 439 MB | 133 MB |
| gold.fact_earthquake | 1471469 | 243 MB | 58 MB |

## Indexes

| table | index | definition |
| --- | --- | --- |
| bronze.earthquakes_raw | earthquakes_raw_payload_hash_key | `CREATE UNIQUE INDEX earthquakes_raw_payload_hash_key ON bronze.earthquakes_raw USING btree (payload_hash)` |
| bronze.earthquakes_raw | earthquakes_raw_pkey | `CREATE UNIQUE INDEX earthquakes_raw_pkey ON bronze.earthquakes_raw USING btree (bronze_id)` |
| gold.dim_date | dim_date_full_date_key | `CREATE UNIQUE INDEX dim_date_full_date_key ON gold.dim_date USING btree (full_date)` |
| gold.dim_date | dim_date_pkey | `CREATE UNIQUE INDEX dim_date_pkey ON gold.dim_date USING btree (date_key)` |
| gold.dim_earthquake | dim_earthquake_event_id_valid_from_key | `CREATE UNIQUE INDEX dim_earthquake_event_id_valid_from_key ON gold.dim_earthquake USING btree (event_id, valid_from)` |
| gold.dim_earthquake | dim_earthquake_pkey | `CREATE UNIQUE INDEX dim_earthquake_pkey ON gold.dim_earthquake USING btree (earthquake_key)` |
| gold.dim_earthquake | uq_dim_earthquake_current | `CREATE UNIQUE INDEX uq_dim_earthquake_current ON gold.dim_earthquake USING btree (event_id) WHERE is_current` |
| gold.dim_event_type | dim_event_type_event_type_key | `CREATE UNIQUE INDEX dim_event_type_event_type_key ON gold.dim_event_type USING btree (event_type)` |
| gold.dim_event_type | dim_event_type_pkey | `CREATE UNIQUE INDEX dim_event_type_pkey ON gold.dim_event_type USING btree (event_type_key)` |
| gold.dim_magnitude_type | dim_magnitude_type_mag_type_key | `CREATE UNIQUE INDEX dim_magnitude_type_mag_type_key ON gold.dim_magnitude_type USING btree (mag_type)` |
| gold.dim_magnitude_type | dim_magnitude_type_pkey | `CREATE UNIQUE INDEX dim_magnitude_type_pkey ON gold.dim_magnitude_type USING btree (mag_type_key)` |
| gold.dim_network | dim_network_network_code_key | `CREATE UNIQUE INDEX dim_network_network_code_key ON gold.dim_network USING btree (network_code)` |
| gold.dim_network | dim_network_pkey | `CREATE UNIQUE INDEX dim_network_pkey ON gold.dim_network USING btree (network_key)` |
| gold.fact_earthquake | fact_earthquake_pkey | `CREATE UNIQUE INDEX fact_earthquake_pkey ON gold.fact_earthquake USING btree (event_id)` |
| silver.earthquakes | earthquakes_loaded_at_idx | `CREATE INDEX earthquakes_loaded_at_idx ON silver.earthquakes USING btree (loaded_at)` |
| silver.earthquakes | earthquakes_pkey | `CREATE UNIQUE INDEX earthquakes_pkey ON silver.earthquakes USING btree (event_id)` |
| silver.earthquakes_stage | earthquakes_stage_pkey | `CREATE UNIQUE INDEX earthquakes_stage_pkey ON silver.earthquakes_stage USING btree (bronze_id)` |
| silver.quarantine | quarantine_bronze_rule_key | `CREATE UNIQUE INDEX quarantine_bronze_rule_key ON silver.quarantine USING btree (bronze_id, rule_code)` |
| silver.quarantine | quarantine_pkey | `CREATE UNIQUE INDEX quarantine_pkey ON silver.quarantine USING btree (quarantine_id)` |
| silver.quarantine | quarantine_run_id_idx | `CREATE INDEX quarantine_run_id_idx ON silver.quarantine USING btree (run_id)` |
