# Benchmark: after

- Started: 2026-11-29 17:07:15 UTC
- Method: one warm-up run, then 5 runs of EXPLAIN (ANALYZE, BUFFERS) per query; the median Execution Time is reported and the plan of the median run is saved.
- PostgreSQL: PostgreSQL 16.16 (Debian 16.16-1.pgdg13+1) on x86_64-pc-linux-gnu, compiled by gcc (Debian 14.2.0-19) 14.2.0, 64-bit

## Results

| query | median ms | min ms | max ms |
| --- | ---: | ---: | ---: |
| 01_fact_date_range | 14.066 | 13.656 | 15.407 |
| 02_region_magnitude | 2.493 | 2.333 | 3.199 |
| 03_current_unreviewed | 16.903 | 16.725 | 18.206 |
| 04_point_in_time | 143.303 | 128.521 | 193.861 |
| 05_bronze_jsonb_filter | 16.164 | 16.027 | 16.690 |
| 06_year_filter_function | 108.402 | 101.114 | 117.717 |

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
| bronze.earthquakes_raw | 1471580 | 1519 MB | 746 MB |
| silver.earthquakes | 1471469 | 562 MB | 53 MB |
| gold.dim_earthquake | 1471476 | 439 MB | 134 MB |
| gold.fact_earthquake | 1471469 | 244 MB | 128 MB |

## Indexes

| table | index | definition |
| --- | --- | --- |
| bronze.earthquakes_raw | earthquakes_raw_payload_hash_key | `CREATE UNIQUE INDEX earthquakes_raw_payload_hash_key ON bronze.earthquakes_raw USING btree (payload_hash)` |
| bronze.earthquakes_raw | earthquakes_raw_payload_path_idx | `CREATE INDEX earthquakes_raw_payload_path_idx ON bronze.earthquakes_raw USING gin (payload jsonb_path_ops)` |
| bronze.earthquakes_raw | earthquakes_raw_pkey | `CREATE UNIQUE INDEX earthquakes_raw_pkey ON bronze.earthquakes_raw USING btree (bronze_id)` |
| gold.dim_date | dim_date_full_date_key | `CREATE UNIQUE INDEX dim_date_full_date_key ON gold.dim_date USING btree (full_date)` |
| gold.dim_date | dim_date_pkey | `CREATE UNIQUE INDEX dim_date_pkey ON gold.dim_date USING btree (date_key)` |
| gold.dim_earthquake | dim_earthquake_current_automatic_region_idx | `CREATE INDEX dim_earthquake_current_automatic_region_idx ON gold.dim_earthquake USING btree (region) WHERE (is_current AND (status = 'automatic'::text))` |
| gold.dim_earthquake | dim_earthquake_event_id_valid_from_key | `CREATE UNIQUE INDEX dim_earthquake_event_id_valid_from_key ON gold.dim_earthquake USING btree (event_id, valid_from)` |
| gold.dim_earthquake | dim_earthquake_pkey | `CREATE UNIQUE INDEX dim_earthquake_pkey ON gold.dim_earthquake USING btree (earthquake_key)` |
| gold.dim_earthquake | uq_dim_earthquake_current | `CREATE UNIQUE INDEX uq_dim_earthquake_current ON gold.dim_earthquake USING btree (event_id) WHERE is_current` |
| gold.dim_event_type | dim_event_type_event_type_key | `CREATE UNIQUE INDEX dim_event_type_event_type_key ON gold.dim_event_type USING btree (event_type)` |
| gold.dim_event_type | dim_event_type_pkey | `CREATE UNIQUE INDEX dim_event_type_pkey ON gold.dim_event_type USING btree (event_type_key)` |
| gold.dim_magnitude_type | dim_magnitude_type_mag_type_key | `CREATE UNIQUE INDEX dim_magnitude_type_mag_type_key ON gold.dim_magnitude_type USING btree (mag_type)` |
| gold.dim_magnitude_type | dim_magnitude_type_pkey | `CREATE UNIQUE INDEX dim_magnitude_type_pkey ON gold.dim_magnitude_type USING btree (mag_type_key)` |
| gold.dim_network | dim_network_network_code_key | `CREATE UNIQUE INDEX dim_network_network_code_key ON gold.dim_network USING btree (network_code)` |
| gold.dim_network | dim_network_pkey | `CREATE UNIQUE INDEX dim_network_pkey ON gold.dim_network USING btree (network_key)` |
| gold.fact_earthquake | fact_earthquake_magnitude_idx | `CREATE INDEX fact_earthquake_magnitude_idx ON ONLY gold.fact_earthquake USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake | fact_earthquake_pkey | `CREATE UNIQUE INDEX fact_earthquake_pkey ON ONLY gold.fact_earthquake USING btree (event_id, event_time)` |
| gold.fact_earthquake_2000 | fact_earthquake_2000_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2000_magnitude_event_id_idx ON gold.fact_earthquake_2000 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2000 | fact_earthquake_2000_pkey | `CREATE UNIQUE INDEX fact_earthquake_2000_pkey ON gold.fact_earthquake_2000 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2001 | fact_earthquake_2001_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2001_magnitude_event_id_idx ON gold.fact_earthquake_2001 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2001 | fact_earthquake_2001_pkey | `CREATE UNIQUE INDEX fact_earthquake_2001_pkey ON gold.fact_earthquake_2001 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2002 | fact_earthquake_2002_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2002_magnitude_event_id_idx ON gold.fact_earthquake_2002 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2002 | fact_earthquake_2002_pkey | `CREATE UNIQUE INDEX fact_earthquake_2002_pkey ON gold.fact_earthquake_2002 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2003 | fact_earthquake_2003_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2003_magnitude_event_id_idx ON gold.fact_earthquake_2003 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2003 | fact_earthquake_2003_pkey | `CREATE UNIQUE INDEX fact_earthquake_2003_pkey ON gold.fact_earthquake_2003 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2004 | fact_earthquake_2004_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2004_magnitude_event_id_idx ON gold.fact_earthquake_2004 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2004 | fact_earthquake_2004_pkey | `CREATE UNIQUE INDEX fact_earthquake_2004_pkey ON gold.fact_earthquake_2004 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2005 | fact_earthquake_2005_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2005_magnitude_event_id_idx ON gold.fact_earthquake_2005 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2005 | fact_earthquake_2005_pkey | `CREATE UNIQUE INDEX fact_earthquake_2005_pkey ON gold.fact_earthquake_2005 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2006 | fact_earthquake_2006_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2006_magnitude_event_id_idx ON gold.fact_earthquake_2006 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2006 | fact_earthquake_2006_pkey | `CREATE UNIQUE INDEX fact_earthquake_2006_pkey ON gold.fact_earthquake_2006 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2007 | fact_earthquake_2007_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2007_magnitude_event_id_idx ON gold.fact_earthquake_2007 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2007 | fact_earthquake_2007_pkey | `CREATE UNIQUE INDEX fact_earthquake_2007_pkey ON gold.fact_earthquake_2007 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2008 | fact_earthquake_2008_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2008_magnitude_event_id_idx ON gold.fact_earthquake_2008 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2008 | fact_earthquake_2008_pkey | `CREATE UNIQUE INDEX fact_earthquake_2008_pkey ON gold.fact_earthquake_2008 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2009 | fact_earthquake_2009_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2009_magnitude_event_id_idx ON gold.fact_earthquake_2009 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2009 | fact_earthquake_2009_pkey | `CREATE UNIQUE INDEX fact_earthquake_2009_pkey ON gold.fact_earthquake_2009 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2010 | fact_earthquake_2010_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2010_magnitude_event_id_idx ON gold.fact_earthquake_2010 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2010 | fact_earthquake_2010_pkey | `CREATE UNIQUE INDEX fact_earthquake_2010_pkey ON gold.fact_earthquake_2010 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2011 | fact_earthquake_2011_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2011_magnitude_event_id_idx ON gold.fact_earthquake_2011 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2011 | fact_earthquake_2011_pkey | `CREATE UNIQUE INDEX fact_earthquake_2011_pkey ON gold.fact_earthquake_2011 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2012 | fact_earthquake_2012_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2012_magnitude_event_id_idx ON gold.fact_earthquake_2012 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2012 | fact_earthquake_2012_pkey | `CREATE UNIQUE INDEX fact_earthquake_2012_pkey ON gold.fact_earthquake_2012 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2013 | fact_earthquake_2013_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2013_magnitude_event_id_idx ON gold.fact_earthquake_2013 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2013 | fact_earthquake_2013_pkey | `CREATE UNIQUE INDEX fact_earthquake_2013_pkey ON gold.fact_earthquake_2013 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2014 | fact_earthquake_2014_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2014_magnitude_event_id_idx ON gold.fact_earthquake_2014 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2014 | fact_earthquake_2014_pkey | `CREATE UNIQUE INDEX fact_earthquake_2014_pkey ON gold.fact_earthquake_2014 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2015 | fact_earthquake_2015_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2015_magnitude_event_id_idx ON gold.fact_earthquake_2015 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2015 | fact_earthquake_2015_pkey | `CREATE UNIQUE INDEX fact_earthquake_2015_pkey ON gold.fact_earthquake_2015 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2016 | fact_earthquake_2016_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2016_magnitude_event_id_idx ON gold.fact_earthquake_2016 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2016 | fact_earthquake_2016_pkey | `CREATE UNIQUE INDEX fact_earthquake_2016_pkey ON gold.fact_earthquake_2016 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2017 | fact_earthquake_2017_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2017_magnitude_event_id_idx ON gold.fact_earthquake_2017 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2017 | fact_earthquake_2017_pkey | `CREATE UNIQUE INDEX fact_earthquake_2017_pkey ON gold.fact_earthquake_2017 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2018 | fact_earthquake_2018_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2018_magnitude_event_id_idx ON gold.fact_earthquake_2018 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2018 | fact_earthquake_2018_pkey | `CREATE UNIQUE INDEX fact_earthquake_2018_pkey ON gold.fact_earthquake_2018 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2019 | fact_earthquake_2019_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2019_magnitude_event_id_idx ON gold.fact_earthquake_2019 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2019 | fact_earthquake_2019_pkey | `CREATE UNIQUE INDEX fact_earthquake_2019_pkey ON gold.fact_earthquake_2019 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2020 | fact_earthquake_2020_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2020_magnitude_event_id_idx ON gold.fact_earthquake_2020 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2020 | fact_earthquake_2020_pkey | `CREATE UNIQUE INDEX fact_earthquake_2020_pkey ON gold.fact_earthquake_2020 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2021 | fact_earthquake_2021_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2021_magnitude_event_id_idx ON gold.fact_earthquake_2021 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2021 | fact_earthquake_2021_pkey | `CREATE UNIQUE INDEX fact_earthquake_2021_pkey ON gold.fact_earthquake_2021 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2022 | fact_earthquake_2022_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2022_magnitude_event_id_idx ON gold.fact_earthquake_2022 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2022 | fact_earthquake_2022_pkey | `CREATE UNIQUE INDEX fact_earthquake_2022_pkey ON gold.fact_earthquake_2022 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2023 | fact_earthquake_2023_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2023_magnitude_event_id_idx ON gold.fact_earthquake_2023 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2023 | fact_earthquake_2023_pkey | `CREATE UNIQUE INDEX fact_earthquake_2023_pkey ON gold.fact_earthquake_2023 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2024 | fact_earthquake_2024_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2024_magnitude_event_id_idx ON gold.fact_earthquake_2024 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2024 | fact_earthquake_2024_pkey | `CREATE UNIQUE INDEX fact_earthquake_2024_pkey ON gold.fact_earthquake_2024 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2025 | fact_earthquake_2025_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2025_magnitude_event_id_idx ON gold.fact_earthquake_2025 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2025 | fact_earthquake_2025_pkey | `CREATE UNIQUE INDEX fact_earthquake_2025_pkey ON gold.fact_earthquake_2025 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2026 | fact_earthquake_2026_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2026_magnitude_event_id_idx ON gold.fact_earthquake_2026 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2026 | fact_earthquake_2026_pkey | `CREATE UNIQUE INDEX fact_earthquake_2026_pkey ON gold.fact_earthquake_2026 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2027 | fact_earthquake_2027_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2027_magnitude_event_id_idx ON gold.fact_earthquake_2027 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2027 | fact_earthquake_2027_pkey | `CREATE UNIQUE INDEX fact_earthquake_2027_pkey ON gold.fact_earthquake_2027 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2028 | fact_earthquake_2028_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2028_magnitude_event_id_idx ON gold.fact_earthquake_2028 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2028 | fact_earthquake_2028_pkey | `CREATE UNIQUE INDEX fact_earthquake_2028_pkey ON gold.fact_earthquake_2028 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2029 | fact_earthquake_2029_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2029_magnitude_event_id_idx ON gold.fact_earthquake_2029 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2029 | fact_earthquake_2029_pkey | `CREATE UNIQUE INDEX fact_earthquake_2029_pkey ON gold.fact_earthquake_2029 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2030 | fact_earthquake_2030_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2030_magnitude_event_id_idx ON gold.fact_earthquake_2030 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2030 | fact_earthquake_2030_pkey | `CREATE UNIQUE INDEX fact_earthquake_2030_pkey ON gold.fact_earthquake_2030 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2031 | fact_earthquake_2031_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2031_magnitude_event_id_idx ON gold.fact_earthquake_2031 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2031 | fact_earthquake_2031_pkey | `CREATE UNIQUE INDEX fact_earthquake_2031_pkey ON gold.fact_earthquake_2031 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2032 | fact_earthquake_2032_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2032_magnitude_event_id_idx ON gold.fact_earthquake_2032 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2032 | fact_earthquake_2032_pkey | `CREATE UNIQUE INDEX fact_earthquake_2032_pkey ON gold.fact_earthquake_2032 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2033 | fact_earthquake_2033_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2033_magnitude_event_id_idx ON gold.fact_earthquake_2033 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2033 | fact_earthquake_2033_pkey | `CREATE UNIQUE INDEX fact_earthquake_2033_pkey ON gold.fact_earthquake_2033 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2034 | fact_earthquake_2034_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2034_magnitude_event_id_idx ON gold.fact_earthquake_2034 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2034 | fact_earthquake_2034_pkey | `CREATE UNIQUE INDEX fact_earthquake_2034_pkey ON gold.fact_earthquake_2034 USING btree (event_id, event_time)` |
| gold.fact_earthquake_2035 | fact_earthquake_2035_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_2035_magnitude_event_id_idx ON gold.fact_earthquake_2035 USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_2035 | fact_earthquake_2035_pkey | `CREATE UNIQUE INDEX fact_earthquake_2035_pkey ON gold.fact_earthquake_2035 USING btree (event_id, event_time)` |
| gold.fact_earthquake_default | fact_earthquake_default_magnitude_event_id_idx | `CREATE INDEX fact_earthquake_default_magnitude_event_id_idx ON gold.fact_earthquake_default USING btree (magnitude DESC, event_id)` |
| gold.fact_earthquake_default | fact_earthquake_default_pkey | `CREATE UNIQUE INDEX fact_earthquake_default_pkey ON gold.fact_earthquake_default USING btree (event_id, event_time)` |
| silver.earthquakes | earthquakes_loaded_at_idx | `CREATE INDEX earthquakes_loaded_at_idx ON silver.earthquakes USING btree (loaded_at)` |
| silver.earthquakes | earthquakes_pkey | `CREATE UNIQUE INDEX earthquakes_pkey ON silver.earthquakes USING btree (event_id)` |
| silver.earthquakes_stage | earthquakes_stage_pkey | `CREATE UNIQUE INDEX earthquakes_stage_pkey ON silver.earthquakes_stage USING btree (bronze_id)` |
| silver.quarantine | quarantine_bronze_rule_key | `CREATE UNIQUE INDEX quarantine_bronze_rule_key ON silver.quarantine USING btree (bronze_id, rule_code)` |
| silver.quarantine | quarantine_pkey | `CREATE UNIQUE INDEX quarantine_pkey ON silver.quarantine USING btree (quarantine_id)` |
| silver.quarantine | quarantine_run_id_idx | `CREATE INDEX quarantine_run_id_idx ON silver.quarantine USING btree (run_id)` |
