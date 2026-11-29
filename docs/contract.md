# Shared contract

This is the agreement between the three modules. Names in this file (schemas, tables, columns, env
variables, function signatures) are fixed once the team approves it. Changing one needs a PR that
all three members approve, because every module depends on them.

Everything not listed here (indexes, partitioning, internal helpers, file-private functions) belongs
to the module owner and can change freely.

Status: **approved by the team on 26 Nov 2026.**

## 1. Roles

| Short | Role | Owner (GitHub) | Owns |
| --- | --- | --- | --- |
| M1 | Member 1: ingestion and quality | `aalizada1140` | API client, resumable ingestion, API change detection, validation, quality gate, silver |
| M2 | Member 2: database and analytics | `qedir314` | Migrations, bronze DDL, bulk loading, gold star schema with SCD2, performance, analytics SQL |
| M3 | Member 3: platform and reliability | `bagirzadeayaz` | Docker, CI, config, run tracking, CLI and scheduler, failure and recovery demos |

The rest of this file uses M1, M2 and M3 for these three people.

## 2. Source API

USGS FDSN event service. Checked live on 2026-11-24 and 2026-11-25.

| Item | Value |
| --- | --- |
| Base URL | `https://earthquake.usgs.gov/fdsnws/event/1` |
| Endpoints | `/query` (data), `/count` (row count for the same parameters) |
| Auth | None |
| Format | `format=geojson` |
| Window | `starttime`, `endtime` (ISO 8601, UTC). **`starttime` defaults to 30 days ago** when omitted |
| Pagination | `limit` (max 20000) and `offset` (**starts at 1**, not 0), with `orderby=time-asc` |
| Time-range limit | With `orderby=time` or `time-asc` and `limit` of 1000 or less, any time range is allowed. With a larger or no `limit`, a whole-world query may span at most 731 days |
| Incremental | `updatedafter` returns events created or revised after a timestamp |
| API version | `metadata.api` in every response, currently `2.8.4` |
| Errors | HTTP 400 with a **plain-text** body, not JSON. A query matching more than 20000 rows without a small enough `limit` fails |
| Volume | 140,658 events in 2025; one week is about 2,500; the busiest month seen (2019-07) has 39,660 |

What follows from this for the pipeline:

- **Keep `USGS_PAGE_SIZE` at 1000 or less.** The incremental run queries from `BACKFILL_FLOOR_DATE`
  to now, which is far more than 731 days, and USGS only allows that with a `limit` of 1000 or less.
- **The incremental run must always send an explicit `starttime`.** Without it only the last 30 days
  are searched and revisions of older events are missed. Measured on 2026-11-25: 732 events were
  updated in the previous 24 hours when searching from 2018, but only 633 when searching the last
  60 days, so about 100 revisions a day touch events older than two months.
- `updatedafter` over 2018 to now answered in under one second (query and count) on 2026-11-25.
- Count one year at a time. A `/count` over 8 years without `updatedafter` returned nothing within
  30 seconds on 2026-11-24.

Not yet verified, M1 must check:

- The real rate limit. The USGS documentation names none and no HTTP 429 appeared during light use;
  the client must still handle 429 and back off.

One feature (one earthquake) looks like this:

```json
{
  "type": "Feature",
  "id": "ak0256zdpn9v",
  "properties": {
    "mag": 2, "place": "73 km NNW of Karluk, Alaska",
    "time": 1748736258346, "updated": 1755381252040, "tz": null,
    "url": "https://earthquake.usgs.gov/earthquakes/eventpage/ak0256zdpn9v",
    "detail": "https://earthquake.usgs.gov/fdsnws/event/1/query?eventid=ak0256zdpn9v&format=geojson",
    "felt": null, "cdi": null, "mmi": null, "alert": null,
    "status": "reviewed", "tsunami": 0, "sig": 62,
    "net": "ak", "code": "0256zdpn9v",
    "ids": ",us6000qh5y,ak0256zdpn9v,", "sources": ",us,ak,", "types": ",origin,phase-data,",
    "nst": null, "dmin": null, "rms": 0.28, "gap": null,
    "magType": "ml", "type": "earthquake",
    "title": "M 2.0 - 73 km NNW of Karluk, Alaska"
  },
  "geometry": { "type": "Point", "coordinates": [-154.8489, 58.1946, 96.8] }
}
```

`time` and `updated` are milliseconds since the Unix epoch, UTC. `coordinates` is
`[longitude, latitude, depth_km]`. `updated` changes whenever USGS revises the event, for example
when `status` goes from `automatic` to `reviewed`.

## 3. Stack

| Thing | Choice |
| --- | --- |
| Python | 3.12 |
| Package | `quake_pipeline` under `src/` |
| Dependencies | `pyproject.toml`, installed with `pip install -e ".[dev]"` |
| Database | PostgreSQL 16 |
| DB driver | `psycopg` 3 |
| HTTP | `httpx` |
| Validation | `pydantic` v2 |
| Lint and format | `ruff` |
| Tests | `pytest` |
| Migrations | Numbered plain SQL files applied by a small runner |
| Scheduler | Cron-style scheduler container (not Airflow) |

## 4. Repository layout

```
src/quake_pipeline/
  config.py            M3   settings read from env
  cli.py               M3   entry point, wires the steps together
  runs.py              M3   run tracking
  ingestion/           M1   client.py, chunks.py, checkpoints.py, ingest.py, drift.py
  quality/             M1   rules.py, gate.py
  silver/              M1   transform.py
  db/                  M2   connection.py, migrate.py, bulk.py
  gold/                M2   dims.py, scd2.py, facts.py
migrations/                 NNN_name.sql, one owner per file (see section 7)
sql/analytics/         M2
sql/performance/       M2
tests/unit/                 no database, no network
tests/integration/          real Postgres, mock API
tests/fixtures/             sample API responses, malformed batch
scripts/demo/          M3   one-command failure demos
mock_api/              M3   tiny server that serves fixtures
docs/                       contract.md, performance report
Dockerfile, compose.yaml, .env.example, .pre-commit-config.yaml, .github/workflows/ci.yml   M3
```

## 5. Environment variables

`.env.example` is committed with placeholder values. `.env` is in `.gitignore` and never committed.

| Variable | Default | Used by |
| --- | --- | --- |
| `POSTGRES_HOST` | `postgres` | all |
| `POSTGRES_PORT` | `5432` | all |
| `POSTGRES_DB` | `quakes` | all |
| `POSTGRES_USER` | none, required | all |
| `POSTGRES_PASSWORD` | none, required | all |
| `DB_CONNECT_TIMEOUT_SECONDS` | `60` | M2 connection retry |
| `USGS_BASE_URL` | `https://earthquake.usgs.gov/fdsnws/event/1` | M1; tests and demos point it at the mock API |
| `USGS_PAGE_SIZE` | `1000` | M1; must not exceed 1000 (see section 2) |
| `USGS_CHUNK_DAYS` | `7` | M1 |
| `USGS_MAX_RETRIES` | `5` | M1 |
| `USGS_MIN_REQUEST_INTERVAL_SECONDS` | `0.5` | M1 |
| `BACKFILL_FLOOR_DATE` | `2018-01-01` | M1 incremental `starttime` |
| `QUALITY_MAX_INVALID_RATIO` | `0.05` | M1 quality gate |
| `SCHEDULE_CRON` | `0 * * * *` | M3 scheduler |
| `LOG_LEVEL` | `INFO` | all |

## 6. Run model

One run goes through three steps in order. Each step gets the same `run_id`.

```
start_run -> ingest (API -> bronze) -> build_silver (validate, gate, silver) -> load_gold -> finish_run
```

**Command line** (M3 owns it):

```
python -m quake_pipeline migrate
python -m quake_pipeline run --mode incremental
python -m quake_pipeline run --mode backfill --start 2018-01-01 --end 2025-12-31
```

**`run_id`**: a UUID created by `runs.start_run`. Every table written during a run stores it.

**Run status values**: `running`, `succeeded`, `failed`, `quality_failed`.

**Exit codes**: `0` succeeded, `1` failed, `2` quality gate failed.

**Rules every step must follow**

1. Idempotent. Running the same command twice leaves the pipeline data (bronze, silver, gold,
   checkpoints and watermarks) with the same rows. `ops.pipeline_runs` gains one row for each run
   that starts, and `ops.schema_drift_events` gains rows only when an API change is detected.
2. Each step commits its own work in one transaction together with its progress marker
   (checkpoint or watermark). A crash can never leave data written without the marker, or the
   marker without the data.
3. If the quality gate fails, bronze and quarantine rows stay, but silver and gold are not touched
   by that run.
4. Only one run at a time. The CLI takes a PostgreSQL advisory lock and exits if another run holds it.
5. All timestamps are `TIMESTAMPTZ` in UTC.

**Function signatures between modules**

```python
# M3  quake_pipeline/runs.py
def start_run(conn, run_type: str, window_start: datetime, window_end: datetime) -> UUID: ...
def finish_run(conn, run_id: UUID, status: str, metrics: dict[str, int], error: str | None = None) -> None: ...

# M2  quake_pipeline/db/connection.py
def get_connection() -> psycopg.Connection: ...
#     Retries until the database accepts connections or DB_CONNECT_TIMEOUT_SECONDS passes.

# M2  quake_pipeline/db/bulk.py
def bulk_upsert(
    conn,
    table: str,                      # "schema.table"
    columns: list[str],
    rows: Iterable[tuple],
    conflict_columns: list[str],     # the unique key
    update_columns: list[str] | None = None,   # None means ON CONFLICT DO NOTHING
) -> int: ...                        # rows inserted or updated
#     COPY into a temporary table, then one INSERT ... ON CONFLICT. Does not commit.
#     Must run inside `with conn.transaction():` (RuntimeError on an idle autocommit connection).
#     Conflict-key values must not be NULL (ValueError).

# M1  quake_pipeline/ingestion/ingest.py
def ingest(conn, run_id: UUID, mode: str, window_start: datetime, window_end: datetime) -> dict[str, int]: ...
#     returns {"rows_fetched": n, "rows_bronze": n}

# M1  quake_pipeline/silver/transform.py
def build_silver(conn, run_id: UUID) -> dict[str, int]: ...
#     returns {"rows_validated": n, "rows_quarantined": n, "rows_silver": n}
#     raises QualityGateError when the invalid ratio is above the threshold

# M2  quake_pipeline/gold/facts.py
def load_gold(conn, run_id: UUID) -> dict[str, int]: ...
#     returns {"rows_gold": n, "scd2_versions_opened": n}
```

`finish_run` receives the merged metrics of all three steps.

## 7. Database

Four schemas: `ops`, `bronze`, `silver`, `gold`.

### Migrations

Plain SQL files in `migrations/`, applied in filename order, each exactly once. Applied files are
recorded in `ops.schema_migrations`. A merged migration is never edited; fixes go in a new file.

| File | Owner | Creates |
| --- | --- | --- |
| `001_schemas.sql` | M2 | the four schemas, `ops.schema_migrations` |
| `002_ops_pipeline_runs.sql` | M3 | `ops.pipeline_runs` |
| `003_bronze.sql` | M2 | `bronze.earthquakes_raw` |
| `004_ops_ingestion.sql` | M1 | `ops.ingestion_checkpoints`, `ops.schema_drift_events`, `ops.watermarks` |
| `005_silver.sql` | M1 | `silver.earthquakes`, `silver.quarantine` |
| `006_gold.sql` | M2 | all gold tables |
| `010` and above | M2 | performance changes (indexes, partitioning) |

M2 reviews every migration PR.

### ops

**`ops.pipeline_runs`** (M3). One row per run.

| Column | Type | Notes |
| --- | --- | --- |
| `run_id` | `UUID` PK | |
| `run_type` | `TEXT` | `incremental` or `backfill` |
| `window_start`, `window_end` | `TIMESTAMPTZ` | |
| `status` | `TEXT` | see run status values |
| `started_at` | `TIMESTAMPTZ` | |
| `finished_at` | `TIMESTAMPTZ` NULL | |
| `rows_fetched`, `rows_bronze`, `rows_validated`, `rows_quarantined`, `rows_silver`, `rows_gold` | `BIGINT` | default 0 |
| `error_message` | `TEXT` NULL | |
| `git_sha` | `TEXT` NULL | image build revision |

**`ops.ingestion_checkpoints`** (M1). One row per time chunk; this is what makes ingestion resumable.

| Column | Type | Notes |
| --- | --- | --- |
| `chunk_start`, `chunk_end` | `TIMESTAMPTZ` | PK is (`chunk_start`, `chunk_end`) |
| `status` | `TEXT` | `pending`, `in_progress`, `done` |
| `next_offset` | `INT` | next API offset to request, starts at 1 |
| `rows_fetched` | `BIGINT` | |
| `run_id` | `UUID` | last run that touched it |
| `updated_at` | `TIMESTAMPTZ` | |

**`ops.watermarks`** (M1 creates, M1 and M2 use). One row per name.

| Column | Type | Notes |
| --- | --- | --- |
| `name` | `TEXT` PK | `incremental_updated_after`, `silver_last_bronze_id`, `gold_last_silver_loaded_at` |
| `value` | `TEXT` | timestamp or id as text |
| `updated_at` | `TIMESTAMPTZ` | |

**`ops.schema_drift_events`** (M1). One row per detected API change.

| Column | Type | Notes |
| --- | --- | --- |
| `drift_id` | `BIGINT` identity PK | |
| `run_id` | `UUID` | |
| `kind` | `TEXT` | `field_added`, `field_missing`, `type_changed`, `api_version_changed` |
| `field` | `TEXT` NULL | |
| `expected`, `observed` | `TEXT` NULL | |
| `detected_at` | `TIMESTAMPTZ` | |

### bronze

**`bronze.earthquakes_raw`** (M2 creates, M1 writes). One row per distinct version of an event as
received. Never updated, never deleted.

| Column | Type | Notes |
| --- | --- | --- |
| `bronze_id` | `BIGINT` identity PK | |
| `event_id` | `TEXT` NULL | feature `id`; NULL if the record has none |
| `source_updated_at` | `TIMESTAMPTZ` NULL | from `properties.updated` when readable |
| `payload` | `JSONB` | the whole feature, unchanged |
| `payload_hash` | `TEXT` UNIQUE | SHA-256 of the canonical JSON (sorted keys, no spaces) |
| `run_id` | `UUID` | |
| `ingested_at` | `TIMESTAMPTZ` | |

Idempotency: insert with `ON CONFLICT (payload_hash) DO NOTHING`. Re-fetching the same data adds
nothing; a revised event has a new hash and is stored as a new row.

### silver

**`silver.earthquakes`** (M1). One row per event, the latest valid version.

| Column | Type | From |
| --- | --- | --- |
| `event_id` | `TEXT` PK | `id` |
| `event_time` | `TIMESTAMPTZ` NOT NULL | `properties.time` |
| `source_updated_at` | `TIMESTAMPTZ` NOT NULL | `properties.updated` |
| `latitude`, `longitude` | `DOUBLE PRECISION` NOT NULL | `geometry.coordinates[1]`, `[0]` |
| `depth_km` | `DOUBLE PRECISION` NULL | `geometry.coordinates[2]` |
| `magnitude` | `NUMERIC(4,2)` NULL | `mag` |
| `mag_type` | `TEXT` NULL | `magType`, lower case |
| `place` | `TEXT` NULL | `place` |
| `region` | `TEXT` NOT NULL | text after the last `", "` in `place`; `Unknown` if none |
| `event_type` | `TEXT` NOT NULL | `type` |
| `status` | `TEXT` NOT NULL | `status` |
| `network` | `TEXT` NOT NULL | `net` |
| `alert` | `TEXT` NULL | `alert` |
| `tsunami` | `BOOLEAN` NOT NULL | `tsunami` = 1 |
| `significance` | `INT` NULL | `sig` |
| `felt_reports` | `INT` NULL | `felt` |
| `cdi`, `mmi` | `NUMERIC(4,2)` NULL | `cdi`, `mmi` |
| `station_count` | `INT` NULL | `nst` |
| `azimuthal_gap`, `min_station_distance`, `rms` | `DOUBLE PRECISION` NULL | `gap`, `dmin`, `rms` |
| `title` | `TEXT` NULL | `title` |
| `url` | `TEXT` NULL | `url` |
| `record_hash` | `TEXT` NOT NULL | hash of the business columns above |
| `bronze_id` | `BIGINT` NOT NULL | the bronze row this came from |
| `run_id` | `UUID` NOT NULL | last run that changed the row |
| `loaded_at` | `TIMESTAMPTZ` NOT NULL | changes only when the row changes |

Upsert on `event_id`; update only when the incoming `source_updated_at` is newer and `record_hash`
differs. `loaded_at` drives the gold incremental load, so it must not change on a no-op.

**`silver.quarantine`** (M1). One row per failed rule per bronze record.

| Column | Type | Notes |
| --- | --- | --- |
| `quarantine_id` | `BIGINT` identity PK | |
| `bronze_id` | `BIGINT` NOT NULL | UNIQUE with `rule_code` |
| `event_id` | `TEXT` NULL | |
| `rule_code` | `TEXT` NOT NULL | for example `R003` |
| `reason` | `TEXT` NOT NULL | human readable, includes the bad value |
| `payload` | `JSONB` NOT NULL | copy of the bronze payload |
| `run_id` | `UUID` NOT NULL | |
| `quarantined_at` | `TIMESTAMPTZ` NOT NULL | |

### gold

Star schema. Grain of the fact: one row per earthquake event.

**`gold.dim_date`**: `date_key INT` PK (`yyyymmdd`), `full_date`, `year`, `quarter`, `month`,
`month_name`, `day`, `day_of_week`, `is_weekend`. Filled once for 2000-01-01 to 2035-12-31.

**`gold.dim_network`**: `network_key` PK, `network_code` UNIQUE.

**`gold.dim_magnitude_type`**: `mag_type_key` PK, `mag_type` UNIQUE. Has an `unknown` row for NULL.

**`gold.dim_event_type`**: `event_type_key` PK, `event_type` UNIQUE.

These three are Type 1: new values are inserted, nothing is versioned.

**`gold.dim_earthquake`**: the **SCD Type 2** dimension. It holds the descriptive attributes of an
event that USGS revises over its life cycle.

| Column | Type | Notes |
| --- | --- | --- |
| `earthquake_key` | `BIGINT` identity PK | surrogate key, one per version |
| `event_id` | `TEXT` NOT NULL | natural key |
| `title`, `place`, `region` | `TEXT` | tracked |
| `status` | `TEXT` | tracked, for example `automatic` then `reviewed` |
| `alert` | `TEXT` NULL | tracked |
| `tsunami` | `BOOLEAN` | tracked |
| `url` | `TEXT` NULL | not tracked, overwritten |
| `valid_from` | `TIMESTAMPTZ` NOT NULL | `source_updated_at` of this version |
| `valid_to` | `TIMESTAMPTZ` NOT NULL | `valid_from` of the next version, or `9999-12-31` |
| `is_current` | `BOOLEAN` NOT NULL | exactly one `true` row per `event_id` |
| `record_hash` | `TEXT` NOT NULL | hash of the tracked columns |
| `run_id` | `UUID` NOT NULL | |

`valid_from` uses the source timestamp, not the load time, so a backfill and a re-run produce the
same rows.

**`gold.fact_earthquake`**

| Column | Type | Notes |
| --- | --- | --- |
| `event_id` | `TEXT` | unique per event, enforced by the loader (see below); degenerate dimension |
| `earthquake_key` | `BIGINT` | FK to the current `dim_earthquake` version |
| `date_key` | `INT` | FK to `dim_date`, from `event_time` in UTC |
| `network_key`, `mag_type_key`, `event_type_key` | `INT` | FKs |
| `event_time` | `TIMESTAMPTZ` | |
| `latitude`, `longitude`, `depth_km` | `DOUBLE PRECISION` | |
| `magnitude` | `NUMERIC(4,2)` NULL | |
| `significance`, `felt_reports`, `station_count` | `INT` NULL | |
| `cdi`, `mmi` | `NUMERIC(4,2)` NULL | |
| `azimuthal_gap`, `rms` | `DOUBLE PRECISION` NULL | |
| `source_updated_at` | `TIMESTAMPTZ` | |
| `run_id` | `UUID` | |
| `loaded_at` | `TIMESTAMPTZ` | |

When an event is revised, the loader opens a new `dim_earthquake` version, closes the old one, and
updates the fact row (measures and `earthquake_key`) in the same transaction.

**Partitioning and the uniqueness of `event_id` (M2-11).** The fact is partitioned by the UTC year
of `event_time` (migration 011). PostgreSQL requires the partition key in every unique constraint,
so the primary key is `(event_id, event_time)` and the database alone no longer rejects a second
row for the same `event_id` in another partition. One row per `event_id` is guaranteed by the
loader instead: `load_gold` is the only writer of the fact, runs under the run lock (one run at a
time), and deletes an event whose `event_time` was revised before it inserts the new row, in the
same transaction. `tests/integration/test_partitioned_fact.py` checks it. Nothing else may write to
the fact; a check for duplicates is
`SELECT event_id FROM gold.fact_earthquake GROUP BY event_id HAVING count(*) > 1`, which must
return no row.

**SCD2 choice (M2).** `gold.dim_earthquake` is the SCD Type 2 dimension. The fact has one row per
earthquake event; the dimension has one row per version of an event, so a revised event has several
dimension rows and the dimension can grow larger than the fact. Its versions are real revisions from
the API. A small SCD2 dimension such as `dim_network` fed from a seed file was rejected, because its
changes could only be simulated.

## 8. Quality rules

Rule codes are fixed so the quarantine table, tests and README agree. M1 may add rules.

| Code | Rule |
| --- | --- |
| `R001` | `id` is missing or empty |
| `R002` | `properties.time` is missing or not a valid timestamp |
| `R003` | latitude is missing or outside -90 to 90 |
| `R004` | longitude is missing or outside -180 to 180 |
| `R005` | depth is outside -10 to 800 km |
| `R006` | magnitude is outside -2 to 10 |
| `R007` | `event_time` is in the future |
| `R008` | `properties.updated` is missing or earlier than `time` |
| `R009` | `geometry` is missing or is not a 3-value Point |
| `R010` | a field has the wrong JSON type (for example `mag` is a string) |
| `R011` | `status`, `type` or `net` is missing |

**Quality gate**: `invalid ratio = distinct quarantined bronze rows / bronze rows validated in this run`.
Above `QUALITY_MAX_INVALID_RATIO` the run ends as `quality_failed`, exit code 2.

## 9. Git conventions

- Branch names: `feat/<issue-number>-<short-name>`, also `fix/`, `docs/`, `test/`, `ci/`, `chore/`.
- Commits: Conventional Commits, for example `feat(ingestion): add retry with backoff`. One logical
  change per commit.
- Every change reaches `main` through a PR with one approving review and passing CI. Merge commits
  only. No force-push to `main`.
- The reviewer leaves at least one real comment or question; "LGTM" alone is not a review.
- A PR links its issue with `Closes #N`.
