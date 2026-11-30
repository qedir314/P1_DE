# Project 1 - Data Engineering

A batch pipeline that loads earthquake events from the USGS event API into PostgreSQL: raw JSON in
bronze, validated events in silver, and a star schema with an SCD Type 2 dimension in gold. It
resumes after a crash, can be run again without changing the data, and runs on a schedule in
Docker Compose.

## Team

| Member | GitHub | Role |
| --- | --- | --- |
| Member 1 | [`aalizada1140`](https://github.com/aalizada1140) | API client, resumable ingestion, detection of API changes, validation rules, quality gate and the silver layer |
| Member 2 | [`qedir314`](https://github.com/qedir314) | database schema, gold star schema (SCD Type 2), bulk loading, performance tuning and SQL analytics; project manager |
| Member 3 | [`bagirzadeayaz`](https://github.com/bagirzadeayaz) | Docker, CI/CD, orchestration, run tracking and failure and recovery testing |

## Contents

- [How to run](#how-to-run), with the [architecture](#architecture),
  [failure and recovery](#failure-and-recovery), [run history](#run-history) and
  [demo rehearsal](docs/demo-rehearsal.md)
- [Ingestion](#ingestion), [quality rules](#quality-rules) and
  [API change detection](#api-change-detection)
- [Analytics queries](#analytics-queries)
- [Data model](#data-model) and [SCD Type 2](#scd-type-2)
- [Idempotency](#idempotency) and [backfill and incremental runs](#backfill-and-incremental)
- [Performance](#performance), summarized from the
  [performance report](docs/performance-report.md)
- [Git exercises](#git-exercises)
- [Team Q&A preparation](docs/qa-preparation.md)

## Development setup

Create a virtual environment with Python 3.12.

```sh
python -m venv .venv
```

Activate it with `.venv\Scripts\Activate.ps1` in PowerShell or
`source .venv/bin/activate` in Bash or Zsh. Then run the setup and checks.

```sh
pip install -e ".[dev]"
pre-commit install
pre-commit run --all-files
pytest
```

Run `ruff check .` to lint and `ruff format .` to format. Git checks commit messages
against the Conventional Commits format, for example `chore: scaffold the project`.
Keep the virtual environment active when committing so the hooks can use the installed
development tools. You can also run the checks as `python -m pre_commit run --all-files`
and `python -m pytest`.

For pipeline configuration, copy `.env.example` to `.env` and fill in the PostgreSQL
credentials. See the [shared contract](docs/contract.md) for the environment variables.

Run `python -m quake_pipeline.config` to validate the variables in the process
environment. If you keep values in `.env`, load them into the environment before
running this command.

At startup, call `setup_logging(get_settings())`. Pipeline modules use `get_settings()`
to access the same settings for the life of the process. Tests can clear the cache
with `get_settings.cache_clear()` after changing environment variables.

Call `set_run_id(run_id)` when a pipeline run starts and `set_run_id(None)` when it
ends. Log events in the current context pick up that ID automatically.

## Pipeline image

Build the runtime image and record the source revision using `GIT_SHA`.

```sh
docker build --build-arg GIT_SHA="$(git rev-parse HEAD)" -t quake-pipeline .
docker run --rm quake-pipeline id -u
```

The image health check verifies that the installed pipeline and its runtime
dependencies can be imported. Pass database configuration at runtime.

## How to run

Install Docker with the Compose v2 plugin and start the Docker daemon. Run all commands
from the repository root. Use Bash (for example, Git Bash on Windows) for the recovery demos.

Copy `.env.example` to `.env` (`cp .env.example .env` in Bash or
`Copy-Item .env.example .env` in PowerShell) and set `POSTGRES_USER` and `POSTGRES_PASSWORD`.
Compose sets the database host and port inside the pipeline containers to
`postgres:5432`. Host tools can connect to `127.0.0.1:5432`. If that port is in use,
set `POSTGRES_HOST_PORT` in `.env` to a free port, such as `15432`.

```sh
docker compose config --quiet
docker compose up -d
docker compose ps -a
docker compose logs migrate
docker compose run --rm pipeline run --mode backfill --start 2025-01-01 --end 2025-01-05
docker compose run --rm pipeline run --mode incremental
```

The default stack starts PostgreSQL and runs migrations once the database is healthy. The
on-demand pipeline waits for migrations to finish. Backfill CLI dates are UTC and include
the end date. An incremental run uses the stored source-update watermark, or a 30-day
lookback on the first run.

Stop the stack with `docker compose down` to preserve the database volume. To reset the
database, run `docker compose down -v` and then `docker compose up -d`. The reset permanently
deletes this Compose project's local PostgreSQL data and reapplies migrations to an empty volume.

For integration tests, create a separate database once after starting Compose.
The tests empty pipeline tables and require a database name ending in `_test`.

```sh
docker compose exec -T postgres sh -ec 'createdb -U "$POSTGRES_USER" quakes_test'
```

Load `POSTGRES_USER` and `POSTGRES_PASSWORD` from `.env` into your shell. Run the
tests from the host with `POSTGRES_HOST=127.0.0.1`, `POSTGRES_DB=quakes_test`, and
`POSTGRES_PORT` set to the published port.

```sh
POSTGRES_HOST=127.0.0.1 POSTGRES_PORT=5432 POSTGRES_DB=quakes_test python -m pytest -m integration
```

For an offline demo, start the mock API and point a backfill at its fixtures.

```sh
docker compose --profile demo up -d mock-api
docker compose run --rm -e USGS_BASE_URL=http://mock-api:8000 pipeline run --mode backfill --start 2025-01-01 --end 2025-01-05
```

### Scheduled runs

The `scheduled` profile runs incremental loads hourly in UTC by default. To
change the schedule, set a five-field cron expression in `.env`. For example,
`SCHEDULE_CRON="* * * * *"` runs once per minute.

```sh
docker compose --profile scheduled up -d scheduler
docker compose logs -f scheduler
```

After editing `.env`, run the `up` command again to apply the new schedule.
Scheduled runs use the same database lock as manual runs. If a run is already
active, the scheduler logs the skipped start. Docker restarts the scheduler
after a crash unless it was explicitly stopped.

### Architecture

```mermaid
flowchart LR
    USGS[USGS event API or demo mock API] --> Ingest[Ingestion]
    Manual[Manual Compose run] --> CLI[Pipeline CLI]
    Scheduler[Optional UTC scheduler] --> CLI
    CLI --> Ingest
    Migrations[Migrate service] --> DB
    subgraph DB[PostgreSQL]
        Bronze[Bronze raw JSON]
        Quality{Silver quality gate}
        Quarantine[Silver quarantine and reasons]
        Silver[Silver current events]
        Gold[Gold facts and dimensions]
        Ops[Run history, checkpoints, and watermarks]
        Bronze --> Quality
        Quality -- Invalid records --> Quarantine
        Quality -- Gate passes --> Silver
        Silver --> Gold
    end
    Ingest --> Bronze
    CLI --> Ops
```

### Failure and recovery

The demos use disposable Compose projects and fixture data. Their cleanup removes the demo
volumes. Run one command at a time from the repository root.

| Command | Expected output |
| --- | --- |
| `bash scripts/demo/db_not_ready.sh` | The pipeline logs retries, connects when PostgreSQL starts, then demonstrates a timeout with exit code 1 when the database stays down. |
| `bash scripts/demo/kill_container.sh` | Prints checkpoints and bronze, silver, and gold counts before the kill, after the kill, and after resuming. The abandoned run becomes `failed`, the resumed run is `succeeded`, and its counts match an uninterrupted run. |
| `bash scripts/demo/malformed_batch.sh` | The mixed batch publishes its good rows and prints the quarantine reason. The malformed batch returns exit code 2 and leaves published checksums unchanged. After a one-run recovery of the known fixture failures, the good revisions publish at the normal threshold. |

For a real quality failure, investigate the quarantine and follow the [quality gate
recovery guide](docs/quality-gate.md) before changing the threshold.

### Run history

Open a PostgreSQL prompt with `docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"'`
and query the ten most recent attempts.

```sql
SELECT run_id, run_type, window_start, window_end, status,
       started_at, finished_at, rows_fetched, rows_bronze,
       rows_silver, rows_gold, error_message
FROM ops.pipeline_runs
ORDER BY started_at DESC
LIMIT 10;
```

`succeeded` records a completed run. `quality_failed` means the gate blocked publication
(CLI exit code 2), and `failed` records other run failures. An interrupted process can leave
`running` in the history until the next run takes the database lock and marks it `failed`.
Database errors before a connection is opened and overlapping starts can appear only in logs,
because neither creates a run record.

## Ingestion

`ingest` turns USGS FDSN event pages into rows of `bronze.earthquakes_raw`, one
HTTP request at a time, and remembers how far it got in
`ops.ingestion_checkpoints`.

The example outputs in this section and the next two come from the mock API in
`mock_api/` with the fixtures in `tests/fixtures/`; ids and timestamps change
between runs. Long output is shortened with `...`.

### Source API

The source is the USGS FDSN event service described in
[docs/contract.md](docs/contract.md) section 2:

- base URL `https://earthquake.usgs.gov/fdsnws/event/1`, endpoints `/query` for
  events and `/count` for a row count;
- no authentication, `format=geojson`;
- `starttime` and `endtime` are ISO 8601 UTC, `limit` is at most 20,000 and
  `offset` starts at 1.

`src/quake_pipeline/ingestion/client.py` sends `format=geojson`, `starttime`,
`endtime`, `orderby=time-asc`, `limit` and `offset` on every page request, and
`updatedafter` on incremental runs.

| Variable | Default | Meaning |
| --- | --- | --- |
| `USGS_BASE_URL` | `https://earthquake.usgs.gov/fdsnws/event/1` | service root |
| `USGS_PAGE_SIZE` | `1000` | records per request; at most 1000 (`config.py`, `le=1000`) |
| `USGS_CHUNK_DAYS` | `7` | days per backfill chunk |
| `USGS_MAX_RETRIES` | `5` | retries after the first request, so six requests in total |
| `USGS_MIN_REQUEST_INTERVAL_SECONDS` | `0.5` | minimum gap between the starts of two requests |
| `BACKFILL_FLOOR_DATE` | `2018-01-01` | earliest `starttime` an incremental run sends |

The defaults are the ones in `.env.example` and `src/quake_pipeline/config.py`.

### Pagination

Offsets start at 1, not 0. Every request sends `orderby=time-asc` and a `limit`
of at most `MAX_PAGE_SIZE = 1000` (`client.py`); the settings reject a page size
above 1000, and USGS only allows a range longer than 731 days when `limit` is
1000 or less, which an incremental run, from `BACKFILL_FLOOR_DATE` to now,
always needs. A page with fewer records than `USGS_PAGE_SIZE` is the last one, so
an empty page after an exact multiple ends the loop.

### Rate limiting and retries

Every request waits until `USGS_MIN_REQUEST_INTERVAL_SECONDS` (0.5 s) have
passed since the previous request started, so paging does not hammer the
service. Within that limit, failures are handled as follows:

- HTTP 429, HTTP 5xx, timeouts, connection errors and protocol errors are
  retried;
- any other status, for example a 400, fails at once, because the same request
  would get the same answer and retrying only wastes the interval.

The wait before retry *n* is `min(BACKOFF_CAP_SECONDS, BACKOFF_BASE_SECONDS ×
2^(n−1))` multiplied by 1 to 1.25 (jitter), with `BACKOFF_BASE_SECONDS = 1.0`
and `BACKOFF_CAP_SECONDS = 60.0` (`client.py`). A `Retry-After` header in
seconds raises the wait to at least that value, capped at
`MAX_RETRY_AFTER_SECONDS = 120.0`. `USGS_MAX_RETRIES = 5` means a permanent
failure makes six requests. Each request has `REQUEST_TIMEOUT_SECONDS = 30.0`.

Start the mock API and make its next two requests answer 429 (`{"rate_limit":
2}`), then run an incremental load. The control request retries if the server
is still starting, and the pipeline runs only if the control request succeeds.

```sh
docker compose --profile demo up -d mock-api
curl --fail --silent --show-error --retry 10 --retry-all-errors --retry-delay 1 \
  -X POST http://127.0.0.1:8000/control \
  -H 'Content-Type: application/json' -d '{"rate_limit":2}' &&
  docker compose run --rm -e USGS_BASE_URL=http://mock-api:8000 pipeline run --mode incremental
```

```text
WARNING quake_pipeline.ingestion.client GET /query attempt 1 failed (HTTP 429); retrying in 1.09 s
WARNING quake_pipeline.ingestion.client GET /query attempt 2 failed (HTTP 429); retrying in 2.08 s
...
INFO quake_pipeline.cli Pipeline run succeeded. Metrics {'rows_fetched': 0, ...}
```

The seconds vary with the jitter. On the full backfill (1,684 page requests at
0.5 s spacing over 31 minutes) there was no HTTP 429 and no retry; the USGS
documentation names no rate limit, and that run never reached one
([issue #43](https://github.com/qedir314/P1_DE/issues/43#issuecomment-7242748209)).

### Backfill and chunks

A backfill range is cut into half-open chunks by
`split_into_chunks(window_start, window_end, chunk_days)` in
`src/quake_pipeline/ingestion/chunks.py`. The grid is anchored at
`EPOCH = 1970-01-01 00:00 UTC`, and the first and last chunks are clipped to the
window. For example, 2025-01-01 to 2025-01-06 with 7-day chunks gives 01-01 to
01-02 and 01-02 to 01-06, because 2 January 2025 is a grid line. Because the
anchor is fixed, the same range always produces the same chunk boundaries, which
is what lets a re-run find its own checkpoints.

### Resuming after a crash

`ops.ingestion_checkpoints` (`migrations/004_ops_ingestion.sql`) holds one row
per chunk with a primary key of `(chunk_start, chunk_end)`:

| Column | Meaning |
| --- | --- |
| `chunk_start`, `chunk_end` | the half-open chunk |
| `status` | `pending`, `in_progress` or `done` |
| `next_offset` | the offset to request next, starting at 1 |
| `rows_fetched` | records fetched for this chunk so far |
| `run_id` | the run that touched it last |
| `updated_at` | when it was touched last |

A page and its new `next_offset` commit in the same transaction
(`ingestion/ingest.py`), so there is no state where the rows exist but the
offset does not. A `done` chunk is skipped; any other chunk continues at its
`next_offset`. A page fetched twice adds nothing, because bronze is keyed by the
payload hash (see "What lands in bronze").

The SQL examples run in the database container:

```sh
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
```

After the first backfill of 2025-01-01 to 2025-01-05:

```sql
SELECT chunk_start, chunk_end, status, next_offset, rows_fetched
FROM ops.ingestion_checkpoints
ORDER BY chunk_start;
```

```text
      chunk_start       |       chunk_end        | status | next_offset | rows_fetched
------------------------+------------------------+--------+-------------+--------------
 2025-01-01 00:00:00+00 | 2025-01-02 00:00:00+00 | done   |           2 |            1
 2025-01-02 00:00:00+00 | 2025-01-06 00:00:00+00 | done   |           3 |            2
(2 rows)
```

### Incremental runs

An incremental run selects events by update time rather than by event time. The client
sends `updatedafter = watermark − OVERLAP`, where `OVERLAP = 10 minutes` and the
watermark is `incremental_updated_after` from `ops.watermarks`; on the first run
there is no watermark, so it sends `now − FIRST_RUN_LOOKBACK` with
`FIRST_RUN_LOOKBACK = 30 days` (`ingestion/ingest.py`). It always sends
`starttime = BACKFILL_FLOOR_DATE`, because without a `starttime` USGS searches
only the last 30 days and older revisions would be missed.

```sh
docker compose run --rm pipeline run --mode incremental
```

The new watermark is the run's `window_end` and is written in the same
transaction as the last page, so a crash leaves the old watermark in place.
After the first incremental run:

```sql
SELECT name, value FROM ops.watermarks ORDER BY name;
```

```text
            name            |              value
----------------------------+----------------------------------
 gold_last_silver_loaded_at | 2026-11-29T10:54:01.436485+00:00
 incremental_updated_after  | 2026-11-29T10:54:14.430314+00:00
 silver_last_bronze_id      | 3
(3 rows)
```

The first incremental run of the full load matched 17,268 events in its 30-day
look-back, under the USGS limit of 20,000 per query; a busier month could pass
that limit, while later runs look back only 10 minutes before the watermark
([issue #43](https://github.com/qedir314/P1_DE/issues/43#issuecomment-7242748209)).

### What lands in bronze

`bronze.earthquakes_raw` holds one row per distinct payload: `payload_hash` is
unique and a conflicting insert is skipped, so fetching the same page again adds
nothing. The feature is stored unchanged in `payload`. A record without `id`
still lands, with `event_id` NULL, and the quality rules decide later whether it
can reach silver. The table design belongs to the data model section.

## Quality rules

### Rules

`quality/rules.py` implements the codes of
[docs/contract.md](docs/contract.md) section 8. The limits are the constants at
the top of that module and are inclusive: latitude 90 passes, 90.01 fails.

| Code | Rule | Limits |
| --- | --- | --- |
| `R001` | `id` is missing or empty | non-empty string |
| `R002` | `properties.time` is missing or not a valid timestamp | USGS milliseconds, non-negative |
| `R003` | latitude is missing or outside the limit | −90 to 90 |
| `R004` | longitude is missing or outside the limit | −180 to 180 |
| `R005` | depth is outside the limit | −10 to 800 km |
| `R006` | magnitude is outside the limit | −2 to 10 |
| `R007` | the event time is in the future | later than `now` |
| `R008` | `properties.updated` is missing or earlier than `time` | `updated >= time` |
| `R009` | `geometry` is missing or is not a 3-value Point | `type` is `Point`, three coordinates |
| `R010` | a field has the wrong JSON type | the types of contract section 2 |
| `R011` | `status`, `type` or `net` is missing | present and not blank |

A record can fail several rules, and every failure is reported, not just the
first. `validate_feature` never raises; it returns the cleaned values or the list
of failures. Two decisions are made in the module docstring:

- a missing magnitude is **valid**, because an incomplete record is not a broken
  one and gold keeps an `unknown` magnitude type;
- `status = deleted` is **valid**, because a deletion is a real state of the
  source and the SCD Type 2 dimension tracks it.

### Quarantine

`silver.quarantine` (`migrations/005_silver.sql`) holds one row per failed rule
per bronze record: `bronze_id`, `event_id`, `rule_code`, `reason`, `payload`,
`run_id` and `quarantined_at`, unique on `(bronze_id, rule_code)`. Rows are
committed per batch, so they survive a failed run, and nothing is silently
dropped: `tests/integration/test_quality_gate.py::test_nothing_vanishes` proves
that every validated bronze row is accepted, quarantined or a superseded
version.

### Example quarantine row

From a malformed mock run:

```sql
SELECT bronze_id, event_id, rule_code, reason, quarantined_at
FROM silver.quarantine
ORDER BY quarantine_id
LIMIT 1;
```

```text
 bronze_id |    event_id     | rule_code |                         reason                         |        quarantined_at
-----------+-----------------+-----------+--------------------------------------------------------+-------------------------------
         4 | mock-invalid-09 | R009      | geometry.coordinates is not a list of 3 values: [1, 2] | 2026-11-29 10:54:33.132195+00
(1 row)
```

The reason names the field and shows the bad value, so the row explains itself
without opening the payload. The failed rule per code in the same run:

```sql
SELECT rule_code, count(*) FROM silver.quarantine GROUP BY rule_code ORDER BY rule_code;
```

```text
 rule_code | count
-----------+-------
 R001      |     1
 R002      |     1
 R003      |     1
 R004      |     1
 R005      |     1
 R006      |     1
 R008      |     1
 R009      |     1
 R010      |     1
 R011      |     1
(10 rows)
```

### Quality gate

After a build validates and stages its rows, `quality/gate.py` computes

```text
invalid ratio = distinct quarantined bronze rows / bronze rows validated in this build
```

and fails when the ratio is **strictly greater** than
`QUALITY_MAX_INVALID_RATIO`, default `0.05` (`config.py`, `.env.example`). A
ratio equal to the threshold passes, `QUALITY_MAX_INVALID_RATIO=1` always
passes, and a build that validates no rows has a ratio of `0.0` and is not
gated.

### When the gate fails

The run ends with exit code 2 and status `quality_failed` in
`ops.pipeline_runs`. Bronze, quarantine and the staging table
`silver.earthquakes_stage` keep what they have; `silver.earthquakes`, gold and
the watermark `silver_last_bronze_id` are untouched. That is possible because
valid rows wait in the unlogged staging table and `publish_stage` runs only after
the gate passes.

```text
WARNING quake_pipeline.silver.transform Quality gate failed: 10 of 10 bronze rows invalid (ratio 1.0000 above threshold 0.0500)
ERROR quake_pipeline.cli Pipeline run ended with quality_failed. Invalid row ratio 1.0 exceeds quality gate threshold 0.05. Metrics {'rows_fetched': 10, 'rows_bronze': 10}
```

```sh
echo "exit code $?"
# exit code 2
```

A failed gate's `ops.pipeline_runs` row keeps only the ingest counters, because
`build_silver` raises before returning its own; take validated and quarantined
numbers from this log line and from `silver.quarantine`.

### Recovering from a failed gate

Repeat the command that failed with the gate disabled, then go back to the
normal threshold. The procedure, its safety argument and the recovery for a
wrong rule are in [docs/quality-gate.md](docs/quality-gate.md); the Compose form
is:

```sh
docker compose run --rm -e QUALITY_MAX_INVALID_RATIO=1 pipeline run --mode incremental
```

For a failed backfill, repeat that backfill with the same variable, for example
`docker compose run --rm -e QUALITY_MAX_INVALID_RATIO=1 pipeline run --mode backfill --start 2025-01-02 --end 2025-01-02`.

Disabling the gate is the wrong answer when the bad data was caused by an API
change: the rules are then pointing at a real problem, and the response schema
or the rule has to be fixed instead (see the next section).

### What the full load showed

The full backfill of 2018-01-01 to 2026-11-27 validated 1,471,388 records and
quarantined 91, all `R006`: 71 `ok` `ml` records with magnitudes from −2.31 to
−2.01 (real micro-earthquakes just below the −2 floor), 19 `uw` `mh` records
with magnitude exactly −5 and one `uu` `mh` at −9.99 (placeholders). The invalid
ratio was 0.0000618 against 0.05
([issue #43](https://github.com/qedir314/P1_DE/issues/43#issuecomment-7242748209)).

The region rule takes the text after the last `, ` in `place`, which USGS does
not always provide: 27 events of the full load are named like "2025 Kamchatka
Peninsula, Russia Earthquake", giving the region "Russia Earthquake", or
"Unknown" when there is no comma. 22 of those 27 are magnitude 6 or more.

## API change detection

### What a page is compared with

`ingestion/expected_schema.py` describes the response shape as data: 32 dotted
paths inside one feature, each with the JSON types it may have and whether every
record must have it. Nine are required (the silver NOT NULL columns and rules
`R001`, `R002`, `R003`, `R004`, `R008`, `R009` and `R011`); the other 23 are
optional and may also be `null`. `EXPECTED_API_VERSION = "2.8.4"` is the
`metadata.api` value the client expects.

### Kinds of change and the reaction

Every fetched page is checked before its rows are written to bronze
(`ingestion/drift.py`, called from `run_backfill` and `run_incremental`).

| Kind | Meaning | Reaction |
| --- | --- | --- |
| `field_added` | a path appears that the schema does not list | WARNING, the run continues |
| `field_missing` | a listed path is absent from every record of the page | required: `SchemaDriftError`, run `failed`, exit code 1; optional: WARNING |
| `type_changed` | a path arrives with a JSON type it may not have, in every record that has it | required: `SchemaDriftError`; optional: WARNING |
| `api_version_changed` | `metadata.api` differs from the last seen version | WARNING, the run continues |

Only a required field that is missing from every record, or whose type changed,
blocks, and only on a page with at least `MIN_FEATURES_TO_BLOCK = 5` records: a
short last page cannot prove that a field disappeared. Everything else is
logged and the run continues.

### Drift events

`ops.schema_drift_events` (`migrations/004_ops_ingestion.sql`) keeps one row per
finding, at most once per run, kind and field, with `run_id`, `kind`, `field`,
`expected`, `observed` and `detected_at`.

```sql
SELECT kind, field, observed, detected_at
FROM ops.schema_drift_events
ORDER BY drift_id
LIMIT 4;
```

```text
     kind      |       field       | observed |          detected_at
---------------+-------------------+----------+-------------------------------
 field_missing | properties.alert  |          | 2026-11-29 10:54:01.200787+00
 field_missing | properties.cdi    |          | 2026-11-29 10:54:01.200787+00
 field_missing | properties.code   |          | 2026-11-29 10:54:01.200787+00
 field_missing | properties.detail |          | 2026-11-29 10:54:01.200787+00
(4 rows)
```

The mock fixtures lack 16 optional properties, so every mock run that fetches a
page records 16 non-blocking findings; the two page-fetching runs in the sample
sequence fill 32 rows. A page that contains only the record without `time`
reports one more, because then the required field is missing from every record;
with fewer than five records it is still non-blocking. That is expected and is
not a problem with the fixtures. The real full load recorded no finding at all:
its `ops.schema_drift_events` stayed empty
([issue #43](https://github.com/qedir314/P1_DE/issues/43#issuecomment-7242748209)).

### Rules and drift

A quality rule judges one record and decides whether it may reach silver; a
drift finding judges the shape of a whole response and decides whether the
pipeline still understands the API. A record with magnitude 12 is quarantined
and the run may still succeed; a page of five or more records without
`properties.time` stops the run before anything is written to bronze.

## Analytics queries

`sql/analytics/` holds nine read-only queries on the gold star schema. Each one uses a CTE, a
window function or both, and its first comment line states the question it answers.

| File | Question |
| --- | --- |
| `01_monthly_event_counts.sql` | How many events were there per month, and how did that change from the month before? |
| `02_top3_strongest_per_region_year.sql` | Which were the 3 strongest events per year in each of the 10 regions with the most events? |
| `03_daily_counts_moving_average.sql` | What is the 7-day moving average of the daily event count? |
| `04_gap_between_m5_events_per_region.sql` | How long does a region wait between two magnitude 5+ events? |
| `05_running_total_per_network.sql` | How does each network's event count build up month by month within a year? |
| `06_aftershocks_after_m6.sql` | How many events followed each magnitude 6+ event in the same region within 7 days? |
| `07_magnitude_band_share_per_year.sql` | What share of each year's events falls into each magnitude band? |
| `08_review_latency_per_network.sql` | How long does it take from the first version we stored of an event until its reviewed version, per network? |
| `09_attribute_changes_per_network.sql` | How often did the title or the status of an event change, per network, and how long did a replaced version stay valid? |

Run one file against the database. The queries only read, so this is safe on the full dataset:

```bash
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1' < sql/analytics/01_monthly_event_counts.sql
```

Files 08 and 09 read the SCD Type 2 history in `gold.dim_earthquake`. The dimension keeps the
version of an event that was current at each gold load, so right after a backfill every event has
one version and file 08 returns no rows; history builds up with the incremental runs.

### Sample output

From the full dataset on 2026-11-29: `gold.fact_earthquake` held 1,471,469 events from
2018-01-01 00:01 UTC to 2026-11-28 17:41 UTC, loaded by a backfill of 2018-01-01 to 2026-11-27 and two
incremental runs. Each block shows the first 10 rows.

`01_monthly_event_counts.sql`:

```text
 year | month | event_count | prev_month_count | change | change_pct
------+-------+-------------+------------------+--------+------------
 2018 |     1 |       11694 |                  |        |
 2018 |     2 |       10827 |            11694 |   -867 |      -7.41
 2018 |     3 |       11443 |            10827 |    616 |       5.69
 2018 |     4 |       10812 |            11443 |   -631 |      -5.51
 2018 |     5 |       15675 |            10812 |   4863 |      44.98
 2018 |     6 |       26808 |            15675 |  11133 |      71.02
 2018 |     7 |       30922 |            26808 |   4114 |      15.35
 2018 |     8 |       17702 |            30922 | -13220 |     -42.75
 2018 |     9 |       13771 |            17702 |  -3931 |     -22.21
 2018 |    10 |       12407 |            13771 |  -1364 |      -9.90
```

`06_aftershocks_after_m6.sql`:

```text
   event_id    |         event_time         |              region               | magnitude |                              title                              | aftershock_count
---------------+----------------------------+-----------------------------------+-----------+-----------------------------------------------------------------+------------------
 ak018fcnsk91  | 2018-11-30 17:29:29.33+00  | Alaska                            |      7.10 | M 7.1 - 1 km SE of Point MacKenzie, Alaska                      |             4829
 ak018aap2cqu  | 2018-08-12 14:58:53.503+00 | Alaska                            |      6.40 | M 6.4 - 89 km SW of Kaktovik, Alaska                            |             2681
 ak018aasz24z  | 2018-08-12 21:15:00.999+00 | Alaska                            |      6.00 | M 6.0 - 73 km SSW of Kaktovik, Alaska                           |             2584
 us7000asx4    | 2020-07-22 06:16:18.627+00 | Alaska                            |      6.10 | M 6.1 - 101 km ESE of Sand Point, Alaska                        |             2023
 us1000ga0z    | 2018-08-15 21:56:56.31+00  | Alaska                            |      6.50 | M 6.5 - 108 km WSW of Adak, Alaska                              |             1976
 us2000cmy3    | 2018-01-23 09:31:40.89+00  | Alaska                            |      7.90 | M 7.9 - 261 km SE of Chiniak, Alaska                            |             1849
 pr2020007007  | 2020-01-07 08:24:27.37+00  | Puerto Rico                       |      6.40 | M 6.4 - 4 km SSE of Indios, Puerto Rico                         |             1787
 us6000r0y5    | 2025-07-29 23:30:03.032+00 | Russia                            |      6.30 | M 6.3 - 94 km SE of Petropavlovsk-Kamchatsky, Russia            |             1505
 us6000r0xw    | 2025-07-29 23:30:44.566+00 | Russia                            |      6.10 | M 6.1 - 78 km SE of Petropavlovsk-Kamchatsky, Russia            |             1504
 us6000r0qc    | 2025-07-29 23:36:01.341+00 | Russia                            |      6.00 | M 6.0 - 124 km ENE of Ozernovskiy, Russia                       |             1502
```

"Same region" means the same text after the last comma of `place`. A place such as "2025 Kamchatka
Peninsula, Russia Earthquake" produces the label `Russia Earthquake` and misses nearby events with
a different label. Mainshocks in region `Unknown` (a place without a comma) show an empty count,
because that label groups unrelated events from anywhere.

`09_attribute_changes_per_network.sql`:

```text
 network_code | events | versions | events_with_history | title_changes | status_changes | avg_closed_version_hours
--------------+--------+----------+---------------------+---------------+----------------+--------------------------
 aacse        |   2425 |     2425 |                   0 |             0 |              0 |
 ak           | 348185 |   348185 |                   0 |             0 |              0 |
 av           |  83942 |    83942 |                   0 |             0 |              0 |
 ci           | 231851 |   231857 |                   6 |             3 |              6 |                    17.13
 ew           |      2 |        2 |                   0 |             0 |              0 |
 hv           | 106975 |   106975 |                   0 |             0 |              0 |
 iscgem       |     79 |       79 |                   0 |             0 |              0 |
 ismpkansas   |    219 |      219 |                   0 |             0 |              0 |
 ld           |     87 |       87 |                   0 |             0 |              0 |
 mb           |  21863 |    21863 |                   0 |             0 |              0 |
```

## Data model

The database has four schemas, `ops`, `bronze`, `silver` and `gold`, created by the numbered SQL
files in [`migrations/`](migrations/) (`python -m quake_pipeline migrate` applies the missing ones).
Data flows from `bronze.earthquakes_raw` to `silver.earthquakes`, with rejected records in
`silver.quarantine`, and on to the gold star schema; `ops` holds the run history, checkpoints,
watermarks and drift findings. The column lists are in [`docs/contract.md`](docs/contract.md)
section 7 and in the migration files.

| Layer | Tables | One row is | Written by | Changed how |
| --- | --- | --- | --- | --- |
| bronze | `bronze.earthquakes_raw` | one distinct version of a USGS feature as received, the whole feature unchanged in `payload` (JSONB) | `ingest` in [`ingestion/ingest.py`](src/quake_pipeline/ingestion/ingest.py) | insert only, never updated or deleted; a row whose `payload_hash` is already stored is skipped |
| silver | `silver.earthquakes` | one event: its latest valid version, typed and cleaned | `build_silver` in [`silver/transform.py`](src/quake_pipeline/silver/transform.py) | inserted, or updated when a newer, different version arrives |
| silver | `silver.quarantine` | one failed rule of one bronze record, with the rule code and the reason | `build_silver` | insert only; kept when a run fails |
| gold | `gold.fact_earthquake`, `gold.fact_event_time` and five dimensions | see "Star schema" below | `load_gold` in [`gold/facts.py`](src/quake_pipeline/gold/facts.py) | Type 1 dimensions get new values, `gold.dim_earthquake` opens versions (SCD Type 2), the fact is upserted; an event whose `event_time` was revised moves to the partition of its new year |

`silver.earthquakes_stage` is the working table of a silver build: it is emptied at the start of
each build, filled with the validated rows, and published into `silver.earthquakes` only after the
quality gate has passed.

### Star schema

**One row of `gold.fact_earthquake` is one earthquake event.**

```mermaid
erDiagram
    dim_date ||--o{ fact_earthquake : "date_key"
    dim_network ||--o{ fact_earthquake : "network_key"
    dim_magnitude_type ||--o{ fact_earthquake : "mag_type_key"
    dim_event_type ||--o{ fact_earthquake : "event_type_key"
    dim_earthquake ||--o| fact_earthquake : "earthquake_key, current version"
    fact_event_time ||--o| fact_earthquake : "event_id, event_time"

    fact_earthquake {
        text event_id PK "degenerate dimension"
        timestamptz event_time PK "partition key"
        bigint earthquake_key FK
        int date_key FK
        int network_key FK
        int mag_type_key FK
        int event_type_key FK
    }
    fact_event_time {
        text event_id PK
        timestamptz event_time UK "unique with event_id"
    }
    dim_earthquake {
        bigint earthquake_key PK
        text event_id UK
        timestamptz valid_from UK
        timestamptz valid_to
        boolean is_current
    }
    dim_date {
        int date_key PK
        date full_date UK
    }
    dim_network {
        int network_key PK
        text network_code UK
    }
    dim_magnitude_type {
        int mag_type_key PK
        text mag_type UK
    }
    dim_event_type {
        int event_type_key PK
        text event_type UK
    }
```

The full column list is in [`docs/er-diagram.md`](docs/er-diagram.md).

| Dimension | Type | Natural key | What it holds |
| --- | --- | --- | --- |
| `gold.dim_date` | static | `full_date` (`date_key` is `yyyymmdd`) | one row per day from 2000-01-01 to 2035-12-31, filled once by migration 006 |
| `gold.dim_network` | Type 1 | `network_code` | one row per USGS network |
| `gold.dim_magnitude_type` | Type 1 | `mag_type` | one row per magnitude type, plus the row `unknown` (`UNKNOWN_MAG_TYPE` in [`gold/dims.py`](src/quake_pipeline/gold/dims.py)) for an event without a magnitude type |
| `gold.dim_event_type` | Type 1 | `event_type` | one row per event type, for example `earthquake` or `quarry blast` |
| `gold.dim_earthquake` | SCD Type 2 | `event_id` with `valid_from` | one row per version of an event's descriptive attributes (see "SCD Type 2") |

`event_id` stays in the fact as a degenerate dimension: the USGS id, with no dimension table of
its own. `date_key` comes from the UTC date of `event_time`, so the day of an event never depends
on the session time zone. The measures are `magnitude`, `depth_km`, `latitude`, `longitude`,
`significance`, `felt_reports`, `station_count`, `cdi`, `mmi`, `azimuthal_gap` and `rms`, next to
`event_time` and `source_updated_at`.

**Partitions and the key of the fact.** `gold.fact_earthquake` is partitioned by the UTC year of
`event_time` (migration 011): one partition per year from 2000 to 2035, plus a default partition.
PostgreSQL needs the partition key in every unique constraint, so the primary key is
`(event_id, event_time)`. `event_id` is still unique, as contract section 7 requires:
`gold.fact_event_time` (migration 012) holds one row per event with its allowed `event_time`, and
the fact's foreign key on `(event_id, event_time)` points to it, so the database rejects a second
row for the same event. Why the fact is partitioned, and what it costs, is in
[`docs/performance-report.md`](docs/performance-report.md).

### Row counts

The queries in this and the following sections are plain SQL. Pipe one into `psql` in the database
container; a here-document avoids quoting problems in Git Bash:

```bash
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"' <<'SQL'
SELECT count(*) FROM gold.fact_earthquake;
SQL
```

```sql
SELECT (SELECT count(*) FROM bronze.earthquakes_raw) AS bronze,
       (SELECT count(*) FROM silver.earthquakes) AS silver,
       (SELECT count(*) FROM silver.quarantine) AS quarantine,
       (SELECT count(*) FROM gold.dim_earthquake) AS dim_earthquake,
       (SELECT count(*) FROM gold.fact_earthquake) AS fact;
```

On the full dataset (the backfill of 2018-01-01 to 2026-11-27 plus two incremental runs), on
2026-11-29 at 17:23 UTC:

```text
 bronze  | silver  | quarantine | dim_earthquake |  fact
---------+---------+------------+----------------+---------
 1471580 | 1471469 |         91 |        1471476 | 1471469
(1 row)
```

Bronze has more rows than silver because it keeps every version it received and the 91
quarantined records; `dim_earthquake` has 7 rows more than the fact because 7 events have a second
version. Timestamps, keys and counts in the samples of these sections differ from run to run.

## SCD Type 2

`gold.dim_earthquake` keeps the descriptive attributes of an event that USGS revises after its
first report, for example `status` going from `automatic` to `reviewed` or a corrected `place`. It
is the Type 2 dimension because its changes are real and arrive from the API by themselves
(contract section 7, "Open design point"); the cost is a row for every event, so it is as large as
the fact.

| Columns | Behaviour |
| --- | --- |
| `title`, `place`, `region`, `status`, `alert`, `tsunami` (`TRACKED_COLUMNS` in [`gold/scd2.py`](src/quake_pipeline/gold/scd2.py)) | tracked: a change opens a new version |
| `url` | not tracked: a corrected link is copied onto every version of the event, no version is opened |
| magnitude, depth and the other measures | not in the dimension: they live in the fact, whose row is updated |

- `earthquake_key` is the surrogate key, one per version; the fact points to it.
- `valid_from` is the USGS `updated` time (`source_updated_at`) of the version.
- `valid_to` is the `valid_from` of the next version, or `9999-12-31` (`OPEN_VALID_TO`) for the
  version that is still valid. The intervals are half-open, `[valid_from, valid_to)`, so at every
  moment exactly one version is valid.
- `is_current` is true for exactly one version per event; the partial unique index
  `uq_dim_earthquake_current` on `event_id WHERE is_current` enforces it.

How a revision is applied, by `load_dim_earthquake` in the same transaction as the rest of the gold
load:

1. For each silver row loaded since the previous gold load, `record_hash` is computed in SQL by
   `TRACKED_HASH_SQL`: a SHA-256 over the six tracked columns.
2. An event without a current version gets its first version.
3. An event whose silver row is newer (`source_updated_at` after the current `valid_from`) and has
   another hash: the current version is closed (`valid_to` becomes the new `source_updated_at`,
   `is_current` false) and a new version is opened.
4. The same hash: nothing changes, apart from a corrected `url`.
5. `upsert_facts` then points the fact row to the new `earthquake_key`.

`valid_from` is the time USGS published the version, not the time we loaded it: the same data
loaded today or next week gives the same history.

What the dimension cannot show: silver keeps only the newest version of an event, so
`dim_earthquake` records the versions that were current at each gold load. A version that USGS
published and replaced between two of our loads never appears, and the history before our first
load is not known; the first stored version is whatever USGS served then. A silver version that is
not newer than the current one is skipped and logged as a warning.

### Example: one event with two versions

Event `ci41580808` was loaded by the backfill as `automatic`; the first incremental run brought its
`reviewed` version:

```sql
SELECT earthquake_key, event_id, status, title, valid_from, valid_to, is_current
FROM gold.dim_earthquake
WHERE event_id = 'ci41580808'
ORDER BY valid_from;
```

```text
 earthquake_key |  event_id  |  status   |                  title                  |         valid_from         |          valid_to          | is_current
----------------+------------+-----------+-----------------------------------------+----------------------------+----------------------------+------------
         666323 | ci41580808 | automatic | M 0.7 - 8 km N of Borrego Springs, CA   | 2026-11-27 17:29:54.137+00 | 2026-11-28 16:32:29.578+00 | f
        1471352 | ci41580808 | reviewed  | M 0.7 - 8 km NNE of Borrego Springs, CA | 2026-11-28 16:32:29.578+00 | 9999-12-31 00:00:00+00     | t
(2 rows)
```

- Row 666323 is the version the backfill stored. It was valid from USGS's update at 17:29 on
  27 November until the reviewed version was published, so it is closed and not current.
- Row 1471352 is the reviewed version, with a corrected place ("NNE" instead of "N"). It starts
  exactly where the first one ends, is open (`9999-12-31`) and is the current one.

```sql
SELECT event_id, earthquake_key, magnitude, source_updated_at
FROM gold.fact_earthquake
WHERE event_id = 'ci41580808';
```

```text
  event_id  | earthquake_key | magnitude |     source_updated_at
------------+----------------+-----------+----------------------------
 ci41580808 |        1471352 |      0.74 | 2026-11-28 16:32:29.578+00
(1 row)
```

The event still has one fact row; it points to the current version 1471352 and carries the
`source_updated_at` of that version.

The state of the event at a moment between the two versions:

```sql
SELECT earthquake_key, status, title
FROM gold.dim_earthquake
WHERE event_id = 'ci41580808'
  AND valid_from <= TIMESTAMPTZ '2026-11-28 12:00:00+00'
  AND TIMESTAMPTZ '2026-11-28 12:00:00+00' < valid_to;
```

```text
 earthquake_key |  status   |                 title
----------------+-----------+---------------------------------------
         666323 | automatic | M 0.7 - 8 km N of Borrego Springs, CA
(1 row)
```

## Idempotency

Running the same command twice leaves the stored data with the same rows (contract section 6,
rule 1): bronze, silver, quarantine, the four gold dimensions a run writes and the fact. The tests
compare exactly these tables (see "Evidence"). Working tables and progress markers are not part of that promise: a
repeated run empties and refills `silver.earthquakes_stage`, and an incremental run without new
data still moves `incremental_updated_after` to its window end. Each table has a unique key and a
rule for what happens when a row with that key arrives again:

| Table | Unique key | Rule on conflict | Where in the code |
| --- | --- | --- | --- |
| `bronze.earthquakes_raw` | `payload_hash` | do nothing: an identical payload is stored once | `store_page` in [`ingestion/ingest.py`](src/quake_pipeline/ingestion/ingest.py) |
| `ops.ingestion_checkpoints` | `(chunk_start, chunk_end)` | planned chunks: do nothing; a `done` chunk is skipped | [`ingestion/checkpoints.py`](src/quake_pipeline/ingestion/checkpoints.py) |
| `ops.watermarks` | `name` | update the value | `ingest.py`, `silver/transform.py`, `gold/facts.py` |
| `silver.earthquakes_stage` | `bronze_id` | emptied at the start of every build, then filled again | [`silver/transform.py`](src/quake_pipeline/silver/transform.py) |
| `silver.quarantine` | `(bronze_id, rule_code)` | do nothing | `silver/transform.py` |
| `silver.earthquakes` | `event_id` | update only when the staged version has a newer `source_updated_at` and a different `record_hash` | `publish_stage` in `silver/transform.py` |
| `gold.dim_network`, `gold.dim_magnitude_type`, `gold.dim_event_type` | `network_code`, `mag_type`, `event_type` | do nothing | [`gold/dims.py`](src/quake_pipeline/gold/dims.py) |
| `gold.dim_date` | `date_key` | filled once by migration 006, never written by a run | [`migrations/006_gold.sql`](migrations/006_gold.sql) |
| `gold.dim_earthquake` | `(event_id, valid_from)`, and one current row per `event_id` (partial unique index) | no `ON CONFLICT`: a version is opened only for an event without a current row, and a version is closed only for a newer one with another hash | [`gold/scd2.py`](src/quake_pipeline/gold/scd2.py) |
| `gold.fact_event_time` | `event_id` | update `event_time` only when it differs from the stored one | `upsert_facts` in [`gold/facts.py`](src/quake_pipeline/gold/facts.py) |
| `gold.fact_earthquake` | `(event_id, event_time)`; `event_id` alone through the foreign key to `gold.fact_event_time` | update only when a business column `IS DISTINCT FROM` the stored value; the row of an event whose `event_time` changed is deleted first, so the upsert inserts it again in the right partition | `upsert_facts` in `gold/facts.py` |

Bronze, the staging table and quarantine are written with `bulk_upsert`
([`db/bulk.py`](src/quake_pipeline/db/bulk.py)): it streams the rows with `COPY` into a temporary
table and moves them with one `INSERT ... ON CONFLICT`. It does not commit; the caller's
transaction decides.

Because a guard skips identical rows, a no-op changes neither `loaded_at` nor `run_id` of a stored
row. In the run metrics, `rows_gold` counts fact rows inserted or changed, and
`scd2_versions_opened` the versions opened in `gold.dim_earthquake`. The fact stores
`source_updated_at`, and USGS moves that time forward with every revision, so every revision that
reaches gold changes its fact row, even one that only corrects `url`: that load reports
`rows_gold` 1 and `scd2_versions_opened` 0, because `url` is not tracked. A load without new silver
rows reports `rows_gold` 0.

### Watermarks and transactions

| Name in `ops.watermarks` | Written by | Meaning | Committed together with |
| --- | --- | --- | --- |
| `incremental_updated_after` | `ingest`, incremental mode | the window end of the last incremental run; the next one asks for updates after it minus 10 minutes | the last page of bronze rows of that run |
| `silver_last_bronze_id` | `build_silver` | the highest `bronze_id` already validated | the publish of the staging table into `silver.earthquakes` |
| `gold_last_silver_loaded_at` | `load_gold` | the newest `loaded_at` of silver already in gold | the whole gold load: Type 1 dimensions, SCD2 changes and fact upsert |

Data and its progress marker always commit in one transaction (contract section 6, rule 2):

- **Ingest:** each page of bronze rows commits with its checkpoint (`next_offset`, or `done` after
  the last page). After a crash, the committed pages stay and the next run continues at
  `next_offset`; a page fetched again adds nothing, because its payloads are already stored.
- **Silver:** quarantine rows commit per batch; the publish into `silver.earthquakes` and
  `silver_last_bronze_id` commit together. After a crash before the publish, silver and the
  watermark are unchanged, the next build validates the same bronze rows again, and their
  quarantine rows do nothing on conflict.
- **Gold:** the whole load and `gold_last_silver_loaded_at` are one transaction; a crash rolls all
  of it back and the next load repeats it.
- **One run at a time:** every run holds a PostgreSQL advisory lock (`run_lock` in
  [`runs.py`](src/quake_pipeline/runs.py)). A second run that finds it taken exits with code 0 and
  a warning, and a run row left `running` by a killed process is marked `failed` by the next run.

To reload gold from silver by hand, empty the gold tables and also delete the watermark row, or
`load_gold` finds nothing newer than the old watermark and loads nothing. `gold.fact_event_time`
can only be emptied in the same `TRUNCATE` as the fact, which refers to it; `gold.dim_date` stays,
because no run fills it again:

```sql
TRUNCATE gold.fact_earthquake, gold.fact_event_time, gold.dim_earthquake,
         gold.dim_network, gold.dim_magnitude_type, gold.dim_event_type;
DELETE FROM ops.watermarks WHERE name = 'gold_last_silver_loaded_at';
```

**A rebuild loses the SCD Type 2 history.** Silver holds only the newest version of each event, so
afterwards `gold.dim_earthquake` has one version per event, valid from its current
`source_updated_at`; every earlier version is gone, and a point-in-time query for an earlier moment
finds nothing for those events. Take a `pg_dump` of the database first if the history is needed.

Do not run `ANALYZE` on the emptied tables before that reload: with statistics that say
`gold.dim_earthquake` is empty, the planner picks a plan for the SCD2 insert that rescans the
growing table for every silver row, and a full reload that normally takes under three minutes
(168 s on the full dataset, see [`docs/performance-report.md`](docs/performance-report.md)) did not
finish in 43 minutes.

Not idempotent by design: `ops.pipeline_runs` gets one new row per run, because it is the run
history, and `ops.schema_drift_events` records the drift findings of each run.

### Evidence

The same backfill, run twice against the mock API on a scratch database, with the row-count query
from "Row counts" after each run:

```bash
python -m quake_pipeline run --mode backfill --start 2025-01-01 --end 2025-01-05
```

```text
after the first run
 bronze | silver | quarantine | dim_earthquake | fact
--------+--------+------------+----------------+------
      3 |      3 |          0 |              3 |    3
(1 row)

after the second run
 bronze | silver | quarantine | dim_earthquake | fact
--------+--------+------------+----------------+------
      3 |      3 |          0 |              3 |    3
(1 row)
```

The second run logged `Pipeline run succeeded. Metrics {'rows_fetched': 0, 'rows_bronze': 0,
'rows_validated': 0, 'rows_quarantined': 0, 'rows_silver': 0, 'rows_gold': 0,
'scd2_versions_opened': 0}`: its chunks were `done`, so it asked the API nothing.

The tests in [`tests/integration/test_idempotency.py`](tests/integration/test_idempotency.py) are
the evidence: a repeated run, a repeated backfill (also with the data really fetched again), a
split backfill and incremental runs without new data leave the checksums unchanged. A checksum is
the row count and one MD5 over the business columns of `bronze.earthquakes_raw`,
`silver.earthquakes`, `silver.quarantine`, `gold.dim_network`, `gold.dim_magnitude_type`,
`gold.dim_event_type`, `gold.dim_earthquake` and `gold.fact_earthquake`, plus the natural values
the fact's surrogate keys point to. Not compared: run ids, load times and surrogate keys, which
may differ between two loads of the same data; `gold.dim_date`, which no run writes;
`gold.fact_event_time`, which `test_partitioned_fact.py` compares with the fact; and the `ops`
tables and `silver.earthquakes_stage`, which change by design. The incremental test checks
`incremental_updated_after` separately: each run stores its own window end.
Each step also has its own tests:
[`test_bulk_upsert.py`](tests/integration/test_bulk_upsert.py),
[`test_ingest_bronze.py`](tests/integration/test_ingest_bronze.py),
[`test_build_silver.py`](tests/integration/test_build_silver.py),
[`test_scd2.py`](tests/integration/test_scd2.py),
[`test_fact_load.py`](tests/integration/test_fact_load.py) and
[`test_partitioned_fact.py`](tests/integration/test_partitioned_fact.py) (an event moved to another
year, a second row for an event rejected by the database).

## Backfill and incremental

|  | Backfill | Incremental |
| --- | --- | --- |
| Command | `run --mode backfill --start YYYY-MM-DD --end YYYY-MM-DD`, inclusive UTC dates | `run --mode incremental`, also what the scheduler starts |
| Window | `[start 00:00, end + 1 day 00:00)` in UTC, clipped to the current time | `starttime` = `BACKFILL_FLOOR_DATE` (default 2018-01-01), `endtime` = now |
| Time filter sent to the API | `starttime` and `endtime` of each chunk, on the event time | `updatedafter` = the watermark `incremental_updated_after` minus 10 minutes (`OVERLAP`), or now minus 30 days (`FIRST_RUN_LOOKBACK`) on the first run |
| How the range is split | chunks of `USGS_CHUNK_DAYS` days on a fixed grid from 1970-01-01, clipped to the window; pages inside each chunk | not split; pages of the whole answer |
| Progress marker | `ops.ingestion_checkpoints`: `status` and `next_offset` per chunk | the watermark `incremental_updated_after`, written with the last page |
| A second identical run | every chunk is `done`: no API request, nothing changes | asks again from the new watermark minus 10 minutes; versions already stored are skipped by their payload hash |

The constants are in [`ingestion/ingest.py`](src/quake_pipeline/ingestion/ingest.py) and
[`ingestion/chunks.py`](src/quake_pipeline/ingestion/chunks.py); pagination, rate limiting and
retries are described under [Ingestion](#ingestion). The incremental run always sends `starttime`,
because without it USGS searches only the last 30 days and revisions of older events would be
missed. The 10-minute overlap is a safety margin around the watermark; the duplicates it brings do
nothing, because bronze skips identical payloads.

After bronze the two modes are identical. The silver build takes the bronze rows with `bronze_id`
above `silver_last_bronze_id`, and the gold load takes the silver rows with `loaded_at` above
`gold_last_silver_loaded_at`, whichever mode fetched them.

The modes work together: a backfill fetches a date range once, and USGS's later revisions of those
events arrive through incremental runs. A revised event becomes a new bronze row, an updated silver
row, a new `gold.dim_earthquake` version if a tracked column changed, and an updated fact row, as
event `ci41580808` under "SCD Type 2" shows.

## Performance

The six slow queries of [`sql/performance/`](sql/performance/) were measured on the full dataset
(1,471,469 fact rows) before and after migrations 010 and 011 and one query rewrite: the median
`Execution Time` of five `EXPLAIN (ANALYZE, BUFFERS)` runs, on the same machine and settings. The
method, the saved plans and an explanation of every plan change are in the
[performance report](docs/performance-report.md); the starting point is the
[performance baseline](docs/performance-baseline.md).

| Query | Technique | Before (ms) | After (ms) | Speed-up |
| --- | --- | ---: | ---: | ---: |
| 01 date range on the fact | partitioning by year (pruning) | 96.966 | 14.066 | 6.9× |
| 02 region and magnitude | index `(magnitude DESC, event_id)` | 153.054 | 2.493 | 61.4× |
| 03 current automatic versions | partial index | 116.089 | 16.903 | 6.9× |
| 04 point in time | partitioning (pruning on the fact side) | 302.651 | 143.303 | 2.1× |
| 05 JSONB filter on bronze | GIN index `jsonb_path_ops` | 357.052 | 16.164 | 22.1× |
| 06 year filter, original | partitioning, no pruning through a function | 181.759 | 108.402 | 1.7× |
| 06 year filter, rewritten | a half-open UTC range instead of a function, with pruning | 181.759 | 42.456 | 4.3× |

What it costs: the GIN index is 540 MB, and a full reload of gold from all of silver takes 168.1 s
instead of 79.8 s, mostly because `gold.fact_event_time` (migration 012) keeps `event_id` unique in
the partitioned fact. An incremental run loads a few hundred rows, where this is small. Bulk loading
with `COPY` (`bulk_upsert`) writes 100,000 rows in 0.60 s, against 37.87 s with one `INSERT` per
row.

## Git exercises

How the team works: every change goes through a feature branch and a pull request that another
member reviews. `main` is protected: a merge needs one approval and the four CI checks (Lint, Unit
tests, Integration tests, Docker image), force-pushes and deletion are blocked, and the rules also
apply to administrators. GitHub's activity log for `main` holds only pull request merges, so its
history was never rewritten. A pre-commit hook checks that every commit message follows
Conventional Commits.

### Merge conflict

**Who:** `qedir314`, in [pull request #70](https://github.com/qedir314/P1_DE/pull/70), merge commit
[`3deb8f4`](https://github.com/qedir314/P1_DE/commit/3deb8f4).

Pull request #70 (analytics queries) and pull request #73 (`aalizada1140`, the ingestion and quality
sections) both added a section at the end of `README.md`. After #73 was merged, GitHub marked #70 as
conflicting, and `git merge main` on the branch stopped with
`CONFLICT (content): Merge conflict in README.md`. The resolution kept both additions, with main's
three sections first and the analytics section after them (parents `e58e360` and `3b30760`).

**What we learned:** two branches that only add text at the same place in a file still conflict.
Merging `main` into the feature branch, instead of rebasing it, kept the commits already under
review without a force-push, and `git diff main -- README.md` afterwards showed that no line of
`main` was lost.

### Interactive rebase

**Who:** `qedir314`, on the branch of [pull request #71](https://github.com/qedir314/P1_DE/pull/71),
before the pull request was opened.

The header comment of `sql/performance/04_point_in_time.sql` said the join "may use" the
`(event_id, valid_from)` index, but the saved plan showed that it does not. The fix was committed
with `git commit --fixup=ed163ac` and folded into the commit it corrects with
`git rebase -i --autosquash main`: six commits became five (`ad620ae` to
[`7076ba5`](https://github.com/qedir314/P1_DE/commit/7076ba5)), and `git diff f2d3cbf 7076ba5` was
empty, so the content did not change.

**What we learned:** `--autosquash` folds a fixup commit into the commit it corrects without editing
the todo list by hand. Rebasing before the first push needs no force-push and keeps the shared
history intact, and the reflog still lists the old commits if a rebase goes wrong.

### Revert

**Who:** `bagirzadeayaz`, in [pull request #80](https://github.com/qedir314/P1_DE/pull/80),
[revert commit `61ccf3d`](https://github.com/qedir314/P1_DE/commit/61ccf3d1e3050f0cce75682190c4a7c5144944fd).

`git revert --no-commit` undid [commit `22eb3b6`](https://github.com/qedir314/P1_DE/commit/22eb3b6858333276d6d4a67ed1a6bb74f24d3f1e)
from #70, whose SQL comment generalized from the Kamchatka example. Resolving the conflict kept the
later `Unknown` region explanation, and comparing the SQL without comments confirmed the query was
unchanged.

**What we learned:** a revert undoes a merged commit with a new, inverse commit, so `main` is never
rewritten and the original commit stays in its history. When later commits changed the lines
around it, the revert stops with a conflict that has to be resolved by hand to keep those later
changes.

### Cherry-pick

**Who:** `bagirzadeayaz`, in [pull request #80](https://github.com/qedir314/P1_DE/pull/80),
[source `7df8dba`](https://github.com/qedir314/P1_DE/commit/7df8dbade22b97833ff4afac9d82303add7a352b)
and [cherry-picked commit `dbaf866`](https://github.com/qedir314/P1_DE/commit/dbaf866286187d8d067ba19027e3ce628e2b9ef0).

`git cherry-pick -x` brought the retry demo fix from `docs/s02-retry-demo-source` into the S-02
branch. The fix waits for the mock API to accept its control request before launching the demo.

**What we learned:** `git cherry-pick` copies one commit's change onto another branch as a new
commit with a new hash, without merging the rest of the source branch. The `-x` option writes the
source commit into the message, so the two copies can be traced to each other.
