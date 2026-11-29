# Project 1 - Data Engineering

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
2}`), then run an incremental load:

```sh
docker compose --profile demo up -d mock-api
curl -s -X POST http://127.0.0.1:8000/control -H 'Content-Type: application/json' -d '{"rate_limit":2}'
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
