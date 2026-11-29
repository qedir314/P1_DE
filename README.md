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

## Docker Compose

Copy `.env.example` to `.env` and set `POSTGRES_USER` and `POSTGRES_PASSWORD`.
Compose sets the database host and port inside the pipeline containers to
`postgres:5432`. Host tools can connect to `127.0.0.1:5432`. If that port is in use,
set `POSTGRES_HOST_PORT` in `.env` to a free port, such as `15432`.

```sh
docker compose config --quiet
docker compose up -d
docker compose ps -a
docker compose logs migrate
docker compose run --rm pipeline run --mode incremental
```

The default stack starts PostgreSQL and runs migrations once the database is
healthy. The on-demand pipeline waits for migrations to finish. `docker compose
down` preserves the `pgdata` volume. Use `docker compose down -v` when you want
to delete the local database and start fresh.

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
1000 or less, which a backfill from `BACKFILL_FLOOR_DATE` always is. A page with
fewer records than `USGS_PAGE_SIZE` is the last one, so an empty page after an
exact multiple ends the loop.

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
docker compose run --rm pipeline run --mode incremental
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

An incremental run asks the API for `updatedafter`, not for a range. The client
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
