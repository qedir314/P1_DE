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

From the full dataset on 2026-11-28: `gold.fact_earthquake` held 1,471,458 events from
2018-01-01 00:01 UTC to 2026-11-28 17:12 UTC, loaded by a backfill of 2018-01-01 to 2026-11-27 and one
incremental run. Each block shows the first 10 rows.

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

"Same region" means the same text after the last comma of `place`. USGS names its largest events
in `place` (for example "2025 Kamchatka Peninsula, Russia Earthquake"), so such an event forms a
region of its own and shows few or no aftershocks.

`09_attribute_changes_per_network.sql`:

```text
 network_code | events | versions | events_with_history | title_changes | status_changes | avg_closed_version_hours
--------------+--------+----------+---------------------+---------------+----------------+--------------------------
 aacse        |   2425 |     2425 |                   0 |             0 |              0 |
 ak           | 348184 |   348184 |                   0 |             0 |              0 |
 av           |  83942 |    83942 |                   0 |             0 |              0 |
 ci           | 231844 |   231850 |                   6 |             3 |              6 |                    17.13
 ew           |      2 |        2 |                   0 |             0 |              0 |
 hv           | 106975 |   106975 |                   0 |             0 |              0 |
 iscgem       |     79 |       79 |                   0 |             0 |              0 |
 ismpkansas   |    219 |      219 |                   0 |             0 |              0 |
 ld           |     87 |       87 |                   0 |             0 |              0 |
 mb           |  21863 |    21863 |                   0 |             0 |              0 |
```
