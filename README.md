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
