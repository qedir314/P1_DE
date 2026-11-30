# M3 walkthrough speaker notes

Use the recorded rehearsal for the demo results. Before the walkthrough, open the README
architecture diagram, the Compose file, the CLI and run tracking code, and the rehearsal log.

## 0:00–2:00 · Startup and deployment

Open the architecture diagram and the `postgres`, `migrate`, `pipeline`, and `scheduler` services.
[Architecture](../README.md#architecture) · [Compose](../compose.yaml)

> My part is platform and reliability. I set up the Python package, configuration, Docker, CI,
> the run command, scheduling, and recovery demos. A manual run and a scheduled run both enter
> through the same CLI. The CLI connects to PostgreSQL and calls ingestion, silver, and gold in
> order. It records the outcome and row counts under one run ID.
>
> Compose checks that PostgreSQL is healthy before running the migration service. The pipeline
> waits for migrations to finish successfully. The database has a named volume, so stopping the
> stack preserves its data. The pipeline image installs the package in a build stage and runs
> under a non-root user. Settings come from the shared configuration module. A missing required
> setting fails early, and the password is treated as a secret in the settings object.

Point to `depends_on` in Compose and `USER quake:quake` in the runtime image.
[Dockerfile](../Dockerfile) · [Settings](../src/quake_pipeline/config.py)

## 2:00–4:00 · One run at a time

Open `run_pipeline()` in the CLI, then `run_lock()` and `start_run()`.
[CLI](../src/quake_pipeline/cli.py) · [Run tracking](../src/quake_pipeline/runs.py)

> PostgreSQL gives us one session-level advisory lock. Once the CLI has it, it marks any abandoned
> run failed, creates the new run as running, and passes its ID through all three stages. It
> records the final status and counters at the end. The scheduler uses Supercronic to invoke the
> same incremental command on the UTC schedule from `SCHEDULE_CRON`. If another invocation
> finds the lock held, it logs the skipped start, exits zero, and creates no run row.
>
> I chose a session lock because the stages commit independently. A transaction-level lock would
> release when its transaction commits. Putting the whole run in one transaction would hold the
> lock, but a crash before that transaction commits would roll back all backfill progress. The
> session lock keeps the stages serialized while allowing each page to commit with its own
> checkpoint.

Point to `pg_try_advisory_lock`, the stale-run update, and the separate transaction in `start_run()`.
[Scheduler](../src/quake_pipeline/scheduler.py) · [Overlap test](../tests/integration/test_cli_live.py)

## 4:00–6:00 · Kill and resume

Open step 8 in the recorded log. Look for the completed chunk, the failed abandoned run, and
the successful resumed run. [Recorded demo](https://github.com/qedir314/P1_DE/issues/56#issuecomment-7261062328)

> In the kill demo, the first backfill chunk is already done when the container is killed. The
> process stops before it can finish its run record. PostgreSQL releases the session lock when the
> connection closes. The next run that acquires it marks the abandoned row failed. Ingestion
> skips the completed chunk and continues from the committed checkpoint. The final bronze,
> silver, and gold event counts were three each, matching the uninterrupted run.
>
> The reason it is safe is that the bronze inserts and the next checkpoint commit together.
> Before commit, a crash rolls both back. After commit, the next run has both. The unique bronze
> payload hash protects repeated fetches, and silver and gold each commit their published data
> with their own watermark.

Point to the assertions that check the resumed offset, run statuses, and exactly three expected
events in each layer. The demo script also compares the counts with a clean run. [Crash and resume test](../tests/integration/test_recovery.py) · [Demo script](../scripts/demo/kill_container.sh)

## 6:00–8:00 · Startup failure and data quality

Open steps 7 and 9 in the recorded log. [Recorded demo](https://github.com/qedir314/P1_DE/issues/56#issuecomment-7261062328)

> The database demo starts the CLI with PostgreSQL stopped. In the first case the database comes
> up after a 15-second delay and the CLI logs that it connected. In the second case the database
> stays down. The CLI retries within its configured budget, reports a clear error, and exits one.
> That failure happens before the CLI has a connection, so the error is in the logs and there is
> no run row. The demo measures wall time and allows a small margin for the container and driver.
>
> The malformed-batch demo tests a different boundary. When the invalid record ratio is within
> the threshold, bad records are quarantined with a rule code and reason and the good records
> publish. When it exceeds the threshold, the CLI reports `quality_failed` and exits two. Bronze
> and quarantine survive, but the published silver and gold checksums stay unchanged. That gives
> us something concrete to inspect before a recovery run.

## 8:00–10:00 · CI and questions

> CI checks formatting and lint, runs unit tests, then exercises integration against PostgreSQL
> and the mock USGS API. The image job builds the runtime image and checks that it starts as a
> non-root user and can import the application. The offline mock gives us repeatable fixtures for
> data changes and failure conditions.

Open the workflow and show one of the green integration runs. Then take a question from each
teammate. [CI workflow](../.github/workflows/ci.yml) · [Example CI run](https://github.com/qedir314/P1_DE/actions/runs/46308705361)

| If asked | Answer |
| --- | --- |
| What if gold crashes after silver finishes? | Silver remains committed. The gold transaction rolls back its fact, dimension, and watermark changes together. On retry, gold reads the changed silver rows using the old watermark. |
| What if the process dies after gold commits? | Warehouse changes and their progress markers remain. The next run marks the abandoned history row failed. Its checkpoints, watermarks, and unique keys prevent duplicate warehouse rows. |
| When do we use exit codes 0, 1, and 2? | Success and a skipped overlap return 0. A startup or pipeline failure returns 1. A quality-gate failure returns 2. |
| What does each teammate's module do? | M1 fetches and checkpoints pages, writes raw data to bronze, and validates it into silver or quarantine. M2 owns schema, bulk loading and gold, with one fact per event and an SCD2 dimension row per version. |

## Pull requests to review before presenting

| Area | Pull requests |
| --- | --- |
| Package, hooks, configuration | [Skeleton #6](https://github.com/qedir314/P1_DE/pull/6) · [Skeleton follow-up #29](https://github.com/qedir314/P1_DE/pull/29) · [Settings #27](https://github.com/qedir314/P1_DE/pull/27) |
| Container, mock API, CI | [Dockerfile #33](https://github.com/qedir314/P1_DE/pull/33) · [Mock API #35](https://github.com/qedir314/P1_DE/pull/35) · [CI #36](https://github.com/qedir314/P1_DE/pull/36) · [Compose #38](https://github.com/qedir314/P1_DE/pull/38) |
| Run tracking, CLI, scheduler | [Run tracking #34](https://github.com/qedir314/P1_DE/pull/34) · [CLI #37](https://github.com/qedir314/P1_DE/pull/37) · [Scheduler #39](https://github.com/qedir314/P1_DE/pull/39) |
| Recovery demos and operating guide | [Database startup #60](https://github.com/qedir314/P1_DE/pull/60) · [Kill and resume #74](https://github.com/qedir314/P1_DE/pull/74) · [Malformed batch #75](https://github.com/qedir314/P1_DE/pull/75) · [Operating guide #76](https://github.com/qedir314/P1_DE/pull/76) |

After presenting, record the date, the two attendees, one recovery question you answered, and
your advisory-lock design decision on [issue #57](https://github.com/qedir314/P1_DE/issues/57).
