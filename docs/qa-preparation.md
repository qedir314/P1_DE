# Q&A preparation (S-05)

Take ten minutes each to walk the other two members through your module. Open the linked code
and explain where a change is committed, what is left after an interruption, and how you would
verify the recovery. Start with the service and data flow in the README. [Architecture](../README.md#architecture)

Before presenting, review the diffs of the PRs you authored. Be ready to explain the inputs,
outputs, and failure path of each change you committed.

## M1 · Ingestion and quality

| Time | Walk through |
| --- | --- |
| 0–2 min | Trace a GeoJSON feature from USGS to raw bronze JSON, a validated silver event, or a quarantine row. [Ingestion](../README.md#ingestion) |
| 2–5 min | Show the fixed UTC chunk boundaries, one-based page offsets, and the transaction that stores a page with its checkpoint. Explain the incremental watermark and why the request overlaps it by ten minutes. [Ingest code](../src/quake_pipeline/ingestion/ingest.py) |
| 5–8 min | Show how drift detection handles an incompatible API response. Then follow silver validation, the count of distinct invalid bronze rows, and the publication transaction. [Drift detection](../src/quake_pipeline/ingestion/drift.py) · [Silver transform](../src/quake_pipeline/silver/transform.py) |
| 8–10 min | Ask the team to predict what is committed when a page fails or the quality gate refuses publication. Explain the transaction boundary using the crash table below. |

**Design decision to explain.** Backfill commits one page and its checkpoint together. A single
transaction for the whole backfill would discard all progress on a crash. Separate transactions for
a page and its checkpoint could leave the data and resume offset out of step. [Checkpoint tests](../tests/integration/test_checkpoints.py)

## M2 · Database and analytics

Use the [M2 speaking notes](m2-walkthrough.md) to rehearse the demonstration and answers.

| Time | Walk through |
| --- | --- |
| 0–2 min | Show how the migration runner orders the SQL files and records each checksum. Follow a bronze batch through the temporary table, `COPY`, and `INSERT ... ON CONFLICT`. [Migrations](../src/quake_pipeline/db/migrate.py) · [Bulk loader](../src/quake_pipeline/db/bulk.py) |
| 2–5 min | Show the difference between a fact row for one event and a dimension row for one event version. Explain source-time validity, the current-version flag, and which attributes open a version. [SCD2 implementation](../src/quake_pipeline/gold/scd2.py) |
| 5–8 min | Follow a changed silver event through the dimensions, fact update, and gold watermark. Explain how the event-time registry and foreign key preserve one fact per event across yearly partitions. [Gold load](../src/quake_pipeline/gold/facts.py) · [Event-time registry](../migrations/012_fact_event_time.sql) |
| 8–10 min | Show a partition-pruned query and explain the cost of the extra indexes and the event-time registry. Then answer what happens if gold stops between closing the old dimension version and writing the fact. [Performance report](performance-report.md) |

**Design decision to explain.** `gold.dim_earthquake` is the SCD2 dimension. A small network
dimension fed from a seed file could demonstrate the mechanics with simulated changes. Versioning
the earthquake dimension captures actual revisions from USGS. [Shared contract](contract.md#gold)

## M3 · Platform and reliability

Use the [M3 speaking notes](m3-walkthrough.md) to rehearse the demonstration and answers.

| Time | Walk through |
| --- | --- |
| 0–2 min | Trace startup from Compose to a healthy PostgreSQL, completed migrations, and the on-demand pipeline. Show the non-root runtime and the `scheduled` profile. [Compose stack](../compose.yaml) · [Dockerfile](../Dockerfile) |
| 2–5 min | Follow the CLI from settings and the database connection through the lock, run ID, three stages, and final status. Point out which errors can occur before a run row exists and why the quality gate has exit code 2. [CLI](../src/quake_pipeline/cli.py) · [Run tracking](../src/quake_pipeline/runs.py) |
| 5–8 min | Show how `SCHEDULE_CRON` starts the same incremental command as a manual run and how a second invocation reports a skipped start. Explain what each recovery demo proves and where the output appears. [Scheduler](../src/quake_pipeline/scheduler.py) · [Recovery demos](../README.md#failure-and-recovery) |
| 8–10 min | Use the kill-and-resume rehearsal output to explain the `running`, `failed`, and `succeeded` sequence. Explain what the lint, unit, integration, and image checks cover. [Demo rehearsal](demo-rehearsal.md) · [CI workflow](../.github/workflows/ci.yml) |

**Design decision to explain.** A session-level PostgreSQL advisory lock spans the separate
transactions for ingestion, silver, and gold, and it covers both scheduled and manual runs. A
transaction-level lock would release at the end of that transaction. A single transaction for
the whole run would roll back every page if the process crashed before commit. [Lock and recovery tests](../tests/integration/test_recovery.py)

## Crash questions and answers

| If the pipeline stops here… | What persists and why a rerun is safe |
| --- | --- |
| Before opening a database connection | The connection helper logs retries up to its configured budget. A startup failure returns exit code 1 before a run row is created. The next attempt can start when PostgreSQL is ready. |
| During a backfill page | PostgreSQL rolls back both the page and its checkpoint if their transaction is still open. After a commit, the resume starts at the saved offset or skips a completed chunk. Bronze's unique `payload_hash` absorbs repeated payloads. |
| During incremental ingestion | Earlier pages can already be committed. The watermark is committed with the last page, so an interrupted run can fetch some pages again using the old watermark and overlap. The bronze hash prevents duplicate storage. |
| During silver staging or at a failed quality gate | Committed bronze and quarantine rows remain. A retry rebuilds staging from `silver_last_bronze_id`, and quarantine deduplicates on `(bronze_id, rule_code)`. When the gate fails, published silver and its watermark stay unchanged and the CLI skips gold. |
| After silver commits, before gold commits | Silver remains available. A gold failure rolls back its dimensions, fact changes, and watermark together. The next gold load reads the change from the old `gold_last_silver_loaded_at` watermark. |
| After gold commits, before the CLI records completion | The warehouse writes and their markers are committed. A killed process releases its session lock. The next run that acquires it marks the old `running` row as `failed`, then starts a new run. Committed data is still protected by the keys and progress markers. |

For a concrete example, show the old and new run rows and the completed chunk in the kill demo.
For a rejected publish, show the quarantine reason and matching silver and gold checksums in the
malformed-batch demo. The same invalid input can fail the gate again, so investigate the retained
records before retrying. [Run history](../README.md#run-history) · [Quality-gate tests](../tests/integration/test_quality_gate.py) · [Idempotency tests](../tests/integration/test_idempotency.py)

## Record the walkthroughs

After each live walkthrough, add the date, attendees, and one answered crash question to
[issue #57](https://github.com/qedir314/P1_DE/issues/57). Have the presenter name the design
choice and the alternative in their own words. Use the issue record to verify all three
walkthroughs.
