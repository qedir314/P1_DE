#!/usr/bin/env bash
# Show quarantine, rejected publication and recovery on a separate fixture database.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

snapshot() {
    local table
    for table in silver.earthquakes gold.dim_date gold.dim_network gold.dim_magnitude_type \
        gold.dim_event_type gold.dim_earthquake gold.fact_earthquake; do
        printf '%s|' "$table"
        query "$POSTGRES_DB" "SELECT count(*), md5(coalesce(string_agg(row_json, E'\\n'
            ORDER BY row_json COLLATE \"C\"), ''))
            FROM (SELECT to_jsonb(t)::text AS row_json FROM $table t) AS snapshot_rows" || return
    done
}

start_demo
printf '\nInitial table counts and checksums\n'
snapshot

printf '\nCase A: One invalid event out of four, below the demo threshold of 30%%.\n'
configure_mock '{"dataset":"mixed"}'
backfill "$POSTGRES_DB" 0.30 2025-01-01 2025-01-05 --rm
quarantine=$(query "$POSTGRES_DB" "SELECT event_id, rule_code, reason FROM silver.quarantine ORDER BY 1, 2")
printf 'Quarantine (event | rule | reason):\n%s\n' "$quarantine"
[[ $quarantine == 'mock-invalid-03|R003|'?* && $quarantine != *$'\n'* ]] \
    || fail 'Expected exactly one quarantine row with the invalid latitude and a reason.'
[[ $(query "$POSTGRES_DB" "SELECT rows_fetched, rows_silver, rows_gold FROM ops.pipeline_runs WHERE status = 'succeeded'") \
    == '4|3|3' ]] || fail 'Expected all three good records to reach silver and gold.'
before=$(snapshot)
printf 'Published table counts and checksums before Case B\n%s\n' "$before"

printf '\nCase B: A malformed batch above the normal 5%% threshold.\n'
configure_mock '{"dataset":"malformed"}'
status=0
backfill "$POSTGRES_DB" 0.05 2024-12-31 2025-01-06 --rm || status=$?
[[ $status == 2 ]] || fail "Expected exit code 2, received $status."
[[ $(query "$POSTGRES_DB" 'SELECT status FROM ops.pipeline_runs ORDER BY started_at DESC LIMIT 1') \
    == quality_failed ]] || fail 'Expected the run history to record quality_failed.'
after=$(snapshot)
printf 'Published table counts and checksums after Case B\n%s\n' "$after"
[[ $after == "$before" ]] || fail 'The failed gate changed a published table.'

printf '\nRecovering: acknowledge the known fixture failures for one run.\n'
backfill "$POSTGRES_DB" 1 2024-12-31 2025-01-06 --rm
[[ $(snapshot) == "$before" ]] || fail 'Recovering the invalid-only batch changed a published row.'
printf '\nSwitching to the good revised fixture and the normal 5%% threshold.\n'
configure_mock '{"dataset":"revised"}'
backfill "$POSTGRES_DB" 0.05 2024-12-30 2025-01-07 --rm
[[ $(query "$POSTGRES_DB" "SELECT status, rows_silver, rows_gold FROM ops.pipeline_runs ORDER BY started_at DESC LIMIT 1") \
    == 'succeeded|2|2' ]] || fail 'Expected the normal run to publish both good revisions.'
printf '\nDemo passed. Case A quarantined the bad record, Case B exited 2 with unchanged tables, and the normal run published good data.\n'
