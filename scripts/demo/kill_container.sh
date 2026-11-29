#!/usr/bin/env bash
# Kill a backfill after its first commit and compare the recovery with a clean run.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

counts_sql="SELECT (SELECT count(*) FROM bronze.earthquakes_raw),
                   (SELECT count(*) FROM silver.earthquakes),
                   (SELECT count(*) FROM gold.fact_earthquake)"
completed_sql="SELECT count(*) FROM ops.ingestion_checkpoints WHERE status = 'done'"
paging=(-e USGS_PAGE_SIZE=1 -e USGS_CHUNK_DAYS=1)

show_state() {
    printf '\n%s\n' "$1"
    printf 'Bronze | silver | gold: '
    query "$POSTGRES_DB" "$counts_sql"
    printf 'Checkpoints (UTC start | status | next offset | fetched):\n'
    query "$POSTGRES_DB" "SELECT chunk_start AT TIME ZONE 'UTC', status, next_offset, rows_fetched
                         FROM ops.ingestion_checkpoints ORDER BY chunk_start"
    printf 'Run states:\n'
    query "$POSTGRES_DB" 'SELECT status, error_message FROM ops.pipeline_runs ORDER BY started_at'
}

start_demo
configure_mock '{"delay_seconds": 3}'
container="$demo_project-interrupted"
backfill "$POSTGRES_DB" 0.05 2025-01-01 2025-01-05 -d --name "$container" "${paging[@]}"

for ((attempt = 0; attempt < 60; attempt++)); do
    completed=$(query "$POSTGRES_DB" "$completed_sql")
    if ((completed > 0)); then
        break
    fi
    [[ $(docker inspect -f '{{.State.Running}}' "$container") == true ]] || break
    sleep 0.25
done
((completed > 0 && completed < 5)) || fail 'The backfill did not pause with completed work and work left to do.'
show_state 'Before the kill'
docker kill --signal KILL "$container" >/dev/null
[[ $(docker wait "$container") == 137 ]] || fail 'The backfill was not killed by SIGKILL.'
show_state 'After the kill (the abandoned run is still recorded as running)'

completed_before_resume=$(query "$POSTGRES_DB" "SELECT to_char(chunk_start AT TIME ZONE 'UTC',
    'YYYY-MM-DD\"T\"HH24:MI:SS') FROM ops.ingestion_checkpoints WHERE status = 'done' ORDER BY chunk_start")
[[ -n $completed_before_resume ]] || fail 'No completed checkpoints survived the kill.'
[[ $(query "$POSTGRES_DB" 'SELECT status FROM ops.pipeline_runs') == running ]] \
    || fail 'Expected exactly one abandoned run before the resume.'

configure_mock '{"delay_seconds": 0}'
printf '\nResuming the same backfill.\n'
backfill "$POSTGRES_DB" 0.05 2025-01-01 2025-01-05 --rm "${paging[@]}" \
    2>&1 | tee "$demo_dir/resume.log"
while IFS= read -r chunk; do
    printf 'Skipped completed chunk starting %s UTC.\n' "$chunk"
    if grep -Fq "Chunk ${chunk/T/ }+00:00 to " "$demo_dir/resume.log"; then
        fail "A completed chunk was fetched again: $chunk"
    fi
done <<< "$completed_before_resume"
show_state 'After the resume'
[[ $(query "$POSTGRES_DB" "SELECT string_agg(status, ',' ORDER BY started_at) FROM ops.pipeline_runs") \
    == failed,succeeded ]] || fail 'Expected the killed run to be failed and the resumed run to succeed.'
[[ $(query "$POSTGRES_DB" "$completed_sql") == 5 ]] || fail 'Some checkpoints are incomplete.'

baseline=quakes_uninterrupted
stack exec -T postgres createdb -U "$POSTGRES_USER" "$baseline"
stack run --rm --no-deps -T -e "POSTGRES_DB=$baseline" migrate
backfill "$baseline" 0.05 2025-01-01 2025-01-05 --rm "${paging[@]}"
clean_counts=$(query "$baseline" "$counts_sql")
resumed_counts=$(query "$POSTGRES_DB" "$counts_sql")
[[ $clean_counts == '3|3|3' && $resumed_counts == "$clean_counts" ]] \
    || fail "Resumed counts ($resumed_counts) differ from the expected uninterrupted result ($clean_counts)."
printf '\nDemo passed. Resumed and uninterrupted bronze, silver and gold counts: %s\n' "$resumed_counts"
