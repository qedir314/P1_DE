#!/usr/bin/env bash
# Run with Bash and Docker Compose. The demo uses its own database and mock API.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.."
docker compose version >/dev/null

work_dir=$(mktemp -d "${TMPDIR:-/tmp}/quake-db-ready.XXXXXXXX")
suffix=$(printf '%s' "${work_dir##*.}" | tr '[:upper:]' '[:lower:]')
project="quake-db-ready-$suffix"
image="$project-pipeline"
recovery_log="$work_dir/recovery.log"
timeout_log="$work_dir/timeout.log"
timeout_seconds=15
timeout_margin_seconds=5

export POSTGRES_DB=quakes_demo POSTGRES_USER=quakes_demo
POSTGRES_PASSWORD=$(od -An -N16 -tx1 /dev/urandom | tr -d '[:space:]')
export POSTGRES_PASSWORD

# Copy the Compose file so even commands that reload the project find a disposable .env.
cp compose.yaml "$work_dir/compose.yaml"
: > "$work_dir/.env"
DEMO_REPO_DIR=$PWD
if [[ $OSTYPE == msys* ]]; then
    DEMO_REPO_DIR=$(pwd -W)
fi
export DEMO_REPO_DIR DEMO_IMAGE="$image"

# Use the regular services without publishing ports or loading local credentials.
cat > "$work_dir/override.yaml" <<'EOF'
services:
  postgres:
    ports: !reset []
  mock-api:
    ports: !reset []
    volumes:
      - type: bind
        source: "${DEMO_REPO_DIR}/mock_api"
        target: /app/mock_api
        read_only: true
      - type: bind
        source: "${DEMO_REPO_DIR}/tests/fixtures"
        target: /app/tests/fixtures
        read_only: true
  migrate: &demo-image
    build:
      context: "${DEMO_REPO_DIR}"
    image: "${DEMO_IMAGE}"
    pull_policy: never
  pipeline:
    <<: *demo-image
EOF

stack() {
    docker compose --project-name "$project" --project-directory "$work_dir" \
        --profile demo --profile manual --env-file "$work_dir/.env" \
        -f "$work_dir/compose.yaml" -f "$work_dir/override.yaml" "$@"
}

cleanup() {
    local status=$?
    stack down --volumes --remove-orphans || status=1
    docker image rm "$image" >/dev/null 2>&1 || true
    rm -f -- "$work_dir/.env" "$work_dir/override.yaml" "$work_dir/compose.yaml" \
        "$recovery_log" "$timeout_log"
    rmdir -- "$work_dir"
    exit "$status"
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

fail() {
    printf '%s\n' "$*" >&2
    exit 1
}

run_pipeline() {
    # Bypass Compose's database health dependency so the CLI retries while Postgres is down.
    stack run --no-deps --rm -T -e LOG_LEVEL=INFO -e USGS_BASE_URL=http://mock-api:8000 \
        -e "DB_CONNECT_TIMEOUT_SECONDS=$1" pipeline \
        run --mode backfill --start 2025-01-01 --end 2025-01-05
}

printf '\nPreparing the demo database and applying migrations.\n'
stack build pipeline
stack up -d --no-build postgres mock-api
stack run --rm -T migrate
stack stop postgres

printf '\nCase 1. Start the pipeline with PostgreSQL stopped.\n'
(run_pipeline 60 2>&1 | tee "$recovery_log") &
pipeline_pid=$!
for ((attempt = 0; attempt < 30; attempt++)); do
    if grep -Fq 'Connecting to PostgreSQL' "$recovery_log" 2>/dev/null; then
        break
    fi
    kill -0 "$pipeline_pid" 2>/dev/null || break
    sleep 1
done
grep -Fq 'Connecting to PostgreSQL' "$recovery_log" || fail 'The pipeline did not start retrying.'

printf '\nStarting PostgreSQL in 15 seconds.\n'
sleep 15
stack start postgres
wait "$pipeline_pid" || fail 'The pipeline failed after PostgreSQL started.'
grep -Fq 'Database not ready:' "$recovery_log" || fail 'The pipeline did not log a retry.'
grep -Fq 'Connected to PostgreSQL' "$recovery_log" || fail 'No connection success was logged.'
grep -Fq 'Pipeline run succeeded' "$recovery_log" || fail 'The pipeline did not finish a run.'

stack stop postgres
printf '\nCase 2. Leave PostgreSQL stopped with DB_CONNECT_TIMEOUT_SECONDS=%s.\n' "$timeout_seconds"
pipeline_status=0
started=$SECONDS
run_pipeline "$timeout_seconds" 2>&1 | tee "$timeout_log" || pipeline_status=$?
elapsed=$((SECONDS - started))
[[ $pipeline_status == 1 ]] || fail "Expected pipeline exit code 1, got $pipeline_status."
grep -Fq 'Could not connect to PostgreSQL' "$timeout_log" || fail 'No connection error was logged.'
grep -Fq "in $timeout_seconds seconds (DB_CONNECT_TIMEOUT_SECONDS)" "$timeout_log" \
    || fail 'The connection error did not report the configured timeout.'
# Allow a small margin for the Compose command and the final driver attempt.
if ((elapsed > timeout_seconds + timeout_margin_seconds)); then
    fail "The timeout case took ${elapsed}s, exceeding the ${timeout_seconds}s budget plus ${timeout_margin_seconds}s of overhead."
fi
if grep -Fq 'Traceback (most recent call last)' "$recovery_log" "$timeout_log"; then
    fail 'A traceback appeared in the pipeline output.'
fi

printf '\nDemo passed. The delayed database recovered. The timeout case exited with code %s in %ss.\n' \
    "$pipeline_status" "$elapsed"
