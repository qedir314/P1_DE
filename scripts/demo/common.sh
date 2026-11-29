#!/usr/bin/env bash
# Shared Compose setup for the fixture-backed recovery demos.

start_demo() {
    cd "$(dirname "${BASH_SOURCE[0]}")/../.."
    docker compose version >/dev/null
    demo_dir=$(mktemp -d "${TMPDIR:-/tmp}/quake-demo.XXXXXXXX")
    local suffix
    suffix=$(printf '%s' "${demo_dir##*.}" | tr '[:upper:]' '[:lower:]')
    demo_project="quake-demo-$suffix"
    export DEMO_IMAGE="$demo_project-pipeline"
    DEMO_REPO_DIR=$PWD
    if [[ $OSTYPE == msys* ]]; then
        DEMO_REPO_DIR=$(pwd -W)
    fi
    export DEMO_REPO_DIR
    export POSTGRES_DB=quakes_demo POSTGRES_USER=quakes_demo
    POSTGRES_PASSWORD=$(od -An -N16 -tx1 /dev/urandom | tr -d '[:space:]')
    export POSTGRES_PASSWORD

    cp compose.yaml "$demo_dir/compose.yaml"
    : > "$demo_dir/.env"
    cat > "$demo_dir/override.yaml" <<'EOF'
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
  migrate: &demo-pipeline
    build:
      context: "${DEMO_REPO_DIR}"
    image: "${DEMO_IMAGE}"
    pull_policy: never
  pipeline:
    <<: *demo-pipeline
EOF
    trap cleanup_demo EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM

    stack build pipeline
    stack up -d --wait --no-build postgres mock-api
    stack exec -T mock-api python - <<'PY'
from time import sleep
from urllib.error import URLError
from urllib.request import urlopen

for attempt in range(30):
    try:
        with urlopen("http://127.0.0.1:8000/count", timeout=2):
            break
    except URLError:
        if attempt == 29:
            raise
        sleep(1)
PY
    stack run --rm --no-deps -T migrate
}

stack() {
    docker compose --project-name "$demo_project" --project-directory "$demo_dir" \
        --profile demo --profile manual --env-file "$demo_dir/.env" \
        -f "$demo_dir/compose.yaml" -f "$demo_dir/override.yaml" "$@"
}

cleanup_demo() {
    local status=$?
    stack down --volumes --remove-orphans || status=1
    docker image rm "$DEMO_IMAGE" >/dev/null 2>&1 || true
    rm -f -- "$demo_dir"/{.env,compose.yaml,override.yaml,resume.log}
    rmdir -- "$demo_dir" || status=1
    exit "$status"
}

configure_mock() {
    stack exec -T mock-api python -c '
import sys
from urllib.request import Request, urlopen

request = Request("http://127.0.0.1:8000/control", data=sys.argv[1].encode(),
                  headers={"Content-Type": "application/json"})
with urlopen(request, timeout=5):
    pass
' "$1"
}

query() {
    stack exec -T postgres psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$1" -At \
        -c "$2"
}

backfill() {
    local database=$1 threshold=$2 start=$3 end=$4
    shift 4
    stack run --no-deps -T -e LOG_LEVEL=INFO -e USGS_BASE_URL=http://mock-api:8000 \
        -e USGS_MIN_REQUEST_INTERVAL_SECONDS=0 -e "POSTGRES_DB=$database" \
        -e "QUALITY_MAX_INVALID_RATIO=$threshold" "$@" pipeline \
        run --mode backfill --start "$start" --end "$end"
}

fail() {
    printf '%s\n' "$*" >&2
    exit 1
}
