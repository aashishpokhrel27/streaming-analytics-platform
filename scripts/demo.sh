#!/usr/bin/env bash
# Demo script for the streaming analytics platform.
#
#   ./scripts/demo.sh up      start the stack, wait for it, seed demo data
#   ./scripts/demo.sh status  show the stack state and event counts
#   ./scripts/demo.sh down    stop the stack, keep the data volumes
#   ./scripts/demo.sh clean   stop the stack and wipe the data volumes
#
# Everything runs from the repo root, so call it from anywhere. The `up`
# step needs Docker and Docker Compose; the seed step uses the one-shot
# `seed` Compose service (200 events at 20 per second by default).

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

BACKEND_URL="${BACKEND_URL:-http://localhost:8000}"
FRONTEND_URL="${FRONTEND_URL:-http://localhost:5173}"
HEALTH_TIMEOUT_SECONDS="${HEALTH_TIMEOUT_SECONDS:-90}"

usage() {
    sed -n '2,11p' "${BASH_SOURCE[0]}"
}

need() {
    if ! command -v "$1" >/dev/null 2>&1; then
        echo "error: '$1' is not installed or not on PATH" >&2
        exit 1
    fi
}

wait_for_backend() {
    echo "Waiting for the backend at $BACKEND_URL/health ..."
    local waited=0
    until curl -fsS "$BACKEND_URL/health" >/dev/null 2>&1; do
        waited=$((waited + 1))
        if [ "$waited" -ge "$HEALTH_TIMEOUT_SECONDS" ]; then
            echo "error: backend did not become healthy within $HEALTH_TIMEOUT_SECONDS seconds" >&2
            echo "Check the logs with: docker compose logs backend" >&2
            exit 1
        fi
        sleep 1
    done
    echo "Backend is up (after ~${waited}s)."
}

cmd_up() {
    need docker
    need curl
    docker compose version >/dev/null

    echo "Starting the stack ..."
    docker compose up -d --build

    wait_for_backend

    echo "Seeding demo events ..."
    docker compose --profile tools run --rm seed

    local counts
    counts="$(curl -fsS "$BACKEND_URL/stats/by-type")"
    echo
    echo "Demo is up:"
    echo "  Dashboard   $FRONTEND_URL"
    echo "  Backend     $BACKEND_URL"
    echo "  API docs    $BACKEND_URL/docs"
    echo "  Metrics     $BACKEND_URL/metrics"
    echo "  Flink UI    http://localhost:8081"
    echo "  Dagster UI  http://localhost:3000"
    echo
    echo "Events by type: $counts"
    echo
    echo "Try: curl \"$BACKEND_URL/events?limit=5\""
    echo "Stop with: ./scripts/demo.sh down"
}

cmd_status() {
    need curl
    docker compose ps
    echo
    echo "Backend health: $(curl -fsS "$BACKEND_URL/health" || echo "unreachable")"
    echo "Events by type: $(curl -fsS "$BACKEND_URL/stats/by-type" || echo "unreachable")"
    echo "Flink counts: $(curl -fsS "$BACKEND_URL/stats/flink?window_minutes=60" || echo "unreachable")"
    echo "Daily counts: $(curl -fsS "$BACKEND_URL/stats/daily?days=7" || echo "unreachable")"
}

cmd_down() {
    docker compose down
}

cmd_clean() {
    docker compose down -v
}

case "${1:-up}" in
    up) cmd_up ;;
    status) cmd_status ;;
    down) cmd_down ;;
    clean) cmd_clean ;;
    -h | --help | help) usage ;;
    *)
        echo "error: unknown command '$1'" >&2
        usage >&2
        exit 1
        ;;
esac
