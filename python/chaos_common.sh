#!/usr/bin/env bash

CHAOS_SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="${COMPOSE_FILE:-$CHAOS_SCRIPT_DIR/docker-compose.yaml}"

if [[ ! -f "$COMPOSE_FILE" ]]; then
    echo "Error: no existe el Compose: $COMPOSE_FILE" >&2
    return 2
fi

compose() {
    docker compose -f "$COMPOSE_FILE" "$@"
}

service_running() {
    local service="$1"
    compose ps --services --status running | grep -Fxq "$service"
}

wait_for_running() {
    local service="$1"
    local timeout="$2"

    for ((elapsed = 0; elapsed < timeout; elapsed++)); do
        if service_running "$service"; then
            return 0
        fi
        sleep 1
    done
    return 1
}
