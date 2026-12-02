#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=chaos_common.sh
source "$SCRIPT_DIR/chaos_common.sh"

usage() {
    cat <<'EOF'
Uso: ./chaos_watchdog_failover.sh [timeout_segundos] [--dry-run]

Mata el watchdog de ID más alto (líder esperado del algoritmo Bully), comprueba
que otro watchdog asuma el liderazgo y espera que el líder caído sea levantado.
Requiere al menos dos watchdogs activos.
COMPOSE_FILE permite seleccionar otro archivo Compose.

Ejemplo: ./chaos_watchdog_failover.sh 45
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
    usage
    exit 0
fi

if [[ "${1:-}" == "--dry-run" ]]; then
    TIMEOUT=60
    DRY_RUN="--dry-run"
else
    TIMEOUT="${1:-60}"
    DRY_RUN="${2:-}"
fi

if [[ "$#" -gt 2 ]] || ! [[ "$TIMEOUT" =~ ^[0-9]+$ ]] || (( TIMEOUT < 1 )); then
    usage >&2
    exit 2
fi
if [[ -n "$DRY_RUN" && "$DRY_RUN" != "--dry-run" ]]; then
    echo "Error: la opción adicional permitida es --dry-run." >&2
    exit 2
fi

configured_services="$(compose config --services)"
running_services="$(compose ps --services --status running)"
mapfile -t watchdogs < <(
    printf '%s\n' "$configured_services" | grep -E '^watchdog_[0-9]+$' | sort -V || true
)

if (( ${#watchdogs[@]} < 2 )); then
    echo "Error: hacen falta al menos dos watchdogs configurados para probar el failover." >&2
    exit 1
fi

for watchdog in "${watchdogs[@]}"; do
    if ! grep -Fxq "$watchdog" <<< "$running_services"; then
        echo "Error: $watchdog no está activo; levantá todo el cluster antes de probar failover." >&2
        exit 1
    fi
done

leader="${watchdogs[${#watchdogs[@]}-1]}"
survivors=()
for watchdog in "${watchdogs[@]}"; do
    if [[ "$watchdog" == "$leader" ]]; then
        continue
    fi
    survivors+=("$watchdog")
done

if [[ "$DRY_RUN" == "--dry-run" ]]; then
    echo "Dry run: se mataría $leader; watchdogs sobrevivientes: ${survivors[*]}."
    exit 0
fi

started_at="$(date -u +%Y-%m-%dT%H:%M:%S.%NZ)"
echo "Inyectando SIGKILL en $leader; esperando una nueva elección Bully..."
compose kill "$leader"

elected=""
for ((elapsed = 0; elapsed < TIMEOUT; elapsed++)); do
    for watchdog in "${survivors[@]}"; do
        if compose logs --no-color --since "$started_at" "$watchdog" 2>/dev/null \
            | grep -F "Leadership changed: is_leader = True" >/dev/null; then
            elected="$watchdog"
            break
        fi
    done
    [[ -n "$elected" ]] && break
    sleep 1
done

if [[ -z "$elected" ]]; then
    echo "FALLO: ningún watchdog asumió el liderazgo en ${TIMEOUT}s." >&2
    echo "Revisá: docker compose logs watchdog_0 watchdog_1 watchdog_2" >&2
    exit 1
fi
echo "FAILOVER OK: $elected asumió el liderazgo."

if ! wait_for_running "$leader" "$TIMEOUT"; then
    echo "FALLO: el watchdog caído ($leader) no volvió a estar activo en ${TIMEOUT}s." >&2
    exit 1
fi

echo "RECUPERADO: $leader volvió a estar activo."
