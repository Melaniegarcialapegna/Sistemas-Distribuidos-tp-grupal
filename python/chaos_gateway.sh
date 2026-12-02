#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=chaos_common.sh
source "$SCRIPT_DIR/chaos_common.sh"

usage() {
    cat <<'EOF'
Uso: ./chaos_gateway.sh [timeout_segundos] [--dry-run]

Mata el gateway y espera que el watchdog lo recupere.
COMPOSE_FILE permite seleccionar otro archivo Compose.

Ejemplo: ./chaos_gateway.sh 45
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
if ! service_running gateway; then
    echo "Error: el servicio gateway no está activo en este Compose." >&2
    exit 1
fi

if [[ "$DRY_RUN" == "--dry-run" ]]; then
    echo "Dry run: se mataría gateway y se esperaría su recuperación (${TIMEOUT}s máximo)."
    exit 0
fi

echo "Inyectando SIGKILL en gateway; esperando la recuperación del watchdog..."
compose kill gateway

if ! wait_for_running gateway "$TIMEOUT"; then
    echo "FALLO: gateway no volvió a estar activo en ${TIMEOUT}s." >&2
    echo "Revisá: docker compose logs watchdog_0 gateway" >&2
    exit 1
fi

echo "RECUPERADO: gateway volvió a estar activo."
echo "Verificá que los clientes reconecten y que los resultados sigan completos."
