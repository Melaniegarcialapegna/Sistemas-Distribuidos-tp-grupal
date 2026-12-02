#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
    cat <<'EOF'
Uso: ./chaos_kill_watchdogs.sh <intervalo_segundos> [kill|stop] [--service SERVICIO] [--dry-run]

Cada intervalo inyecta una falla en un servicio aleatorio, incluyendo watchdogs.
Nunca detiene el último watchdog activo; por lo tanto, el máximo de watchdogs
fuera de servicio es la cantidad configurada menos uno. 
Ctrl+C para salir.

Ejemplo: ./chaos_kill_watchdogs.sh 10
Ejemplo dirigido: ./chaos_kill_watchdogs.sh 10 kill --service watchdog_2
EOF
    exit 0
fi

export INCLUDE_WATCHDOGS=true
exec "$SCRIPT_DIR/chaos_kill.sh" "$@"
