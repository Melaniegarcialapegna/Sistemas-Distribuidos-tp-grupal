#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=chaos_common.sh
source "$SCRIPT_DIR/chaos_common.sh"

usage() {
    cat <<'EOF'
Uso: ./chaos_kill.sh <intervalo_segundos> [kill|stop] [--service SERVICIO] [--dry-run]

Se ejecuta continuamente: cada intervalo selecciona un servicio activo e
inyecta una falla, sin esperar su recuperacion.

Ctrl+C para salir.
COMPOSE_FILE permite seleccionar otro archivo Compose.

Ejemplo: ./chaos_kill.sh 10
Ejemplo dirigido: ./chaos_kill.sh 10 kill --service average_filter_0
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
    usage
    exit 0
fi

if [[ "$#" -lt 1 ]]; then
    usage >&2
    exit 2
fi

INTERVAL="$1"
shift

ACTION="kill"
TARGET_SERVICE=""
DRY_RUN=false
if [[ "${1:-}" == "kill" || "${1:-}" == "stop" ]]; then
    ACTION="$1"
    shift
fi

while (( $# > 0 )); do
    case "$1" in
        --dry-run)
            DRY_RUN=true
            shift
            ;;
        --service)
            if [[ "$#" -lt 2 || -n "$TARGET_SERVICE" ]]; then
                echo "Error: --service requiere un único nombre de servicio." >&2
                exit 2
            fi
            TARGET_SERVICE="$2"
            shift 2
            ;;
        *)
            echo "Error: opción desconocida: $1" >&2
            usage >&2
            exit 2
            ;;
    esac
done

if ! [[ "$INTERVAL" =~ ^[0-9]+$ ]] || (( INTERVAL < 1 )); then
    echo "Error: intervalo_segundos debe ser un entero positivo." >&2
    exit 2
fi
if [[ "$ACTION" != "kill" && "$ACTION" != "stop" ]]; then
    echo "Error: la acción debe ser 'kill' o 'stop'." >&2
    exit 2
fi
WORKER_PATTERN='^(gateway|result_dispatcher_[0-9]+|article_splitter_[0-9]+|year_filter_[0-9]+|language_filter_[0-9]+|biography_filter_[0-9]+|image_downloader_[0-9]+|tokenizer_[0-9]+|unique_words_filter_[0-9]+|hasher_[0-9]+|word_counter_[0-9]+|join_top_20_[0-9]+|sum_hasher_[0-9]+|sum_[0-9]+|sum_join_[0-9]+|average_filter_[0-9]+)'
INCLUDE_WATCHDOGS="${INCLUDE_WATCHDOGS:-false}"
if [[ "$INCLUDE_WATCHDOGS" == "true" ]]; then
    WORKER_PATTERN+="|watchdog_[0-9]+"
fi
WORKER_PATTERN+='$'
cycle=0
trap 'echo ""; echo "Chaos Monkey detenido."; exit 0' INT TERM

if [[ "$INCLUDE_WATCHDOGS" == "true" ]]; then
    configured_services="$(compose config --services)"
    mapfile -t watchdogs < <(
        printf '%s\n' "$configured_services" | grep -E '^watchdog_[0-9]+$' || true
    )
    if (( ${#watchdogs[@]} < 2 )); then
        echo "Error: para incluir watchdogs se necesitan al menos dos configurados." >&2
        exit 1
    fi
    watchdog_limit=$((${#watchdogs[@]} - 1))
    echo "Modo watchdogs: ${#watchdogs[@]} configurados; máximo simultáneo fuera de servicio: $watchdog_limit."
fi

if "$DRY_RUN"; then
    echo "Dry run: no se detendrán contenedores. Ctrl+C para salir."
else
    echo "Chaos Monkey activo: una falla cada ${INTERVAL}s. Ctrl+C para salir."
fi

while true; do
    cycle=$((cycle + 1))
    running_services="$(compose ps --services --status running)"
    mapfile -t candidates < <(
        printf '%s\n' "$running_services" | grep -E "$WORKER_PATTERN" || true
    )

    if [[ -n "$TARGET_SERVICE" ]]; then
        if ! printf '%s\n' "${candidates[@]}" | grep -Fxq "$TARGET_SERVICE"; then
            echo "[$(date '+%H:%M:%S')] Ciclo $cycle: $TARGET_SERVICE no está activo; se omite."
            sleep "$INTERVAL"
            continue
        fi
        target="$TARGET_SERVICE"
    else
        if (( ${#candidates[@]} == 0 )); then
            echo "[$(date '+%H:%M:%S')] Ciclo $cycle: no hay servicios de aplicación activos; levantá el Compose primero."
            sleep "$INTERVAL"
            continue
        fi
        target="$(printf '%s\n' "${candidates[@]}" | shuf -n 1)"
    fi

    if [[ "$INCLUDE_WATCHDOGS" == "true" && "$target" =~ ^watchdog_[0-9]+$ ]]; then
        running_watchdogs=$(grep -Ec '^watchdog_[0-9]+$' <<< "$running_services" || true)
        if (( running_watchdogs <= 1 )); then
            echo "[$(date '+%H:%M:%S')] Ciclo $cycle: se omite el fallo de $target; debe quedar al menos un watchdog activo."
            sleep "$INTERVAL"
            continue
        fi
    fi

    echo "[$(date '+%H:%M:%S')] Ciclo $cycle: servicio elegido: $target (acción: $ACTION)"

    if ! "$DRY_RUN"; then
        if [[ "$ACTION" == "kill" ]]; then
            compose kill "$target"
        else
            compose stop --timeout 1 "$target"
        fi
    fi

    sleep "$INTERVAL"
done
