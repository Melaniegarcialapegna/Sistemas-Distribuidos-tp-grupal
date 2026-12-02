#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=chaos_common.sh
source "$SCRIPT_DIR/chaos_common.sh"

usage() {
    cat <<'EOF'
Uso: ./chaos_client_reconnect.sh <segundos_desconectado> [client_N] [timeout_handshake]

Detiene un cliente, lo mantiene desconectado durante el tiempo indicado y lo
inicia de nuevo. Reporta el client_id anterior y el nuevo.
Si no se indica client_N, elige uno al azar entre los clientes activos.
COMPOSE_FILE permite seleccionar otro archivo Compose.

Ejemplo: ./chaos_client_reconnect.sh 15 client_0
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
    usage
    exit 0
fi

if [[ "$#" -lt 1 || "$#" -gt 3 ]]; then
    usage >&2
    exit 2
fi

DOWNTIME="$1"
CLIENT="${2:-}"
HANDSHAKE_TIMEOUT="${3:-60}"

for value_name in DOWNTIME HANDSHAKE_TIMEOUT; do
    value="${!value_name}"
    if ! [[ "$value" =~ ^[0-9]+$ ]] || (( value < 1 )); then
        echo "Error: $value_name debe ser un entero positivo." >&2
        exit 2
    fi
done

configured_services="$(compose config --services)"
running_services="$(compose ps --services --status running)"
mapfile -t configured_clients < <(
    printf '%s\n' "$configured_services" | grep -E '^client_[0-9]+$' || true
)
mapfile -t running_clients < <(
    printf '%s\n' "$running_services" | grep -E '^client_[0-9]+$' || true
)

if (( ${#configured_clients[@]} == 0 )); then
    echo "Error: este Compose no tiene servicios client_N." >&2
    exit 1
fi

if [[ -z "$CLIENT" ]]; then
    if (( ${#running_clients[@]} == 0 )); then
        echo "Error: no hay clientes activos para seleccionar." >&2
        exit 1
    fi
    CLIENT="$(printf '%s\n' "${running_clients[@]}" | shuf -n 1)"
else
    if ! printf '%s\n' "${configured_clients[@]}" | grep -Fxq "$CLIENT"; then
        echo "Error: '$CLIENT' no es un servicio cliente de este Compose." >&2
        exit 1
    fi
    if ! printf '%s\n' "${running_clients[@]}" | grep -Fxq "$CLIENT"; then
        echo "Error: '$CLIENT' no está activo." >&2
        exit 1
    fi
fi

mapfile -t old_handshakes < <(
    compose logs --no-color "$CLIENT" 2>/dev/null \
        | grep -oE 'ID del cliente asignado: [0-9]+' || true
)
if (( ${#old_handshakes[@]} == 0 )); then
    echo "Error: no encontré un client_id previo en los logs de $CLIENT." >&2
    exit 1
fi
old_id="${old_handshakes[${#old_handshakes[@]}-1]##*: }"
old_handshake_count="${#old_handshakes[@]}"

echo "Cliente: $CLIENT"
echo "client_id antes de la interrupción: $old_id"
echo "Deteniendo el cliente durante ${DOWNTIME}s..."
compose stop --timeout 1 "$CLIENT"
sleep "$DOWNTIME"

echo "Iniciando $CLIENT..."
compose start "$CLIENT"

new_id=""
for ((elapsed = 0; elapsed < HANDSHAKE_TIMEOUT; elapsed++)); do
    mapfile -t handshakes < <(
        compose logs --no-color "$CLIENT" 2>/dev/null \
            | grep -oE 'ID del cliente asignado: [0-9]+' || true
    )
    if (( ${#handshakes[@]} > old_handshake_count )); then
        new_id="${handshakes[old_handshake_count]##*: }"
        break
    fi
    sleep 1
done

if [[ -z "$new_id" ]]; then
    echo "FALLO: $CLIENT no registró un nuevo handshake en ${HANDSHAKE_TIMEOUT}s." >&2
    echo "Revisá los logs con: docker compose logs $CLIENT" >&2
    exit 1
fi

echo "client_id después de reiniciar: $new_id"
if [[ "$new_id" == "$old_id" ]]; then
    echo "AVISO: el cliente recibió el mismo ID; revisá el handshake y el estado del Gateway." >&2
    exit 1
fi

echo "OK: el cliente volvió a conectarse con un client_id distinto."
