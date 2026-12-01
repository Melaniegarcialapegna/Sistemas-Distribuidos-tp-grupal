#!/usr/bin/env bash
set -euo pipefail

if [ "$#" -lt 2 ]; then
    echo "Uso: $0 <cantidad_nodos_X> <intervalo_segundos_N> [kill|stop]"
    echo "Ejemplo: $0 2 10 kill"
    exit 1
fi

COUNT="$1"
INTERVAL="$2"
ACTION="${3:-kill}"

if ! [[ "$COUNT" =~ ^[0-9]+$ ]] || [ "$COUNT" -le 0 ]; then
    echo "Error: <cantidad_nodos_X> debe ser un entero positivo."
    exit 1
fi

if ! [[ "$INTERVAL" =~ ^[0-9]+([.][0-9]+)?$ ]]; then
    echo "Error: <intervalo_segundos_N> debe ser un número válido."
    exit 1
fi

if [ "$ACTION" != "kill" ] && [ "$ACTION" != "stop" ]; then
    echo "Error: la acción debe ser 'kill' o 'stop'."
    exit 1
fi

trap 'echo ""; echo "Deteniendo chaos script..."; exit 0' INT TERM

echo "Iniciando: tirando hasta $COUNT nodo(s) cada ${INTERVAL}s usando 'docker $ACTION' (Ctrl+C para salir)."

while true; do
    # Lista contenedores activos excluyendo rabbitmq y clientes
    mapfile -t CANDIDATES < <(
        docker ps --format '{{.Names}}' \
        | grep -vE '^(rabbitmq|client_.*)$' \
        | shuf
    )

    if [ "${#CANDIDATES[@]}" -eq 0 ]; then
        echo "[$(date '+%H:%M:%S')] No hay contenedores candidatos corriendo."
    else
        TARGETS=("${CANDIDATES[@]:0:$COUNT}")
        echo "[$(date '+%H:%M:%S')] Ejecutando 'docker $ACTION' sobre: ${TARGETS[*]}"
        docker "$ACTION" "${TARGETS[@]}" >/dev/null || true
    fi

    sleep "$INTERVAL"
done
