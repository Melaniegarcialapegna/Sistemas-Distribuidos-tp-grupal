import base64
import logging
from pathlib import Path

from common.message_protocol.internal import TLVDeserializer
from common.persistence import FinishedClientsTracker, StateManager


class ResponseForwarder:
    """
    Escribe en el socket del cliente los mensajes que deja el result_dispatcher (ya en el formato del cliente)
    y descarta los que ya entrego: cada mensaje trae un id (key) y se guarda cuales se mandaron por cliente.

    Si el cliente esta temporalmente desconectado (ej. reconectando tras una caida del gateway), encola los
    mensajes en _pending en orden FIFO y los persiste en el WAL para entregarlos apenas reconecte.
    """

    def __init__(self, client_list, finished_client_flags, state_dir=None, snapshot_every=1000):
        self.client_list = client_list  # proxy compartido: [[handler, socket, lock], ...]
        self.finished_client_flags = finished_client_flags  # proxy compartido: {client_id: True/False}
        self._clients = {}              # {client_id: (socket, lock)}
        self._delivered = {}            # {client_id: {key}}
        self._pending = {}              # {client_id: [(raw, final, key), ...]}
        self._finished_clients = FinishedClientsTracker()  # clientes a los que ya se les mando todo o desconectaron
        self._wal = StateManager(Path(state_dir), snapshot_every) if state_dir else None
        self._recover()

    def is_finished(self, client_id):
        return self._finished_clients.is_finished(client_id)

    def forward(self, body):
        message = TLVDeserializer.deserialize_message(body)
        client_id = message.from_client_id
        raw, final, key = message.payload[0], bool(message.payload[1]), message.payload[2]

        if (
            self.is_finished(client_id)
            or key in self._delivered.get(client_id, ())
            or self._is_pending(client_id, key)
        ):
            logging.info(f"Client {client_id}: duplicado {key} descartado")
            return

        if key == 'disconnect':
            self._finish(client_id)
            return
        
        if client_id in self._pending:
            self.flush_client(client_id)

        if client_id in self._pending or not self._send(client_id, raw, final):
            self._enqueue_pending(client_id, raw, final, key)
            return

        self._mark_sent(client_id, key, final)

    def flush_client(self, client_id):
        # Invalida la cache de socket por si el cliente reconecto con un socket nuevo
        self._clients.pop(client_id, None)
        queue = self._pending.get(client_id)
        if not queue:
            return

        while queue:
            raw, final, key = queue[0]
            if not self._send(client_id, raw, final):
                break
            queue.pop(0)
            self._mark_sent(client_id, key, final)
            if final:
                return

        if not queue:
            self._pending.pop(client_id, None)

    def _is_pending(self, client_id, key):
        return any(k == key for _, _, k in self._pending.get(client_id, ()))

    def _enqueue_pending(self, client_id, raw, final, key):
        self._pending.setdefault(client_id, []).append((raw, final, key))
        self._persist(
            client_id,
            f"p:{key}",
            {
                "op": "pending",
                "client_id": client_id,
                "key": key,
                "final": bool(final),
                "raw": base64.b64encode(raw).decode("ascii"),
            },
        )

    def _mark_sent(self, client_id, key, final):
        # Se anota DESPUES de enviar: si cae justo en el medio se reenvia (nunca se pierde un resultado)
        self._delivered.setdefault(client_id, set()).add(key)
        self._persist(client_id, key, {"op": "sent", "client_id": client_id, "key": key})
        if final:
            self._finish(client_id)

    def _send(self, client_id, raw, final=False):
        client = self._find_client(client_id)
        if client is None:
            logging.warning(f"Client {client_id} is not connected: response buffered")
            return False
        client_socket, lock = client
        try:
            with lock:
                if final:
                    self.finished_client_flags[client_id] = True
                client_socket.sendall(raw)
            return True
        except OSError as e:
            logging.warning(f"Could not send a response to client {client_id}: {e}")
            if self.finished_client_flags.get(client_id):
                logging.warning(f"Client {client_id} was marked as finished, but the connection is lost. Marking as not finished.")
                self.finished_client_flags[client_id] = False
            self._clients.pop(client_id, None)
        return False

    def _finish(self, client_id):
        self._finished_clients.mark_finished(client_id)
        self._delivered.pop(client_id, None)
        self._pending.pop(client_id, None)
        self._persist(client_id, "finished", {"op": "finished", "client_id": client_id})
        self._clients.pop(client_id, None)
        for i in range(len(self.client_list) - 1, -1, -1):
            if self.client_list[i][0].client_id == client_id:
                self.client_list.pop(i)
                break

    def _find_client(self, client_id):
        if client_id not in self._clients:
            for handler, sock, lock in list(self.client_list):
                if handler.client_id == client_id:
                    self._clients[client_id] = (sock, lock)
                    break
        return self._clients.get(client_id)

    # Persistencia

    def _recover(self):
        if self._wal is None:
            return
        snapshot, deltas = self._wal.start()
        if snapshot is not None:
            self._finished_clients.restore(
                snapshot.get("min_active_client"),
                snapshot.get("finished", []),
            )
            self._delivered = {c: set(keys) for c, keys in snapshot.get("delivered", [])}
            self._pending = {
                c: [(base64.b64decode(raw_b64), bool(final), key) for raw_b64, final, key in items]
                for c, items in snapshot.get("pending", [])
            }
        for delta in deltas:
            client_id = delta["client_id"]
            op = delta["op"]
            if op == "finished":
                self._finished_clients.mark_finished(client_id)
                self._delivered.pop(client_id, None)
                self._pending.pop(client_id, None)
            elif not self.is_finished(client_id):
                if op == "pending":
                    key = delta["key"]
                    if key not in self._delivered.get(client_id, ()) and not self._is_pending(client_id, key):
                        self._pending.setdefault(client_id, []).append(
                            (base64.b64decode(delta["raw"]), bool(delta["final"]), key)
                        )
                else:
                    key = delta["key"]
                    self._delivered.setdefault(client_id, set()).add(key)
                    pending = self._pending.get(client_id)
                    if pending:
                        remaining = [item for item in pending if item[2] != key]
                        if remaining:
                            self._pending[client_id] = remaining
                        else:
                            self._pending.pop(client_id, None)

    def close(self):
        if self._wal is not None:
            self._wal.close()
            self._wal = None

    def _serialize(self):
        return {
            **self._finished_clients.to_dict(),
            "delivered": [[c, sorted(keys)] for c, keys in self._delivered.items()],
            "pending": [
                [c, [[base64.b64encode(raw).decode("ascii"), final, key] for raw, final, key in items]]
                for c, items in self._pending.items()
            ],
        }

    def _persist(self, client_id, key, delta):
        if self._wal is None:
            return
        self._wal.append(client_id, key, delta)
        if self._wal.should_snapshot():
            self._wal.create_snapshot(self._serialize)