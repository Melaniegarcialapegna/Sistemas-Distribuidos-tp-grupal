import logging
from pathlib import Path

from common.message_protocol.internal import TLVDeserializer
from common.persistence import StateManager


class ResponseForwarder:
    """
    Escribe en el socket del cliente los mensajes que deja el result_dispatcher (ya en el formato del cliente)
    y descarta los que ya entrego: cada mensaje trae un id (key) y se guarda cuales se mandaron por cliente.

    state_dir hace que ese registro sobreviva a una caida del gateway: al levantar, un mensaje reentregado
    por el broker que ya se habia mandado se descarta en vez de llegarle de nuevo al cliente.
    """

    def __init__(self, client_list, state_dir=None, snapshot_every=1000):
        self.client_list = client_list  # proxy compartido: [[handler, socket, lock], ...]
        self._clients = {}              # {client_id: (socket, lock)}
        self._delivered = {}            # {client_id: {key}}
        self._finished = set()          # clientes a los que ya se les mando todo
        self._wal = StateManager(Path(state_dir), snapshot_every) if state_dir else None
        self._recover()

    def forward(self, body):
        message = TLVDeserializer.deserialize_message(body)
        client_id = message.from_client_id
        raw, final, key = message.payload[0], bool(message.payload[1]), message.payload[2]

        if client_id in self._finished or key in self._delivered.get(client_id, ()):
            logging.info(f"Client {client_id}: duplicado {key} descartado")
            return

        if not self._send(client_id, raw):
            return  # cliente caido: no se le reenvia nada

        # Se anota DESPUES de enviar: si cae justo en el medio se reenvia (nunca se pierde un resultado)
        self._delivered.setdefault(client_id, set()).add(key)
        self._persist(client_id, key, {"op": "sent", "client_id": client_id, "key": key})
        if final:
            self._finish(client_id)

    def _send(self, client_id, raw):
        client = self._find_client(client_id)
        if client is None:
            logging.warning(f"Client {client_id} is not connected: response dropped")
            return False
        client_socket, lock = client
        try:
            with lock:
                client_socket.sendall(raw)
            return True
        except OSError as e:
            logging.warning(f"Could not send a response to client {client_id}: {e}")
            self._clients.pop(client_id, None)
        return False

    def _finish(self, client_id):
        self._finished.add(client_id)
        self._delivered.pop(client_id, None)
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
            self._finished = set(snapshot.get("finished", []))
            self._delivered = {c: set(keys) for c, keys in snapshot.get("delivered", [])}
        for delta in deltas:
            client_id = delta["client_id"]
            if delta["op"] == "finished":
                self._finished.add(client_id)
                self._delivered.pop(client_id, None)
            elif client_id not in self._finished:
                self._delivered.setdefault(client_id, set()).add(delta["key"])

    def close(self):
        if self._wal is not None:
            self._wal.close()
            self._wal = None

    def _serialize(self):
        return {
            "finished": list(self._finished),
            "delivered": [[c, sorted(keys)] for c, keys in self._delivered.items()],
        }

    def _persist(self, client_id, key, delta):
        if self._wal is None:
            return
        self._wal.append(client_id, key, delta)
        if self._wal.should_snapshot():
            self._wal.create_snapshot(self._serialize)