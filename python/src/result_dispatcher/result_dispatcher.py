import logging
from pathlib import Path

from common.message_protocol import external
from common.message_protocol.internal import TLVDeserializer
from common.message_protocol.msgtype import BatchMessageType, EOFMessageType
from common.persistence import FinishedClientsTracker, StateManager


class ResultDispatcher:
    """
    Dueño de los resultados de los clientes que le tocan (afinidad por cliente).
    Recibe lo que publican los ultimos nodos de cada query y le deja al gateway los mensajes ya
    serializados en el formato del cliente:

    - Identifica los batches de Q3/Q4/Q5 por replica emisora y batch_id.
    - Cuenta EOFs por replica distinta (un EOF reenviado no suma) y avisa QUERY_DONE una sola vez.
    - El ultimo QUERY_DONE del cliente va marcado como final, asi el gateway se lo olvida.

    state_dir sobrevive a una caida todo el estado (batches vistos, EOFs y QUERY_DONE) en un unico WAL: asi un duplicado que llega despues de reiniciar
    tambien se descarta.
    """

    def __init__(self, expected_eofs, publish, dedup_queries=(), state_dir=None, snapshot_every=500):
        self.expected_eofs = expected_eofs  # {query_id: |EOFs| (replicas del ultimo nodo) que hay que esperar}
        self._publish = publish #quien entrega al gateway
        self.dedup_queries = set(dedup_queries)
        self._seen = {}        # {(client_id, query_id): {batch_id}}, solo para dedup_queries
        self._seen_q5_urls = {}  # {client_id: set(url)}
        self._eofs = {}        # {client_id: {query_id: {replica_id}}}
        self._done = {}        # {client_id: {query_id}}
        self._finished_clients = FinishedClientsTracker() # clientes que ya recibieron todo o desconectaron
        self._wal = StateManager(Path(state_dir) / "results", snapshot_every) if state_dir else None

    def handle(self, data):
        message = TLVDeserializer.deserialize_message(data)
        if self._finished_clients.is_finished(message.from_client_id):
            return  # duplicado tardio de un cliente que ya termino
        message.visit(self)

    def visit_batch(self, message):
        self._on_batch(message)

    def visit_eof(self, message):
        replica_id = str(message.payload[1]) if len(message.payload) > 1 else None
        self._on_eof(message.from_client_id, message.payload[0], replica_id)

    def visit_disconnect(self, message):
        self._on_disconnect(message.from_client_id)

    def _on_disconnect(self, client_id):
        # Si el cliente se desconecta antes de terminar, se descartan todos los resultados que haya entregado
        self._finish(client_id)
        # mandamos cualquier cosa pero con el flag final para que el gateway se olvide del cliente y no espere mas resultados
        self._publish(client_id, external.encode_query_done(0), True, f"disconnect")  # aviso al gateway que se desconecto

    def _on_batch(self, message):
        client_id, batch_id = message.from_client_id, message.batch_id
        rows_by_query = {}
        for row in message.payload:
            query_id = row[0]
            if query_id in (external.Query.Q3, external.Query.Q4, external.Query.Q5):
                if len(row) < 2:
                    raise ValueError(f"Q{query_id} result row is missing its replica ID")
                replica_id = str(row[1])
                result_row = row[2:]
            else:
                replica_id = None
                result_row = row[1:]
            rows_by_query.setdefault((query_id, replica_id), []).append(result_row)
        for (query_id, replica_id), rows in rows_by_query.items():
            if query_id not in self.expected_eofs or query_id in self._done.get(client_id, ()):
                continue
            seen = (
                self._seen.setdefault((client_id, query_id), set())
                if query_id in self.dedup_queries and query_id != external.Query.Q5
                else None
            )
            if seen is not None and batch_id in seen:
                continue
            new_q5_urls = []  # lista (no set) para persistir en orden y sin re-hashear
            if query_id == external.Query.Q5:
                seen_urls = self._seen_q5_urls.setdefault(client_id, set())
                batch_urls = set()
                filtered_rows = []
                for row in rows:
                    url = row[0]
                    if url in seen_urls or url in batch_urls:
                        continue
                    filtered_rows.append(row)
                    batch_urls.add(url)
                    new_q5_urls.append(url)
                rows = filtered_rows
                if not rows:
                    continue
            raw = external.encode_query_result_batch(query_id, rows)
            # Id con el que el gateway reconoce un reenvio: sale del batch de entrada, asi que si el dispatcher
            # republica tras una caida el id es el mismo
            batch_key = (
                f"b:{query_id}:{replica_id}:{batch_id}"
                if replica_id is not None
                else f"b:{query_id}:{batch_id}"
            )
            self._publish(client_id, raw, False, batch_key)
            # Se anota DESPUES de entregar: si cae en el medio se reentrega (duplicado), nunca se pierde un batch
            if seen is not None:
                seen.add(batch_id)
                self._persist(client_id, f"seen:{query_id}:{batch_id}",
                              {"op": "seen", "client_id": client_id, "query_id": query_id, "batch_id": batch_id})
            if new_q5_urls:
                # Todas las URLs del batch van juntas: 1 escritura + 1 fsync por batch en vez de 1 por articulo
                self._seen_q5_urls[client_id].update(new_q5_urls)
                self._persist(client_id, f"seen_q5:{replica_id}:{batch_id}",
                              {"op": "seen_q5_urls", "client_id": client_id, "urls": new_q5_urls})

    def _on_eof(self, client_id, query_id, replica_id):
        if query_id not in self.expected_eofs:
            return
        done = self._done.setdefault(client_id, set())
        if query_id in done:
            return
        received = self._eofs.setdefault(client_id, {}).setdefault(query_id, set())
        if replica_id is None:
            replica_id = f"anon-{len(received)}"
        if replica_id not in received:
            received.add(replica_id)
            self._persist(client_id, f"eof:{query_id}:{replica_id}",
                          {"op": "eof", "client_id": client_id, "query_id": query_id, "replica_id": replica_id})
        if len(received) < self.expected_eofs[query_id]:
            return
        last = len(done) + 1 >= len(self.expected_eofs)
        # Primero se avisa y despues se anota: si cae en el medio se repite el aviso (el cliente tolera un
        # QUERY_DONE repetido), pero nunca se pierde.
        self._publish(client_id, external.encode_query_done(query_id), last, f"d:{query_id}")
        done.add(query_id)
        self._persist(client_id, f"done:{query_id}", {"op": "done", "client_id": client_id, "query_id": query_id})
        if last:
            self._finish(client_id)
            logging.info(f"Client {client_id}: todas las queries terminadas")

    def _finish(self, client_id):
        self._finished_clients.mark_finished(client_id)
        self._eofs.pop(client_id, None)
        self._done.pop(client_id, None)
        self._seen_q5_urls.pop(client_id, None)
        for query_id in self.dedup_queries:
            self._seen.pop((client_id, query_id), None)
        self._persist(client_id, "finished", {"op": "finished", "client_id": client_id})

    # Persistencia

    def recover(self):
        if self._wal is None:
            return
        snapshot, deltas = self._wal.start()
        if snapshot is not None:
            self._finished_clients.restore(
                snapshot.get("min_active_client"),
                snapshot.get("finished", []),
            )
            self._eofs = {}
            for client_id, query_id, replicas in snapshot.get("eofs", []):
                self._eofs.setdefault(client_id, {})[query_id] = set(replicas)
            self._done = {c: set(qs) for c, qs in snapshot.get("done", [])}
            self._seen = {(c, q): set(ids) for c, q, ids in snapshot.get("seen", [])}
            self._seen_q5_urls = {
                client_id: set(urls)
                for client_id, urls in snapshot.get("seen_q5_urls", [])
            }
        for delta in deltas:
            self._apply(delta)

    def close(self):
        if self._wal is not None:
            self._wal.close()
            self._wal = None

    def _apply(self, delta):
        op, client_id = delta["op"], delta["client_id"]
        if op == "finished":
            self._finished_clients.mark_finished(client_id)
            self._eofs.pop(client_id, None)
            self._done.pop(client_id, None)
            self._seen_q5_urls.pop(client_id, None)
            for query_id in self.dedup_queries:
                self._seen.pop((client_id, query_id), None)
        elif not self._finished_clients.is_finished(client_id):
            if op == "seen":
                self._seen.setdefault((client_id, delta["query_id"]), set()).add(delta["batch_id"])
            elif op == "eof":
                self._eofs.setdefault(client_id, {}).setdefault(delta["query_id"], set()).add(delta["replica_id"])
            elif op == "done":
                self._done.setdefault(client_id, set()).add(delta["query_id"])
            elif op == "seen_q5_urls":
                self._seen_q5_urls.setdefault(client_id, set()).update(delta["urls"])
            elif op == "seen_q5_url":  # formato viejo (una URL por entrada), por si queda un WAL anterior
                self._seen_q5_urls.setdefault(client_id, set()).add(delta["url"])

    def _serialize(self):
        return {
            **self._finished_clients.to_dict(),
            "eofs": [[c, q, sorted(r)] for c, by_q in self._eofs.items() for q, r in by_q.items()],
            "done": [[c, sorted(qs)] for c, qs in self._done.items()],
            "seen": [[c, q, sorted(ids)] for (c, q), ids in self._seen.items()],
            "seen_q5_urls": [[client_id, list(urls)] for client_id, urls in self._seen_q5_urls.items()],
        }

    def _persist(self, client_id, key, delta):
        if self._wal is None or self._wal.already_processed(client_id, key):
            return
        self._wal.append(client_id, key, delta)
        if self._wal.should_snapshot():
            self._wal.create_snapshot(self._serialize)