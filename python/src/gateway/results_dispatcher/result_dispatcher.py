import base64
import logging

from common.message_protocol import external
from common.message_protocol.internal import TLVDeserializer
from common.message_protocol.msgtype import BatchMessageType, EOFMessageType


class ResultsDispatcher:
    def __init__(self, client_list, expected_eofs, state_manager=None):
        self.client_list = client_list  # proxy
        self.expected_eofs = expected_eofs  # {query_id: expected_eofs}
        self.state_manager = state_manager
        self.clients = {}
        self.eofs_received = {}  # {client_id: {query_id: set(replica_id)}}
        self.queries_done = {}  # {client_id: finished_queries}
        self.seen_batches = {}  # {(client_id, query_id): set(batch_id)}
        self.pending_deliveries = {}  # {client_id: [{"type": ...}]}
        self._event_seq = 0

        # Tiene que ir despues de inicializar todo el estado: _recover_state lo pisa
        if self.state_manager is not None:
            self._recover_state()

    def handle(self, data):
        message = TLVDeserializer.deserialize_message(data)
        client_id = message.from_client_id

        if client_id in self.pending_deliveries:
            self._flush_client(client_id)

        if isinstance(message, BatchMessageType):
            self._handle_batch(client_id, message, data)
        elif isinstance(message, EOFMessageType):
            query_id = message.payload[0]
            replica_id = message.payload[1] if len(message.payload) > 1 else None
            self._on_eof(client_id, query_id, replica_id)

    def flush_pending(self):
        for client_id in list(self.pending_deliveries.keys()):
            self._flush_client(client_id)

    # Helpers

    def _recover_state(self):
        snapshot_state, wal_deltas = self.state_manager.start()
        if snapshot_state is not None:
            self._restore_snapshot(snapshot_state)
        for delta in wal_deltas:
            self._apply_delta(delta)

    def _find_client(self, client_id):
        if client_id not in self.clients:
            for handler, sock, lock in list(self.client_list):
                if handler.client_id == client_id:
                    self.clients[client_id] = (sock, lock)
                    break
        return self.clients.get(client_id)

    def _drop_cached_client(self, client_id):
        self.clients.pop(client_id, None)

    def _try_send(self, client_id, send_fn):
        if client_id in self.pending_deliveries:
            return False
        client = self._find_client(client_id)
        if client is None:
            return False
        client_socket, lock = client
        try:
            send_fn(client_socket, lock)
            return True
        except OSError:
            self._drop_cached_client(client_id)
            return False

    def _fresh_queries(self, client_id, query_ids, batch_id):
        """Queries del batch que hay que entregar: no cerradas y con batch_id no visto."""
        done = self.queries_done.get(client_id, ())
        fresh = set()
        for query_id in query_ids:
            if query_id not in self.expected_eofs:
                continue
            if query_id in done:
                continue  # query ya cerrada
            if batch_id in self.seen_batches.get((client_id, query_id), ()):
                continue  # batch duplicado
            fresh.add(query_id)
        return fresh

    def _mark_seen(self, client_id, query_ids, batch_id):
        for query_id in query_ids:
            self.seen_batches.setdefault((client_id, query_id), set()).add(batch_id)
            self._persist_delta(
                client_id,
                {"op": "seen", "client_id": client_id, "query_id": query_id, "batch_id": batch_id},
            )

    def _handle_batch(self, client_id, message, raw_data):
        batch_id = message.batch_id
        query_ids = {row[0] for row in message.payload}
        fresh = self._fresh_queries(client_id, query_ids, batch_id)
        if not fresh:
            return

        if not self._try_send(
            client_id, lambda sock, lock: self._on_batch(message, sock, lock, fresh)
        ):
            self._enqueue_pending(
                client_id,
                {
                    "type": "batch",
                    "raw": base64.b64encode(raw_data).decode("ascii"),
                    "queries": sorted(fresh),
                },
            )
        # Se marca despues de entregar/encolar: si se cae antes, el batch se reintenta
        self._mark_seen(client_id, fresh, batch_id)

    def _flush_client(self, client_id):
        pending = self.pending_deliveries.get(client_id)
        if not pending:
            return

        client = self._find_client(client_id)
        if client is None:
            return

        client_socket, lock = client
        delivered = 0
        for item in pending:
            try:
                if item["type"] == "batch":
                    msg = TLVDeserializer.deserialize_message(base64.b64decode(item["raw"]))
                    self._on_batch(msg, client_socket, lock, set(item.get("queries", ())) or None)
                elif item["type"] == "done":
                    self._send_query_done(client_socket, lock, item["query_id"])
                delivered += 1
            except OSError:
                self._drop_cached_client(client_id)
                break

        if delivered == 0:
            return

        if delivered == len(pending):
            self.pending_deliveries.pop(client_id, None)
            self._persist_delta(client_id, {"op": "flushed", "client_id": client_id})
            if len(self.queries_done.get(client_id, set())) >= len(self.expected_eofs):
                self._forget_client(client_id)
                self._persist_delta(client_id, {"op": "client_done", "client_id": client_id})
        else:
            remaining = pending[delivered:]
            self.pending_deliveries[client_id] = remaining
            self._persist_delta(
                client_id,
                {"op": "pending_replace", "client_id": client_id, "items": remaining},
            )

    def _on_batch(self, message, client_socket, lock, only_queries=None):
        rows_by_query = {}
        for row in message.payload:
            query_id = row[0]
            if only_queries is not None and query_id not in only_queries:
                continue
            rows_by_query.setdefault(query_id, []).append(row[1:])
        with lock:
            for query_id, rows in rows_by_query.items():
                if query_id in self.expected_eofs:
                    external.send_msg(
                        client_socket,
                        external.MsgType.QUERY_RESULT_BATCH,
                        query_id,
                        rows,
                    )

    def _send_query_done(self, client_socket, lock, query_id):
        with lock:
            external.send_msg(client_socket, external.MsgType.QUERY_DONE, query_id)

    def _on_eof(self, client_id, query_id, replica_id=None):
        if query_id not in self.expected_eofs:
            return

        done = self.queries_done.setdefault(client_id, set())
        if query_id in done:
            return  # EOF duplicado o tardío: no se vuelve a avisar

        received = self.eofs_received.setdefault(client_id, {}).setdefault(query_id, set())
        if replica_id is None:
            replica_id = f"anon-{len(received)}"
        replica_id = str(replica_id)
        if replica_id in received:
            return  # EOF duplicado de la misma réplica
        received.add(replica_id)
        is_query_done = len(received) >= self.expected_eofs[query_id]
        if is_query_done:
            done.add(query_id)
        self._persist_delta(
            client_id,
            {"op": "eof", "client_id": client_id, "query_id": query_id, "replica_id": replica_id},
        )

        if not is_query_done:
            return

        if not self._try_send(
            client_id, lambda sock, lock: self._send_query_done(sock, lock, query_id)
        ):
            self._enqueue_pending(client_id, {"type": "done", "query_id": query_id})

        if len(done) >= len(self.expected_eofs) and client_id not in self.pending_deliveries:
            self._forget_client(client_id)
            self._persist_delta(client_id, {"op": "client_done", "client_id": client_id})

    def _enqueue_pending(self, client_id, item):
        self.pending_deliveries.setdefault(client_id, []).append(item)
        self._persist_delta(client_id, {"op": "pending", "client_id": client_id, "item": item})

    def _forget_client(self, client_id):
        for i in range(len(self.client_list) - 1, -1, -1):
            if self.client_list[i][0].client_id == client_id:
                self.client_list.pop(i)
                break
        self._drop_client_state(client_id)

    def _drop_client_state(self, client_id):
        for state in (self.clients, self.eofs_received, self.queries_done, self.pending_deliveries):
            state.pop(client_id, None)
        for key in [k for k in self.seen_batches if k[0] == client_id]:
            del self.seen_batches[key]

    def _persist_delta(self, client_id, delta):
        if self.state_manager is None:
            return
        try:
            self._event_seq += 1
            self.state_manager.append(client_id, self._event_seq, delta)
            if self.state_manager.should_snapshot():
                self.state_manager.create_snapshot(self._serialize_state)
        except Exception:
            logging.exception("Error persisting ResultsDispatcher delta client=%s", client_id)
            raise

    def _serialize_state(self):
        return {
            "eofs_received": {
                str(cid): {str(qid): sorted(replicas) for qid, replicas in qmap.items()}
                for cid, qmap in self.eofs_received.items()
            },
            "queries_done": {str(cid): sorted(qset) for cid, qset in self.queries_done.items()},
            "pending_deliveries": {str(cid): list(items) for cid, items in self.pending_deliveries.items()},
            "seen_batches": [
                [cid, qid, sorted(batch_ids)]
                for (cid, qid), batch_ids in self.seen_batches.items()
            ],
        }

    def _restore_snapshot(self, state):
        self.eofs_received = {
            int(cid): {
                int(qid): (
                    {f"anon-{i}" for i in range(replicas)}
                    if isinstance(replicas, int)
                    else set(replicas)
                )
                for qid, replicas in qmap.items()
            }
            for cid, qmap in state.get("eofs_received", {}).items()
        }
        self.queries_done = {
            int(cid): set(qlist) for cid, qlist in state.get("queries_done", {}).items()
        }
        self.pending_deliveries = {
            int(cid): list(items) for cid, items in state.get("pending_deliveries", {}).items()
        }
        self.seen_batches = {
            (cid, qid): set(batch_ids)
            for cid, qid, batch_ids in state.get("seen_batches", [])
        }

    def _apply_delta(self, delta):
        op = delta.get("op")
        client_id = delta["client_id"]

        if op == "eof":
            query_id = delta["query_id"]
            received = self.eofs_received.setdefault(client_id, {}).setdefault(query_id, set())
            replica_id = delta.get("replica_id")
            if replica_id is None:
                replica_id = f"anon-{len(received)}"
            received.add(str(replica_id))
            if query_id in self.expected_eofs and len(received) >= self.expected_eofs[query_id]:
                self.queries_done.setdefault(client_id, set()).add(query_id)
        elif op == "seen":
            self.seen_batches.setdefault((client_id, delta["query_id"]), set()).add(delta["batch_id"])
        elif op == "pending":
            self.pending_deliveries.setdefault(client_id, []).append(delta["item"])
        elif op == "pending_replace":
            self.pending_deliveries[client_id] = list(delta["items"])
        elif op == "flushed":
            self.pending_deliveries.pop(client_id, None)
        elif op == "client_done":
            self._drop_client_state(client_id)