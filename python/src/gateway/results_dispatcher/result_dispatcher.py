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
        self.eofs_received = {}
        self.queries_done = {}  # {client_id: finished_queries}
        self.pending_deliveries = {}  # {client_id: [{"type": ...}]}
        self._event_seq = 0

        if self.state_manager is not None:
            self._recover_state()
        self.queries_done = {} #{client_od : finished_queries}
        self.seen_batches = {}   # {(client_id, query_id): set(seq)}

    def handle(self, data):
        message = TLVDeserializer.deserialize_message(data)
        client_id = message.from_client_id

        if client_id in self.pending_deliveries:
            self._flush_client(client_id)

        if isinstance(message, BatchMessageType):
            self._handle_batch(client_id, message, data)
        elif isinstance(message, EOFMessageType):
            query_id = message.payload[0]
            self._on_eof(client_id, query_id)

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

        client = self._find_client(client_id)
        
        if client is not None:
            client_socket, lock = client
            try:
                if isinstance(message, BatchMessageType):
                    self._on_batch(message, client_socket, lock)
                elif isinstance(message, EOFMessageType):
                    query_id = message.payload[0]
                    replica_id = message.payload[1] if len(message.payload) > 1 else None
                    self._on_eof(client_id, query_id, replica_id, client_socket, lock)
            except OSError:
                self._forget_client(client_id) # desconected client

    #Helpers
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

    def _handle_batch(self, client_id, message, raw_data):
        if not self._try_send(client_id, lambda sock, lock: self._on_batch(message, sock, lock)):
            self._enqueue_pending(
                client_id,
                {"type": "batch", "raw": base64.b64encode(raw_data).decode("ascii")},
            )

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
                    self._on_batch(msg, client_socket, lock)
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

    def _on_batch(self, message, client_socket, lock):
        rows_by_query = {}
        for row in message.payload:
            query_id = row[0]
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
                    if query_id in self.queries_done.get(message.from_client_id, ()):
                        continue   # query ya cerrada
                    seen = self.seen_batches.setdefault((message.from_client_id, query_id), set())
                    if message.batch_id in seen:
                        continue
                    seen.add(message.batch_id)
                    external.send_msg(client_socket,
                                      external.MsgType.QUERY_RESULT_BATCH,
                                      query_id, rows)

    def _on_eof(self, client_id, query_id):
    def _on_eof(self, client_id, query_id, replica_id, client_socket, lock):
        if query_id not in self.expected_eofs:
            return

        received = self.eofs_received.setdefault(client_id, {})
        received[query_id] = received.get(query_id, 0) + 1
        self._persist_delta(client_id, {"op": "eof", "client_id": client_id, "query_id": query_id})
        done = self.queries_done.setdefault(client_id, set())
        if query_id in done:
            return  # EOF duplicado o tardío: no se vuelve a avisar

        received = self.eofs_received.setdefault(client_id, {}).setdefault(query_id, set())
        if replica_id is None:
            replica_id = f"anon-{len(received)}"
        received.add(replica_id)

        if received[query_id] < self.expected_eofs[query_id]:
            return

        done = self.queries_done.setdefault(client_id, set())
        if query_id in done:
            return
        done.add(query_id)

        if not self._try_send(client_id, lambda sock, lock: self._send_query_done(sock, lock, query_id)):
            self._enqueue_pending(client_id, {"type": "done", "query_id": query_id})

        if len(done) >= len(self.expected_eofs) and client_id not in self.pending_deliveries:
            self._forget_client(client_id)
            self._persist_delta(client_id, {"op": "client_done", "client_id": client_id})

    def _enqueue_pending(self, client_id, item):
        self.pending_deliveries.setdefault(client_id, []).append(item)
        self._persist_delta(client_id, {"op": "pending", "client_id": client_id, "item": item})
        if len(received) >= self.expected_eofs[query_id]:
            with lock:
                external.send_msg(client_socket, external.MsgType.QUERY_DONE, query_id)
            done.add(query_id)
            if len(done) >= len(self.expected_eofs):
                self._forget_client(client_id)

    def _forget_client(self, client_id):
        for i in range(len(self.client_list) - 1, -1, -1):
            if self.client_list[i][0].client_id == client_id:
                self.client_list.pop(i)
                break
        for state in (self.clients, self.eofs_received, self.queries_done, self.pending_deliveries):
            state.pop(client_id, None)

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
                str(cid): {str(qid): cnt for qid, cnt in qmap.items()}
                for cid, qmap in self.eofs_received.items()
            },
            "queries_done": {str(cid): sorted(qset) for cid, qset in self.queries_done.items()},
            "pending_deliveries": {str(cid): list(items) for cid, items in self.pending_deliveries.items()},
        }

    def _restore_snapshot(self, state):
        self.eofs_received = {
            int(cid): {int(qid): cnt for qid, cnt in qmap.items()}
            for cid, qmap in state.get("eofs_received", {}).items()
        }
        self.queries_done = {
            int(cid): set(qlist) for cid, qlist in state.get("queries_done", {}).items()
        }
        self.pending_deliveries = {
            int(cid): list(items) for cid, items in state.get("pending_deliveries", {}).items()
        }

    def _apply_delta(self, delta):
        op = delta.get("op")
        client_id = delta["client_id"]

        if op == "eof":
            query_id = delta["query_id"]
            received = self.eofs_received.setdefault(client_id, {})
            received[query_id] = received.get(query_id, 0) + 1
            if query_id in self.expected_eofs and received[query_id] >= self.expected_eofs[query_id]:
                self.queries_done.setdefault(client_id, set()).add(query_id)
        elif op == "pending":
            self.pending_deliveries.setdefault(client_id, []).append(delta["item"])
        elif op == "pending_replace":
            self.pending_deliveries[client_id] = list(delta["items"])
        elif op == "flushed":
            self.pending_deliveries.pop(client_id, None)
        elif op == "client_done":
            for state in (self.eofs_received, self.queries_done, self.pending_deliveries):
                state.pop(client_id, None)
