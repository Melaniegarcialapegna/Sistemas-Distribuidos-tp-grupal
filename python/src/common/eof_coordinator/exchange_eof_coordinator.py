from pathlib import Path
from common.persistence import FinishedClientsTracker, StateManager
from .eof_coordinator_base import EofCoordinator

_OP_EOF = "eof"
_OP_BARRIER = "barrier"


class ExchangeEofCoordinator(EofCoordinator):
    """
    Coordina la barrera de etapas alimentadas por exchange (1 EOF por cada réplica previa).
    Deduplica EOFs por `replica_id` y, si recibe `state_dir`, persiste los EOFs recibidos
    y barreras disparadas en WAL + snapshot.
    """

    def __init__(self, replica_id, previous_stage_replicas, on_barrier, state_dir=None, snapshot_every=500):
        super().__init__(replica_id, previous_stage_replicas, on_barrier)
        self._seen_replicas = {}  # {client_id: set(replica_id)}
        self._finished_clients = FinishedClientsTracker()
        self._wal = StateManager(Path(state_dir) / "exchange_eof", snapshot_every) if state_dir else None

    def recover(self):
        if self._wal is None:
            return
        snapshot, deltas = self._wal.start()
        if snapshot is not None:
            self._restore(snapshot)
        for delta in deltas:
            self._apply(delta)
        for client_id, state in list(self._clients.items()):
            if self._all_eofs_received(state):
                self._finish_client(client_id)
                self._seen_replicas.pop(client_id, None)
                self._finished_clients.mark_finished(client_id)
                self._persist(client_id, "barrier", {"op": _OP_BARRIER, "client_id": client_id})

    def close(self):
        if self._wal is not None:
            self._wal.close()
            self._wal = None

    def on_eof(self, client_id, count, replica_id=None):
        """
        Notifies that an EOF has been received from a specific client and the count of messages sent by the previous stage.
        """
        if self._finished_clients.is_finished(client_id):
            return
        client_state = self._get_client_state(client_id)
        seen = self._seen_replicas.setdefault(client_id, set())
        if replica_id is None:
            replica_id = f"anon-{client_state.eof_received}"
        else:
            replica_id = str(replica_id)
        if replica_id in seen:
            return

        seen.add(replica_id)
        client_state.eof_received += 1
        client_state.expected_total += count
        self._persist(
            client_id,
            f"eof:{replica_id}",
            {"op": _OP_EOF, "client_id": client_id, "count": count, "replica_id": replica_id},
        )

        if self._all_eofs_received(client_state):
            self._finish_client(client_id)
            self._seen_replicas.pop(client_id, None)
            self._finished_clients.mark_finished(client_id)
            self._persist(client_id, "barrier", {"op": _OP_BARRIER, "client_id": client_id})

    def on_disconnect(self, client_id):
        super().on_disconnect(client_id)
        self._seen_replicas.pop(client_id, None)
        if not self._finished_clients.is_finished(client_id):
            self._finished_clients.mark_finished(client_id)
            self._persist(client_id, "barrier", {"op": _OP_BARRIER, "client_id": client_id})

    def _apply(self, delta):
        op, client_id = delta["op"], delta["client_id"]
        if op == _OP_BARRIER:
            self._clients.pop(client_id, None)
            self._seen_replicas.pop(client_id, None)
            self._finished_clients.mark_finished(client_id)
            return
        if self._finished_clients.is_finished(client_id):
            return
        if op == _OP_EOF:
            client_state = self._get_client_state(client_id)
            seen = self._seen_replicas.setdefault(client_id, set())
            replica_id = str(delta["replica_id"]) if "replica_id" in delta else f"anon-{client_state.eof_received}"
            if replica_id in seen:
                return
            seen.add(replica_id)
            client_state.eof_received += 1
            client_state.expected_total += delta.get("count", 0)

    def _serialize(self):
        return {
            **self._finished_clients.to_dict(),
            "clients": [
                {
                    "client_id": c,
                    "eof_received": s.eof_received,
                    "expected_total": s.expected_total,
                    "seen_replicas": sorted(self._seen_replicas.get(c, ())),
                }
                for c, s in self._clients.items()
            ],
        }

    def _restore(self, snapshot):
        self._finished_clients.restore(
            snapshot.get("min_active_client"),
            snapshot.get("finished", []),
        )
        for entry in snapshot.get("clients", []):
            client_id = entry["client_id"]
            state = self._get_client_state(client_id)
            state.eof_received = entry["eof_received"]
            state.expected_total = entry["expected_total"]
            if "seen_replicas" in entry:
                self._seen_replicas[client_id] = {str(r) for r in entry["seen_replicas"]}
            else:
                self._seen_replicas[client_id] = {f"anon-{i}" for i in range(state.eof_received)}

    def _persist(self, client_id, key, delta):
        if self._wal is None or self._wal.already_processed(client_id, key):
            return
        self._wal.append(client_id, key, delta)
        if self._wal.should_snapshot():
            self._wal.create_snapshot(self._serialize)
