import logging
from pathlib import Path
from common.persistence import FinishedClientsTracker, StateManager
from .eof_coordinator_base import EofCoordinator

CONTROL_EOF = "EOF"              # ["EOF", N]
CONTROL_PROCESSED = "PROCESSED"  # ["PROCESSED", replica_id, seq]
CONTROL_DISCONNECT = "DISCONNECT" # ["DISCONNECT", 0]

# Operaciones que se persisten en el WAL
_OP_SEEN = "seen"        # {"op": "seen", "client_id": c, "seq": s}
_OP_TOTAL = "total"      # {"op": "total", "client_id": c, "total": N}
_OP_BARRIER = "barrier"  # {"op": "barrier", "client_id": c}  (EOF ya enviado)


class _SeqClientState:
    def __init__(self):
        self.seen = set() # seq ya procesados por alguna replica de esta etapa
        self.total = None # N: es la cantidad de batches del cliente (llega en el EOF)


class QueueSeqEofCoordinator(EofCoordinator):
    """
    Coordina la barrera de la etapa: termina cuando entre todas las replicas
    se procesaron los N batches (seq de 0 a N-1). 
    Ademas permite saltear los seq de batches que otra replica ya proceso (y llego a avisar).

    Si recibe state_dir, el estaodo (seq vistos, total, barreras que se dispararon)
    se persisten en un WAL + snaphot y se recupera en recover().
    """

    def __init__(self, replica_id, previous_stage_replicas, on_barrier, publish_control, state_dir=None, snapshot_every=500):
        super().__init__(replica_id, previous_stage_replicas, on_barrier)
        self._publish_control = publish_control
        self._finished_clients = FinishedClientsTracker()
        self._wal = None
        if state_dir:
            self._wal = StateManager(Path(state_dir) / "eof_coordinator", snapshot_every)

    # Recuperacion
    def recover(self):
        """Reconstruye el estado levantandolo de disco. 
        Llamar antes de empezar a consumir."""
        if self._wal is None:
            return
        snapshot, deltas = self._wal.start()
        if snapshot is not None:
            self._restore(snapshot)
        for delta in deltas:
            self._apply(delta)
        # Si antes de caer ya estaban los N seq pero no llego a dispararse la barrera, la disparo ahora
        for client_id, state in list(self._clients.items()):   # _check_barrier saca clientes del dict
            self._check_barrier(client_id, state)

    def close(self):
        if self._wal is not None:
            self._wal.close()
            self._wal = None

    def _apply(self, delta):
        op, client_id = delta["op"], delta["client_id"]
        if op == _OP_BARRIER:
            self._clients.pop(client_id, None)
            self._finished_clients.mark_finished(client_id)
            return
        if self._finished_clients.is_finished(client_id):
            return
        state = self._get_client_state(client_id)
        if op == _OP_SEEN:
            state.seen.add(delta["seq"])
        elif op == _OP_TOTAL:
            state.total = delta["total"]

    def _serialize(self):
        # Los clientes terminados solo guardan el watermark y los IDs fuera de orden.
        return {
            **self._finished_clients.to_dict(),
            "clients": [
                {"client_id": c, "seen": sorted(s.seen), "total": s.total}
                for c, s in self._clients.items()
            ],
        }

    def _restore(self, snapshot):
        self._finished_clients.restore(
            snapshot.get("min_active_client"),
            snapshot.get("finished", []),
        )
        for entry in snapshot.get("clients", []):
            state = self._get_client_state(entry["client_id"])
            state.seen = set(entry["seen"])
            state.total = entry["total"]

    def _persist(self, client_id, key, delta):
        #Se llama DESPUES de actualizar la memoria, asi el snapshot ya incluye el cambio
        if self._wal is None or self._wal.already_processed(client_id, key):
            return
        self._wal.append(client_id, key, delta)
        if self._wal.should_snapshot():
            self._wal.create_snapshot(self._serialize)


    # API para worker

    def on_eof(self, client_id, total_seq, replica_id=None):
        self._publish_control([CONTROL_EOF, total_seq], client_id) 

    def on_disconnect(self, client_id):
        self._clients.pop(client_id, None)
        if not self._finished_clients.is_finished(client_id):
            self._finished_clients.mark_finished(client_id)
            self._persist(client_id, "barrier", {"op": _OP_BARRIER, "client_id": client_id})

    def already_processed(self, client_id, seq):
        if self._finished_clients.is_finished(client_id):
            return True
        state = self._clients.get(client_id)
        return (state is not None) and (seq in state.seen)

    def on_batch_processed(self, client_id, seq):
        if self._finished_clients.is_finished(client_id):
            return
        state = self._get_client_state(client_id)
        state.seen.add(seq)
        self._persist(client_id, f"seen:{seq}", {"op": _OP_SEEN, "client_id": client_id, "seq": seq})
        self._publish_control([CONTROL_PROCESSED, self.replica_id, seq], client_id)
        self._check_barrier(client_id, state)

    def on_control(self, control_message, client_id):
        if self._finished_clients.is_finished(client_id):
            return
        state = self._get_client_state(client_id)
        if control_message[0] == CONTROL_EOF:
            state.total = control_message[1]
            self._persist(client_id, "total", {"op": _OP_TOTAL, "client_id": client_id, "total": state.total})
        elif control_message[0] == CONTROL_PROCESSED:
            _, replica_id, seq = control_message
            if replica_id != self.replica_id:  # ignoro mis propios avisos
                state.seen.add(seq)
                self._persist(client_id, f"seen:{seq}", {"op": _OP_SEEN, "client_id": client_id, "seq": seq})           
        self._check_barrier(client_id, state)

    def _get_client_state(self, client_id):
        if client_id not in self._clients:
            self._clients[client_id] = _SeqClientState()
        return self._clients[client_id]

    def _check_barrier(self, client_id, state):
        if state.total is None or len(state.seen) < state.total:
            return
        total = state.total
        # Primero envio el EOF y recien despues dejo constancia: si caigo en el medio,
        # al reiniciar se vuelve a disparar (EOF duplicado, nunca EOF perdido)
        self._on_barrier(client_id, total)
        self._clients.pop(client_id, None)
        self._finished_clients.mark_finished(client_id)
        self._persist(client_id, "barrier", {"op": _OP_BARRIER, "client_id": client_id})
        logging.info(f"Client {client_id}: barrera alcanzada con {total} batches")