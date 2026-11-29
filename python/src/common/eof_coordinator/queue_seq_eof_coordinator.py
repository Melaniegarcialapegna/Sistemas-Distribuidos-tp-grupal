import logging

from .eof_coordinator_base import EofCoordinator

CONTROL_EOF = "EOF"              # ["EOF", N]
CONTROL_PROCESSED = "PROCESSED"  # ["PROCESSED", replica_id, seq]


class _SeqClientState:
    def __init__(self):
        self.seen = set() # seq ya procesados por alguna replica de esta etapa
        self.total = None # N: es la cantidad de batches del cliente (llega en el EOF)


class QueueSeqEofCoordinator(EofCoordinator):
    """
    Coordina la barrera de la etapa: termina cuando entre todas las replicas
    se procesaron los N batches (seq de 0 a N-1). 
    Ademas permite saltear los seq de batches que otra replica ya proceso (y llego a avisar).
    """

    def __init__(self, replica_id, previous_stage_replicas, on_barrier, publish_control):
        super().__init__(replica_id, previous_stage_replicas, on_barrier)
        self._publish_control = publish_control
        self._finished = set()

    def on_eof(self, client_id, total_seq):
        self._publish_control([CONTROL_EOF, total_seq], client_id) 

    def already_processed(self, client_id, seq):
        if client_id in self._finished:
            return True
        state = self._clients.get(client_id)
        return (state is not None) and (seq in state.seen)

    def on_batch_processed(self, client_id, seq):
        if client_id in self._finished:
            return
        state = self._get_client_state(client_id)
        state.seen.add(seq)
        self._publish_control([CONTROL_PROCESSED, self.replica_id, seq], client_id)
        self._check_barrier(client_id, state)

    def on_control(self, control_message, client_id):
        if client_id in self._finished:
            return
        state = self._get_client_state(client_id)
        if control_message[0] == CONTROL_EOF:
            state.total = control_message[1]
        elif control_message[0] == CONTROL_PROCESSED:
            _, replica_id, seq = control_message
            if replica_id != self.replica_id:  # ignoro mis propios avisos
                state.seen.add(seq)
        self._check_barrier(client_id, state)

    def _get_client_state(self, client_id):
        if client_id not in self._clients:
            self._clients[client_id] = _SeqClientState()
        return self._clients[client_id]

    def _check_barrier(self, client_id, state):
        if state.total is not None and len(state.seen) >= state.total:
            self._clients.pop(client_id, None)
            self._finished.add(client_id)
            logging.info(f"Client {client_id}: barrera alcanzada con {state.total} batches")
            self._on_barrier(client_id, state.total)