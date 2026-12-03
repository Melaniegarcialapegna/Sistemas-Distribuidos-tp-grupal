import os
import logging
import os
from common.base_worker import BaseWorker
from common.message_protocol.external import Query
from common.eof_coordinator.queue_seq_eof_coordinator import QueueSeqEofCoordinator
from common.eof_coordinator.exchange_eof_coordinator import ExchangeEofCoordinator
from common.utils import get_env, get_worker_info
from input_stream.input_stream import InputStream
from common import middleware
from common.persistence import StateManager
from recent_store.recent_store import RecentStore

AVERAGE_KEY_PREFIX = "average_exchange"
RESULTS_EXCHANGE = os.environ.get("RESULTS_EXCHANGE_NAME", "results_exchange")
RESULT_DISPATCHERS = int(os.environ.get("RESULT_DISPATCHERS", "1"))


class AverageFilterWorker(BaseWorker):
    def __init__(self, batch_size, host, exchange_control, recent_queue, average_exchange,
                 results_queue, tokenizer_replicas, sum_join_amount, store_path,
                 replica_id, state_dir=None, snapshot_every=1000):
        super().__init__(batch_size, host)
        self.replica_id = replica_id
        self.result_query_id = Query.Q5
        self.clients_average = {} #{client_id : average}
        self.barriers = {}
        self._batch_rows = {}  # {client_id: [(url, length)]} filas del batch de entrada que se esta procesando
        self.state_manager = StateManager(os.path.join(state_dir, "average_filter_state"), snapshot_every)

        self._create_client_output_exchange(RESULTS_EXCHANGE, "result_dispatcher", RESULT_DISPATCHERS)
        self.results_queue = results_queue 

        self.store = RecentStore(store_path)

        self.control_exchange_name = exchange_control
        self.control_routing_key = ""

        # Create a InputStream for each input
        queue_coordinator = QueueSeqEofCoordinator(
            replica_id=replica_id,
            previous_stage_replicas=tokenizer_replicas,
            on_barrier=self._on_recent_barrier,
            publish_control=self._publish_control_message,
            state_dir=state_dir,
            snapshot_every=snapshot_every
        )
        self.eof_coordinator = queue_coordinator

        self.recent = InputStream(
            "recent",
            queue_coordinator,
            self._on_recent_data,
            sequence_aware=True,
            on_disconnect=self.visit_disconnect,
            on_batch_end=self._on_recent_batch_end,
            on_batch_start=self._on_recent_batch_start,
        )

        exchange_coordinator = ExchangeEofCoordinator(
            replica_id=replica_id,
            previous_stage_replicas=sum_join_amount,
            on_barrier=self._on_total_barrier,
            state_dir=state_dir,
            snapshot_every=snapshot_every,
        )

        self.totals = InputStream("totals", exchange_coordinator, self._on_total_data, on_disconnect=self.visit_disconnect)

        self._host = host
        self._recent_queue = recent_queue
        self._exchange_control = exchange_control
        self._average_exchange = average_exchange
        self._replica_id = replica_id

    def setup(self):
        self.input_handler = middleware.RabbitMQHandler(self._host)
        self.input_handler.subscribe_to_queue(self._recent_queue, self.recent.handle_message)
        self.input_handler.subscribe_to_exchange(
            self._exchange_control, [self.control_routing_key],
            self.recent.handle_message, queue_name=f"{self._exchange_control}_{self._replica_id}"
        )
        self.input_handler.subscribe_to_exchange(
            self._average_exchange, [f"{AVERAGE_KEY_PREFIX}_{self._replica_id}"],
            self.totals.handle_message, queue_name=f"{self._average_exchange}_{self._replica_id}"
        )

    def process_data(self, client_id, payload):
        #doc: el baseworker pide el process_data pero aca cada stream tiene la suya 
        raise NotImplementedError("AverageFilter process by the InputStream")

    def stop(self):
        try:
            self.store.close_all()
        finally:
            try:
                self.totals.coordinator.close()
            finally:
                try:
                    super().stop()
                finally:
                    self.state_manager.close()

    def start(self):
        try:
            self._start_heartbeat()
            self._recover_state()
            self.totals.coordinator.recover()
        except Exception:
            self.stop()
            raise
        super().start()

    def _recover_state(self):
        snapshot, deltas = self.state_manager.start()
        if snapshot is not None:
            self._restore_state(snapshot)
        for delta in deltas:
            self._apply_state_delta(delta)

    def _serialize_state(self):
        return {
            "clients_average": [
                [client_id, average]
                for client_id, average in self.clients_average.items()
            ],
            "barriers": [
                [client_id, count]
                for client_id, count in self.barriers.items()
            ],
        }

    def _restore_state(self, state):
        self.clients_average = {
            client_id: average
            for client_id, average in state.get("clients_average", [])
        }
        self.barriers = {
            client_id: count
            for client_id, count in state.get("barriers", [])
        }

    def _apply_state_delta(self, delta):
        operation = delta["op"]
        client_id = delta["client_id"]
        if operation == "set_average":
            self.clients_average[client_id] = delta["average"]
        elif operation == "set_barrier_count":
            self.barriers[client_id] = delta["count"]
        elif operation == "clear_client":
            self.clients_average.pop(client_id, None)
            self.barriers.pop(client_id, None)
        else:
            raise ValueError(f"Unknown average-filter state operation: {operation}")

    def _persist_state(self, client_id, key, delta):
        self.state_manager.append(client_id, key, delta)
        if self.state_manager.should_snapshot():
            self.state_manager.create_snapshot(self._serialize_state)

    def _on_recent_batch_start(self, client_id):
        self._batch_rows[client_id] = []

    def _on_recent_data(self, client_id, payload):
        url, lenght = payload
        self._batch_rows.setdefault(client_id, []).append((url, lenght))

    def _on_recent_batch_end(self, client_id):
        # Todo lo que sale de este batch de entrada sale en UN batch de salida con id = seq de entrada:
        # procesar dos veces el mismo seq (reentrega) produce exactamente el mismo mensaje y la misma clave.
        seq = self.recent.current_batch_id
        rows = self._batch_rows.pop(client_id, [])
        if client_id in self.clients_average:
            self._emit_batch(client_id, seq, rows)
        else:
            self.store.append_batch(client_id, seq, rows)

    def _on_recent_barrier(self, client_id, total_batches=None):
        self._barrier_reached(client_id)

    def _on_total_data(self, client_id, payload):
        total_len, total_abstracts = payload
        average = total_len / total_abstracts if total_abstracts > 0 else 0
        self._set_average(client_id, average, batch_id=self.totals.current_batch_id)
    
    def _on_total_barrier(self, client_id):
        if client_id not in self.clients_average:
            self._set_average(client_id, 0)
        self._barrier_reached(client_id)

    def cleanup_client(self, client_id):
        self.clients_average.pop(client_id, None)
        self.barriers.pop(client_id, None)
        self._batch_rows.pop(client_id, None)
        self.store.delete(client_id)
        self.recent.coordinator.on_disconnect(client_id)
        self.totals.coordinator.on_disconnect(client_id)
        super().cleanup_client(client_id)
        self._persist_state(
            client_id, "clear_client", {"op": "clear_client", "client_id": client_id}
        )
        
    #Helpers

    def _set_average(self, client_id, average, batch_id="average"):
        self.clients_average[client_id] = average
        self._persist_state(
            client_id,
            batch_id,
            {"op": "set_average", "client_id": client_id, "average": average},
        )
        logging.info(f"Client {client_id}: average={average}")
        for seq, rows in self.store.read_batches(client_id):
            self._emit_batch(client_id, seq, rows)  # cada seq sale como su propio batch, ya enviado
        self.store.delete(client_id)

    def _emit_batch(self, client_id, seq, rows):
        """
        Un batch de entrada -> como mucho UN batch de salida, con id = seq y las filas en el orden de entrada.
        Es deterministico: no depende de cuando se proceso ni de lo que se proceso antes, asi que una reentrega
        genera la misma clave (b:5:replica:seq) y el gateway la descarta.
        """
        average = self.clients_average[client_id]
        above = [(url, length) for url, length in rows if length > average]
        if not above:
            return
        owner_rk = self._client_routing_key(client_id, RESULTS_EXCHANGE)
        self._current_batch_id = seq  # con esto emit() no corta batches por su cuenta
        try:
            for url, length in above:
                self.emit(client_id, RESULTS_EXCHANGE,
                          [self.result_query_id, str(self.replica_id), url, length], routing_keys=[owner_rk])
            self.flush_batch(client_id, RESULTS_EXCHANGE, routing_keys=[owner_rk])
        except Exception:
            self.outgoing_batches.pop(client_id, None)
            raise
        finally:
            self._current_batch_id = None

    def _barrier_reached(self, client_id):
        logging.info(f"Client {client_id}: barrier reached")
        barrier_count = self.barriers.get(client_id, 0) + 1
        if barrier_count < 2:
            self.barriers[client_id] = barrier_count
            self._persist_state(
                client_id,
                "barrier",
                {
                    "op": "set_barrier_count",
                    "client_id": client_id,
                    "count": barrier_count,
                },
            )
        else:
            self._flush_all(client_id)
            self.barriers.pop(client_id, None)
            self.clients_average.pop(client_id, None)
            self._persist_state(
                client_id, "clear_client", {"op": "clear_client", "client_id": client_id}
            )


def main():
    logging.basicConfig(level=logging.INFO)
    info = get_worker_info()
    state_root = get_env("STATE_ROOT", default="data/state")
    state_dir = os.path.join(state_root, f"average_filter_{info.service.replica_id}")

    worker = AverageFilterWorker(
        info.batch_size,
        info.service.rabbitmq_host,
        info.control.control_exchange_name,
        get_env("RECENT_QUEUE_NAME"),
        get_env("AVERAGE_EXCHANGE"),
        get_env("RESULTS_QUEUE_NAME"),
        get_env("TOKENIZER_REPLICAS", int, default=1),
        get_env("SUM_JOIN_AMOUNT", int, default=1),
        get_env("STORE_PATH"),
        info.service.replica_id,
        state_dir,
        get_env("SNAPSHOT_EVERY", int, default=1000),
    )

    worker.start()
    return 0


if __name__ == "__main__":
    main()