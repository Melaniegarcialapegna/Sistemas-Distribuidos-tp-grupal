import logging
import os
from common.base_worker import StatefulWorker
from common.eof_coordinator.queue_eof_coordinator import QueueEofCoordinator
from common.utils import fnv1a_32, get_env, get_worker_info

HOST = os.environ.get("RABBITMQ_HOST")
INPUT_QUEUE_NAME = os.environ.get("INPUT_QUEUE_NAME")
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", 10))
CONTROL_EXCHANGE_NAME = os.environ.get("CONTROL_EXCHANGE_NAME")
CONTROL_ROUTING_KEY = os.environ.get("CONTROL_ROUTING_KEY", "")
SUM_JOIN_EXCHANGE = os.environ.get("SUM_JOIN_EXCHANGE")
SUM_JOIN_AMOUNT = int(os.environ.get("SUM_JOIN_AMOUNT", 1))
REPLICA_ID = os.environ.get("REPLICA_ID", "default_replica")
PREVIOUS_STAGE_REPLICAS = int(os.environ.get("PREVIOUS_STAGE_REPLICAS", "1"))
SUM_JOIN_PREFIX = "sum_join_exchange"
SNAPSHOT_EVERY = int(os.environ.get("SNAPSHOT_EVERY", 1000))
STATE_DIR = f"data/state/sum/worker_{REPLICA_ID}"


class SumWorker(StatefulWorker):
    def __init__(self, batch_size, host, input_queue_name, control_exchange_name,
                 control_routing_key, sum_join_exchange, sum_join_amount,
                 replica_id, previous_stage_replicas, state_dir=STATE_DIR,
                 snapshot_every=SNAPSHOT_EVERY):
        super().__init__(batch_size, host, state_dir, snapshot_every)
        self.totals = {} #{client_id: [total_len, total_abstracts]}
        self._pending_deltas = {}

        self.sum_join_exchange = sum_join_exchange
        self.sum_join_amount = sum_join_amount

        self._create_output_exchange(sum_join_exchange, [f"{SUM_JOIN_PREFIX}_{i}" for i in range(sum_join_amount)])

        self.eof_coordinator = QueueEofCoordinator(
            replica_id=replica_id,
            previous_stage_replicas=previous_stage_replicas,
            on_barrier=self._on_barrier,
            publish_control=self._publish_control_message,
        )

        self._create_queue_input_handler(input_queue_name, control_exchange_name, control_routing_key,replica_id)

    def process_data(self, client_id, message):
        total = self.totals.setdefault(client_id, [0, 0])
        total[0] += message[0] #len of the abstract
        total[1] += 1 # one abstract more
        self._record_batch_delta(client_id, message)

    def _on_barrier(self,client_id):
        if client_id in self.totals:
            total_len, total_abstracts = self.totals.pop(client_id, [0, 0])
            client_id_bytes = client_id.to_bytes((client_id.bit_length() + 7) // 8 or 1, "big")
            routing_key = f"{SUM_JOIN_PREFIX}_{fnv1a_32(client_id_bytes) % self.sum_join_amount}"

            logging.info(f"Client {client_id}: partial sum len={total_len} abstracts={total_abstracts} | to {routing_key}")

            self.emit(client_id, self.sum_join_exchange,[total_len, total_abstracts],routing_keys=[routing_key])
        else:
            logging.info(f"Client {client_id}: this replica dont processed any abstract)")
        self._flush_all(client_id)
        self.update_state(client_id, "done", {"op": "client_done", "client_id": client_id})

    def serialize_state(self):
         return {
             str(client_id): {
                "total_len": entry[0],
                "total_abstracts": entry[1]
            }
            for client_id, entry in self.totals.items()
        }

    def restore_snapshot(self, state):
        self.totals = {
            int(client_id): [
                entry.get("total_len", 0),
                entry.get("total_abstracts", 0),
            ]
            for client_id, entry in state.items()
        }
        self._pending_deltas.clear()

    def apply_delta(self, delta):
        client_id = int(delta["client_id"])
        operation = delta.get("op")
        if operation == "client_done":
            self.totals.pop(client_id, None)
        elif operation == "batch_update":
            totals = self.totals.setdefault(client_id, [0, 0])
            totals[0] += delta["len_delta"]
            totals[1] += delta["abstracts_delta"]

    def build_batch_delta(self, client_id):
        client_delta = self._pending_deltas.pop(client_id, None)
        if client_delta is None:
            return None

        return {
            "op": "batch_update",
            "client_id": client_id,
            "len_delta": client_delta[0],
            "abstracts_delta": client_delta[1],
        }

    def _record_batch_delta(self, client_id, message):
        pending = self._pending_deltas.setdefault(client_id, [0, 0])
        pending[0] += message[0]
        pending[1] += 1

def main():
    logging.basicConfig(level=logging.INFO)
    info = get_worker_info(require_input_queue=True)
    sum_join_exchange = get_env("SUM_JOIN_EXCHANGE")
    sum_join_amount = get_env("SUM_JOIN_AMOUNT", int, default=1)

    sum_worker = SumWorker(
        BATCH_SIZE, HOST, INPUT_QUEUE_NAME, CONTROL_EXCHANGE_NAME,
        CONTROL_ROUTING_KEY, SUM_JOIN_EXCHANGE, SUM_JOIN_AMOUNT,
        REPLICA_ID, PREVIOUS_STAGE_REPLICAS, STATE_DIR, SNAPSHOT_EVERY,
    )

    logging.info(f"Sum replica {info.service.replica_id} started: input={info.input_queue_name} "
                 f"output={sum_join_exchange} x{sum_join_amount} previous_replicas={info.control.previous_stage_replicas}")
    
    sum_worker.start()
    return 0


if __name__ == "__main__":
    main()