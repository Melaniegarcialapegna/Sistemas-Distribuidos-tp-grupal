import logging
import os
from common.base_worker import StatefulWorker
from common.eof_coordinator.exchange_eof_coordinator import ExchangeEofCoordinator
from common.utils import get_env, get_worker_info

HOST = os.environ.get("RABBITMQ_HOST")
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", 10))
SUM_JOIN_EXCHANGE = os.environ.get("SUM_JOIN_EXCHANGE")
AVERAGE_EXCHANGE = os.environ.get("AVERAGE_EXCHANGE")
AVERAGE_FILTER_AMOUNT = int(os.environ.get("AVERAGE_FILTER_AMOUNT", 1))
REPLICA_ID = os.environ.get("REPLICA_ID", "default_replica")
PREVIOUS_STAGE_REPLICAS = int(os.environ.get("PREVIOUS_STAGE_REPLICAS", "1"))
SUM_JOIN_KEY_PREFIX = "sum_join_exchange"
AVERAGE_KEY_PREFIX = "average_exchange"
SNAPSHOT_EVERY = int(os.environ.get("SNAPSHOT_EVERY", 1000))
STATE_DIR = f"data/state/sum_join/worker_{REPLICA_ID}"

class SumJoinWorker(StatefulWorker):
    def __init__(
        self, batch_size, host, sum_join_exchange, average_exchange,
        average_filter_amount, replica_id, previous_stage_replicas,
        state_dir, snapshot_every,
    ):
        super().__init__(batch_size, host, state_dir, snapshot_every)
        self.totals = {} #{client_id: [total_len, total_abstracts]}
        self.seen_replicas = {} #{client_id: set(replica_id)}
        self._pending_deltas = {}  # {client_id: [len_inc, abstracts_inc]}
        self.average_exchange = average_exchange
        self.average_routing_keys = [f"{AVERAGE_KEY_PREFIX}_{i}" for i in range(average_filter_amount)]
        self._create_output_exchange(average_exchange, self.average_routing_keys)

        self.eof_coordinator = ExchangeEofCoordinator(
            replica_id=replica_id,
            previous_stage_replicas=previous_stage_replicas,
            on_barrier=self._on_barrier,
            state_dir=state_dir,
            snapshot_every=snapshot_every,
        )

        self._sum_join_exchange = sum_join_exchange
        self._input_routing_keys = [f"{SUM_JOIN_KEY_PREFIX}_{replica_id}"]
        self.replica_id = replica_id

    def setup(self):
        self._create_exchange_input_handler(
            self._sum_join_exchange, self._input_routing_keys, self.replica_id
        )

    def process_data(self, client_id, message):
        partial_len, partial_abstracts, replica_id = message
        replica_id = str(replica_id)
        if self._already_processed(client_id, replica_id): return
        total = self.totals.setdefault(client_id, [0, 0])
        total[0] += partial_len
        total[1] += partial_abstracts
        seen_replicas = self.seen_replicas.setdefault(client_id, set())
        seen_replicas.add(replica_id)
        self._record_batch_delta(client_id, partial_len, partial_abstracts, replica_id)

    def cleanup_client(self, client_id):
        self.totals.pop(client_id, None)
        self.seen_replicas.pop(client_id, None)
        self._pending_deltas.pop(client_id, None)
        super().cleanup_client(client_id)
        self.update_state(client_id, "done", {"op": "client_done", "client_id": client_id})

    def _on_barrier(self,client_id):
        if client_id in self.totals:
            total_len, total_abstracts = self.totals.pop(client_id)
            logging.info(f"Client {client_id}: totals len={total_len} "
                         f"abstracts={total_abstracts}")

            for routing_key in self.average_routing_keys:
                self.emit(client_id, self.average_exchange,[total_len, total_abstracts],routing_keys=[routing_key])
        else:
            logging.info(f"Client {client_id}: no partial sums on this replica")
        self.seen_replicas.pop(client_id, None)
        self._flush_all(client_id)
        self.update_state(client_id, "done", {"op": "client_done", "client_id": client_id})

    def serialize_state(self):
        client_ids = set(self.totals) | set(self.seen_replicas)
        return {
            str(client_id): {
                "total_len": self.totals.get(client_id, [0, 0])[0],
                "total_abstracts": self.totals.get(client_id, [0, 0])[1],
                "seen_replicas": sorted(self.seen_replicas.get(client_id, set())),
            }
            for client_id in client_ids
        }

    def restore_snapshot(self, state):
        self.totals = {}
        self.seen_replicas = {}
        for client_id, entry in state.items():
            client_id = int(client_id)
            self.totals[client_id] = [
                entry.get("total_len", 0),
                entry.get("total_abstracts", 0),
            ]
            self.seen_replicas[client_id] = {
                str(replica_id) for replica_id in entry.get("seen_replicas", set())
            }
        self._pending_deltas.clear()

    def apply_delta(self, delta):
        client_id = int(delta["client_id"])
        operation = delta.get("op")
        if operation == "client_done":
            self.totals.pop(client_id, None)
            self.seen_replicas.pop(client_id, None)
            self._pending_deltas.pop(client_id, None)
        elif operation == "batch_update":
            totals = self.totals.setdefault(client_id, [0, 0])
            totals[0] += delta["len_delta"]
            totals[1] += delta["abstracts_delta"]
            seen_replicas = self.seen_replicas.setdefault(client_id, set())
            replicas = {
                str(replica_id)
                for replica_id in delta.get("replicas", [])
            }
            seen_replicas.update(replicas)

    def build_batch_delta(self, client_id):
        client_delta = self._pending_deltas.pop(client_id, None)
        if client_delta is None:
            client_delta = {"len_delta": 0, "abstracts_delta": 0, "replicas": set()}

        return {
            "op": "batch_update",
            "client_id": client_id,
            "len_delta": client_delta["len_delta"],
            "abstracts_delta": client_delta["abstracts_delta"],
            "replicas": sorted(client_delta["replicas"]),
        }

    def batch_dedup_key(self, batch_message):
        return str(batch_message.payload[0][-1])

    def _record_batch_delta(self, client_id, len_abstract, abstracts_inc, replica_id):
        pending = self._pending_deltas.setdefault(
            client_id, {"len_delta": 0, "abstracts_delta": 0, "replicas": set()}
        )
        pending["len_delta"] += len_abstract
        pending["abstracts_delta"] += abstracts_inc
        pending["replicas"].add(str(replica_id))

    def _already_processed(self, client_id, replica_id):
        return str(replica_id) in self.seen_replicas.get(client_id, set())


def main():
    logging.basicConfig(level=logging.INFO)
    info = get_worker_info()
    sum_join_exchange = get_env("SUM_JOIN_EXCHANGE")
    average_exchange = get_env("AVERAGE_EXCHANGE")
    average_filter_amount = get_env("AVERAGE_FILTER_AMOUNT", int, default=1)

    worker = SumJoinWorker(
        BATCH_SIZE, HOST, SUM_JOIN_EXCHANGE, AVERAGE_EXCHANGE,
        AVERAGE_FILTER_AMOUNT, REPLICA_ID, PREVIOUS_STAGE_REPLICAS, 
        STATE_DIR, SNAPSHOT_EVERY,
    )
    logging.info(f"SumJoin replica {info.service.replica_id} started: "
                 f"listening {sum_join_exchange}/{SUM_JOIN_KEY_PREFIX}_{info.service.replica_id}, "
                 f"broadcasting to {average_filter_amount} Average filters via {average_exchange}")
    worker.start()
    return 0


if __name__ == "__main__":
    main()