import logging
import os
from common.base_worker import StatefulWorker
from common.eof_coordinator.exchange_eof_coordinator import ExchangeEofCoordinator
from common.utils import fnv1a_32, get_env, get_worker_info

REPLICA_ID = os.environ.get("REPLICA_ID", "default_replica")
SUM_JOIN_PREFIX = "sum_join_exchange"
SNAPSHOT_EVERY = int(os.environ.get("SNAPSHOT_EVERY", 1000))
STATE_DIR = f"data/state/sum/worker_{REPLICA_ID}"


class SumWorker(StatefulWorker):
    def __init__(self, batch_size, host, input_exchange_name, input_exchange_prefix,
                 sum_join_exchange, sum_join_amount,
                 replica_id, previous_stage_replicas, state_dir=STATE_DIR,
                 snapshot_every=SNAPSHOT_EVERY):
        super().__init__(batch_size, host, state_dir, snapshot_every)
        self.totals = {} #{client_id: [total_len, total_abstracts]}
        self.seen_articles = {} # {client_id: set(article_ids)}
        self._pending_deltas = {}

        self.sum_join_exchange = sum_join_exchange
        self.sum_join_amount = sum_join_amount
        self.replica_id = replica_id

        self._create_output_exchange(sum_join_exchange, [f"{SUM_JOIN_PREFIX}_{i}" for i in range(sum_join_amount)])

        self.eof_coordinator = ExchangeEofCoordinator(
            replica_id=replica_id,
            previous_stage_replicas=previous_stage_replicas,
            on_barrier=self._on_barrier,
            state_dir=state_dir,
            snapshot_every=snapshot_every,
        )

        self._input_exchange_name = input_exchange_name
        self._input_routing_keys = [f"{input_exchange_prefix}_{replica_id}"]

    def setup(self):
        self._create_exchange_input_handler(
            self._input_exchange_name, self._input_routing_keys, self.replica_id
        )

    def process_data(self, client_id, message):
        len_abstract, article_id = message
        article_id = str(article_id)
        if self._already_processed(client_id, article_id): return
        total = self.totals.setdefault(client_id, [0, 0])
        total[0] += len_abstract
        total[1] += 1 # one abstract more
        seen_articles = self.seen_articles.setdefault(client_id, set())
        seen_articles.add(article_id)
        self._record_batch_delta(client_id, len_abstract, article_id)

    def cleanup_client(self, client_id):
        self.totals.pop(client_id, None)
        self.seen_articles.pop(client_id, None)
        self._pending_deltas.pop(client_id, None)
        super().cleanup_client(client_id)
        self.update_state(client_id, "done", {"op": "client_done", "client_id": client_id})

    def _on_barrier(self,client_id):
        if client_id in self.totals:
            total_len, total_abstracts = self.totals.pop(client_id, [0, 0])
            client_id_bytes = client_id.to_bytes((client_id.bit_length() + 7) // 8 or 1, "big")
            routing_key = f"{SUM_JOIN_PREFIX}_{fnv1a_32(client_id_bytes) % self.sum_join_amount}"

            logging.info(f"Client {client_id}: partial sum len={total_len} abstracts={total_abstracts} | to {routing_key}")

            self.emit(client_id, self.sum_join_exchange,[total_len, total_abstracts, self.replica_id],routing_keys=[routing_key])
        else:
            logging.info(f"Client {client_id}: this replica has not processed any abstract)")
        self.seen_articles.pop(client_id, None)
        self._flush_all(client_id)
        self.update_state(client_id, "done", {"op": "client_done", "client_id": client_id})

    def serialize_state(self):
        client_ids = set(self.totals) | set(self.seen_articles)
        return {
            str(client_id): {
                "total_len": self.totals.get(client_id, [0, 0])[0],
                "total_abstracts": self.totals.get(client_id, [0, 0])[1],
                "seen_articles": sorted(self.seen_articles.get(client_id, set())),
            }
            for client_id in client_ids
        }

    def restore_snapshot(self, state):
        self.totals = {}
        self.seen_articles = {}
        for client_id, entry in state.items():
            client_id = int(client_id)
            self.totals[client_id] = [
                entry.get("total_len", 0),
                entry.get("total_abstracts", 0),
            ]
            self.seen_articles[client_id] = {
                str(article_id) for article_id in entry.get("seen_articles", set())
            }
        self._pending_deltas.clear()

    def apply_delta(self, delta):
        client_id = int(delta["client_id"])
        operation = delta.get("op")
        if operation == "client_done":
            self.totals.pop(client_id, None)
            self.seen_articles.pop(client_id, None)
            self._pending_deltas.pop(client_id, None)
        elif operation == "batch_update":
            totals = self.totals.setdefault(client_id, [0, 0])
            totals[0] += delta["len_delta"]
            totals[1] += delta["abstracts_delta"]
            seen_articles = self.seen_articles.setdefault(client_id, set())
            articles = {
                str(article_id)
                for article_id in delta.get("articles", set())
            }
            seen_articles.update(articles)

    def build_batch_delta(self, client_id):
        client_delta = self._pending_deltas.pop(client_id, None)
        if client_delta is None:
            client_delta = {"len_delta": 0, "abstracts_delta": 0, "articles": set()}

        return {
            "op": "batch_update",
            "client_id": client_id,
            "len_delta": client_delta["len_delta"],
            "abstracts_delta": client_delta["abstracts_delta"],
            "articles": sorted(client_delta["articles"]),
        }

    def _record_batch_delta(self, client_id, len_abstract, article_id):
        pending = self._pending_deltas.setdefault(
            client_id, {"len_delta": 0, "abstracts_delta": 0, "articles": set()}
        )
        pending["len_delta"] += len_abstract
        pending["abstracts_delta"] += 1
        pending["articles"].add(str(article_id))

    def _already_processed(self, client_id, article_id):
        return str(article_id) in self.seen_articles.get(client_id, set())

def main():
    logging.basicConfig(level=logging.INFO)
    info = get_worker_info()
    input_exchange_name = get_env("INPUT_EXCHANGE_NAME")
    input_exchange_prefix = get_env("INPUT_EXCHANGE_PREFIX")
    sum_join_exchange = get_env("SUM_JOIN_EXCHANGE")
    sum_join_amount = get_env("SUM_JOIN_AMOUNT", int, default=1)

    sum_worker = SumWorker(
        info.batch_size,
        info.service.rabbitmq_host,
        input_exchange_name,
        input_exchange_prefix,
        sum_join_exchange,
        sum_join_amount,
        info.service.replica_id,
        info.control.previous_stage_replicas,
        STATE_DIR,
        SNAPSHOT_EVERY,
    )

    logging.info(f"Sum replica {info.service.replica_id} started: "
                 f"input={input_exchange_name}/{input_exchange_prefix}_{info.service.replica_id} "
                 f"output={sum_join_exchange} x{sum_join_amount} previous_replicas={info.control.previous_stage_replicas}")
    
    sum_worker.start()
    return 0


if __name__ == "__main__":
    main()