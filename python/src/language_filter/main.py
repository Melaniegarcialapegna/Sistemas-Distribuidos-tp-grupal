import logging
from common.base_worker import BaseWorker
from common.eof_coordinator.queue_seq_eof_coordinator import QueueSeqEofCoordinator
from common.message_protocol.external import Query
from common.utils import get_env, get_worker_info

ENGLISH_LANGUAGE = 'en'
HOST = os.environ.get("RABBITMQ_HOST")
INPUT_EXCHANGE_NAME = os.environ.get("INPUT_EXCHANGE_NAME")
INPUT_ROUTING_KEY_PREFIX = os.environ.get("INPUT_ROUTING_KEY_PREFIX")
Q1_OUTPUT_QUEUE_NAME = os.environ.get("Q1_OUTPUT_QUEUE_NAME")
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", 10))
CONTROL_EXCHANGE_NAME = os.environ.get("CONTROL_EXCHANGE_NAME")
CONTROL_ROUTING_KEY = os.environ.get("CONTROL_ROUTING_KEY", "")
REPLICA_ID = os.environ.get("REPLICA_ID", "default_replica")
PREVIOUS_STAGE_REPLICAS = int(os.environ.get("PREVIOUS_STAGE_REPLICAS", "1"))
SNAPSHOT_EVERY = int(os.environ.get("SNAPSHOT_EVERY", 1000))
STATE_DIR = f"data/state/worker_{REPLICA_ID}"


class LanguageFilterWorker(BaseWorker):
    def __init__(self, batch_size, host, input_exchange_name, input_routing_key_prefix, control_routing_key, control_exchange_name, q1_output_queue_name, replica_id, previous_stage_replicas, state_dir, snapshot_every):
        super().__init__(batch_size, host)
        self._create_output_queue(q1_output_queue_name)
        self.q1_output_queue_name = q1_output_queue_name
        self.eof_coordinator = QueueSeqEofCoordinator(
                replica_id=REPLICA_ID,
                previous_stage_replicas=PREVIOUS_STAGE_REPLICAS,
                on_barrier=self._flush_all,
                publish_control=self._publish_control_message,
                state_dir=state_dir,
                snapshot_every=snapshot_every
            )
        self._create_seq_exchange_input_handler(input_exchange_name, f"{input_routing_key_prefix}_{replica_id}", control_exchange_name, control_routing_key, replica_id)
        self.result_query_id = Query.Q1

    def process_data(self, client_id, message):
        # Base worker llama a este metodo sobre cada articulo dentro del batch
        # message es una lista con los parametros necesarios para esta etapa del articulo
        language, url, date = message
        if language == ENGLISH_LANGUAGE:
            q1_projection = [self.result_query_id, url, date]
            self.emit(client_id, self.q1_output_queue_name, q1_projection)            

def main():
    logging.basicConfig(level=logging.INFO)
    info = get_worker_info(require_input_queue=True)

    language_filter_worker = LanguageFilterWorker(
        BATCH_SIZE, HOST, INPUT_EXCHANGE_NAME, INPUT_ROUTING_KEY_PREFIX, CONTROL_ROUTING_KEY,
        CONTROL_EXCHANGE_NAME, Q1_OUTPUT_QUEUE_NAME, REPLICA_ID, PREVIOUS_STAGE_REPLICAS,
        STATE_DIR, SNAPSHOT_EVERY
        info.batch_size,
        info.service.rabbitmq_host,
        info.input_queue_name,
        info.control.control_routing_key,
        info.control.control_exchange_name,
        get_env("Q1_OUTPUT_QUEUE_NAME"),
        info.service.replica_id,
        info.control.previous_stage_replicas,
    )
    language_filter_worker.start()
    return 0

if __name__ == "__main__":
    main()