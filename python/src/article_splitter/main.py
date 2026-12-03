import logging, os
from common.base_worker import BaseWorker
from common.eof_coordinator.queue_seq_eof_coordinator import QueueSeqEofCoordinator
from common.message_protocol import external

ARTICLE_COLUMNS = ["name", "url", "date_modified", "sections", "image", "abstract", "in_language"]

HOST = os.environ["RABBITMQ_HOST"]
INPUT_QUEUE_NAME = os.environ["INPUT_QUEUE_NAME"]
YEAR_OUTPUT_QUEUE_NAME = os.environ["YEAR_OUTPUT_QUEUE_NAME"]
TOKENIZER_OUTPUT_QUEUE_NAME = os.environ["TOKENIZER_OUTPUT_QUEUE_NAME"]
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", 10))
CONTROL_EXCHANGE_NAME = os.environ["CONTROL_EXCHANGE_NAME"]
CONTROL_ROUTING_KEY = os.environ.get("CONTROL_ROUTING_KEY", "")
REPLICA_ID = os.environ["REPLICA_ID"]
PREVIOUS_STAGE_REPLICAS = int(os.environ.get("PREVIOUS_STAGE_REPLICAS", "1"))
SNAPSHOT_EVERY = int(os.environ.get("SNAPSHOT_EVERY", 1000))
STATE_ROOT = os.environ.get("STATE_ROOT", "data/state")


class ArticleSplitterWorker(BaseWorker):
    def __init__(self, state_dir="auto", snapshot_every=SNAPSHOT_EVERY):
        super().__init__(BATCH_SIZE, HOST)
        # Una carpeta por servicio y replica: asi no se pisan entre nodos que comparten volumen
        if state_dir == "auto":
            state_dir = f"{STATE_ROOT}/article_splitter_{REPLICA_ID}"
        self._create_output_queue(YEAR_OUTPUT_QUEUE_NAME, carries_seq=True)
        self._create_output_queue(TOKENIZER_OUTPUT_QUEUE_NAME, carries_seq=True)
        self.forward_empty_batches = True
        self.eof_coordinator = QueueSeqEofCoordinator(
            replica_id=REPLICA_ID,
            previous_stage_replicas=PREVIOUS_STAGE_REPLICAS,
            on_barrier=self._flush_all,
            publish_control=self._publish_control_message,
            state_dir=state_dir,
            snapshot_every=snapshot_every,
        )
        self._create_queue_input_handler(INPUT_QUEUE_NAME, CONTROL_EXCHANGE_NAME,CONTROL_ROUTING_KEY, REPLICA_ID)

    def process_data(self, client_id, item):
        rows = external.parse_article_records(item[0], ARTICLE_COLUMNS)
        for position, row in enumerate(rows):
            article_id = f"{client_id}:{self._current_batch_id}:{position}"
            date_modified = row["date_modified"]
            year = int(date_modified[:4])

            image = row["image"]
            language = row["in_language"]

            year_list = [
                year,
                row["url"],
                image,
                row["sections"],
                row["name"],
                date_modified,
                language,
            ]
            self.emit(client_id, YEAR_OUTPUT_QUEUE_NAME,year_list)

            tokenizer_list = [
                year,
                row["url"],
                row["abstract"],
                language,
                article_id,
            ]
            self.emit(client_id, TOKENIZER_OUTPUT_QUEUE_NAME,tokenizer_list)


def main(): 
    logging.basicConfig(level=logging.INFO)
    ArticleSplitterWorker().start()
    return 0

if __name__ == "__main__":
    main()