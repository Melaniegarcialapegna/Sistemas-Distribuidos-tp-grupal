import logging
import time
import urllib.error
import urllib.request
from common.base_worker import BaseWorker
from common.eof_coordinator.queue_seq_eof_coordinator import QueueSeqEofCoordinator
from common.message_protocol.external import Query
from common.utils import get_env, get_worker_info

USER_AGENT = "TP-Distribuidos-FIUBA/1.0 (https://fi.uba.ar; pgillen@fi.uba.ar)"
MAX_RETRIES = 1
DEFAULT_BACKOFF = 1.0
MAX_WAIT_TIME = 2.0

HOST = os.environ.get("RABBITMQ_HOST")
INPUT_EXCHANGE_NAME = os.environ.get("INPUT_EXCHANGE_NAME")
INPUT_ROUTING_KEY_PREFIX = os.environ.get("INPUT_ROUTING_KEY_PREFIX")
Q2_OUTPUT_QUEUE_NAME = os.environ.get("Q2_OUTPUT_QUEUE_NAME")
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", 10))
CONTROL_EXCHANGE_NAME = os.environ.get("CONTROL_EXCHANGE_NAME")
CONTROL_ROUTING_KEY = os.environ.get("CONTROL_ROUTING_KEY", "")
REPLICA_ID = os.environ.get("REPLICA_ID", "default_replica")
PREVIOUS_STAGE_REPLICAS = int(os.environ.get("PREVIOUS_STAGE_REPLICAS", "1"))
SNAPSHOT_EVERY = int(os.environ.get("SNAPSHOT_EVERY", 1000))
STATE_DIR = f"data/state/worker_{REPLICA_ID}"

class ImageDownloaderWorker(BaseWorker):
    def __init__(self, batch_size, host, input_exchange_name, input_routing_key_prefix, control_routing_key, control_exchange_name, q2_output_queue_name, replica_id, previous_stage_replicas, state_dir, snapshot_every):
        super().__init__(batch_size, host)
        self._create_output_queue(q2_output_queue_name)
        self.q2_output_queue_name = q2_output_queue_name
        self.eof_coordinator = QueueSeqEofCoordinator(
                replica_id=REPLICA_ID,
                previous_stage_replicas=PREVIOUS_STAGE_REPLICAS,
                on_barrier=self._flush_all,
                publish_control=self._publish_control_message,
                state_dir=state_dir,
                snapshot_every=snapshot_every
            )
        self._create_seq_exchange_input_handler(input_exchange_name, f"{input_routing_key_prefix}_{replica_id}", control_exchange_name, control_routing_key, replica_id)
        self.result_query_id = Query.Q2

    def process_data(self, client_id, message):
        # Base worker llama a este metodo sobre cada articulo dentro del batch
        # message es una lista con los parametros necesarios para esta etapa del articulo
        name, url, img_url = message
        img_bytes = self._download_image_bytes(img_url)

        if img_bytes is None:
            img_bytes = b""

        q2_projection = [self.result_query_id, name, url, img_bytes]
        self.emit(client_id, self.q2_output_queue_name, q2_projection)

    def _download_image_bytes(self, img_url, max_retries=MAX_RETRIES):
        if not img_url:
            return None

        headers = {
            "User-Agent": USER_AGENT,
        }

        req = urllib.request.Request(img_url, headers=headers)

        for attempt in range(max_retries + 1):
            try:
                with urllib.request.urlopen(req, timeout=10) as response:
                    return response.read()
            except urllib.error.HTTPError as e:
                if e.code == 429 and attempt < max_retries:
                    retry_after = e.headers.get("Retry-After")
                    try:
                        wait = float(retry_after) if retry_after else DEFAULT_BACKOFF * (2 ** attempt)
                    except (ValueError, TypeError):
                        wait = DEFAULT_BACKOFF * (2 ** attempt)
                    wait = min(wait, MAX_WAIT_TIME)
                    logging.warning(f"HTTP 429 al descargar {img_url}. Reintentando en {wait:.1f}s (intento {attempt + 1}/{max_retries})...")
                    time.sleep(wait)
                    continue
                logging.error(f"Error downloading the image {e} ({img_url})")
                return None
            except Exception as e:
                if attempt < max_retries:
                    time.sleep(DEFAULT_BACKOFF)
                    continue
                logging.error(f"Error downloading the image {e} ({img_url})")
                return None

        return None

def main():
    logging.basicConfig(level=logging.INFO)
    info = get_worker_info(require_input_queue=True)

    image_downloader_worker = ImageDownloaderWorker(
        BATCH_SIZE, HOST, INPUT_EXCHANGE_NAME, INPUT_ROUTING_KEY_PREFIX, CONTROL_ROUTING_KEY,
        CONTROL_EXCHANGE_NAME, Q2_OUTPUT_QUEUE_NAME, REPLICA_ID, PREVIOUS_STAGE_REPLICAS,
        STATE_DIR, SNAPSHOT_EVERY
        info.batch_size,
        info.service.rabbitmq_host,
        info.input_queue_name,
        info.control.control_routing_key,
        info.control.control_exchange_name,
        get_env("Q2_OUTPUT_QUEUE_NAME"),
        info.service.replica_id,
        info.control.previous_stage_replicas,
    )
    image_downloader_worker.start()
    return 0

if __name__ == "__main__":
    main()