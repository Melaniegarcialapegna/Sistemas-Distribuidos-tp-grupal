import logging
import os
import signal
import sys

from common import middleware
from common.base_worker.base_worker import partition_queue_name
from common.message_protocol.client_response import encode_client_response
from result_dispatcher import ResultDispatcher

HOST = os.environ["RABBITMQ_HOST"]
RESULTS_EXCHANGE_NAME = os.environ["RESULTS_EXCHANGE_NAME"]
CLIENT_RESPONSES_QUEUE = os.environ["CLIENT_RESPONSES_QUEUE"]
REPLICA_ID = os.environ.get("REPLICA_ID", "0")
DISPATCHER_INDEX = int(os.environ.get("DISPATCHER_INDEX", REPLICA_ID))  
QUERIES = [int(q) for q in os.environ.get("QUERIES", "1,2,3,4,5").split(",") if q.strip()]
EXPECTED_EOFS = {q: int(os.environ.get(f"Q{q}_EOF_EXPECTED", "1")) for q in QUERIES}
DEDUP_QUERIES = [int(q) for q in os.environ.get("DEDUP_QUERIES", "1,2").split(",") if q.strip()]
STATE_DIR = os.environ.get("STATE_DIR")
SNAPSHOT_EVERY = int(os.environ.get("SNAPSHOT_EVERY", "500"))


class ResultDispatcherService:
    def __init__(self):
        self.output_handler = middleware.RabbitMQHandler(HOST)
        self.output_handler.declare_queue(CLIENT_RESPONSES_QUEUE)

        # Cada instancia escribe en su propio subdirectorio (no se pisan aunque compartan el volumen)
        state_dir = os.path.join(STATE_DIR, f"result_dispatcher_{DISPATCHER_INDEX}") if STATE_DIR else None
        self.dispatcher = ResultDispatcher(EXPECTED_EOFS, self._publish, DEDUP_QUERIES, state_dir, SNAPSHOT_EVERY)
        self.input_handler = middleware.RabbitMQHandler(HOST)
        self.input_handler.subscribe_to_exchange(
            RESULTS_EXCHANGE_NAME, [str(DISPATCHER_INDEX)], callback=self._on_message,
            queue_name=partition_queue_name(RESULTS_EXCHANGE_NAME, DISPATCHER_INDEX),
        )
        self._stopping = False
        signal.signal(signal.SIGTERM, self._on_signal)
        signal.signal(signal.SIGINT, self._on_signal)

    def _publish(self, client_id, raw, final):
        self.output_handler.send(CLIENT_RESPONSES_QUEUE, encode_client_response(client_id, raw, final))

    def _on_message(self, message, ack, nack):
        try:
            self.dispatcher.handle(message)
            ack()
        except Exception as e:
            logging.exception(f"Error while dispatching results: {e}")
            nack()

    def start(self):
        try:
            self.dispatcher.recover()
            logging.info(f"result_dispatcher {DISPATCHER_INDEX} consumiendo clientes con client_id % D == {DISPATCHER_INDEX}")
            self.input_handler.start_consuming()
        except Exception as e:
            if not self._stopping:
                logging.exception(f"Error while consuming results: {e}")
        finally:
            self.stop()

    def stop(self):
        self.dispatcher.close()
        for handler in (self.input_handler, self.output_handler):
            try:
                handler.close()
            except Exception as e:
                logging.debug(f"Error while closing handler: {e}")

    def _on_signal(self, signum, frame):
        if self._stopping:
            return
        self._stopping = True
        logging.info(f"Received signal {signum}, stopping result_dispatcher...")
        self.stop()
        sys.exit(0)


def main():
    logging.basicConfig(level=logging.INFO)
    ResultDispatcherService().start()
    return 0


if __name__ == "__main__":
    main()