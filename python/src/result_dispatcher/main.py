import logging
import os
import signal
import sys

from common import middleware
from common.message_protocol.internal import TLVSerializer
from common.message_protocol.msgtype import DataMessageType
from result_dispatcher import ResultDispatcher
from common import utils
from common.heartbeat.heartbeat_sender import HeartbeatSender

HOST = os.environ["RABBITMQ_HOST"]
RESULTS_EXCHANGE_NAME = os.environ["RESULTS_EXCHANGE_NAME"]
RESULTS_ROUTING_KEY_PREFIX = os.environ.get("RESULTS_ROUTING_KEY_PREFIX", "result_dispatcher")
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
        self.input_handler = None
        self._stopping = False
        self.heartbeat_sender = None
        signal.signal(signal.SIGTERM, self._on_signal)
        signal.signal(signal.SIGINT, self._on_signal)

    def setup(self):
        self.input_handler = middleware.RabbitMQHandler(HOST)
        self.input_handler.subscribe_to_exchange(
            RESULTS_EXCHANGE_NAME, [f"{RESULTS_ROUTING_KEY_PREFIX}_{DISPATCHER_INDEX}"], callback=self._on_message,
            queue_name=f"{RESULTS_EXCHANGE_NAME}_{DISPATCHER_INDEX}",
        )

    def _publish(self, client_id, raw, final, key):
        # payload = [bytes ya en el formato del cliente, 1 si es el ultimo QUERY_DONE del cliente (TLV no tiene bool),
        #            id del mensaje: el gateway lo usa para descartar reenvios]
        message = DataMessageType([raw, int(final), key], client_id)
        self.output_handler.send(CLIENT_RESPONSES_QUEUE, TLVSerializer.serialize_message(message))

    def _on_message(self, message, ack, nack):
        try:
            self.dispatcher.handle(message)
            ack()
        except Exception as e:
            logging.exception(f"Error while dispatching results: {e}")
            nack()

    def _start_heartbeat(self):
        hb_config = utils.get_heartbeat_config(required=False, require_service_name=True)
        if not hb_config:
            return

        self.heartbeat_sender = HeartbeatSender(
            targets=hb_config.targets,
            service_name=hb_config.service_name,
            interval=hb_config.interval,
            middleware_handler=self.input_handler,
            log_intervals=hb_config.log_intervals,
        )
        self.heartbeat_sender.start()
        logging.info(
            f"[{hb_config.service_name}] HeartbeatSender started via UDP to "
            f"{hb_config.targets} (interval={hb_config.interval}s)"
        )
    

    def start(self):
        try:
            self._start_heartbeat()
            self.dispatcher.recover()
            if not self._stopping:
                if self.input_handler is None:
                    self.setup()
                logging.info(f"result_dispatcher {DISPATCHER_INDEX} dueño de los clientes con client_replica_index(client_id, D) == {DISPATCHER_INDEX}")
                self.input_handler.start_consuming()
        except Exception as e:
            if not self._stopping:
                logging.exception(f"Error while consuming results: {e}")
        finally:
            self.stop()

    def stop(self):
        self.dispatcher.close()
        if self.heartbeat_sender is not None:
            try:
                self.heartbeat_sender.stop()
            except Exception as e:
                logging.debug(f"Error while stopping heartbeat sender: {e}")
            finally:
                self.heartbeat_sender = None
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
        try:
            self.input_handler.stop_consuming()
        except Exception as e:
            logging.debug(f"Error while stopping consuming on signal: {e}")
            self.stop()
            sys.exit(0)


def main():
    logging.basicConfig(level=logging.INFO)
    ResultDispatcherService().start()
    return 0


if __name__ == "__main__":
    main()