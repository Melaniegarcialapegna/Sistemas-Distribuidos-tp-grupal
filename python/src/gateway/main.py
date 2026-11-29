import os
import logging
import socket
import signal
import multiprocessing
import message_handler
from common import middleware, message_protocol
from common.handshake.server_handshake_performer import ServerHandshakePerformer
from common.heartbeat import ManualHeartbeatSender
from common.persistence import StateManager
from common.utils import get_heartbeat_config
from results_dispatcher.result_dispatcher import ResultsDispatcher
import itertools

SERVER_HOST = os.environ["SERVER_HOST"]
SERVER_PORT = int(os.environ["SERVER_PORT"])

MOM_HOST = os.environ["RABBITMQ_HOST"]
RAW_ARTICLES_QUEUE = os.environ["RAW_ARTICLES_QUEUE"]
RESULTS_QUEUE = os.environ["RESULTS_QUEUE"]

QUERIES_ENV = os.environ.get("QUERIES")
if QUERIES_ENV:
    QUERIES = tuple(int(x.strip()) for x in QUERIES_ENV.split(",") if x.strip())
else:
    QUERIES = (1, 2, 3, 4, 5)

EOFS_EXPECTED = {}
for q in QUERIES:
    nombre_variable = f"Q{q}_EOF_EXPECTED"
    valor = os.environ.get(nombre_variable, "1")
    EOFS_EXPECTED[q] = int(valor)

PERSISTENCE_DIRECTORY = os.environ.get("PERSISTENCE_DIRECTORY", "data/state")
CLIENT_ID_STATE_DIR = os.path.join(PERSISTENCE_DIRECTORY, "client_id")
RESPONSES_STATE_DIR = os.path.join(PERSISTENCE_DIRECTORY, "responses")
REQUESTS_STATE_DIR = os.path.join(PERSISTENCE_DIRECTORY, "requests")
SNAPSHOT_EVERY = int(os.environ.get("SNAPSHOT_EVERY", "1000"))


def _close_socket(sock):
    if not sock:
        return
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except Exception as e:
        logging.debug(f"Error shutting down socket: {e}")
    try:
        sock.close()
    except Exception as e:
        logging.debug(f"Error closing socket: {e}")


def _record_state(state_manager, client_id, event_id, delta, state_cb):
    state_manager.append(client_id, event_id, delta)
    if state_manager.should_snapshot():
        state_manager.create_snapshot(state_cb)


def _recover_max(state_manager, field):
    snapshot, deltas = state_manager.start()
    value = snapshot.get(field, 0) if snapshot else 0
    for delta in deltas:
        value = max(value, delta.get(field, 0))
    return value


def handle_client_request(client_socket, message_handler_inst, lock):
    external = message_protocol.external
    raw_queue = middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, RAW_ARTICLES_QUEUE)

    try:
        message_handler_inst.recover_state()

        while True:
            msg_type, data = external.recv_msg_raw(client_socket)

            logging.info(f"Se recibio un mensaje del cliente {message_handler_inst.client_id}: {msg_type}")

            if msg_type == external.MsgType.ARTICLE_RECORD_BATCH:
                raw_batch = message_handler_inst.serialize_raw_batch(data)
                raw_queue.send(raw_batch)
                message_handler_inst.save_state()
                with lock:
                    external.send_msg(client_socket, external.MsgType.ACK)

            elif msg_type == external.MsgType.END_OF_RECORDS:
                eof_message = message_handler_inst.serialize_eof_message()
                raw_queue.send(eof_message)
                with lock:
                    external.send_msg(client_socket, external.MsgType.ACK)
                break

    except (socket.error, EOFError):
        logging.error(f"The connection with client {message_handler_inst.client_id} was lost")
    except Exception as e:
        logging.error(e)
    finally:
        message_handler_inst.close_state()
        raw_queue.close()


def handle_client_response(client_list):
    responses_state_manager = StateManager(RESPONSES_STATE_DIR, SNAPSHOT_EVERY)
    results_queue = middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, RESULTS_QUEUE)
    dispatcher = ResultsDispatcher(
        client_list,
        EOFS_EXPECTED,
        responses_state_manager,
    )

    def _periodic_flush():
        try:
            dispatcher.flush_pending()
        except Exception as err:
            logging.exception(err)
        finally:
            if results_queue.connection and results_queue.connection.is_open:
                results_queue.connection.call_later(0.5, _periodic_flush)

    def _consume_result(message, ack, nack):
        try:
            dispatcher.handle(message)
        except Exception as e:
            logging.exception(e)
        ack()

    try:
        results_queue.connection.call_later(0.5, _periodic_flush)
        results_queue.start_consuming(_consume_result)
    except Exception as e:
        logging.exception(e)
    finally:
        responses_state_manager.close()
        results_queue.close()


def handle_sigterm(server_socket, client_list, sigterm_received):
    logging.info("Signal received in gateway, shutting down gracefully...")
    sigterm_received.value = 1
    _close_socket(server_socket)

    try:
        for item in list(client_list):
            _close_socket(item[1])
    except Exception as e:
        logging.debug(f"Error closing client sockets in list: {e}")


def main():
    logging.basicConfig(level=logging.INFO)

    client_id_state_manager = StateManager(CLIENT_ID_STATE_DIR, SNAPSHOT_EVERY)
    last_client_id = _recover_max(client_id_state_manager, "last_client_id")
    client_id_generator = itertools.count(last_client_id + 1)

    hb_config = get_heartbeat_config(required=False, require_service_name=True)
    hb_handler = None
    heartbeat_sender = None

    try:
        with multiprocessing.Manager() as manager:
            client_list = manager.list()  # proxy compartido entre procesos
            sigterm_received = manager.Value("c_short", 0)
            with multiprocessing.Pool(processes=os.process_cpu_count()) as processes_pool:
                response_task = processes_pool.apply_async(handle_client_response, (client_list,))

                if hb_config:
                    hb_handler = middleware.RabbitMQHandler(MOM_HOST)
                    heartbeat_sender = ManualHeartbeatSender(
                        middleware_handler=hb_handler,
                        service_name=hb_config.service_name,
                        exchange_name=hb_config.exchange_name,
                        interval=hb_config.interval,
                    )

                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_socket:
                    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                    if hb_config:
                        server_socket.settimeout(hb_config.interval)
                    logging.info("Listening to connections")
                    server_socket.bind((SERVER_HOST, SERVER_PORT))
                    server_socket.listen()
                    signal_handler = lambda signum, frame: handle_sigterm(
                        server_socket, client_list, sigterm_received
                    )
                    signal.signal(signal.SIGTERM, signal_handler)
                    signal.signal(signal.SIGINT, signal_handler)

                    while True:
                        if response_task.ready():
                            try:
                                response_task.get(timeout=0)
                            except Exception:
                                logging.exception("handle_client_response process terminated with exception")
                            else:
                                logging.error("handle_client_response process terminated unexpectedly")
                            return 1
                        if heartbeat_sender is not None:
                            heartbeat_sender.maybe_send()

                        try:
                            client_socket, _ = server_socket.accept()
                        except socket.timeout:
                            if sigterm_received.value != 0:
                                return 0
                            continue
                        except socket.error:
                            if sigterm_received.value == 0:
                                logging.error("The connection with the client was lost")
                                return 1
                            return 0
                        except Exception as e:
                            logging.error(e)
                            return 2

                        try:
                            logging.info("A client has connected")
                            client_id = ServerHandshakePerformer(
                                client_socket, client_id_generator
                            ).perform_handshake()
                            logging.info(f"Handshake completed with client_id: {client_id}")
                        except Exception as e:
                            logging.warning(f"Handshake failed: {e}")
                            _close_socket(client_socket)
                            continue

                        if client_id > last_client_id:
                            last_client_id = client_id
                            _record_state(
                                client_id_state_manager,
                                client_id,
                                client_id,
                                {"last_client_id": last_client_id},
                                lambda: {"last_client_id": last_client_id},
                            )
                        else:
                            for i in range(len(client_list) - 1, -1, -1):
                                if client_list[i][0].client_id == client_id:
                                    old_sock = client_list[i][1]
                                    client_list.pop(i)
                                    _close_socket(old_sock)

                        message_handler_instance = message_handler.MessageHandler(
                            client_id,
                            state_dir=os.path.join(REQUESTS_STATE_DIR, f"client_{client_id}"),
                            snapshot_every=SNAPSHOT_EVERY,
                        )
                        lock = manager.Lock()
                        client_list.append([message_handler_instance, client_socket, lock])
                        processes_pool.apply_async(
                            handle_client_request,
                            (client_socket, message_handler_instance, lock),
                        )
    finally:
        if hb_handler is not None:
            try:
                hb_handler.close()
            except Exception as e:
                logging.debug(f"Error closing heartbeat handler: {e}")
        client_id_state_manager.close()

    return 0


if __name__ == "__main__":
    main()
