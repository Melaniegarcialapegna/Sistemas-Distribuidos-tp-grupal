import os
import logging
import socket
import signal
import multiprocessing
import threading
import message_handler
from common import middleware, message_protocol
from common.handshake.server_handshake_performer import ServerHandshakePerformer
from common.heartbeat import HeartbeatSender
from common.persistence import StateManager
from common.utils import get_heartbeat_config
from response_forwarder import ResponseForwarder
import itertools

SERVER_HOST = os.environ["SERVER_HOST"]
SERVER_PORT = int(os.environ["SERVER_PORT"])

MOM_HOST = os.environ["RABBITMQ_HOST"]
RAW_ARTICLES_QUEUE = os.environ["RAW_ARTICLES_QUEUE"]
CLIENT_RESPONSES_QUEUE = os.environ["CLIENT_RESPONSES_QUEUE"]

PERSISTENCE_DIRECTORY = os.environ.get("PERSISTENCE_DIRECTORY", "data/state")
CLIENT_ID_STATE_DIR = os.path.join(PERSISTENCE_DIRECTORY, "client_id")
REQUESTS_STATE_DIR = os.path.join(PERSISTENCE_DIRECTORY, "requests")
RESPONSES_STATE_DIR = os.path.join(PERSISTENCE_DIRECTORY, "responses")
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


def handle_client_request(client_socket, message_handler_inst, lock, sigterm_received, finished_clients):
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
                # break dejamos al hilo bloqueado hasta que el cliente se desconecte, esto permite detectar desconexiones post EOF

    except (socket.error, EOFError):
        # si el cliente se desconecta avisamos que se desconecto, si recibimos alguna señal no lo hacemos porque ya estamos cerrando todo
        finished = finished_clients.get(message_handler_inst.client_id, False)
        if sigterm_received is not None and sigterm_received.value == 0 and not finished:
            logging.error(f"The connection with client {message_handler_inst.client_id} was lost")
            # ver si hace falta guardar el estado, creo que no porque el cliente no va a poder reconectarse
            # entonces nunca se va a volver a levantar su estado y por ende no tiene sentido guardarlo (CREO)
            finished_clients.pop(message_handler_inst.client_id, None)
            raw_queue.send(message_handler_inst.serialize_disconnect_message())
    except Exception as e:
        logging.error(e)
    finally:
        message_handler_inst.close_state()
        raw_queue.close()
        finished_clients.pop(message_handler_inst.client_id, None)


def handle_client_response(client_list, reconnect_queue, finished_clients):
    responses_queue = middleware.MessageMiddlewareQueueRabbitMQ(MOM_HOST, CLIENT_RESPONSES_QUEUE)
    forwarder = ResponseForwarder(client_list, finished_clients, RESPONSES_STATE_DIR, SNAPSHOT_EVERY)
    stopping = False

    def _stop_handler(signum, frame):
        nonlocal stopping
        if stopping:
            return
        stopping = True
        # Evitamos logging o IPC con Manager dentro del signal handler para prevenir deadlocks
        try:
            responses_queue.request_stop_consuming()
        except Exception:
            pass

    signal.signal(signal.SIGTERM, _stop_handler)
    signal.signal(signal.SIGINT, _stop_handler)

    def _listen_reconnects():
        nonlocal stopping
        while not stopping:
            try:
                client_id = reconnect_queue.get()
            except (EOFError, BrokenPipeError, OSError):
                break
            if client_id is None or stopping:
                stopping = True
                # Despierta start_consuming desde este hilo auxiliar usando add_callback_threadsafe
                try:
                    responses_queue.request_stop_consuming()
                except Exception as e:
                    logging.debug(f"Error stopping response consumer: {e}")
                break
            try:
                responses_queue.schedule_callback(lambda cid=client_id: forwarder.flush_client(cid))
            except Exception as e:
                logging.debug(f"Error scheduling flush for client {client_id}: {e}")

    listener_thread = threading.Thread(target=_listen_reconnects, daemon=True)
    listener_thread.start()

    def _forward_response(message, ack, nack):
        try:
            forwarder.forward(message)
        except Exception as e:
            logging.exception(e)
        ack()

    try:
        if not stopping:
            responses_queue.start_consuming(_forward_response)
    except Exception as e:
        if not stopping:
            logging.exception(e)
    finally:
        stopping = True
        try:
            reconnect_queue.put(None)
        except Exception:
            pass
        listener_thread.join(timeout=2.0)
        forwarder.close()
        responses_queue.close()
        logging.info("Gateway response handler stopped cleanly.")


def handle_sigterm(server_socket, stop_event):
    # Solo memoria local y cierre del socket servidor; el IPC con Manager se hace fuera del signal handler
    stop_event.set()
    _close_socket(server_socket)


def _check_response_task(response_task, response_failed, server_socket):
    if not response_task.ready():
        return True
    try:
        response_task.get(timeout=0)
    except Exception:
        logging.exception("handle_client_response process terminated with exception")
    else:
        logging.error("handle_client_response process terminated unexpectedly")
    response_failed.set()
    _close_socket(server_socket)
    return False


def main():
    logging.basicConfig(level=logging.INFO)

    client_id_state_manager = StateManager(CLIENT_ID_STATE_DIR, SNAPSHOT_EVERY)
    last_client_id = _recover_max(client_id_state_manager, "last_client_id")
    client_id_generator = itertools.count(last_client_id + 1)

    hb_config = get_heartbeat_config(required=False, require_service_name=True)
    heartbeat_sender = None

    try:
        with multiprocessing.Manager() as manager:
            client_list = manager.list()  # proxy compartido entre procesos
            reconnect_queue = manager.Queue()
            sigterm_received = manager.Value("c_short", 0)
            finished_clients = manager.dict()
            with multiprocessing.Pool(processes=os.process_cpu_count()) as processes_pool:
                response_task = processes_pool.apply_async(
                    handle_client_response, (client_list, reconnect_queue, finished_clients)
                )

                stop_event = threading.Event()
                response_failed = threading.Event()
                try:
                    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_socket:
                        server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                        logging.info("Listening to connections")
                        server_socket.bind((SERVER_HOST, SERVER_PORT))
                        server_socket.listen()
                        signal_handler = lambda signum, frame: handle_sigterm(
                            server_socket, stop_event
                        )
                        signal.signal(signal.SIGTERM, signal_handler)
                        signal.signal(signal.SIGINT, signal_handler)

                        if hb_config:
                            heartbeat_sender = HeartbeatSender(
                                targets=hb_config.targets,
                                service_name=hb_config.service_name,
                                interval=hb_config.interval,
                                log_intervals=hb_config.log_intervals,
                                should_send=lambda: _check_response_task(
                                    response_task, response_failed, server_socket
                                ),
                            )
                            heartbeat_sender.start()

                        while True:
                            if stop_event.is_set():
                                return 0
                            if response_failed.is_set():
                                return 1
                            if hb_config is None and response_task.ready():
                                _check_response_task(response_task, response_failed, server_socket)
                                return 1

                            try:
                                client_socket, _ = server_socket.accept()
                            except socket.error:
                                if response_failed.is_set():
                                    return 1
                                if not stop_event.is_set():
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
                            reconnect_queue.put(client_id)
                            processes_pool.apply_async(
                                handle_client_request,
                                (client_socket, message_handler_instance, lock, sigterm_received, finished_clients),
                            )
                finally:
                    if stop_event.is_set():
                        logging.info("Signal received in gateway, shutting down gracefully...")
                        # Marcamos sigterm_received antes de cerrar sockets para no disparar falsos DISCONNECT
                        sigterm_received.value = 1
                        try:
                            for item in list(client_list):
                                _close_socket(item[1])
                        except Exception as e:
                            logging.debug(f"Error closing client sockets in list: {e}")
                    try:
                        reconnect_queue.put(None)
                    except Exception:
                        pass
                    # Esperamos brevemente a que handle_client_response cierre su WAL y RabbitMQ antes de Pool.terminate()
                    try:
                        response_task.wait(timeout=3.0)
                    except Exception:
                        pass
    finally:
        if heartbeat_sender is not None:
            try:
                heartbeat_sender.stop()
            except Exception as e:
                logging.debug(f"Error stopping heartbeat sender: {e}")
        client_id_state_manager.close()

    return 0


if __name__ == "__main__":
    main()