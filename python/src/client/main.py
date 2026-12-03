import csv
import glob
import os
import logging
import socket
import signal
import sys
import threading
import time
import queue
from pyarrow.parquet import ParquetFile
from common import message_protocol
from common.handshake.client_handshake_performer import ClientHandshakePerformer

INPUT_FILE = os.environ["INPUT_FILE"]
SERVER_HOST = os.environ["SERVER_HOST"]
SERVER_PORT = int(os.environ["SERVER_PORT"])
OUTPUT_DIR = os.environ["OUTPUT_DIR"]
ROW_BATCH_SIZE = int(os.environ.get("ROW_BATCH_SIZE", 1000))
QUERIES_ENV = os.environ.get("QUERIES")
if QUERIES_ENV:
    _query_map = {
        1: message_protocol.external.Query.Q1,
        2: message_protocol.external.Query.Q2,
        3: message_protocol.external.Query.Q3,
        4: message_protocol.external.Query.Q4,
        5: message_protocol.external.Query.Q5,
    }
    EXPECTED_QUERIES = {_query_map[int(q.strip())] for q in QUERIES_ENV.split(",") if q.strip()}
else:
    EXPECTED_QUERIES = {
        message_protocol.external.Query.Q1,
        message_protocol.external.Query.Q2,
        message_protocol.external.Query.Q3,
        message_protocol.external.Query.Q4,
        message_protocol.external.Query.Q5,
    }

class Client:

    def __init__(self):
        self.closed = False
        self.server_socket = None
        self.client_id = None
        self.reconnect_lock = threading.Lock()
        self._prev_sigterm_handler = signal.signal(signal.SIGTERM, self.handle_sigterm)
        self._prev_sigint_handler = signal.signal(signal.SIGINT, self.handle_sigterm)
        self.ack_channel = queue.Queue(maxsize=1)


    def handle_sigterm(self, signum, frame):
        if self.closed:
            return
        logging.info(f"Received signal {signum}, stopping client...")
        self.closed = True
        self.disconnect()

        prev_handler = self._prev_sigterm_handler if signum == signal.SIGTERM else self._prev_sigint_handler
        if callable(prev_handler):
            prev_handler(signum, frame)
        else:
            sys.exit(0)

    def _get_socket(self):
        with self.reconnect_lock:
            return self.server_socket

    def connect_and_handshake(self, server_host, server_port):
        while not self.closed:
            # Creamos y validamos el socket en una variable local antes de asignarlo a
            # self.server_socket para que el otro hilo no opere sobre un socket a medio conectar.
            new_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                new_sock.connect((server_host, server_port))
                logging.info("¡Conectado exitosamente al Gateway!")
                self.perform_handshake(new_sock)
                if self.closed:
                    new_sock.close()
                    break
                self.server_socket = new_sock
                break
            except (socket.error, EOFError):
                try:
                    new_sock.close()
                except Exception:
                    pass
                if self.closed:
                    break
                logging.info("Esperando a que el Gateway esté disponible...")
                time.sleep(1)
            except Exception:
                try:
                    new_sock.close()
                except Exception:
                    pass
                raise

    def perform_handshake(self, sock=None):
        target_sock = sock or self.server_socket
        handshake_performer = ClientHandshakePerformer(target_sock)
        if self.client_id is not None:
            handshake_performer.reconnect_handshake(self.client_id)
        else:
            self.client_id = handshake_performer.perform_handshake()
        logging.info(f"Handshake realizado con éxito. ID del cliente asignado: {self.client_id}")
        return self.client_id

    def reconnect(self, failed_socket):
        with self.reconnect_lock:
            # si recibi señal de cierre no reconecto
            # si el socket que falló no es el socket actual, no reconecto (otro hilo ya reconectó)
            if self.closed or self.server_socket is not failed_socket:
                return
            logging.info("Intentando reconectar al Gateway...")
            self.disconnect(ending_client=False)  # Cerrar el socket fallido pero no marcar como cerrado
            self._drain_ack_channel()  # Limpiar cualquier ACK pendiente para evitar deadlocks (por ejemplo, el hilo principal ya envio todo y ya no consume ACKs)
            try:
                self.ack_channel.put_nowait(False)  # Avisar que hay hubo un error en el ACK pendiente
            except queue.Full:
                pass
            self.connect_and_handshake(SERVER_HOST, SERVER_PORT)
            
            logging.info("Reconexión exitosa al Gateway.")

    def disconnect(self, ending_client=True):
        self.closed = ending_client
        sock = self.server_socket
        self.server_socket = None
        if sock:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except Exception as e:
                logging.debug(f"Error shutting down socket: {e}")
            try:
                sock.close()
            except Exception as e:
                logging.debug(f"Error closing socket: {e}")

    def send_article_info(self, input_file):

        if os.path.isdir(input_file):
            parquet_files = sorted(glob.glob(os.path.join(input_file, "*.parquet")))
        elif os.path.isfile(input_file):
            parquet_files = [input_file]
        else:
            raise FileNotFoundError(f"Invalid file path: {input_file}")

        rows_sent = 0
        
        for parquet_file in parquet_files:
            if self.closed:
                return
            logging.info(f"Enviando datos de artículos desde el archivo: {parquet_file}")
            parquet = ParquetFile(parquet_file)
            for batch in parquet.iter_batches(batch_size=ROW_BATCH_SIZE, use_threads=False):
                if self.closed:
                    return
                batch_data = batch.to_pylist()
                for record in batch_data:
                    self._flatten(record)
                self._send_with_ack(
                    message_protocol.external.MsgType.ARTICLE_RECORD_BATCH,
                    batch_data,
                )
                rows_sent += batch.num_rows
            del parquet

        logging.info(f"Se enviaron {rows_sent} filas de artículos en total.")
        if not self.closed:
            self._send_with_ack(message_protocol.external.MsgType.END_OF_RECORDS)

    def _drain_ack_channel(self):
        try:
            self.ack_channel.get_nowait()
        except queue.Empty:
            pass

    def _send_with_ack(self, msg_type, *args):
        while not self.closed:
            sock = self._get_socket()
            if sock is None:
                return
            try:
                self._drain_ack_channel()  # Limpiar cualquier ACK pendiente o avisos de error antes de enviar
                message_protocol.external.send_msg(sock, msg_type, *args)
                if self._wait_for_ack():
                    return
                logging.warning("Falla al recibir ACK del Gateway, intentando reconectar...")
                self.reconnect(sock)
            except socket.error:
                logging.warning("Falla al enviar datos al Gateway, intentando reconectar...")
                self.reconnect(sock)

    def recv_results(self):
        external = message_protocol.external
        queries_done = set()
        rows_per_query = {}
        try:
            while not self.closed:
                msg = self.recv_msg()
                if msg is None:
                    return
                msg_type, payload = msg

                if msg_type == external.MsgType.QUERY_RESULT_BATCH:
                    query_id, rows = payload
                    rows_per_query[query_id] = rows_per_query.get(query_id, 0) + len(rows)
                    self._save_rows(query_id, rows)
                elif msg_type == external.MsgType.QUERY_DONE:
                    logging.info(f"Consulta {payload} terminada: {rows_per_query.get(payload, 0)} filas") 
                    queries_done.add(payload)
                    if queries_done >= EXPECTED_QUERIES:
                        return
                elif msg_type == message_protocol.external.MsgType.ACK:
                    self.ack_channel.put(True)
        except Exception as e:
            if not self.closed:
                logging.error(f"Error in receiver: {e}")

    def recv_msg(self):
        while not self.closed:
            sock = self._get_socket()
            if sock is None:
                return None
            try:
                return message_protocol.external.recv_msg(sock)
            except (socket.error, EOFError):
                logging.warning("Falla al recibir datos del Gateway, intentando reconectar...")
                self.reconnect(sock)
        return None


    #Helpers

    def _flatten(self, record):
        lang = record.get("in_language")
        if isinstance(lang, dict):
            record["in_language"] = lang.get("identifier","")
        image = record.get("image")
        if isinstance(image, dict):
            record["image"] = image.get("content_url","")
        return record

    def _save_rows(self, query_id, rows):
        os.makedirs(OUTPUT_DIR, exist_ok=True)
        filename = os.path.join(OUTPUT_DIR, f"result_Q{query_id}.csv")

        if query_id == message_protocol.external.Query.Q2:
            images_dir = os.path.join(OUTPUT_DIR, "images")
            os.makedirs(images_dir, exist_ok=True)

            with open(filename, "a", newline="", encoding="utf-8") as csvfile:
                csv_writer = csv.writer(csvfile, delimiter=",", quotechar='"')
                for row in rows:
                    name = row[0]
                    url = row[1] if len(row) > 1 else ""
                    img_bytes = row[2] if len(row) > 2 else None

                    # Solo se guarda en disco si efectivamente se recibieron bytes de imagen
                    if img_bytes and isinstance(img_bytes, (bytes, bytearray)):
                        # Sanitizar el nombre para evitar caracteres inválidos como '/' en títulos
                        safe_name = "".join(c if c.isalnum() or c in " ._-" else "_" for c in name)
                        img_path = os.path.join(images_dir, f"{safe_name}.png")
                        try:
                            with open(img_path, "wb") as imgfile:
                                imgfile.write(img_bytes)
                        except OSError as e:
                            logging.error(f"Error guardando imagen {img_path}: {e}")

                    # En el CSV de Q2 se escribe [name, url]
                    csv_writer.writerow([name, url])
        else:
            with open(filename, "a", newline="", encoding="utf-8") as csvfile:
                csv_writer = csv.writer(csvfile, delimiter=",", quotechar='"')
                for row in rows:
                    csv_writer.writerow(row)

    def _wait_for_ack(self):
        while not self.closed:
            try:
                return self.ack_channel.get(timeout=0.5)
            except queue.Empty:
                continue
        return False

def main() -> int:
    logging.basicConfig(level=logging.INFO)

    client = Client()

    try:
        logging.info("Conectando")
        client.connect_and_handshake(SERVER_HOST, SERVER_PORT)
        if client.closed:
            return 0


        receiver_thread = threading.Thread(target=client.recv_results, daemon=True)
        receiver_thread.start()

        start = time.time()

        logging.info("Enviando informacion de articulos")

        client.send_article_info(INPUT_FILE)

        t_envio = time.time() - start
        logging.info(f"Tiempo de envio: {t_envio:.2f} segundos")

        logging.info("Esperando resultados")

        receiver_thread.join()

        logging.info("Todos los resultados recibidos, cerrando cliente. Tiempo total: {:.2f} segundos (Tiempo de envio: {:.2f} segundos)".format(time.time() - start, t_envio))
    except socket.error:
        if not client.closed:
            logging.error("The connection with the server was lost")
            return 1
    except Exception as e:
        if not client.closed:
            logging.error(e)
            return 2
    finally:
        if not client.closed:
            client.disconnect()

    return 0


if __name__ == "__main__":
    sys.exit(main())
