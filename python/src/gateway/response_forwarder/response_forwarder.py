import logging

from common.message_protocol.internal import TLVDeserializer


class ResponseForwarder:
    """
    Como el result_dispatcher ya deja serializados los mensajes en el formato
    del cliente, esta clase escribee tal cual en el socket del cliente correspondiente.
    (El gateway no interpreta los resultados)
    """

    def __init__(self, client_list):
        self.client_list = client_list  # proxy compartido: [[handler, socket, lock], ...]
        self._clients = {}              # {client_id: (socket, lock)}

    def forward(self, body):
        message = TLVDeserializer.deserialize_message(body)
        client_id = message.from_client_id
        raw, final = message.payload[0], bool(message.payload[1])
        client = self._find_client(client_id)
        if client is None:
            logging.warning(f"Client {client_id} is not connected: response dropped")
            return
        client_socket, lock = client
        try:
            with lock:
                client_socket.sendall(raw)
        except OSError as e:
            logging.warning(f"Could not send a response to client {client_id}: {e}")
            self._clients.pop(client_id, None)
            return
        if final:
            self._forget_client(client_id)

    def _find_client(self, client_id):
        if client_id not in self._clients:
            for handler, sock, lock in list(self.client_list):
                if handler.client_id == client_id:
                    self._clients[client_id] = (sock, lock)
                    break
        return self._clients.get(client_id)

    def _forget_client(self, client_id):
        self._clients.pop(client_id, None)
        for i in range(len(self.client_list) - 1, -1, -1):
            if self.client_list[i][0].client_id == client_id:
                self.client_list.pop(i)
                break