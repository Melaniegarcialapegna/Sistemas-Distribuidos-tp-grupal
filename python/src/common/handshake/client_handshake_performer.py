from common import message_protocol

class ClientHandshakePerformer:
    def __init__(self, socket):
        self.socket = socket

    def perform_handshake(self) -> int:
        """ Hace el handshake con el gateway y devuelve el id asignado al cliente. """
        self.send_hello()
        return self.recv_client_id()

    def reconnect_handshake(self, client_id: int) -> int:
        """ Envia el client_id al gateway para avisar que se está reconectando """
        self.send_hello()
        self.send_client_id(client_id)
        self.recv_ack()

    def send_hello(self):
        """ Envia el mensaje de hello al gateway. """
        external = message_protocol.external
        external.send_msg(self.socket, external.MsgType.HELLO)

    def send_client_id(self, client_id: int):
        """ Envia el id del cliente al gateway. """
        external = message_protocol.external
        external.send_msg(self.socket, external.MsgType.CLIENT_ID, client_id)

    def recv_client_id(self) -> int:
        """ Recibe el id asignado al cliente por el gateway. """
        external = message_protocol.external
        msg_type, payload = external.recv_msg(self.socket)
        if msg_type != external.MsgType.CLIENT_ID:
            raise Exception(f"Se esperaba un mensaje de tipo CLIENT_ID, pero se recibió {msg_type}")
        return payload

    def recv_ack(self):
        """ Recibe un ACK del gateway. """
        external = message_protocol.external
        msg_type, _ = external.recv_msg(self.socket)
        if msg_type != external.MsgType.ACK:
            raise Exception(f"Se esperaba un mensaje de tipo ACK, pero se recibió {msg_type}")