from common import message_protocol

class ServerHandshakePerformer:
    """
    Realiza el handshake con el cliente.
    Retorna el id asignado al cliente.
    """
    def __init__(self, socket, client_id_generator):
        self.socket = socket
        self.client_id_generator = client_id_generator

    def perform_handshake(self) -> int:
        """ Hace el handshake con el cliente y devuelve el id asignado al cliente. """
        external = message_protocol.external
        msg_type, msg_data = external.recv_msg(self.socket)
        match msg_type:
            case external.MsgType.HELLO:
                return self.send_client_id()
            case external.MsgType.CLIENT_ID:
                self.send_ack()
                return msg_data
            case _:
                raise Exception(f"Se esperaba un mensaje de tipo HELLO o CLIENT_ID, pero se recibió {msg_type}")   

    def send_client_id(self) -> int:
        """ Envia el id del cliente al cliente. """
        external = message_protocol.external
        client_id = next(self.client_id_generator)
        external.send_msg(self.socket, external.MsgType.CLIENT_ID, client_id)
        return client_id

    def send_ack(self) -> int:
        """ Envia un ACK al cliente. """
        external = message_protocol.external
        external.send_msg(self.socket, external.MsgType.ACK)