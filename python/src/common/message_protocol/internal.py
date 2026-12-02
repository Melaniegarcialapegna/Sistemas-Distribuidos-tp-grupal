from . import tlv_protocol as tlv
from .msgtype import (
    ControlMessageType,
    EOFMessageType,
    DataMessageType,
    BatchMessageType,
    HeartbeatMessageType,
    BullyMessageType,
    DisconnectMessageType,
)

MESSAGE_TYPE_REPRESENTATIONS = {
    "EOF": 1,
    "DATA": 2,
    "BATCH": 3,
    "CONTROL": 4,
    "HEARTBEAT": 5,
    "BULLY": 6,
    "DISCONNECT": 7,
}

class TLVSerializer:
    """
    Clase que proporciona métodos para serializar y deserializar datos en formato TLV (Type-Length-Value).
    """

    @staticmethod
    def serialize_message(message):
        """
        Serializa un mensaje en formato TLV.

        :param message: Mensaje a serializar.
        :return: Un objeto bytes que representa los datos serializados en formato TLV.
        """
        return message.visit(TLVSerializer())

    def _serialize_client_message(self, type_name, message):
        return (
            MESSAGE_TYPE_REPRESENTATIONS[type_name].to_bytes(1, "big")
            + message.from_client_id.to_bytes(4, "big")
            + self.serialize(message.payload)
        )

    def _serialize_system_message(self, type_name, message):
        return (
            MESSAGE_TYPE_REPRESENTATIONS[type_name].to_bytes(1, "big")
            + self.serialize(message.payload)
        )

    def visit_eof(self, eof_message):
        return self._serialize_client_message('EOF', eof_message)

    def visit_data(self, data_message):
        return self._serialize_client_message('DATA', data_message)

    def visit_batch(self, batch_message):
        return (
            MESSAGE_TYPE_REPRESENTATIONS['BATCH'].to_bytes(1, "big")
            + batch_message.from_client_id.to_bytes(4, "big")
            + batch_message.batch_id.to_bytes(16, "big")
            + self.serialize_batch(batch_message.payload)
        )

    def visit_control(self, control_message):
        return self._serialize_client_message('CONTROL', control_message)

    def visit_heartbeat(self, heartbeat_message):
        return self._serialize_system_message('HEARTBEAT', heartbeat_message)

    def visit_bully(self, bully_message):
        return self._serialize_system_message('BULLY', bully_message)

    def visit_disconnect(self, disconnect_message):
        return self._serialize_client_message('DISCONNECT', disconnect_message)

    @staticmethod
    def serialize(payload):
        """
        Serializa un payload en formato TLV.

        :param payload: El payload a serializar representado como una lista de objetos.
        :return: Un objeto bytes que representa los datos serializados en formato TLV.
        """
        return tlv.serialize_tlv(payload)

    @staticmethod
    def serialize_batch(payload):
        """
        Serializa un lote de mensajes en un solo objeto bytes con formato TLV.
        """
        serialized_messages = bytearray()
        for message in payload:
            serialized_message = TLVSerializer.serialize(message)
            serialized_messages.extend(len(serialized_message).to_bytes(4, 'big'))  # Prefix each message with its length
            serialized_messages.extend(serialized_message)
        return len(payload).to_bytes(4, 'big') + bytes(serialized_messages) # header with the number of messages in the batch


    @staticmethod
    def serialize_raw_batch(raw_bytes, client_id, batch_id):
        """
        Arma un BATCH de un único mensaje [raw_bytes] sin pasar por el serializador.
        """
        n = len(raw_bytes)
        return b"".join([
            MESSAGE_TYPE_REPRESENTATIONS["BATCH"].to_bytes(1, "big"),
            client_id.to_bytes(4, "big"),
            batch_id.to_bytes(16, "big"),
            (1).to_bytes(4, "big"),                                   # cantidad de mensajes en el batch
            (1 + tlv.LENGTH_BYTES + n).to_bytes(4, "big"),            # largo del mensaje tag + len + blob
            tlv.TYPE_REPRESENTATIONS["BYTES"].to_bytes(1, "big"),
            n.to_bytes(tlv.LENGTH_BYTES, "big"),
            raw_bytes,
        ])
    
class TLVDeserializer:
    """
    Clase que proporciona métodos para deserializar datos en formato TLV (Type-Length-Value).
    """
    def __init__(self):
        self.tlv_deserializer = tlv.TLVDeserializer()

    @staticmethod
    def _deserialize_client_message(msg_cls, data):
        client_id = int.from_bytes(data[1:5], 'big')
        payload = TLVDeserializer.deserialize(data[5:])
        return msg_cls(payload, client_id)

    @staticmethod
    def _deserialize_batch_message(msg_cls, data):
        client_id = int.from_bytes(data[1:5], 'big')
        batch_id = int.from_bytes(data[5:21], 'big')
        payload = TLVDeserializer.deserialize_batch(data[21:])
        return msg_cls(payload, client_id, batch_id)

    @staticmethod
    def _deserialize_system_message(msg_cls, data):
        payload = TLVDeserializer.deserialize(data[1:])
        return msg_cls(payload)

    @staticmethod
    def deserialize_message(data):
        """
        Deserializa un mensaje en formato TLV.

        :param data: Un objeto bytes que representa los datos serializados en formato TLV.
        :return: Una instancia de MessageType correspondiente al tipo de mensaje deserializado.
        """
        type_byte = data[0]
        entry = _DESERIALIZERS.get(type_byte)
        if entry is None:
            raise ValueError(f"Unknown type byte: {type_byte}")
        deserializer, msg_cls = entry
        return deserializer(msg_cls, memoryview(data))

    @staticmethod
    def deserialize(message):
        return tlv.deserialize_tlv(message)
    
    @staticmethod
    def deserialize_batch(batch_message):
        """
        Deserializa un lote de mensajes en formato TLV.

        :param batch_message: Un objeto bytes que representa los datos serializados en formato TLV.
        :return: Una lista de mensajes deserializados.
        """
        num_messages = int.from_bytes(batch_message[:4], 'big')
        messages = []
        offset = 4
        for _ in range(num_messages):
            # Deserialize each message and update the offset
            message_len = int.from_bytes(batch_message[offset:offset + 4], 'big')
            offset += 4
            message = tlv.deserialize_tlv(batch_message[offset:offset + message_len])
            messages.append(message)
            offset += message_len
        return messages


_DESERIALIZERS = {
    MESSAGE_TYPE_REPRESENTATIONS['EOF']: (TLVDeserializer._deserialize_client_message, EOFMessageType),
    MESSAGE_TYPE_REPRESENTATIONS['DATA']: (TLVDeserializer._deserialize_client_message, DataMessageType),
    MESSAGE_TYPE_REPRESENTATIONS['BATCH']: (TLVDeserializer._deserialize_batch_message, BatchMessageType),
    MESSAGE_TYPE_REPRESENTATIONS['CONTROL']: (TLVDeserializer._deserialize_client_message, ControlMessageType),
    MESSAGE_TYPE_REPRESENTATIONS['HEARTBEAT']: (TLVDeserializer._deserialize_system_message, HeartbeatMessageType),
    MESSAGE_TYPE_REPRESENTATIONS['BULLY']: (TLVDeserializer._deserialize_system_message, BullyMessageType),
    MESSAGE_TYPE_REPRESENTATIONS['DISCONNECT']: (TLVDeserializer._deserialize_client_message, DisconnectMessageType),
}

def extract_heartbeat_from_buffer(buffer):
    """
    Extrae un mensaje de latido (heartbeat) del buffer dado.

    :param buffer: Un objeto bytes que representa el buffer de datos.
    :return: Una instancia de HeartbeatMessageType si se encuentra un mensaje de latido válido, None en caso contrario.
    """
    # estructura del heartbeat: [type_byte (1 byte)] + [payload (TLV)]
    # payload: service_name (string) => [type_byte (1 byte)] + [tlv_type (1 byte)] + [length (4 bytes)] + [service_name (bytes)]
    if len(buffer) < 6:
        return None, 0

    type_byte = buffer[0]
    if type_byte != MESSAGE_TYPE_REPRESENTATIONS['HEARTBEAT']:
        return None, 0 # quizas tirar excepcion?

    tlv_type_byte = buffer[1]
    if tlv_type_byte != tlv.TYPE_REPRESENTATIONS['STRING']:
        return None, 0

    service_name_length = int.from_bytes(buffer[2:6], 'big')
    if len(buffer) < 6 + service_name_length:
        return None, 0

    service_name = bytes(buffer[6:6 + service_name_length]).decode("utf-8")
    return HeartbeatMessageType([service_name]), 6 + service_name_length