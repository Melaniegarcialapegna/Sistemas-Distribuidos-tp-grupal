import struct

# Mensaje que el result_dispatcher le deja al gateway por la cola de respuestas:
#   | client_id (uint64) | final (uint8) | raw: bytes ya en el formato del cliente |
_HEADER = struct.Struct("!QB")

def encode_client_response(client_id, raw, final):
    return _HEADER.pack(int(client_id), 1 if final else 0) + raw


def decode_client_response(body):
    client_id, final = _HEADER.unpack_from(body)
    return client_id, bool(final), bytes(body[_HEADER.size:])