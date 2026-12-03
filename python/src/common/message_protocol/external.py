from asyncio import IncompleteReadError

from . import external_serializer, tlv_protocol

class MsgType:
    ACK = 1
    END_OF_RECORDS = 2
    ARTICLE_RECORD_BATCH = 3
    QUERY_RESULT_BATCH = 4
    QUERY_DONE = 5
    HELLO = 6
    CLIENT_ID = 7

class Query:
    Q1 , Q2 , Q3 , Q4 , Q5 = 1 , 2 , 3 , 4 , 5


def recv_msg(socket):
    msg_type = external_serializer.deserialize_uint32(
        _recv_sized(socket, external_serializer.UINT32_SIZE)
    )
    msg_handler = RECV_MSG_HANDLERS[msg_type]
    return (msg_type, msg_handler(socket))

def send_msg(socket, msg_type, *args):
    msg_handler = SEND_MSG_HANDLERS[msg_type]
    msg_handler(socket, *args)


def _recv_sized(socket, size):
    """
    Receives exactly 'num_bytes' bytes through the provided socket.
    If no bytes are read from the socket IncompleteReadError is raised
    """
    buf = bytearray(size)
    pos = 0
    while pos < size:
        n = socket.recv_into(memoryview(buf)[pos:])
        if n == 0:
            raise IncompleteReadError(bytes(buf[:pos]), size)
        pos += n
    return bytes(buf)


def _recv_empty(socket):
    return None

def parse_article_records(raw_batch, wanted_columns=None):
    """
    Parsea un batch de registros. Si wanted_columns es None devuelve todas las columnas;
    si no, solo esas (las demás se saltean sin decodificarlas).
    """
    records_count, offset = _read_uint32(raw_batch, 0)
    columns_count, offset = _read_uint32(raw_batch, offset)
    columns = []
    for _ in range(columns_count):
        column, offset = _read_sized_string(raw_batch, offset)
        if column in columns:
            raise ValueError(f"Duplicate article record column: {column}")
        columns.append(column)

    if wanted_columns is None:
        wanted = set(columns)
    else:
        wanted = set(wanted_columns)
        missing = wanted - set(columns)
        if missing:
            raise ValueError(f"Missing article record columns: {sorted(missing)}")

    records = []
    for _ in range(records_count):
        record = {}
        for column in columns:
            if column in wanted:
                record[column], offset = _read_sized_string(raw_batch, offset)
            else:
                offset = _skip_sized_string(raw_batch, offset)
        records.append(record)

    if offset != len(raw_batch):
        raise ValueError("Article record batch contains trailing bytes")
    return records

def serialize_article_records(records):
    if any(not isinstance(record, dict) for record in records):
        raise TypeError("Each article record must be a dictionary")

    columns = list(records[0]) if records else []
    if any(not isinstance(column, str) for column in columns):
        raise TypeError("Article record column names must be strings")
    if any(
        len(record) != len(columns) or any(column not in record for column in columns)
        for record in records
    ):
        raise ValueError("All article records in a batch must have the same columns")

    payload = bytearray(external_serializer.serialize_uint32(len(records)))
    payload.extend(external_serializer.serialize_uint32(len(columns)))
    for column in columns:
        payload.extend(_serialize_sized_string(column))

    for record in records:
        for column in columns:
            value = record[column]
            payload.extend(_serialize_sized_string("" if value is None else str(value)))
    return bytes(payload)

def _serialize_sized_string(value):
    encoded = value.encode("utf-8")
    return external_serializer.serialize_uint32(len(encoded)) + encoded

def _read_uint32(raw_batch, offset):
    end = offset + external_serializer.UINT32_SIZE
    if end > len(raw_batch):
        raise ValueError("Malformed article record batch: truncated integer")
    return external_serializer.deserialize_uint32(raw_batch[offset:end]), end

def _skip_sized_string(raw_batch, offset):
    size, offset = _read_uint32(raw_batch, offset)
    end = offset + size
    if end > len(raw_batch):
        raise ValueError("Malformed article record batch: truncated string")
    return end

def _read_sized_string(raw_batch, offset):
    size, offset = _read_uint32(raw_batch, offset)
    end = offset + size
    if end > len(raw_batch):
        raise ValueError("Malformed article record batch: truncated string")
    try:
        return str(raw_batch[offset:end], "utf-8"), end      # antes: .decode("utf-8")
    except UnicodeDecodeError as error:
        raise ValueError("Malformed article record batch: invalid UTF-8") from error

def _recv_article_record_batch(socket):         
    size = external_serializer.deserialize_uint32(_recv_sized(socket, external_serializer.UINT32_SIZE))
    return parse_article_records(_recv_sized(socket, size))

def _recv_article_record_batch_raw(socket):     
    size = external_serializer.deserialize_uint32(_recv_sized(socket, external_serializer.UINT32_SIZE))
    return _recv_sized(socket, size)

def recv_msg_raw(socket):
    msg_type = external_serializer.deserialize_uint32(_recv_sized(socket, external_serializer.UINT32_SIZE))
    return (msg_type, RAW_RECV_MSG_HANDLERS[msg_type](socket))

def _send_ack(socket):
    socket.sendall(external_serializer.serialize_uint32(MsgType.ACK))

def _send_end_of_records(socket):
    socket.sendall(external_serializer.serialize_uint32(MsgType.END_OF_RECORDS))

def _send_article_record_batch(socket, batch_data):
    raw_payload = serialize_article_records(batch_data)
    header = [
        external_serializer.serialize_uint32(MsgType.ARTICLE_RECORD_BATCH),
        external_serializer.serialize_uint32(len(raw_payload)),
    ]
    socket.sendall(b"".join(header) + raw_payload)

def _send_hello(socket):
    socket.sendall(external_serializer.serialize_uint32(MsgType.HELLO))

def _send_client_id(socket, client_id):
    socket.sendall(
        external_serializer.serialize_uint32(MsgType.CLIENT_ID) +
        external_serializer.serialize_uint32(client_id)
    )

def _recv_query_result_batch(socket):
    query_id = external_serializer.deserialize_uint32(_recv_sized(socket, external_serializer.UINT32_SIZE))

    n_rows = external_serializer.deserialize_uint32(_recv_sized(socket, external_serializer.UINT32_SIZE))

    rows = []

    for _ in range(n_rows):
        size = external_serializer.deserialize_uint32(_recv_sized(socket, external_serializer.UINT32_SIZE))
        result_handler = RESULT_MSG_HANDLERS[query_id]
        result = result_handler(socket, size)
        if query_id == Query.Q4 and isinstance(result, list):
            rows.extend(result)
        else:
            rows.append(result)
    return (query_id, rows)

def _recv_query_done(socket):
    query_id = external_serializer.deserialize_uint32(_recv_sized(socket, external_serializer.UINT32_SIZE))
    return query_id

def _recv_client_id(socket):
    client_id = external_serializer.deserialize_uint32(_recv_sized(socket, external_serializer.UINT32_SIZE))
    return client_id

def encode_query_result_batch(query_id, rows):
    parts = [external_serializer.serialize_uint32(MsgType.QUERY_RESULT_BATCH),
             external_serializer.serialize_uint32(query_id),
             external_serializer.serialize_uint32(len(rows))]
    for row in rows:
        data = tlv_protocol.serialize_tlv(row)
        parts.append(external_serializer.serialize_uint32(len(data)))
        parts.append(data)
    return b"".join(parts)

def encode_query_done(query_id):
    return (external_serializer.serialize_uint32(MsgType.QUERY_DONE)
            + external_serializer.serialize_uint32(query_id))

def _send_query_result_batch(socket, query_id, rows):
    socket.sendall(encode_query_result_batch(query_id, rows))

def _send_query_done(socket, query_id):
    socket.sendall(encode_query_done(query_id))

def receive_row_result(socket, size):
    row = tlv_protocol.deserialize_tlv(_recv_sized(socket, size))
    return row
    
def receive_top_result(socket, size):
    payload = tlv_protocol.deserialize_tlv(_recv_sized(socket, size))
    top_items = payload[0] if payload and isinstance(payload[0], list) else payload
    return [[item.word, item.total_count()] for item in top_items]

def receive_q5_result(socket, size):
    row = tlv_protocol.deserialize_tlv(_recv_sized(socket, size))
    return row


RECV_MSG_HANDLERS = {
    MsgType.ACK: _recv_empty,
    MsgType.END_OF_RECORDS: _recv_empty,
    MsgType.ARTICLE_RECORD_BATCH: _recv_article_record_batch,
    MsgType.QUERY_RESULT_BATCH: _recv_query_result_batch,
    MsgType.QUERY_DONE: _recv_query_done,
    MsgType.HELLO: _recv_empty,
    MsgType.CLIENT_ID: _recv_client_id
}

SEND_MSG_HANDLERS = {
    MsgType.ACK: _send_ack,
    MsgType.END_OF_RECORDS: _send_end_of_records,
    MsgType.ARTICLE_RECORD_BATCH: _send_article_record_batch,
    MsgType.QUERY_RESULT_BATCH: _send_query_result_batch,
    MsgType.QUERY_DONE: _send_query_done,
    MsgType.HELLO: _send_hello,
    MsgType.CLIENT_ID: _send_client_id
}

RAW_RECV_MSG_HANDLERS = {**RECV_MSG_HANDLERS,
                         MsgType.ARTICLE_RECORD_BATCH: _recv_article_record_batch_raw}

RESULT_MSG_HANDLERS = {
    Query.Q1: receive_row_result,
    Query.Q2: receive_row_result,
    Query.Q3: receive_row_result, 
    Query.Q4: receive_top_result,
    Query.Q5: receive_q5_result
}

