from common.word_item import WordItem
import struct

TYPE_REPRESENTATIONS = {
    "INT": 1,
    "STRING": 2,
    "BYTES": 3,
    "FLOAT": 4,
    "LIST": 5,
    "WORD_ITEM": 6,
    "DICT": 7,
    "BOOL": 8,
    "NONE": 9
}


# The length of the length field (not the data) in bytes for all types.
LENGTH_BYTES = 4


def serialize_string(value):
    """
    Serialize a string into a TLV format.

    :param value: A string to be serialized.
    :return: A bytes object representing the serialized TLV data for the string.
    """
    encoded_string = value.encode("utf-8")
    length = len(encoded_string)
    type_byte = TYPE_REPRESENTATIONS['STRING'].to_bytes(1, "big")
    return type_byte + length.to_bytes(LENGTH_BYTES, "big") + encoded_string

def serialize_int(value):
    """
    Serialize an integer into a TLV format.

    :param value: An integer to be serialized.
    :return: A bytes object representing the serialized TLV data for the integer.
    """
    type_byte = TYPE_REPRESENTATIONS['INT'].to_bytes(1, "big")
    length_bytes_quantity = (value.bit_length() + 7) // 8 or 1  # cantidad minima de bytes para representar el int
    length_bytes = length_bytes_quantity.to_bytes(LENGTH_BYTES, "big")
    return type_byte + length_bytes + value.to_bytes(length_bytes_quantity, "big")

def serialize_bytes(value):
    """
    Serialize a bytes object into a TLV format.

    :param value: A bytes object to be serialized.
    :return: A bytes object representing the serialized TLV data for the bytes.
    """
    length = len(value)
    type_byte = TYPE_REPRESENTATIONS['BYTES'].to_bytes(1, "big")
    return type_byte + length.to_bytes(LENGTH_BYTES, "big") + value

def serialize_float(value):
    """
    Serialize a float into a TLV format.

    :param value: A float to be serialized.
    :return: A bytes object representing the serialized TLV data for the float.
    """
    # No veo como serializar un float en TLV, porque no hay un formato estandar para eso.
    # Existe el modulo struct que permite serializar floats, pero no se si lo podemos usar.
    # Como es para la Q5 recien se puede posponer por el moemento.
    type_byte = TYPE_REPRESENTATIONS['FLOAT'].to_bytes(1, "big")
    length_bytes = (8).to_bytes(LENGTH_BYTES, "big")  # Un double de 8 bytes para representar el float
    # Quizas usar struct para todos los tipos de datos, pero por ahora solo lo usamos para float
    return type_byte + length_bytes + struct.pack("!d", value)  # Serializa el float como un double de 8 bytes en

def serialize_list(list):
    """
    Serialize a list into a TLV format.

    :param list: A list of int and string objects to be serialized.
    :return: A bytes object representing the serialized TLV data for the list.
    """
    serialized_data = serialize_tlv(list)
    length = len(serialized_data)
    type_byte = TYPE_REPRESENTATIONS['LIST'].to_bytes(1, "big")
    return type_byte + length.to_bytes(LENGTH_BYTES, "big") + serialized_data

def serialize_word_item(word_item):
    """
    Serialize a WordItem into a TLV format.

    :param word_item: A WordItem object to be serialized.
    :return: A bytes object representing the serialized TLV data for the WordItem.
    """
    serialized_word = serialize_string(word_item.word)
    # solo necesitamos el total asi que como mini optimizacion serializamos solo el total_count y no los counts individuales
    serialized_count = serialize_int(word_item.total_count())
    serialized_data = serialized_word + serialized_count
    length = len(serialized_data)
    type_byte = TYPE_REPRESENTATIONS['WORD_ITEM'].to_bytes(1, "big")
    return type_byte + length.to_bytes(LENGTH_BYTES, "big") + serialized_data

def serialize_dict(data_dict):
    """
    Serialize a dictionary into a TLV format.

    :param dict: A dictionary of int and string objects to be serialized.
    :return: A bytes object representing the serialized TLV data for the dictionary.
    """
    serialized_data = bytearray()

    for key, value in data_dict.items():
        serialize_key = SERIALIZATION_METHODS.get(type(key))
        serialize_val = SERIALIZATION_METHODS.get(type(value))

        if serialize_key is None or serialize_val is None:
            raise ValueError(f"Unsupported type in dictionary: {type(key)} or {type(value)}")

        serialized_data.extend(serialize_key(key))
        serialized_data.extend(serialize_val(value))

    length = len(serialized_data)
    type_byte = TYPE_REPRESENTATIONS['DICT'].to_bytes(1, "big")
    return type_byte + length.to_bytes(LENGTH_BYTES, "big") + serialized_data

def serialize_bool(value):
    """
    Serialize a boolean into a TLV format.

    :param value: A boolean to be serialized.
    :return: A bytes object representing the serialized TLV data for the boolean.
    """
    type_byte = TYPE_REPRESENTATIONS['BOOL'].to_bytes(1, "big")
    length_bytes = (1).to_bytes(LENGTH_BYTES, "big")  # Un byte para el valor booleano
    bool_byte = (1 if value else 0).to_bytes(1, "big")
    return type_byte + length_bytes + bool_byte

def serialize_none(none_value):
    """
    Serialize a None value into a TLV format.

    :return: A bytes object representing the serialized TLV data for None.
    """
    type_byte = TYPE_REPRESENTATIONS['NONE'].to_bytes(1, "big")
    length_bytes = (0).to_bytes(LENGTH_BYTES, "big")  # No hay datos para None
    return type_byte + length_bytes

SERIALIZATION_METHODS = {
    int: serialize_int,
    str: serialize_string,
    bytes: serialize_bytes,
    memoryview: serialize_bytes, 
    list: serialize_list,
    float: serialize_float,
    WordItem: serialize_word_item,
    dict: serialize_dict,
    bool: serialize_bool,
    type(None): serialize_none
}

def serialize_tlv(params):
    """
    Serlialize a list of ints and strings into a TLV format.

    :param params: A list of int and string objects to be serialized.
    :return: A bytes object representing the serialized TLV data.
    """
    serialized_data = bytearray()
    for item in params:
        if type(item) not in SERIALIZATION_METHODS:
            raise ValueError(f"Unsupported type: {type(item)}")
        serialized_data.extend(SERIALIZATION_METHODS[type(item)](item))
    return bytes(serialized_data)


def deserialize_string(data):
    """
    Deserialize a TLV formatted string.

    :param data: A bytes object representing the serialized TLV data for the string, excluding the type byte.
    :return: The deserialized string.
    """
    return str(data, "utf-8")

def deserialize_int(data):
    """
    Deserialize a TLV formatted integer.

    :param data: A bytes object representing the serialized TLV data for the integer, excluding the type byte.
    :return: The deserialized integer.
    """
    return int.from_bytes(data, "big")

def deserialize_float(data):
    """
    Deserialize a TLV formatted float.

    :param data: A bytes object representing the serialized TLV data for the float, excluding the type byte.
    :return: The deserialized float.
    """
    # Idem que para serialize_float, quizas hay que mover todo a struct
    return struct.unpack("!d", data)[0]  # Deserializa el double de 8 bytes en big-endian a float

def deserialize_word_item(data):
    """
    Deserialize a TLV formatted WordItem.

    :param data: A bytes object representing the serialized TLV data for the WordItem, excluding the type byte.
    :return: The deserialized WordItem object.
    """
    index = 0
    type_byte = data[index]
    if type_byte != TYPE_REPRESENTATIONS['STRING']:
        raise ValueError(f"Expected STRING type for word, got {type_byte}")
    index += 1
    length = int.from_bytes(data[index:index + LENGTH_BYTES], "big")
    index += LENGTH_BYTES
    word = deserialize_string(data[index:index + length])
    index += length

    type_byte = data[index]
    if type_byte != TYPE_REPRESENTATIONS['INT']:
        raise ValueError(f"Expected INT type for count, got {type_byte}")
    index += 1
    length = int.from_bytes(data[index:index + LENGTH_BYTES], "big")
    index += LENGTH_BYTES
    count = deserialize_int(data[index:index + length])

    return WordItem(word, count, 0)  # se lo seteamos al eng count arbitrariamente, solo necesitamos el total_count

def deserialize_dict(data):
    """
    Deserialize a TLV formatted dictionary.

    :param data: A bytes object representing the serialized TLV data for the dictionary, excluding the type byte.
    :return: The deserialized dictionary.
    """
    deserialized_dict = {}
    index = 0
    while index < len(data):
        key_type_byte = data[index]
        if key_type_byte not in DESERIALIZATION_METHODS:
            raise ValueError(f"Unknown type byte for key: {key_type_byte}")
        index += 1
        key_length = int.from_bytes(data[index:index + LENGTH_BYTES], "big")
        index += LENGTH_BYTES
        key_data = data[index:index + key_length]
        key = DESERIALIZATION_METHODS[key_type_byte](key_data)
        index += key_length

        value_type_byte = data[index]
        if value_type_byte not in DESERIALIZATION_METHODS:
            raise ValueError(f"Unknown type byte for value: {value_type_byte}")
        index += 1
        value_length = int.from_bytes(data[index:index + LENGTH_BYTES], "big")
        index += LENGTH_BYTES
        value_data = data[index:index + value_length]
        value = DESERIALIZATION_METHODS[value_type_byte](value_data)
        index += value_length

        deserialized_dict[key] = value

    return deserialized_dict
    

DESERIALIZATION_METHODS = {
    TYPE_REPRESENTATIONS['INT']: deserialize_int,
    TYPE_REPRESENTATIONS['STRING']: deserialize_string,
    TYPE_REPRESENTATIONS['BYTES']: lambda x: x,  # bytes ya vienen encodeados
    TYPE_REPRESENTATIONS['FLOAT']: deserialize_float,
    TYPE_REPRESENTATIONS['LIST']: lambda x: deserialize_tlv(x),
    TYPE_REPRESENTATIONS['WORD_ITEM']: deserialize_word_item,
    TYPE_REPRESENTATIONS['DICT']: lambda x: deserialize_dict(x),
    TYPE_REPRESENTATIONS['BOOL']: lambda x: bool(int.from_bytes(x, "big")),
    TYPE_REPRESENTATIONS['NONE']: lambda x: None
}
def deserialize_tlv(data):
    """
    Deserialize a TLV formatted bytes object into a list of ints and strings.

    :param data: A bytes object representing the serialized TLV data.
    :return: A list of deserialized int and string objects.
    """
    deserialized_data = []
    index = 0
    while index < len(data):
        type_byte = data[index]
        if type_byte not in DESERIALIZATION_METHODS:
            raise ValueError(f"Unknown type byte: {type_byte}")
        index += 1
        length = int.from_bytes(data[index:index + LENGTH_BYTES], "big")
        index += LENGTH_BYTES
        data_segment = data[index:index + length]
        value = DESERIALIZATION_METHODS[type_byte](data_segment)
        deserialized_data.append(value)
        index += length
    return deserialized_data