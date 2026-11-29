import unittest
import sys
import os
import socket
from unittest.mock import Mock

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../src")))

from common.message_protocol.external import MsgType, external_serializer
from common.handshake.client_handshake_performer import ClientHandshakePerformer


class TestClientHandshakePerformer(unittest.TestCase):
    def _make_mock_socket(self, response_bytes: bytes):
        stream = bytearray(response_bytes)

        def fake_recv_into(buf):
            n = min(len(buf), len(stream))
            buf[:n] = stream[:n]
            del stream[:n]
            return n

        return Mock(spec=socket.socket, recv_into=Mock(side_effect=fake_recv_into))

    def test_perform_handshake(self):
        mock_socket = self._make_mock_socket(
            external_serializer.serialize_uint32(MsgType.CLIENT_ID)
            + external_serializer.serialize_uint32(42)
        )

        performer = ClientHandshakePerformer(mock_socket)
        client_id = performer.perform_handshake()

        self.assertEqual(client_id, 42)
        mock_socket.sendall.assert_called_once_with(
            external_serializer.serialize_uint32(MsgType.HELLO)
        )

    def test_raises_exception_on_invalid_message_type(self):
        mock_socket = self._make_mock_socket(
            external_serializer.serialize_uint32(MsgType.HELLO)
        )

        performer = ClientHandshakePerformer(mock_socket)

        with self.assertRaises(Exception) as context:
            performer.perform_handshake()

        self.assertIn("Se esperaba un mensaje de tipo CLIENT_ID", str(context.exception))

    def test_reconnect_handshake(self):
        mock_socket = self._make_mock_socket(
            external_serializer.serialize_uint32(MsgType.ACK)
        )

        performer = ClientHandshakePerformer(mock_socket)
        performer.reconnect_handshake(99)

        mock_socket.sendall.assert_any_call(
            external_serializer.serialize_uint32(MsgType.CLIENT_ID)
            + external_serializer.serialize_uint32(99)
        )