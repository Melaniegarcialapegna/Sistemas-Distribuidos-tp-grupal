import unittest
import sys
import os
import socket
from unittest.mock import Mock
import itertools

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../src")))

from common.message_protocol.external import MsgType, external_serializer
from common.handshake.server_handshake_performer import ServerHandshakePerformer

class TestServerHandshakePerformer(unittest.TestCase):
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
            external_serializer.serialize_uint32(MsgType.HELLO)
        )

        performer = ServerHandshakePerformer(mock_socket, itertools.count(1))
        client_id = performer.perform_handshake()

        self.assertEqual(client_id, 1)

        mock_socket.sendall.assert_called_once_with(
            external_serializer.serialize_uint32(MsgType.CLIENT_ID) +
            external_serializer.serialize_uint32(1)
        )

    def test_perform_handshake_with_client_id(self):
        mock_socket = self._make_mock_socket(
            external_serializer.serialize_uint32(MsgType.CLIENT_ID) +
            external_serializer.serialize_uint32(42)
        )

        performer = ServerHandshakePerformer(mock_socket, itertools.count(1))
        client_id = performer.perform_handshake()

        self.assertEqual(client_id, 42)
        mock_socket.sendall.assert_called_once_with(
            external_serializer.serialize_uint32(MsgType.ACK)
        )

    def raises_exception_on_invalid_message_type(self):
        mock_socket = self._make_mock_socket(
            external_serializer.serialize_uint32(MsgType.QUERY_DONE) +
            external_serializer.serialize_uint32(1)
        )

        performer = ServerHandshakePerformer(mock_socket, itertools.count(1))

        with self.assertRaises(Exception) as context:
            performer.perform_handshake()

        self.assertIn("Se esperaba un mensaje de tipo HELLO o CLIENT_ID", str(context.exception))