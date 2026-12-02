import os
import sys
import tempfile
import unittest
from unittest.mock import MagicMock

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../src")))
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../src/gateway")))

from common.message_protocol.internal import TLVSerializer
from common.message_protocol.msgtype import DataMessageType
from gateway.response_forwarder.response_forwarder import ResponseForwarder


class DummyHandler:
    def __init__(self, client_id):
        self.client_id = client_id


def make_lock():
    lock = MagicMock()
    lock.__enter__ = MagicMock(return_value=None)
    lock.__exit__ = MagicMock(return_value=False)
    return lock


def make_msg(client_id, raw, final, key):
    return TLVSerializer.serialize_message(DataMessageType([raw, int(final), key], client_id))


class TestResponseForwarder(unittest.TestCase):
    def setUp(self):
        self.tmp_dir = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.tmp_dir.cleanup()

    def test_buffers_when_disconnected_and_flushes_fifo_on_reconnect(self):
        client_list = []
        forwarder = ResponseForwarder(client_list, {}, self.tmp_dir.name, snapshot_every=10)
        try:
            forwarder.forward(make_msg(1, b"batch-1", False, "b:1:1"))
            forwarder.forward(make_msg(1, b"batch-2", False, "b:1:2"))
            # Duplicado mientras está en pending se descarta
            forwarder.forward(make_msg(1, b"batch-1", False, "b:1:1"))
            self.assertEqual(len(forwarder._pending[1]), 2)

            sock = MagicMock()
            client_list.append([DummyHandler(1), sock, make_lock()])
            forwarder.flush_client(1)

            self.assertEqual(
                [c.args[0] for c in sock.sendall.call_args_list],
                [b"batch-1", b"batch-2"],
            )
            self.assertNotIn(1, forwarder._pending)
            self.assertEqual(forwarder._delivered[1], {"b:1:1", "b:1:2"})
        finally:
            forwarder.close()

    def test_final_buffered_with_pending_only_finishes_after_flush(self):
        client_list = []
        finished_clients = {}
        forwarder = ResponseForwarder(client_list, finished_clients, self.tmp_dir.name, snapshot_every=10)
        try:
            forwarder.forward(make_msg(1, b"batch-1", False, "b:1:1"))
            forwarder.forward(make_msg(1, b"done-5", True, "d:5"))

            self.assertNotIn(1, forwarder._finished)
            self.assertFalse(finished_clients.get(1, False))
            self.assertEqual(len(forwarder._pending[1]), 2)

            sock = MagicMock()
            client_list.append([DummyHandler(1), sock, make_lock()])
            forwarder.flush_client(1)

            self.assertEqual(
                [c.args[0] for c in sock.sendall.call_args_list],
                [b"batch-1", b"done-5"],
            )
            self.assertTrue(finished_clients.get(1, False))
            self.assertIn(1, forwarder._finished)
            self.assertNotIn(1, forwarder._pending)
            self.assertNotIn(1, forwarder._delivered)
            self.assertEqual(client_list, [])
        finally:
            forwarder.close()

    def test_reconnect_replaces_cached_socket_and_flushes(self):
        old_sock = MagicMock()
        client_list = [[DummyHandler(1), old_sock, make_lock()]]
        forwarder = ResponseForwarder(client_list, {}, self.tmp_dir.name, snapshot_every=10)
        try:
            forwarder.forward(make_msg(1, b"batch-1", False, "b:1:1"))
            old_sock.sendall.assert_called_once_with(b"batch-1")

            # Simula cliente desconectado cuando llega batch-2
            client_list.clear()
            old_sock.sendall.side_effect = OSError("broken pipe")
            forwarder.forward(make_msg(1, b"batch-2", False, "b:1:2"))
            self.assertEqual(len(forwarder._pending[1]), 1)

            # Reconecta con socket nuevo
            new_sock = MagicMock()
            client_list.append([DummyHandler(1), new_sock, make_lock()])
            forwarder.flush_client(1)

            new_sock.sendall.assert_called_once_with(b"batch-2")
            self.assertNotIn(1, forwarder._pending)
        finally:
            forwarder.close()

    def test_wal_recovers_pending_and_flushes_after_restart(self):
        client_list = []
        forwarder = ResponseForwarder(client_list, {}, self.tmp_dir.name, snapshot_every=2)
        forwarder.forward(make_msg(1, b"batch-1", False, "b:1:1"))
        forwarder.forward(make_msg(1, b"batch-2", False, "b:1:2"))
        forwarder.forward(make_msg(1, b"batch-3", True, "d:5"))  # fuerza snapshot + delta
        forwarder.close()

        # Reinicio del gateway + reconexión del cliente
        sock = MagicMock()
        new_client_list = [[DummyHandler(1), sock, make_lock()]]
        recovered = ResponseForwarder(new_client_list, {}, self.tmp_dir.name, snapshot_every=2)
        try:
            # Redelivery de RabbitMQ tras restart no duplica pending
            recovered.forward(make_msg(1, b"batch-2", False, "b:1:2"))
            recovered.flush_client(1)

            self.assertEqual(
                [c.args[0] for c in sock.sendall.call_args_list],
                [b"batch-1", b"batch-2", b"batch-3"],
            )
            self.assertIn(1, recovered._finished)
        finally:
            recovered.close()


if __name__ == "__main__":
    unittest.main()
