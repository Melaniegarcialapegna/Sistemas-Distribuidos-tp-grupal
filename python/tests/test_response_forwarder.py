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

            self.assertFalse(forwarder.is_finished(1))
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
            self.assertTrue(forwarder.is_finished(1))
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
            self.assertTrue(recovered.is_finished(1))
        finally:
            recovered.close()

    def test_watermark_advances_on_out_of_order_finish_and_disconnect(self):
        sock2 = MagicMock()
        sock3 = MagicMock()
        client_list = [
            [DummyHandler(2), sock2, make_lock()],
            [DummyHandler(3), sock3, make_lock()],
        ]
        forwarder = ResponseForwarder(client_list, {}, self.tmp_dir.name, snapshot_every=2)
        try:
            # Termina primero el cliente 3, luego el 2 (el 1 sigue pendiente por desconexión)
            forwarder.forward(make_msg(3, b"done-3", True, "d:5"))
            forwarder.forward(make_msg(2, b"done-2", True, "d:5"))
            self.assertEqual(forwarder._finished_clients.min_active_client, 1)
            self.assertEqual(forwarder._finished_clients.finished, {2, 3})

            # Llega el disconnect que pegó la vuelta para el cliente 1: destraba el watermark hasta 4
            forwarder.forward(make_msg(1, b"", True, "disconnect"))
            self.assertEqual(forwarder._finished_clients.min_active_client, 4)
            self.assertEqual(forwarder._finished_clients.finished, set())
            self.assertTrue(forwarder.is_finished(1))
            self.assertTrue(forwarder.is_finished(2))
            self.assertTrue(forwarder.is_finished(3))
            self.assertFalse(forwarder.is_finished(4))
        finally:
            forwarder.close()


if __name__ == "__main__":
    unittest.main()
