import os
import sys
import tempfile
import unittest
from unittest.mock import MagicMock

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../src")))
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../src/gateway")))

from common.message_protocol.external import MsgType, Query, external_serializer
from common.message_protocol.internal import TLVSerializer
from common.message_protocol.msgtype import BatchMessageType, EOFMessageType
from common.persistence import StateManager
from gateway.results_dispatcher.result_dispatcher import ResultsDispatcher


class DummyHandler:
    def __init__(self, client_id):
        self.client_id = client_id


def make_lock():
    lock = MagicMock()
    lock.__enter__ = MagicMock(return_value=None)
    lock.__exit__ = MagicMock(return_value=False)
    return lock


class TestResultsDispatcher(unittest.TestCase):
    def setUp(self):
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.expected_eofs = {Query.Q1: 1, Query.Q2: 2}

    def tearDown(self):
        self.tmp_dir.cleanup()

    def test_buffers_when_client_disconnected_and_flushes_on_reconnect(self):
        client_list = []
        sm = StateManager(self.tmp_dir.name, 10)
        dispatcher = ResultsDispatcher(client_list, self.expected_eofs, sm)

        dispatcher.handle(
            TLVSerializer.serialize_message(
                BatchMessageType([[Query.Q1, "https://en.wikipedia.org/wiki/A", "2020-01-01"]], 1)
            )
        )
        dispatcher.handle(
            TLVSerializer.serialize_message(
                BatchMessageType([[Query.Q2, "Title", "https://en.wikipedia.org/wiki/B", b"\x89PNG\r\n"]], 1)
            )
        )
        dispatcher.handle(TLVSerializer.serialize_message(EOFMessageType([Query.Q1], 1)))

        self.assertEqual(len(dispatcher.pending_deliveries[1]), 3)

        mock_sock = MagicMock()
        client_list.append([DummyHandler(1), mock_sock, make_lock()])

        dispatcher.flush_pending()

        self.assertNotIn(1, dispatcher.pending_deliveries)
        self.assertEqual(mock_sock.sendall.call_count, 3)
        sm.close()

    def test_recovers_state_and_pending_after_gateway_restart(self):
        client_list = []
        sm1 = StateManager(self.tmp_dir.name, 2)
        dispatcher1 = ResultsDispatcher(client_list, self.expected_eofs, sm1)

        dispatcher1.handle(TLVSerializer.serialize_message(EOFMessageType([Query.Q2], 7)))
        dispatcher1.handle(
            TLVSerializer.serialize_message(
                BatchMessageType([[Query.Q2, "Img", "http://u", b"\x01\x02\x03"]], 7)
            )
        )
        dispatcher1.handle(TLVSerializer.serialize_message(EOFMessageType([Query.Q1], 7)))
        sm1.close()

        new_client_list = []
        sm2 = StateManager(self.tmp_dir.name, 2)
        dispatcher2 = ResultsDispatcher(new_client_list, self.expected_eofs, sm2)

        self.assertEqual(len(dispatcher2.eofs_received[7][Query.Q2]), 1)
        self.assertIn(Query.Q1, dispatcher2.queries_done[7])
        self.assertEqual(len(dispatcher2.pending_deliveries[7]), 2)

        mock_sock = MagicMock()
        new_client_list.append([DummyHandler(7), mock_sock, make_lock()])

        dispatcher2.handle(TLVSerializer.serialize_message(EOFMessageType([Query.Q2], 7)))

        self.assertNotIn(7, dispatcher2.pending_deliveries)
        self.assertNotIn(7, dispatcher2.eofs_received)
        self.assertEqual(len(new_client_list), 0)
        self.assertEqual(mock_sock.sendall.call_count, 3)
        sm2.close()

    def test_switches_to_new_socket_when_oserror_occurs_on_old_socket(self):
        old_sock = MagicMock()
        old_sock.sendall.side_effect = OSError("Broken pipe")
        client_list = [[DummyHandler(3), old_sock, make_lock()]]

        sm = StateManager(self.tmp_dir.name, 10)
        dispatcher = ResultsDispatcher(client_list, {Query.Q1: 1}, sm)

        dispatcher.handle(
            TLVSerializer.serialize_message(BatchMessageType([[Query.Q1, "url", "2020"]], 3))
        )
        self.assertEqual(len(dispatcher.pending_deliveries[3]), 1)

        new_sock = MagicMock()
        client_list[0] = [DummyHandler(3), new_sock, make_lock()]

        dispatcher.flush_pending()

        self.assertNotIn(3, dispatcher.pending_deliveries)
        new_sock.sendall.assert_called_once()
        sent_bytes = new_sock.sendall.call_args[0][0]
        self.assertEqual(
            sent_bytes[:4],
            external_serializer.serialize_uint32(MsgType.QUERY_RESULT_BATCH),
        )
        sm.close()


if __name__ == "__main__":
    unittest.main()
