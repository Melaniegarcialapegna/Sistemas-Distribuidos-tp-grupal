import tempfile
import unittest

from common.eof_coordinator.queue_seq_eof_coordinator import QueueSeqEofCoordinator
from common.message_protocol import external
from common.message_protocol.internal import TLVSerializer
from common.message_protocol.msgtype import DisconnectMessageType, EOFMessageType
from common.persistence import FinishedClientsTracker
from result_dispatcher.result_dispatcher import ResultDispatcher


class TestFinishedClientsTracker(unittest.TestCase):
    def test_sequential_and_out_of_order_compaction(self):
        tracker = FinishedClientsTracker()
        self.assertEqual(tracker.min_active_client, 1)

        tracker.mark_finished(3)
        tracker.mark_finished(2)
        self.assertEqual(tracker.min_active_client, 1)
        self.assertEqual(tracker.finished, {2, 3})
        self.assertFalse(tracker.is_finished(1))
        self.assertTrue(tracker.is_finished(2))
        self.assertTrue(tracker.is_finished(3))

        tracker.mark_finished(1)
        self.assertEqual(tracker.min_active_client, 4)
        self.assertEqual(tracker.finished, set())
        self.assertTrue(tracker.is_finished(1))
        self.assertFalse(tracker.is_finished(4))

        # Re-marcar por debajo del watermark no modifica estado
        tracker.mark_finished(2)
        self.assertEqual(tracker.min_active_client, 4)
        self.assertEqual(tracker.finished, set())

    def test_restore_handles_legacy_snapshot_without_min_active_client(self):
        tracker = FinishedClientsTracker()
        tracker.restore(None, [1, 2, 4])
        self.assertEqual(tracker.min_active_client, 3)
        self.assertEqual(tracker.finished, {4})
        self.assertTrue(tracker.is_finished(1))
        self.assertTrue(tracker.is_finished(2))
        self.assertFalse(tracker.is_finished(3))
        self.assertTrue(tracker.is_finished(4))


class TestWatermarkIntegration(unittest.TestCase):
    def test_queue_seq_eof_coordinator_watermark_and_wal_recovery(self):
        with tempfile.TemporaryDirectory() as tmp_dir:
            barriers = []
            coord = QueueSeqEofCoordinator(
                replica_id="r0",
                previous_stage_replicas=1,
                on_barrier=lambda cid, total: barriers.append((cid, total)),
                publish_control=lambda msg, cid: None,
                state_dir=tmp_dir,
                snapshot_every=2,
            )
            coord.recover()
            # Cliente 2 termina normalmente; cliente 1 se desconecta después
            coord.on_control(["EOF", 1], 2)
            coord.on_batch_processed(2, 0)
            self.assertEqual(barriers, [(2, 1)])
            self.assertEqual(coord._finished_clients.min_active_client, 1)
            self.assertEqual(coord._finished_clients.finished, {2})

            coord.on_disconnect(1)
            self.assertEqual(coord._finished_clients.min_active_client, 3)
            self.assertEqual(coord._finished_clients.finished, set())
            coord.close()

            recovered = QueueSeqEofCoordinator(
                replica_id="r0",
                previous_stage_replicas=1,
                on_barrier=lambda cid, total: None,
                publish_control=lambda msg, cid: None,
                state_dir=tmp_dir,
                snapshot_every=2,
            )
            recovered.recover()
            try:
                self.assertEqual(recovered._finished_clients.min_active_client, 3)
                self.assertEqual(recovered._finished_clients.finished, set())
                self.assertTrue(recovered.already_processed(1, 0))
                self.assertTrue(recovered.already_processed(2, 0))
            finally:
                recovered.close()

    def test_result_dispatcher_watermark_and_wal_recovery(self):
        with tempfile.TemporaryDirectory() as tmp_dir:
            published = []
            rd = ResultDispatcher(
                expected_eofs={external.Query.Q1: 1},
                publish=lambda cid, raw, final, key: published.append((cid, final, key)),
                state_dir=tmp_dir,
                snapshot_every=1,
            )
            rd.recover()
            rd.handle(TLVSerializer.serialize_message(EOFMessageType([external.Query.Q1, "r0"], 2)))
            self.assertEqual(rd._finished_clients.min_active_client, 1)
            self.assertEqual(rd._finished_clients.finished, {2})

            rd.handle(TLVSerializer.serialize_message(DisconnectMessageType([], 1)))
            self.assertEqual(rd._finished_clients.min_active_client, 3)
            self.assertEqual(rd._finished_clients.finished, set())
            self.assertIn((1, True, "disconnect"), published)
            rd.close()

            recovered = ResultDispatcher(
                expected_eofs={external.Query.Q1: 1},
                publish=lambda cid, raw, final, key: None,
                state_dir=tmp_dir,
                snapshot_every=1,
            )
            recovered.recover()
            try:
                self.assertEqual(recovered._finished_clients.min_active_client, 3)
                self.assertEqual(recovered._finished_clients.finished, set())
                self.assertTrue(recovered._finished_clients.is_finished(1))
                self.assertTrue(recovered._finished_clients.is_finished(2))
            finally:
                recovered.close()


if __name__ == "__main__":
    unittest.main()
