import json
import os
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../src")))

try:
    import pika
    import pika.exceptions
except ImportError:
    class AMQPError(Exception):
        pass

    class AMQPConnectionError(AMQPError):
        pass

    class ConnectionClosed(AMQPConnectionError):
        pass

    class ConnectionClosedByBroker(ConnectionClosed):
        pass

    class StreamLostError(AMQPConnectionError):
        pass

    class ChannelWrongStateError(AMQPError):
        pass

    mock_pika = MagicMock()
    mock_pika_exceptions = MagicMock()
    mock_pika_exceptions.AMQPError = AMQPError
    mock_pika_exceptions.AMQPConnectionError = AMQPConnectionError
    mock_pika_exceptions.ConnectionClosed = ConnectionClosed
    mock_pika_exceptions.ConnectionClosedByBroker = ConnectionClosedByBroker
    mock_pika_exceptions.StreamLostError = StreamLostError
    mock_pika_exceptions.ChannelWrongStateError = ChannelWrongStateError
    mock_pika.exceptions = mock_pika_exceptions
    sys.modules["pika"] = mock_pika
    sys.modules["pika.exceptions"] = mock_pika_exceptions

from common.persistence import StateManager
from sum.main import SumWorker
from sum_join.main import SumJoinWorker


def _bare_worker(worker_type):
    worker = worker_type.__new__(worker_type)
    worker.totals = {}
    worker._pending_deltas = {}
    if worker_type is SumWorker:
        worker.seen_articles = {}
    else:
        worker.seen_replicas = {}
    return worker


class TestSumDeduplication(unittest.TestCase):
    @patch("common.middleware.RabbitMQHandler")
    def test_sum_subscribes_to_the_assigned_input_exchange_key(self, mock_handler_cls):
        output_handler = MagicMock()
        input_handler = MagicMock()
        mock_handler_cls.side_effect = [output_handler, input_handler]

        with tempfile.TemporaryDirectory() as state_dir:
            worker = SumWorker(
                batch_size=10,
                host="localhost",
                input_exchange_name="affinity_articles_exchange",
                input_exchange_prefix="affinity_articles",
                sum_join_exchange="sum_join",
                sum_join_amount=1,
                replica_id="2",
                previous_stage_replicas=3,
                state_dir=state_dir,
            )
            worker.setup()

        input_handler.subscribe_to_exchange.assert_called_once_with(
            "affinity_articles_exchange",
            ["affinity_articles_2"],
            callback=worker._handle_message,
            queue_name="affinity_articles_exchange_2",
        )
        self.assertEqual(worker.eof_coordinator.eofs_expected, 3)

    def test_same_article_is_counted_once_and_wal_recovers_dedup_key(self):
        worker = _bare_worker(SumWorker)
        worker.process_data(7, [5, "article-1"])
        worker.process_data(7, [5, "article-1"])

        self.assertEqual(worker.totals[7], [5, 1])
        delta = worker.build_batch_delta(7)
        self.assertEqual(delta["articles"], ["article-1"])
        self.assertEqual((delta["len_delta"], delta["abstracts_delta"]), (5, 1))
        json.dumps(delta)

        with tempfile.TemporaryDirectory() as state_dir:
            manager = StateManager(state_dir, snapshot_every=100)
            manager.start()
            manager.append(7, "batch-1", delta)
            manager.close()

            recovered_manager = StateManager(state_dir, snapshot_every=100)
            _, deltas = recovered_manager.start()
            recovered = _bare_worker(SumWorker)
            for recovered_delta in deltas:
                recovered.apply_delta(recovered_delta)

            self.assertTrue(recovered_manager.already_processed(7, "batch-1"))
            recovered.process_data(7, [5, "article-1"])
            self.assertEqual(recovered.totals[7], [5, 1])

            recovered.process_data(7, [5, "article-1"])
            no_op_delta = recovered.build_batch_delta(7)
            self.assertEqual(no_op_delta["articles"], [])
            self.assertEqual((no_op_delta["len_delta"], no_op_delta["abstracts_delta"]), (0, 0))
            recovered_manager.append(7, "batch-2", no_op_delta)
            recovered_manager.close()

            final_manager = StateManager(state_dir, snapshot_every=100)
            final_manager.start()
            self.assertTrue(final_manager.already_processed(7, "batch-1"))
            self.assertTrue(final_manager.already_processed(7, "batch-2"))
            final_manager.close()

    def test_sum_join_counts_each_sum_replica_once_and_recovers_replica_ids(self):
        worker = _bare_worker(SumJoinWorker)
        worker.process_data(7, [10, 2, "sum-0"])
        worker.process_data(7, [10, 2, "sum-0"])

        self.assertEqual(worker.totals[7], [10, 2])
        delta = worker.build_batch_delta(7)
        self.assertEqual(delta["replicas"], ["sum-0"])
        self.assertEqual((delta["len_delta"], delta["abstracts_delta"]), (10, 2))
        json.dumps(delta)

        with tempfile.TemporaryDirectory() as state_dir:
            manager = StateManager(state_dir, snapshot_every=100)
            manager.start()
            manager.append(7, "batch-1", delta)
            manager.close()

            recovered_manager = StateManager(state_dir, snapshot_every=100)
            _, deltas = recovered_manager.start()
            recovered = _bare_worker(SumJoinWorker)
            for recovered_delta in deltas:
                recovered.apply_delta(recovered_delta)

            recovered.process_data(7, [10, 2, "sum-0"])
            recovered.process_data(7, [8, 1, "sum-1"])
            self.assertEqual(recovered.totals[7], [18, 3])
            recovered_delta = recovered.build_batch_delta(7)
            self.assertEqual(recovered_delta["replicas"], ["sum-1"])
            self.assertEqual(
                (recovered_delta["len_delta"], recovered_delta["abstracts_delta"]),
                (8, 1),
            )
            recovered_manager.close()


if __name__ == "__main__":
    unittest.main()
