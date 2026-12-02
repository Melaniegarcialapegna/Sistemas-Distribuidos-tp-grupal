import os
import sys
import unittest
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../src")))

try:
    import pika
    import pika.exceptions
except ImportError:
    class AMQPError(Exception): pass
    class AMQPConnectionError(AMQPError): pass
    class ConnectionClosed(AMQPConnectionError): pass
    class ConnectionClosedByBroker(ConnectionClosed): pass
    class StreamLostError(AMQPConnectionError): pass
    class ChannelWrongStateError(AMQPError): pass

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


from common.base_worker import BaseWorker


class ConcreteWorker(BaseWorker):
    def __init__(self, batch_size=3, host="localhost"):
        super().__init__(batch_size=batch_size, host=host)

    def process_data(self, client_id, payload):
        pass


class TestBaseWorker(unittest.TestCase):
    @patch("common.middleware.RabbitMQHandler")
    def setUp(self, mock_handler_cls):
        self.mock_output_handler = MagicMock()
        mock_handler_cls.return_value = self.mock_output_handler
        self.worker = ConcreteWorker(batch_size=3)

    def test_emit_to_queue_batches_and_flushes(self):
        client_id = 1
        queue_name = "output_queue"
        self.worker._create_output_queue(queue_name)

        self.worker.emit(client_id, queue_name, ["item1"])
        self.worker.emit(client_id, queue_name, ["item2"])
        self.mock_output_handler.send.assert_not_called()

        self.worker.emit(client_id, queue_name, ["item3"])
        self.assertEqual(self.mock_output_handler.send.call_count, 1)

        dest = self.mock_output_handler.send.call_args[0][0]
        kwargs = self.mock_output_handler.send.call_args[1]
        self.assertEqual(dest, queue_name)
        self.assertIsNone(kwargs.get("routing_keys"))

    def test_emit_to_exchange_batches_per_routing_key(self):
        client_id = 1
        exchange_name = "data_exchange"
        self.worker._create_output_exchange(exchange_name, ["rk_a", "rk_b"])

        self.worker.emit(client_id, exchange_name, ["item_a1"], routing_keys=["rk_a"])
        self.worker.emit(client_id, exchange_name, ["item_b1"], routing_keys=["rk_b"])
        self.worker.emit(client_id, exchange_name, ["item_a2"], routing_keys=["rk_a"])
        self.mock_output_handler.send.assert_not_called()

        # El 3er elemento para rk_a alcanza batch_size y se flushea solo rk_a
        self.worker.emit(client_id, exchange_name, ["item_a3"], routing_keys=["rk_a"])
        self.assertEqual(self.mock_output_handler.send.call_count, 1)

        dest = self.mock_output_handler.send.call_args[0][0]
        kwargs = self.mock_output_handler.send.call_args[1]
        self.assertEqual(dest, exchange_name)
        self.assertEqual(kwargs.get("routing_keys"), ["rk_a"])

    def test_flush_all_sends_eof_to_queues_and_exchanges(self):
        client_id = 1
        queue_name = "q1"
        exchange_name = "ex1"
        self.worker._create_output_queue(queue_name)
        self.worker._create_output_exchange(exchange_name, ["rk1", "rk2"])

        # Enviamos 2 a queue (no llega a batch_size=3)
        self.worker.emit(client_id, queue_name, ["q_item1"])
        self.worker.emit(client_id, queue_name, ["q_item2"])

        # Enviamos 1 a rk1, 0 a rk2
        self.worker.emit(client_id, exchange_name, ["ex_item1"], routing_keys=["rk1"])

        self.mock_output_handler.reset_mock()
        self.worker._flush_all(client_id)

        # q1: 1 batch restante + 1 EOF = 2 llamadas
        # rk1: 1 batch restante + 1 EOF = 2 llamadas
        # rk2: 0 batch + 1 EOF = 1 llamada
        # Total send calls: 5
        self.assertEqual(self.mock_output_handler.send.call_count, 5)

        # Verificamos llamadas de queue_name
        queue_calls = [c for c in self.mock_output_handler.send.call_args_list if c[0][0] == queue_name]
        self.assertEqual(len(queue_calls), 2)

        # Verificamos llamadas de exchange_name
        exchange_calls = [c for c in self.mock_output_handler.send.call_args_list if c[0][0] == exchange_name]
        self.assertEqual(len(exchange_calls), 3)

        rk1_calls = [c for c in exchange_calls if c[1].get("routing_keys") == ["rk1"]]
        rk2_calls = [c for c in exchange_calls if c[1].get("routing_keys") == ["rk2"]]
        self.assertEqual(len(rk1_calls), 2)  # batch + EOF
        self.assertEqual(len(rk2_calls), 1)  # EOF

    def test_start_does_not_start_heartbeat_when_env_not_configured(self):
        mock_input_handler = MagicMock()
        self.worker.input_handler = mock_input_handler
        with patch.dict(os.environ, {}, clear=True):
            self.worker.start()
        self.assertIsNone(self.worker.heartbeat_sender)
        mock_input_handler.start_consuming.assert_called_once()

    def test_start_starts_and_stops_heartbeat_sender_when_configured(self):
        mock_input_handler = MagicMock()
        self.worker.input_handler = mock_input_handler

        env = {
            "HEARTBEAT_TARGETS": "watchdog_0:9000,watchdog_1:9000",
            "SERVICE_NAME": "worker_0",
            "HEARTBEAT_INTERVAL": "2.5",
        }
        with patch.dict(os.environ, env, clear=False):
            with patch("common.base_worker.base_worker.HeartbeatSender") as mock_hb_cls:
                mock_hb_instance = MagicMock()
                mock_hb_cls.return_value = mock_hb_instance

                self.worker.start()

                mock_hb_cls.assert_called_once_with(
                    targets=[("watchdog_0", 9000), ("watchdog_1", 9000)],
                    service_name="worker_0",
                    interval=2.5,
                    middleware_handler=mock_input_handler,
                    log_intervals=False,
                )
                mock_hb_instance.start.assert_called_once()
                mock_input_handler.start_consuming.assert_called_once()
                mock_hb_instance.stop.assert_called_once()

    def test_start_heartbeat_fails_if_service_name_missing(self):
        self.worker.input_handler = MagicMock()
        with patch.dict(os.environ, {"HEARTBEAT_TARGETS": "watchdog_0:9000"}, clear=True):
            with self.assertRaises(KeyError):
                self.worker._start_heartbeat()

    def test_visit_batch_does_not_call_maybe_send_between_articles(self):
        from common.message_protocol.msgtype import BatchMessageType

        self.worker.heartbeat_sender = MagicMock()
        self.worker.eof_coordinator = MagicMock()
        self.worker.eof_coordinator.already_processed.return_value = False
        self.worker._flush_pending = MagicMock()
        self.worker.process_data = MagicMock()

        batch_msg = BatchMessageType([["a1"], ["a2"], ["a3"]], from_client_id=1, batch_id=1)
        self.worker.visit_batch(batch_msg)

        self.assertEqual(self.worker.process_data.call_count, 3)
        self.worker.heartbeat_sender.maybe_send.assert_not_called()

    def test_visit_disconnect_cleans_worker_and_coordinator_state(self):
        from common.eof_coordinator.queue_eof_coordinator import QueueEofCoordinator
        from common.message_protocol.msgtype import DisconnectMessageType

        self.worker.eof_coordinator = QueueEofCoordinator("0", 1, lambda cid: None, lambda p, c: None)
        self.worker._create_output_queue("q1")
        self.worker.emit(1, "q1", ["item1"])
        self.worker.emit(2, "q1", ["item2"])
        self.worker.eof_coordinator.on_data_processed(1, 1)
        self.worker.eof_coordinator.on_data_processed(2, 1)

        self.worker.visit_disconnect(DisconnectMessageType([], 1))

        self.assertNotIn(1, self.worker.outgoing_batches)
        self.assertNotIn(1, self.worker.emitted_counts)
        self.assertNotIn(1, self.worker.eof_coordinator._clients)
        # Cliente 2 queda intacto
        self.assertIn(2, self.worker.outgoing_batches)
        self.assertIn(2, self.worker.emitted_counts)
        self.assertIn(2, self.worker.eof_coordinator._clients)

    def test_visit_disconnect_broadcasts_and_propagates_once(self):
        from common.message_protocol.internal import TLVDeserializer
        from common.message_protocol.msgtype import DisconnectMessageType

        self.worker.input_handler = MagicMock()
        self.worker.control_exchange_name = "ctrl_ex"
        self.worker.control_routing_key = ""
        self.worker._create_output_queue("q1")
        self.worker._create_output_exchange("ex1", ["rk_0", "rk_1"])
        self.worker._create_client_output_exchange("results_ex", "rd", 2)

        self.mock_output_handler.reset_mock()
        self.worker.visit_disconnect(DisconnectMessageType([], 1))

        # Broadcast al control_exchange con marca ["control"]
        self.worker.input_handler.send.assert_called_once()
        ctrl_ex, ctrl_raw = self.worker.input_handler.send.call_args[0]
        self.assertEqual(ctrl_ex, "ctrl_ex")
        ctrl_msg = TLVDeserializer.deserialize_message(ctrl_raw)
        self.assertIsInstance(ctrl_msg, DisconnectMessageType)
        self.assertEqual(ctrl_msg.payload, ["control"])
        self.assertEqual(ctrl_msg.from_client_id, 1)

        # Propagación downstream: q1 (1) + ex1 (2) + results_ex solo owner (1) = 4
        self.assertEqual(self.mock_output_handler.send.call_count, 4)

        # Si vuelve a llegar el mismo disconnect (ej. propio broadcast), no reenvía
        self.worker.input_handler.reset_mock()
        self.mock_output_handler.reset_mock()
        self.worker.visit_disconnect(DisconnectMessageType(["control"], 1))
        self.worker.input_handler.send.assert_not_called()
        self.mock_output_handler.send.assert_not_called()

    def test_visit_disconnect_from_control_cleans_without_repropagating(self):
        from common.message_protocol.msgtype import DisconnectMessageType

        self.worker.input_handler = MagicMock()
        self.worker.control_exchange_name = "ctrl_ex"
        self.worker._create_output_queue("q1")
        self.worker.emit(1, "q1", ["item1"])

        self.mock_output_handler.reset_mock()
        self.worker.visit_disconnect(DisconnectMessageType(["control"], 1))

        self.assertNotIn(1, self.worker.outgoing_batches)
        self.worker.input_handler.send.assert_not_called()
        self.mock_output_handler.send.assert_not_called()

    def test_start_runs_recover_before_setup_and_consuming(self):
        events = []
        mock_input = MagicMock()
        mock_input.start_consuming.side_effect = lambda: events.append("consume")

        self.worker.eof_coordinator = MagicMock()
        self.worker.eof_coordinator.recover.side_effect = lambda: events.append("recover")
        self.worker._start_heartbeat = lambda: events.append("heartbeat")

        def fake_setup():
            events.append("setup")
            self.worker.input_handler = mock_input

        self.worker.setup = fake_setup
        self.worker.start()

        self.assertEqual(events, ["recover", "setup", "heartbeat", "consume"])
