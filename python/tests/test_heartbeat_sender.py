import os
import socket
import sys
import threading
import time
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

from common.heartbeat.heartbeat_sender import HeartbeatSender, ManualHeartbeatSender
from common.message_protocol.internal import TLVDeserializer
from common.message_protocol.msgtype import HeartbeatMessageType


class DummyMiddlewareHandler:
    def __init__(self):
        self.scheduled_callbacks = []

    def call_later(self, delay, callback):
        self.scheduled_callbacks.append((delay, callback))


class DummySocket:
    def __init__(self):
        self.sent = []
        self.closed = False
        self.sent_event = threading.Event()
        self._lock = threading.Lock()

    def sendall(self, payload):
        with self._lock:
            self.sent.append(payload)
        self.sent_event.set()

    def close(self):
        self.closed = True


class TestHeartbeatSender(unittest.TestCase):
    def test_start_sends_heartbeat_from_daemon_thread(self):
        sock = DummySocket()
        targets = [("watchdog_0", 9000), ("watchdog_1", 9000)]
        sender = HeartbeatSender(
            targets=targets,
            service_name="test_service",
            interval=5.0,
            sock=sock,
        )
        try:
            sender.start()
            self.assertTrue(sock.sent_event.wait(timeout=1.0))
            self.assertIsNotNone(sender._thread)
            self.assertTrue(sender._thread.daemon)
            self.assertGreaterEqual(len(sock.sent), 2)
            for payload in sock.sent[:2]:
                msg = TLVDeserializer.deserialize_message(payload)
                self.assertIsInstance(msg, HeartbeatMessageType)
                self.assertEqual(msg.service_name, "test_service")
        finally:
            sender.stop()

    def test_start_is_idempotent(self):
        sock = DummySocket()
        sender = HeartbeatSender(
            targets=[("watchdog_0", 9000)],
            service_name="test_service",
            interval=5.0,
            sock=sock,
        )
        try:
            sender.start()
            first_thread = sender._thread
            sender.start()
            self.assertIs(sender._thread, first_thread)
            self.assertTrue(sock.sent_event.wait(timeout=1.0))
            self.assertEqual(len(sock.sent), 1)
        finally:
            sender.stop()

    def test_periodic_ticks_send_heartbeats(self):
        sock = DummySocket()
        sender = HeartbeatSender(
            targets=[("watchdog_0", 9000)],
            service_name="test_service",
            interval=0.02,
            sock=sock,
        )
        try:
            sender.start()
            deadline = time.monotonic() + 1.0
            while len(sock.sent) < 3 and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertGreaterEqual(len(sock.sent), 3)
        finally:
            sender.stop()

    def test_stop_joins_thread_promptly_and_closes_socket(self):
        sock = DummySocket()
        sender = HeartbeatSender(
            targets=[("watchdog_0", 9000)],
            service_name="test_service",
            interval=10.0,
            sock=sock,
        )

        sender.start()
        self.assertTrue(sock.sent_event.wait(timeout=1.0))
        thread = sender._thread

        t0 = time.monotonic()
        sender.stop()
        elapsed = time.monotonic() - t0

        self.assertLess(elapsed, 1.0)
        self.assertFalse(thread.is_alive())
        self.assertTrue(sock.closed)
        self.assertEqual(len(sock.sent), 1)

    def test_should_send_false_stops_loop(self):
        sock = DummySocket()
        calls = 0

        def should_send():
            nonlocal calls
            calls += 1
            return calls <= 2

        sender = HeartbeatSender(
            targets=[("watchdog_0", 9000)],
            service_name="test_service",
            interval=0.01,
            sock=sock,
            should_send=should_send,
        )
        try:
            sender.start()
            thread = sender._thread
            thread.join(timeout=1.0)
            self.assertFalse(thread.is_alive())
            self.assertFalse(sender._running)
            self.assertEqual(len(sock.sent), 2)
        finally:
            sender.stop()


class TestManualHeartbeatSender(unittest.TestCase):
    def test_maybe_send_respects_interval(self):
        sock = DummySocket()
        sender = ManualHeartbeatSender(
            targets=[("watchdog_0", 9000)],
            service_name="gateway",
            interval=2.0,
            sock=sock,
        )

        with patch("common.heartbeat.heartbeat_sender.time.monotonic", side_effect=[10.0, 10.0, 11.0, 12.0, 12.0]):
            self.assertTrue(sender.maybe_send())
            self.assertEqual(len(sock.sent), 1)

            self.assertFalse(sender.maybe_send())
            self.assertEqual(len(sock.sent), 1)

            self.assertTrue(sender.maybe_send())
            self.assertEqual(len(sock.sent), 2)

        payload = sock.sent[0]
        msg = TLVDeserializer.deserialize_message(payload)
        self.assertIsInstance(msg, HeartbeatMessageType)
        self.assertEqual(msg.service_name, "gateway")

    def test_real_tcp_send_and_receive(self):
        server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server_sock.bind(("127.0.0.1", 0))
        server_sock.listen(1)
        server_sock.settimeout(1.0)
        port = server_sock.getsockname()[1]

        sender = ManualHeartbeatSender(
            targets=[("127.0.0.1", port)],
            service_name="gateway",
            interval=1.0,
        )
        conn = None
        try:
            sender.send()
            conn, _ = server_sock.accept()
            conn.settimeout(1.0)
            data = conn.recv(4096)
            msg = TLVDeserializer.deserialize_message(data)
            self.assertIsInstance(msg, HeartbeatMessageType)
            self.assertEqual(msg.service_name, "gateway")
        finally:
            sender.close()
            if conn is not None:
                conn.close()
            server_sock.close()

    def test_log_intervals_logs_delta(self):
        sock = DummySocket()
        sender = ManualHeartbeatSender(
            targets=[("watchdog_0", 9000)],
            service_name="gateway",
            interval=1.0,
            sock=sock,
            log_intervals=True,
        )
        with patch("common.heartbeat.heartbeat_sender.time.monotonic", side_effect=[10.0, 11.25, 11.25]):
            with self.assertLogs("common.heartbeat.heartbeat_sender", level="INFO") as cm:
                sender.send()
                sender.send()
        self.assertTrue(any("inicial" in msg for msg in cm.output))
        self.assertTrue(any("delta=1.250s" in msg for msg in cm.output))

    def test_resolves_target_hostnames_once_on_init(self):
        sock = DummySocket()
        with patch("common.heartbeat.heartbeat_sender.socket.gethostbyname", return_value="172.20.0.5") as mock_dns:
            sender = ManualHeartbeatSender(
                targets=[("watchdog_0", 9000)],
                service_name="gateway",
                interval=1.0,
                sock=sock,
            )
            sender.send()
            sender.send()

        mock_dns.assert_called_once_with("watchdog_0")
        self.assertEqual(sender.targets[0], ("172.20.0.5", 9000))
        self.assertEqual(len(sock.sent), 2)


if __name__ == "__main__":
    unittest.main()
