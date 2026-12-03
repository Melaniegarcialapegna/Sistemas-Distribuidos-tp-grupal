import os
import sys
import time
import unittest
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "../src")))

# Mock pika if not installed locally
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

# Configuración de variables de entorno requeridas para el módulo watchdog.main
REQUIRED_ENV_VARS = {
    "RABBITMQ_HOST": "localhost",
    "HEARTBEAT_INTERVAL": "1.0",
    "HEARTBEAT_TIMEOUT": "3.0",
    "INITIAL_GRACE_PERIOD": "5.0",
    "REVIVE_GRACE_PERIOD": "5.0",
    "WATCHLIST": "worker_0,worker_1",
    "REPLICA_ID": "0",
    "TOTAL_WATCHDOGS": "3",
    "ELECTION_TIMEOUT": "1.0",
    "HEARTBEAT_EXCHANGE_NAME": "heartbeat_exchange",
    "WATCHDOG_EXCHANGE_NAME": "watchdog_exchange",
}
for key, val in REQUIRED_ENV_VARS.items():
    os.environ.setdefault(key, val)

from watchdog.main import Watchdog
from common.message_protocol.internal import TLVDeserializer, TLVSerializer
from common.message_protocol.msgtype import BullyMessageType, HeartbeatMessageType
from common.utils import get_watchdog_config


class DummyMiddlewareHandler:
    def __init__(self):
        self.subscribed_exchanges = []
        self.scheduled_callbacks = []
        self.sent_messages = []
        self.closed = False
        self.started_consuming = False

    def subscribe_to_exchange(self, exchange_name, routing_keys, callback, exchange_type="direct", queue_name=None, exclusive=None):
        self.subscribed_exchanges.append({
            "exchange": exchange_name,
            "routing_keys": routing_keys,
            "callback": callback,
            "type": exchange_type,
            "queue_name": queue_name,
            "exclusive": exclusive,
        })
        return queue_name

    def call_later(self, delay, callback):
        self.scheduled_callbacks.append((delay, callback))

    def send(self, destination, payload, routing_keys=None):
        self.sent_messages.append((destination, payload, routing_keys))

    def broadcast(self, exchange, payload):
        self.sent_messages.append((exchange, payload, [""]))

    def start_consuming(self):
        self.started_consuming = True

    def close(self):
        self.closed = True


class TestWatchdog(unittest.TestCase):
    def setUp(self):
        self.handler = DummyMiddlewareHandler()
        self.mock_docker = MagicMock()
        self.mock_container = MagicMock()
        self.mock_docker.containers.get.return_value = self.mock_container

    def _create_watchdog(
        self,
        replica_id=0,
        total_watchdogs=3,
        heartbeat_interval=1.0,
        heartbeat_timeout=3.0,
        election_timeout=1.0,
        watchlist=None,
        initial_grace_period=5.0,
        revive_grace_period=5.0,
    ):
        return Watchdog(
            rabbitmq_host="localhost",
            heartbeat_interval=heartbeat_interval,
            heartbeat_timeout=heartbeat_timeout,
            watchlist=watchlist if watchlist is not None else ["worker_0"],
            replica_id=replica_id,
            total_watchdogs=total_watchdogs,
            election_timeout=election_timeout,
            watchdog_exchange_name="wd_ex",
            initial_grace_period=initial_grace_period,
            revive_grace_period=revive_grace_period,
            heartbeat_targets=[("127.0.0.1", 0)],
            heartbeat_tcp_port=0,
            middleware_handler=self.handler,
            docker_client=self.mock_docker,
        )

    def test_start_subscribes_to_control_exchange_and_starts_tcp_receiver(self):
        wd = self._create_watchdog(replica_id=1, total_watchdogs=3)
        observed = {}

        def _check_while_running():
            observed["sock"] = wd._tcp_sock
            observed["thread"] = wd._tcp_thread
            observed["alive"] = wd._tcp_thread.is_alive() if wd._tcp_thread else False

        self.handler.start_consuming = _check_while_running
        wd.start()

        # Debe haberse suscripto solo al exchange direct de control (heartbeats van por TCP)
        self.assertEqual(len(self.handler.subscribed_exchanges), 1)

        ctrl_sub = self.handler.subscribed_exchanges[0]
        self.assertEqual(ctrl_sub["exchange"], "wd_ex")
        self.assertEqual(ctrl_sub["type"], "direct")
        self.assertEqual(ctrl_sub["queue_name"], "watchdog_ctrl_1")
        self.assertEqual(ctrl_sub["routing_keys"], ["watchdog_1", "watchdog_broadcast"])
        self.assertTrue(ctrl_sub["exclusive"])
        self.assertIsNotNone(observed.get("sock"))
        self.assertIsNotNone(observed.get("thread"))
        self.assertTrue(observed.get("alive"))
        self.assertIsNone(wd._tcp_sock)
        self.assertIsNone(wd._tcp_thread)

    def test_tcp_receiver_updates_heartbeat_and_stops_cleanly(self):
        from common.heartbeat import ManualHeartbeatSender

        wd = self._create_watchdog(replica_id=0, total_watchdogs=1, watchlist=["worker_0"], initial_grace_period=0.0)
        old_ts = wd.received_heartbeats["worker_0"]

        # Arrancamos solo el receptor TCP en puerto efímero
        wd._start_tcp_receiver()
        port = wd._tcp_sock.getsockname()[1]

        sender = ManualHeartbeatSender(targets=[("127.0.0.1", port)], service_name="worker_0", interval=1.0)
        try:
            time.sleep(0.02)
            sender.send()
            deadline = time.time() + 1.0
            while wd.received_heartbeats["worker_0"] == old_ts and time.time() < deadline:
                time.sleep(0.01)
            self.assertGreater(wd.received_heartbeats["worker_0"], old_ts)
        finally:
            sender.close()
            wd.stop()
        self.assertIsNone(wd._tcp_thread)

    def test_startup_highest_id_becomes_leader_directly(self):
        # Replica 2 es la mayor (total_watchdogs=3)
        wd = self._create_watchdog(replica_id=2, total_watchdogs=3)
        wd.start_election()

        # Al ser el mayor ID, gana directamente sin esperar
        self.assertTrue(wd.is_leader)
        self.assertEqual(wd.leader_id, 2)

        # Debe haber emitido COORDINATOR a watchdog_broadcast
        self.assertTrue(len(self.handler.sent_messages) > 0)
        dest, payload, rks = self.handler.sent_messages[-1]
        self.assertEqual(dest, "wd_ex")
        self.assertEqual(rks, ["watchdog_broadcast"])

        msg = TLVDeserializer.deserialize_message(payload)
        self.assertIsInstance(msg, BullyMessageType)
        self.assertEqual(msg.action, "COORDINATOR")
        self.assertEqual(msg.sender_id, 2)

    def test_startup_lower_id_sends_election_and_becomes_leader_on_timeout(self):
        # Replica 1 inicia elección; tiene a replica 2 por encima
        wd = self._create_watchdog(replica_id=1, total_watchdogs=3, election_timeout=1.0)
        wd.start_election()

        self.assertTrue(wd.is_electing)
        self.assertFalse(wd.is_leader)

        # Debe haber enviado ELECTION con routing_key "watchdog_2"
        election_sent = False
        for dest, payload, rks in self.handler.sent_messages:
            if dest == "wd_ex" and rks == ["watchdog_2"]:
                msg = TLVDeserializer.deserialize_message(payload)
                if msg.action == "ELECTION" and msg.sender_id == 1:
                    election_sent = True
                    break
        self.assertTrue(election_sent)

        # Simulamos que watchdog_2 expiró su heartbeat antes de ganar la elección
        wd.received_heartbeats["watchdog_2"] = 0

        # Disparamos el timer de timeout de elección (nadie respondió OK)
        _, timeout_cb = self.handler.scheduled_callbacks[-1]
        timeout_cb()

        # Replica 1 se proclama líder
        self.assertTrue(wd.is_leader)
        self.assertEqual(wd.leader_id, 1)

        wd._join_revive_threads(timeout=2.0)

        # Y revive al nodo 2 cuyo heartbeat expiró
        self.mock_docker.containers.get.assert_called_with("watchdog_2")
        self.mock_container.restart.assert_called()

    def test_become_leader_does_not_restart_healthy_booting_higher_node(self):
        # Si watchdog_2 está dentro de su ventana de gracia, no consulta Docker ni lo reinicia
        wd = self._create_watchdog(replica_id=1, total_watchdogs=3, initial_grace_period=5.0)

        wd.become_leader()

        self.mock_docker.containers.get.assert_not_called()
        self.mock_container.start.assert_not_called()
        self.mock_container.restart.assert_not_called()

    def test_become_leader_restarts_running_but_timed_out_higher_node(self):
        # Si watchdog_2 figura running pero su heartbeat expiró, sí lo reinicia
        self.mock_container.status = "running"
        wd = self._create_watchdog(
            replica_id=1,
            total_watchdogs=3,
            heartbeat_timeout=2.0,
            initial_grace_period=0.0,
        )
        wd.received_heartbeats["watchdog_2"] = time.time() - 5.0

        wd.become_leader()
        wd._join_revive_threads(timeout=2.0)

        self.mock_docker.containers.get.assert_called_with("watchdog_2")
        self.mock_container.restart.assert_called_once()

    def test_ok_received_schedules_coordinator_timeout_and_retries_election(self):
        wd = self._create_watchdog(replica_id=1, total_watchdogs=3, election_timeout=1.0)
        wd.start_election()
        gen_before = wd._election_generation

        # Simulamos llegada de OK desde replica 2
        ok_msg = BullyMessageType(payload=["OK", 2])
        wd._handle_election_message(TLVSerializer.serialize_message(ok_msg))
        self.assertTrue(wd.ok_received)

        # Disparamos el election timeout: debe programar el coordinator timeout (2 * election_timeout)
        _, election_cb = self.handler.scheduled_callbacks[-1]
        election_cb()
        self.assertFalse(wd.is_leader)
        self.assertTrue(wd.is_electing)

        delay, coord_cb = self.handler.scheduled_callbacks[-1]
        self.assertEqual(delay, 2.0)

        # Si el coordinador nunca anunció, el timeout reinicia la elección
        coord_cb()
        self.assertGreater(wd._election_generation, gen_before)
        self.assertFalse(wd.ok_received)
        self.assertTrue(wd.is_electing)

    def test_election_message_from_lower_id_replies_ok_and_starts_election(self):
        # Replica 1 recibe ELECTION de replica 0
        wd = self._create_watchdog(replica_id=1, total_watchdogs=3)

        election_msg = BullyMessageType(payload=["ELECTION", 0])
        payload = TLVSerializer.serialize_message(election_msg)

        mock_ack = MagicMock()
        wd._handle_election_message(payload, ack=mock_ack)

        mock_ack.assert_called_once()

        # Debe haber respondido OK a watchdog_0
        ok_sent = False
        for dest, p, rks in self.handler.sent_messages:
            if dest == "wd_ex" and rks == ["watchdog_0"]:
                msg = TLVDeserializer.deserialize_message(p)
                if msg.action == "OK" and msg.sender_id == 1:
                    ok_sent = True
                    break
        self.assertTrue(ok_sent)

        # Y Replica 1 debió iniciar su propia elección hacia Replica 2
        self.assertTrue(wd.is_electing)

    def test_ok_message_received_marks_ok_received(self):
        wd = self._create_watchdog(replica_id=0, total_watchdogs=3)
        wd.is_electing = True
        wd.ok_received = False

        ok_msg = BullyMessageType(payload=["OK", 1])
        payload = TLVSerializer.serialize_message(ok_msg)

        wd._handle_election_message(payload)

        self.assertTrue(wd.ok_received)

    def test_coordinator_announcement_sets_leader_and_updates_role(self):
        wd = self._create_watchdog(replica_id=0, total_watchdogs=3)
        wd.is_electing = True
        wd.is_leader = True  # simulamos estado previo

        coord_msg = BullyMessageType(payload=["COORDINATOR", 2])
        payload = TLVSerializer.serialize_message(coord_msg)

        wd._handle_election_message(payload)

        self.assertFalse(wd.is_electing)
        self.assertFalse(wd.is_leader)
        self.assertEqual(wd.leader_id, 2)

    def test_lower_id_claiming_coordinator_triggers_bully_election(self):
        # Replica 2 recibe COORDINATOR de replica 1 (menor ID)
        wd = self._create_watchdog(replica_id=2, total_watchdogs=3)

        coord_msg = BullyMessageType(payload=["COORDINATOR", 1])
        payload = TLVSerializer.serialize_message(coord_msg)

        wd._handle_election_message(payload)

        # Replica 2 no lo acepta, gana de inmediato y se proclama líder
        self.assertTrue(wd.is_leader)
        self.assertEqual(wd.leader_id, 2)

    def test_leader_heartbeat_timeout_triggers_election(self):
        # Replica 0 tiene a replica 2 como líder
        wd = self._create_watchdog(
            replica_id=0,
            total_watchdogs=3,
            heartbeat_timeout=2.0,
            initial_grace_period=0.0,
        )
        wd.leader_id = 2

        # Simulamos que pasaron 5s sin heartbeats del líder
        wd.received_heartbeats["watchdog_2"] = time.time() - 5.0

        wd._check_timeouts()

        # Debe haber disparado una elección
        self.assertTrue(wd.is_electing)

    def test_non_leader_death_revived_by_leader(self):
        # Replica 2 es el líder
        wd = self._create_watchdog(
            replica_id=2,
            total_watchdogs=3,
            heartbeat_timeout=2.0,
            initial_grace_period=0.0,
        )
        wd.is_leader = True
        wd.leader_id = 2

        # Replica 0 deja de emitir latidos
        wd.received_heartbeats["watchdog_0"] = time.time() - 5.0

        wd._check_timeouts()
        wd._join_revive_threads(timeout=2.0)

        # Como es líder, revive a watchdog_0
        self.mock_docker.containers.get.assert_called_with("watchdog_0")
        self.mock_container.restart.assert_called()

    def test_handle_heartbeat_updates_timestamp_and_acks(self):
        wd = self._create_watchdog(watchlist=["worker_0"], initial_grace_period=0.0)

        old_timestamp = wd.received_heartbeats.get("worker_0")
        time.sleep(0.01)

        heartbeat = HeartbeatMessageType(payload=["worker_0"])
        payload = TLVSerializer.serialize_message(heartbeat)
        mock_ack = MagicMock()

        wd._handle_heartbeat(payload, ack=mock_ack)

        new_timestamp = wd.received_heartbeats["worker_0"]
        self.assertGreater(new_timestamp, old_timestamp)
        mock_ack.assert_called_once()

    def test_missing_environment_variable_raises_key_error(self):
        for required_key in REQUIRED_ENV_VARS.keys():
            partial_env = {k: v for k, v in REQUIRED_ENV_VARS.items() if k != required_key}
            with patch.dict(os.environ, partial_env, clear=True):
                with self.assertRaises(KeyError):
                    get_watchdog_config()

    def test_service_specific_heartbeat_timeouts(self):
        wd = Watchdog(
            rabbitmq_host="localhost",
            heartbeat_interval=1.0,
            heartbeat_timeout=2.0,
            watchlist=["word_counter_0", "word_counter_1", "tokenizer_0"],
            replica_id=2,
            total_watchdogs=3,
            election_timeout=2.0,
            watchdog_exchange_name="wd_ex",
            initial_grace_period=0.0,
            revive_grace_period=0.0,
            service_timeouts="word_counter=6.0,word_counter_1=8.0",
            middleware_handler=self.handler,
            docker_client=self.mock_docker,
            heartbeat_sender=MagicMock(),
        )
        wd.is_leader = True
        now = time.time()
        # A 3s de silencio: tokenizer_0 (default 2.0s) expira; word_counter_0 (6.0s) y word_counter_1 (8.0s) no
        wd.received_heartbeats["tokenizer_0"] = now - 3.0
        wd.received_heartbeats["word_counter_0"] = now - 3.0
        wd.received_heartbeats["word_counter_1"] = now - 7.0
        wd.received_heartbeats["watchdog_0"] = now
        wd.received_heartbeats["watchdog_1"] = now

        wd._check_timeouts()
        wd._join_revive_threads(timeout=2.0)

        self.mock_docker.containers.get.assert_called_once_with("tokenizer_0")
        self.mock_container.restart.assert_called_once()


if __name__ == "__main__":
    unittest.main()
