"""
Suite de tests deterministas de regresión para los hallazgos de la auditoría sobre `main`.

Organizados en 3 grupos por severidad:
- TestAuditAltaQueries: pérdida de datos, duplicados y deadlocks en Q1-Q5.
- TestAuditAltaGatewayYPersistencia: bugs críticos de Gateway, WAL y colisiones de estado.
- TestAuditMediaPerformanceYCoordinacion: bottlenecks de disco, compactación, disconnect y Watchdog.

Ejecutar todo:
    PYTHONPATH=python:python/src python3 -m unittest python/tests/test_audit_regressions.py -v

Ejecutar un solo grupo de severidad:
    PYTHONPATH=python:python/src python3 -m unittest python.tests.test_audit_regressions.TestAuditAltaQueries -v
"""

import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

ROOT_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
SRC_DIR = os.path.join(ROOT_DIR, "src")
for p in (
    ROOT_DIR,
    SRC_DIR,
    os.path.join(SRC_DIR, "average_filter"),
):
    if p not in sys.path:
        sys.path.insert(0, p)

# Stub de pika si no está instalado en el entorno local (igual que test_rabbitmq_handler.py)
try:
    import pika  # noqa: F401
    import pika.exceptions  # noqa: F401
except ImportError:
    class AMQPError(Exception): pass
    class AMQPConnectionError(AMQPError): pass
    class ConnectionClosed(AMQPConnectionError): pass
    class ConnectionClosedByBroker(ConnectionClosed): pass
    class StreamLostError(AMQPConnectionError): pass
    class ChannelWrongStateError(AMQPError): pass

    mock_pika = MagicMock()
    mock_pika_exc = MagicMock()
    mock_pika_exc.AMQPError = AMQPError
    mock_pika_exc.AMQPConnectionError = AMQPConnectionError
    mock_pika_exc.ConnectionClosed = ConnectionClosed
    mock_pika_exc.ConnectionClosedByBroker = ConnectionClosedByBroker
    mock_pika_exc.StreamLostError = StreamLostError
    mock_pika_exc.ChannelWrongStateError = ChannelWrongStateError
    mock_pika.exceptions = mock_pika_exc
    sys.modules["pika"] = mock_pika
    sys.modules["pika.exceptions"] = mock_pika_exc

from common.eof_coordinator.exchange_eof_coordinator import ExchangeEofCoordinator
from common.message_protocol.external import Query
from common.message_protocol.internal import TLVDeserializer, TLVSerializer
from common.message_protocol.msgtype import (
    BatchMessageType,
    DisconnectMessageType,
    EOFMessageType,
)
from common.persistence.wal_log import StateManager
from common.word_item import WordItem
from average_filter.main import AverageFilterWorker
from join_top_20.main import JoinTop20Worker
from sum.main import SumWorker
from result_dispatcher.result_dispatcher import ResultDispatcher
from gateway.message_handler.message_handler import MessageHandler
from watchdog.main import Watchdog
import generate_compose as gc


def _decoded_sent_messages(mock_output_handler):
    """Decodifica todos los payloads enviados via output_handler.send(...)"""
    decoded = []
    for call in mock_output_handler.send.call_args_list:
        payload = call.args[1]
        decoded.append(TLVDeserializer.deserialize_message(payload))
    return decoded


# =============================================================================
# GRUPO 1: SEVERIDAD ALTA - QUERIES (pérdida de datos, duplicados, deadlocks)
# =============================================================================
class TestAuditAltaQueries(unittest.TestCase):
    def setUp(self):
        self.tmp_dir = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.tmp_dir.cleanup()

    def _make_average_filter(self, state_subdir="af_0", store_subdir="store_0"):
        state_dir = os.path.join(self.tmp_dir.name, state_subdir)
        store_path = os.path.join(self.tmp_dir.name, store_subdir)
        with patch("common.base_worker.base_worker.middleware.RabbitMQHandler") as mock_rmq:
            mock_rmq.return_value = MagicMock()
            worker = AverageFilterWorker(
                batch_size=10,
                host="localhost",
                exchange_control="average_filter_control",
                recent_queue="recent_queue",
                average_exchange="average",
                results_queue="results_queue",
                tokenizer_replicas=1,
                sum_join_amount=1,
                store_path=store_path,
                replica_id=0,
                state_dir=state_dir,
                snapshot_every=100,
            )
            worker.input_handler = MagicMock()
            worker._recover_state()
            worker.totals.coordinator.recover()
            worker.eof_coordinator.recover()
            return worker

    def test_01_q5_average_filter_must_not_send_premature_eof_on_set_average_or_batch_end(self):
        """Hallazgo #1: _set_average y _on_recent_batch_end llaman _flush_all (manda EOF prematuro de Q5)."""
        worker = self._make_average_filter()
        try:
            # 1. Llegan artículos recientes antes del promedio -> se guardan en RecentStore
            worker.recent.visit_batch(BatchMessageType([["https://en.wikipedia.org/wiki/A", 50]], 1, batch_id=0))
            # 2. Llega el promedio (todavía NO llegaron las barreras de recent ni totals)
            worker.totals.visit_batch(BatchMessageType([[20, 1]], 1, batch_id=10))
            # 3. Llega otro batch reciente después del promedio
            worker.recent.visit_batch(BatchMessageType([["https://en.wikipedia.org/wiki/B", 60]], 1, batch_id=1))

            sent = _decoded_sent_messages(worker.output_handler)
            eofs = [m for m in sent if isinstance(m, EOFMessageType)]
            batches = [m for m in sent if isinstance(m, BatchMessageType)]

            self.assertGreaterEqual(len(batches), 2, "Debe flushear los batches de resultados Q5")
            self.assertEqual(
                len(eofs),
                0,
                f"No debe emitir EOF de Q5 antes de completar ambas barreras; emitió {len(eofs)} EOF(s)",
            )
        finally:
            worker.stop()

    def test_02_q5_average_filter_total_barrier_without_old_articles_must_not_crash(self):
        """Hallazgo #2: _on_total_barrier llama _set_average(client_id, 0) sin batch_id -> TypeError."""
        worker = self._make_average_filter()
        try:
            # Cliente sin artículos viejos: llega barrera de totals sin haber recibido _on_total_data
            worker._on_total_barrier(client_id=1)
            self.assertEqual(worker.clients_average.get(1), 0)
        finally:
            worker.stop()

    def test_03_q5_average_filter_barrier_crash_must_not_double_count_same_stream(self):
        """Hallazgo #3: barriers[client_id] como contador entero dispara EOF prematuro si un mismo stream re-dispara tras crash."""
        worker1 = self._make_average_filter()
        try:
            # Simula que totals llegó a la barrera y persistió barriers[1] = 1,
            # pero cayó ANTES de que totals.coordinator persistiera _OP_BARRIER.
            worker1._set_average(1, 20.0, batch_id=0)
            worker1.output_handler.send.reset_mock()
            worker1._barrier_reached(1)
            self.assertEqual(worker1.barriers.get(1), 1)
        finally:
            worker1.stop()

        # Reinicia sobre el mismo state_dir: totals vuelve a disparar _on_total_barrier(1)
        # mientras `recent` TODAVÍA NO terminó.
        worker2 = self._make_average_filter()
        try:
            worker2._on_total_barrier(1)
            sent = _decoded_sent_messages(worker2.output_handler)
            eofs = [m for m in sent if isinstance(m, EOFMessageType)]
            self.assertEqual(
                len(eofs),
                0,
                "Re-disparar la barrera del mismo stream tras crash no debe cerrar Q5 antes de que termine recent",
            )
        finally:
            worker2.stop()

    def test_04_q5_batch_key_must_not_collide_after_average_filter_restart(self):
        """Hallazgo #4 (Q5): tras reiniciar average_filter, batch_id vuelve a 1 y colisiona el batch_key en ResultDispatcher."""
        published = []
        dispatcher = ResultDispatcher(
            expected_eofs={Query.Q5: 1},
            publish=lambda cid, raw, final, key: published.append((cid, final, key)),
            dedup_queries=(Query.Q1, Query.Q2),
            state_dir=os.path.join(self.tmp_dir.name, "rd"),
        )
        dispatcher.recover()
        try:
            # Batch 1 emitido por average_filter_0 antes de reiniciarse (batch_id = 1)
            b1 = TLVSerializer.serialize_message(
                BatchMessageType([[Query.Q5, "0", "https://en.wikipedia.org/wiki/A", 50]], 1, batch_id=1)
            )
            # Batch 2 DISTINTO emitido por average_filter_0 tras reiniciarse (batch_id reseteado a 1)
            b2 = TLVSerializer.serialize_message(
                BatchMessageType([[Query.Q5, "0", "https://en.wikipedia.org/wiki/B", 60]], 1, batch_id=1)
            )
            dispatcher.handle(b1)
            dispatcher.handle(b2)

            self.assertEqual(len(published), 2)
            key1, key2 = published[0][2], published[1][2]
            self.assertNotEqual(
                key1,
                key2,
                f"Batches Q5 distintos no pueden compartir batch_key ({key1}) o ResponseForwarder descartará el segundo",
            )
        finally:
            dispatcher.close()

    def test_05_q4_join_top_20_non_owner_replica_must_not_emit_empty_result(self):
        """Hallazgo #16: con >1 réplica de JoinTop20, las no-dueñas emiten un batch Q4 vacío al recibir EOF."""
        with patch("common.base_worker.base_worker.middleware.RabbitMQHandler") as mock_rmq:
            mock_rmq.return_value = MagicMock()
            worker = JoinTop20Worker(
                batch_size=10,
                host="localhost",
                input_exchange_name="client_affinity_exchange",
                input_exchange_prefix="client_affinity",
                replica_id=1,
                results_queue_name="results_queue",
                top_size=20,
                previous_stage_replicas=1,
                state_dir=os.path.join(self.tmp_dir.name, "jt20"),
                snapshot_every=100,
            )
            worker.recover_state()
            worker.eof_coordinator.recover()
            try:
                # Esta réplica no recibió ningún parcial del cliente 42 (otro JoinTop20 es el dueño)
                worker._on_barrier(42)
                sent = _decoded_sent_messages(worker.output_handler)
                data_batches = [m for m in sent if isinstance(m, BatchMessageType)]
                self.assertEqual(
                    len(data_batches),
                    0,
                    "Una réplica no-dueña de JoinTop20 no debe emitir un batch Q4 vacío",
                )
            finally:
                worker.stop()

    def test_06_exchange_eof_coordinator_must_retry_barrier_after_transient_error(self):
        """Hallazgo #14: si _on_barrier lanza excepción, ExchangeEofCoordinator retiene replica_id y hace deadlock."""
        calls = []

        def flaky_barrier(client_id):
            calls.append(client_id)
            if len(calls) == 1:
                raise RuntimeError("transient broker error")

        coord = ExchangeEofCoordinator(
            replica_id=0,
            previous_stage_replicas=1,
            on_barrier=flaky_barrier,
            state_dir=os.path.join(self.tmp_dir.name, "eof"),
            snapshot_every=10,
        )
        coord.recover()
        try:
            with self.assertRaises(RuntimeError):
                coord.on_eof(client_id=1, count=0, replica_id="0")
            # RabbitMQ reentrega el mismo EOF tras nack()
            coord.on_eof(client_id=1, count=0, replica_id="0")
            self.assertEqual(
                len(calls),
                2,
                "Al reentregarse el EOF tras un fallo transitorio, _on_barrier debe volver a ejecutarse",
            )
        finally:
            coord.close()

    def test_07_stateful_worker_two_wal_split_brain_must_not_emit_empty_on_restart(self):
        """Hallazgo #15: crash entre client_done (WAL del worker) y _OP_BARRIER (WAL del coordinador) re-emite vacío."""
        state_dir = os.path.join(self.tmp_dir.name, "jt20_split")
        with patch("common.base_worker.base_worker.middleware.RabbitMQHandler") as mock_rmq:
            mock_rmq.return_value = MagicMock()
            w1 = JoinTop20Worker(
                batch_size=10,
                host="localhost",
                input_exchange_name="client_affinity_exchange",
                input_exchange_prefix="client_affinity",
                replica_id=0,
                results_queue_name="results_queue",
                top_size=20,
                previous_stage_replicas=1,
                state_dir=state_dir,
                snapshot_every=100,
            )
            w1.recover_state()
            w1.eof_coordinator.recover()
            try:
                w1.visit_batch(BatchMessageType([[[WordItem("apple", 10, 0)], "0"]], 1, batch_id=1))
                # Simula que recibió el EOF (persistido en coordinator WAL) y ejecutó _on_barrier
                # (persistiendo client_done en worker WAL), pero cayó ANTES de persistir _OP_BARRIER.
                w1.eof_coordinator._seen_replicas[1] = {"0"}
                w1.eof_coordinator._persist(1, "eof:0", {"op": "eof", "client_id": 1, "replica_id": "0"})
                w1._on_barrier(1)
            finally:
                w1.stop()

            # Reinicia: recover_state borra data[1] por client_done, luego eof_coordinator.recover()
            w2 = JoinTop20Worker(
                batch_size=10,
                host="localhost",
                input_exchange_name="client_affinity_exchange",
                input_exchange_prefix="client_affinity",
                replica_id=0,
                results_queue_name="results_queue",
                top_size=20,
                previous_stage_replicas=1,
                state_dir=state_dir,
                snapshot_every=100,
            )
            w2.recover_state()
            w2.eof_coordinator.recover()
            try:
                sent = _decoded_sent_messages(w2.output_handler)
                empty_batches = [
                    m for m in sent
                    if isinstance(m, BatchMessageType) and any(row[2] == [] for row in m.payload)
                ]
                self.assertEqual(
                    len(empty_batches),
                    0,
                    "Tras split-brain entre los 2 WALs, no debe re-emitir un top_20 vacío",
                )
            finally:
                w2.stop()

    def test_08_stateful_worker_visit_batch_failure_must_not_lose_wal_delta_on_retry(self):
        """Hallazgo #17: fallo en update_state deja seen_articles sucio en RAM y el reintento escribe delta=0."""
        state_dir = os.path.join(self.tmp_dir.name, "sum_rollback")
        with patch("common.base_worker.base_worker.middleware.RabbitMQHandler") as mock_rmq:
            mock_rmq.return_value = MagicMock()
            w1 = SumWorker(
                batch_size=10,
                host="localhost",
                input_exchange_name="affinity_articles_exchange",
                input_exchange_prefix="affinity_articles",
                sum_join_exchange="sum_join",
                sum_join_amount=1,
                replica_id=0,
                previous_stage_replicas=1,
                state_dir=state_dir,
                snapshot_every=100,
            )
            w1.recover_state()
            try:
                batch = BatchMessageType([[100, "art_1"], [50, "art_2"]], 1, batch_id=7)
                # Primer intento falla al escribir el WAL
                orig_append = w1.state_manager.append
                with patch.object(w1.state_manager, "append", side_effect=OSError("disk glitch")):
                    with self.assertRaises(OSError):
                        w1.visit_batch(batch)
                # Reintento del mismo batch tras nack() en el mismo proceso
                w1.state_manager.append = orig_append
                w1.visit_batch(batch)
            finally:
                w1.stop()

            # Nuevo proceso recupera desde disco: la suma (150, 2) debe haberse persistido en el WAL
            w2 = SumWorker(
                batch_size=10,
                host="localhost",
                input_exchange_name="affinity_articles_exchange",
                input_exchange_prefix="affinity_articles",
                sum_join_exchange="sum_join",
                sum_join_amount=1,
                replica_id=0,
                previous_stage_replicas=1,
                state_dir=state_dir,
                snapshot_every=100,
            )
            w2.recover_state()
            try:
                self.assertEqual(
                    w2.totals.get(1),
                    [150, 2],
                    "El reintento del batch tras fallo transitorio debe persistir el delta real en disco",
                )
            finally:
                w2.stop()


# =============================================================================
# GRUPO 2: SEVERIDAD ALTA - GATEWAY, WAL Y COLISIONES DE ESTADO
# =============================================================================
class TestAuditAltaGatewayYPersistencia(unittest.TestCase):
    def setUp(self):
        self.tmp_dir = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.tmp_dir.cleanup()

    def test_09_gateway_retry_after_save_state_must_not_assign_new_batch_id(self):
        """Hallazgo #5: si gateway cae entre save_state() y ACK, reenvío del cliente no debe recibir un seq nuevo."""
        state_dir = os.path.join(self.tmp_dir.name, "gw_client_1")
        raw_payload = b"raw-parquet-batch-bytes-0"

        mh1 = MessageHandler(client_id=1, state_dir=state_dir, snapshot_every=100)
        mh1.recover_state()
        msg1 = TLVDeserializer.deserialize_message(mh1.serialize_raw_batch(raw_payload))
        mh1.save_state()
        mh1.close_state()

        # Gateway muere antes de enviar ACK -> cliente reconecta y reenvía exactamente raw_payload
        mh2 = MessageHandler(client_id=1, state_dir=state_dir, snapshot_every=100)
        mh2.recover_state()
        try:
            # Si MessageHandler detecta el reenvío (o devuelve None/mismo seq), no puede incrementar sent_batches a 2
            res = mh2.serialize_raw_batch(raw_payload)
            if res is not None:
                msg2 = TLVDeserializer.deserialize_message(res)
                self.assertEqual(
                    msg2.batch_id,
                    msg1.batch_id,
                    f"El reenvío del mismo batch recibió batch_id={msg2.batch_id} en vez de {msg1.batch_id}",
                )
        finally:
            mh2.close_state()

    def test_10_wal_truncated_tail_must_not_corrupt_subsequent_append(self):
        """Hallazgo #11: tras línea truncada sin '\\n', el siguiente append() se pega a la línea rota y se pierde."""
        wal_dir = Path(self.tmp_dir.name) / "wal_trunc"
        sm1 = StateManager(wal_dir, snapshot_every=100)
        sm1.start()
        sm1.append(1, "b1", {"v": 1})
        sm1.close()

        # Simula crash a mitad de escritura dejando una línea JSON incompleta sin salto de línea
        with open(wal_dir / "wal.log", "a", encoding="utf-8") as f:
            f.write('{"lsn": 2, "client_id": 1, "batch_id": "corru')

        # Reinicio 1: recupera b1 y agrega b2
        sm2 = StateManager(wal_dir, snapshot_every=100)
        _, deltas2 = sm2.start()
        self.assertEqual(deltas2, [{"v": 1}])
        sm2.append(1, "b2", {"v": 2})
        sm2.close()

        # Reinicio 2: b2 NO debe haberse perdido por quedar pegado a la línea truncada
        sm3 = StateManager(wal_dir, snapshot_every=100)
        _, deltas3 = sm3.start()
        sm3.close()
        self.assertEqual(
            deltas3,
            [{"v": 1}, {"v": 2}],
            "El delta escrito después de recuperar una línea truncada se perdió en el siguiente reinicio",
        )

    def test_11_tokenizer_and_hasher_state_paths_must_not_collide(self):
        """Hallazgos #12 y #13: tokenizer escribe en average_filter_{i} y hasher monta el volumen de word_counter_{i}."""
        tokenizer_src = Path(SRC_DIR, "tokenizer", "main.py").read_text(encoding="utf-8")
        self.assertNotIn(
            'f"average_filter_',
            tokenizer_src,
            "tokenizer/main.py está usando el directorio de estado de average_filter",
        )

        hasher_block = gc.generate_hashers(count=1, prev_replicas=1, word_counter_replicas=1)
        self.assertNotIn(
            "./state/word_counter_",
            hasher_block,
            "generate_hashers monta el volumen de estado de word_counter en lugar del suyo propio",
        )


# =============================================================================
# GRUPO 3: SEVERIDAD MEDIA - PERFORMANCE, COMPACTACIÓN, DISCONNECT Y WATCHDOG
# =============================================================================
class TestAuditMediaPerformanceYCoordinacion(unittest.TestCase):
    def setUp(self):
        self.tmp_dir = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.tmp_dir.cleanup()

    def test_12_result_dispatcher_q5_batch_must_persist_once_per_batch_not_per_url(self):
        """Hallazgo #23: ResultDispatcher hace 1 append()+fsync() por cada URL de Q5 en vez de 1 por batch."""
        dispatcher = ResultDispatcher(
            expected_eofs={Query.Q5: 1},
            publish=lambda *args: None,
            dedup_queries=(Query.Q1, Query.Q2),
            state_dir=os.path.join(self.tmp_dir.name, "rd_perf"),
            snapshot_every=500,
        )
        dispatcher.recover()
        try:
            rows = [[Query.Q5, "0", f"https://en.wikipedia.org/wiki/Art_{i}", 40 + i] for i in range(10)]
            raw = TLVSerializer.serialize_message(BatchMessageType(rows, 1, batch_id=1))
            with patch.object(dispatcher._wal, "append", wraps=dispatcher._wal.append) as spy_append:
                dispatcher.handle(raw)
                self.assertEqual(
                    spy_append.call_count,
                    1,
                    f"Debe hacer 1 append() por batch de Q5, pero hizo {spy_append.call_count}",
                )
        finally:
            dispatcher.close()

    def test_13_result_dispatcher_disconnect_retry_if_publish_fails(self):
        """Hallazgo #25: _on_disconnect persiste finished antes de _publish('disconnect'); si falla, nunca se avisa al gateway."""
        attempts = []

        def flaky_publish(cid, raw, final, key):
            attempts.append(key)
            if len(attempts) == 1:
                raise RuntimeError("broker down")

        dispatcher = ResultDispatcher(
            expected_eofs={Query.Q1: 1},
            publish=flaky_publish,
            state_dir=os.path.join(self.tmp_dir.name, "rd_disc"),
        )
        dispatcher.recover()
        try:
            disc_msg = TLVSerializer.serialize_message(DisconnectMessageType([], 1))
            with self.assertRaises(RuntimeError):
                dispatcher.handle(disc_msg)
            # Reentrega tras nack()
            dispatcher.handle(disc_msg)
            self.assertEqual(
                len(attempts),
                2,
                "Al reentregarse DisconnectMessageType tras fallo en _publish, debe volver a publicar 'disconnect'",
            )
        finally:
            dispatcher.close()

    def test_14_watchdog_revive_if_needed_must_set_grace_period_to_avoid_double_restart(self):
        """Hallazgo #19: _revive_if_needed no actualiza received_heartbeats con revive_grace_period -> doble restart."""
        mock_rmq = MagicMock()
        mock_docker = MagicMock()
        mock_container = MagicMock()
        mock_docker.containers.get.return_value = mock_container
        mock_hb = MagicMock()

        wd = Watchdog(
            rabbitmq_host="localhost",
            heartbeat_interval=0.2,
            heartbeat_timeout=2.0,
            watchlist=["gateway"],
            replica_id=1,
            total_watchdogs=3,
            election_timeout=2.0,
            watchdog_exchange_name="watchdog_exchange",
            initial_grace_period=0.0,
            revive_grace_period=5.0,
            middleware_handler=mock_rmq,
            docker_client=mock_docker,
            heartbeat_sender=mock_hb,
        )
        # Simulamos que watchdog_2 expiró hace 10s
        wd.received_heartbeats["watchdog_2"] = time.time() - 10.0
        wd._revive_if_needed("watchdog_2", now=time.time())

        # Tras revivir, debe tener período de gracia para que _check_timeouts no lo reinicie otra vez 0.2s después
        self.assertGreater(
            wd.received_heartbeats["watchdog_2"],
            time.time(),
            "_revive_if_needed debe actualizar received_heartbeats[service] con revive_grace_period",
        )

    def test_15_generate_compose_zero_watchdogs_must_include_network_for_rabbitmq_ip(self):
        """Hallazgo #22: con -w 0, rabbitmq tiene ipv4_address pero se omite la sección networks."""
        replicas = {
            "ARTICLE_SPLITTER": 1,
            "YEAR_FILTER": 1,
            "LANGUAGE_FILTER": 1,
            "RESULT_DISPATCHER": 1,
        }
        yaml_text = gc.generate_compose([1], replicas, watchdog_count=0)
        if "ipv4_address:" in yaml_text:
            self.assertIn(
                "networks:\n  default:\n    ipam:",
                yaml_text,
                "Si rabbitmq define ipv4_address, el compose debe definir networks.default.ipam incluso con -w 0",
            )


if __name__ == "__main__":
    unittest.main()
