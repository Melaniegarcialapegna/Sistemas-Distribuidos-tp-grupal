from abc import ABC, abstractmethod
import logging
import signal
import sys

from common import middleware, message_protocol
from common.heartbeat import HeartbeatSender
from common.message_protocol import internal
from common.utils import seq_replica_index, client_replica_index
from common.message_protocol import msgtype as msg
from common.utils import get_heartbeat_config

class BaseWorker(ABC):

    def __init__(self, batch_size, host):
        self.batch_size = batch_size
        self.outgoing_batches = {}  # {client_id: {target_key: [item1, item2, ...]}}
        self.output_queues = set()
        self.output_exchanges = {}  # {exchange_name: [routing_key1, routing_key2, ...]}
        self.emitted_counts = {}  # {client_id: {target_key: count}}
        self.host = host
        self.eof_coordinator = None  # SubclassResponsibility: cada subclase tiene que crear su EOFCoordinator
        self.input_handler = None
        self.output_handler = None
        self.heartbeat_sender = None
        self.result_query_id = None 
        self._stopping = False
        self.suscribe_signal()
        self.output_handler = middleware.RabbitMQHandler(self.host)
        self._current_batch_id = None # batch_id del batch que se esta procesando
        self.forward_empty_batches = False  
        self.seq_destinations = set() 
        self.seq_exchanges = {}  # {exchange_name: (routing_key_prefix, next_stage_replicas)}
        self.client_exchanges = {}   # {exchange_name: (routing_key_prefix, dispatchers)}

    def _init_heartbeat(self):
        if self.heartbeat_sender is not None:
            return
        hb_config = get_heartbeat_config(required=False, require_service_name=True)
        if not hb_config:
            return

        self.heartbeat_sender = HeartbeatSender(
            targets=hb_config.targets,
            service_name=hb_config.service_name,
            interval=hb_config.interval,
            middleware_handler=self.input_handler,
            log_intervals=hb_config.log_intervals,
        )

    def _start_heartbeat(self):
        self._init_heartbeat()
        if self.heartbeat_sender is None:
            return

        self.heartbeat_sender.start()
        logging.info(
            f"[{self.heartbeat_sender.service_name}] HeartbeatSender started via UDP to "
            f"{self.heartbeat_sender.targets} (interval={self.heartbeat_sender.interval}s)"
        )

    def setup(self):
        """Configura la suscripción de entrada a RabbitMQ antes de consumir mensajes."""
        pass

    def start(self):
        try:
            recover = getattr(getattr(self, "eof_coordinator", None), "recover", None)
            if recover:
                recover()  # reconstruye seqs vistos/total/barreras desde disco antes de consumir
            if self.input_handler is None:
                self.setup()
            if self.input_handler:
                self._start_heartbeat()
                logging.info("Starting to consume messages...")
                self.input_handler.start_consuming()
            else:
                logging.error("Input handler was not configured before start()")
        except Exception as e:
            if not self._stopping:
                logging.exception(f"Error while consuming messages: {e}")
        finally:
            self.stop()

    def stop(self):
        close = getattr(getattr(self, "eof_coordinator", None), "close", None)
        if close:
            try:
                close()
            except Exception as e:
                logging.debug(f"Error while closing eof coordinator: {e}")
        if getattr(self, "heartbeat_sender", None):
            try:
                self.heartbeat_sender.stop()
            except Exception as e:
                logging.debug(f"Error while stopping heartbeat sender: {e}")
            finally:
                self.heartbeat_sender = None
        if getattr(self, "input_handler", None):
            try:
                self.input_handler.close()
            except Exception as e:
                logging.debug(f"Error while closing input handler: {e}")
            finally:
                self.input_handler = None
        if getattr(self, "output_handler", None):
            try:
                self.output_handler.close()
            except Exception as e:
                logging.debug(f"Error while closing output handler: {e}")
            finally:
                self.output_handler = None

    def emit(self, client_id, destination, item, routing_keys=None):
        target_key = (destination, tuple(routing_keys) if routing_keys else None)
        batch = self.outgoing_batches.setdefault(client_id, {}).setdefault(target_key, [])
        batch.append(item)
        queue_counts = self.emitted_counts.setdefault(client_id, {})
        queue_counts[target_key] = queue_counts.get(target_key, 0) + 1
        if self._current_batch_id is None and len(batch) >= self.batch_size: 
            self.flush_batch(client_id, destination, routing_keys)

    def flush_batch(self, client_id, destination, routing_keys=None, force=False):
        target_key = (destination, tuple(routing_keys) if routing_keys else None)
        batch = self.outgoing_batches.get(client_id, {}).pop(target_key, [])
        if not batch and not force:
            return 
        message = msg.BatchMessageType(batch, client_id, self._current_batch_id)
        self.output_handler.send(
            destination,
            message_protocol.internal.TLVSerializer.serialize_message(message),
            routing_keys=routing_keys,
        )

    def _handle_message(self, msg, ack, nack):
        try:
            message = message_protocol.internal.TLVDeserializer.deserialize_message(msg)
            message.visit(self)
            ack()
        except Exception as e:
            logging.exception(f"Error while handling message: {e}")
            nack()

    def visit_data(self, data_message):
        self.process_data(data_message.from_client_id, data_message.payload)
        self.eof_coordinator.on_data_processed(data_message.from_client_id, 1)  # Notify that one message has been processed

    def visit_batch(self, batch_message):
        client_id = batch_message.from_client_id
        batch_id = batch_message.batch_id
        if self.eof_coordinator.already_processed(client_id, batch_id):
            # Reavisa que lo tiene : si la replica se cayo despues de guardar el seq y antes
            # de publicar PROCESSED las demas replicas no se enteraron y su barrera quedaria colgada
            self.eof_coordinator.on_batch_processed(client_id, batch_id)
            return
        self._current_batch_id = batch_message.batch_id
        try:
            for payload in batch_message.payload:
                self.process_data(client_id, payload)
            self._flush_pending(client_id)
        except Exception:
            self.outgoing_batches.pop(client_id, None) #descarto lo emitido a medias
            raise
        finally:
            self._current_batch_id = None
        self.eof_coordinator.on_data_processed(client_id, len(batch_message.payload))
        self.eof_coordinator.on_batch_processed(client_id, batch_message.batch_id)

    def visit_eof(self, eof_message):
        replica_id = str(eof_message.payload[1]) if len(eof_message.payload) > 1 else None
        self.eof_coordinator.on_eof(eof_message.from_client_id, eof_message.payload[0], replica_id)  # Notify that an EOF has been received with the count of messages processed

    def visit_control(self, control_message):
        self.eof_coordinator.on_control(control_message.payload, control_message.from_client_id)


    def visit_disconnect(self, disconnect_message):
        client_id = disconnect_message.from_client_id
        logging.info(f"Client {client_id} disconnected.")
        self.cleanup_client(client_id)
        if not disconnect_message.payload:
            self._broadcast_disconnect(client_id)
            self._propagate_disconnect(client_id)

    def _broadcast_disconnect(self, client_id):
        control_exchange = getattr(self, "control_exchange_name", None)
        if not control_exchange or self.input_handler is None:
            return
        serialized = message_protocol.internal.TLVSerializer.serialize_message(
            msg.DisconnectMessageType(["control"], client_id)
        )
        self.input_handler.send(
            control_exchange,
            serialized,
            routing_keys=[getattr(self, "control_routing_key", "")],
        )

    def _propagate_disconnect(self, client_id):
        serialized = message_protocol.internal.TLVSerializer.serialize_message(
            msg.DisconnectMessageType([], client_id)
        )
        for queue_name in self.output_queues:
            self.output_handler.send(queue_name, serialized)
        for exchange_name, r_keys in self.output_exchanges.items():
            if exchange_name in self.client_exchanges:
                owner_rk = self._client_routing_key(client_id, exchange_name)
                self.output_handler.send(exchange_name, serialized, routing_keys=[owner_rk])
            else:
                for rk in r_keys:
                    self.output_handler.send(exchange_name, serialized, routing_keys=[rk])

    def cleanup_client(self, client_id):
        """Limpia el estado en memoria del worker base y del coordinador para un cliente."""
        self.outgoing_batches.pop(client_id, None)
        self.emitted_counts.pop(client_id, None)
        if self.eof_coordinator is not None:
            self.eof_coordinator.on_disconnect(client_id)

    def _flush_all(self, client_id, total_batches=None):
        client_counts = self.emitted_counts.pop(client_id, {})
        result_replica_id = (
            self.eof_coordinator.replica_id
            if self.eof_coordinator is not None
            else getattr(self, "replica_id", "default")
        )

        for queue_name in self.output_queues:
            self.flush_batch(client_id, queue_name)
            count = client_counts.get((queue_name, None), 0)
            if self.result_query_id is not None:
                eof_payload = [self.result_query_id, str(result_replica_id)]
            elif queue_name in self.seq_destinations and total_batches is not None:
                eof_payload = [total_batches]
            else:
                eof_payload = [count]
            eof_message = msg.EOFMessageType(eof_payload, client_id)
            
            self.output_handler.send(
                queue_name,
                message_protocol.internal.TLVSerializer.serialize_message(eof_message),
            )

        for exchange_name, r_keys in self.output_exchanges.items():
            if exchange_name in self.client_exchanges:
                # Resultados: el EOF va solo al result_dispatcher dueño del cliente (no a todos)
                owner_rk = self._client_routing_key(client_id, exchange_name)
                self.flush_batch(client_id, exchange_name, routing_keys=[owner_rk])
                eof_message = msg.EOFMessageType(
                    [self.result_query_id, str(result_replica_id)], client_id
                )
                self.output_handler.send(
                    exchange_name,
                    message_protocol.internal.TLVSerializer.serialize_message(eof_message),
                    routing_keys=[owner_rk],
                )
                continue
            # En un exchange por seq el EOF lleva el total de batches (no el count), y va a todas las replicas
            carries_seq = exchange_name in self.seq_exchanges and total_batches is not None
            for rk in r_keys:
                self.flush_batch(client_id, exchange_name, routing_keys=[rk])
                count = client_counts.get((exchange_name, (rk,)), 0)
                eof_message = msg.EOFMessageType(
                    [total_batches if carries_seq else count, str(result_replica_id)], client_id
                )
                self.output_handler.send(
                    exchange_name,
                    message_protocol.internal.TLVSerializer.serialize_message(eof_message),
                    routing_keys=[rk],
                )
        self.outgoing_batches.pop(client_id, None)

    def _flush_pending(self, client_id):
        """Envia lo emitido por el batch actual"""
        send_empty = self.forward_empty_batches and self.result_query_id is None
        for queue_name in self.output_queues:
            self.flush_batch(client_id, queue_name, force=send_empty)
        for exchange_name, r_keys in self.output_exchanges.items():
            if exchange_name in self.client_exchanges:
                # Resultados: solo al result_dispatcher dueño del cliente, y sin batches vacios
                owner_rk = self._client_routing_key(client_id, exchange_name)
                self.flush_batch(client_id, exchange_name, routing_keys=[owner_rk])
                continue
            if exchange_name in self.seq_exchanges:
                # Solo la replica dueña del seq recibe el batch (aunque sea vacio, para que no falte ningun seq)
                owner_rk = self._seq_routing_key(client_id, exchange_name)
                self.flush_batch(client_id, exchange_name, routing_keys=[owner_rk], force=send_empty)
                continue
            for rk in r_keys:
                self.flush_batch(client_id, exchange_name, routing_keys=[rk])

    def _create_output_queue(self, queue_name,carries_seq=False):
        if queue_name not in self.output_queues:
            self.output_handler.declare_queue(queue_name)
            self.output_queues.add(queue_name)
        if carries_seq:
            self.seq_destinations.add(queue_name)

    def _create_output_exchange(self, exchange_name, routing_keys):
        if exchange_name not in self.output_exchanges:
            self.output_handler.declare_exchange(exchange_name)
            self.output_exchanges[exchange_name] = routing_keys

    def _create_seq_output_exchange(self, exchange_name, routing_key_prefix, next_stage_replicas):
        """Exchange de salida con afinidad por seq: cada (client_id, seq) va siempre a la misma replica de la etapa siguiente."""
        routing_keys = [f"{routing_key_prefix}_{i}" for i in range(next_stage_replicas)]
        self._create_output_exchange(exchange_name, routing_keys)
        self.seq_exchanges[exchange_name] = (routing_key_prefix, next_stage_replicas)

    def _seq_routing_key(self, client_id, exchange_name):
        if self._current_batch_id is None:
            raise RuntimeError("emit por seq solo es valido mientras se procesa un batch")
        prefix, replicas = self.seq_exchanges[exchange_name]
        return f"{prefix}_{seq_replica_index(client_id, self._current_batch_id, replicas)}"

    def emit_by_seq(self, client_id, exchange_name, item):
        self.emit(client_id, exchange_name, item, routing_keys=[self._seq_routing_key(client_id, exchange_name)])

    def _create_client_output_exchange(self, exchange_name, routing_key_prefix, dispatchers):
        """Exchange de salida con afinidad por cliente: todos los resultados de un client_id van al mismo result_dispatcher."""
        self._create_output_exchange(exchange_name, [f"{routing_key_prefix}_{i}" for i in range(dispatchers)])
        self.client_exchanges[exchange_name] = (routing_key_prefix, dispatchers)

    def _client_routing_key(self, client_id, exchange_name):
        prefix, dispatchers = self.client_exchanges[exchange_name]
        return f"{prefix}_{client_replica_index(client_id, dispatchers)}"

    def emit_by_client(self, client_id, exchange_name, item):
        self.emit(client_id, exchange_name, item,
                  routing_keys=[self._client_routing_key(client_id, exchange_name)])

    def _create_queue_input_handler(self, queue_name, control_exchange_name, control_routing_key,replica_id):
        self.control_exchange_name = control_exchange_name
        self.control_routing_key = control_routing_key
        self.input_handler = middleware.RabbitMQHandler(self.host)
        self.input_handler.subscribe_to_queue(queue_name, self._handle_message)
        self.input_handler.subscribe_to_exchange(control_exchange_name, [control_routing_key], callback=self._handle_message,queue_name=f"{control_exchange_name}_{replica_id}")

    def _create_exchange_input_handler(self, exchange_name, routing_keys,replica_id):
        self.input_handler = middleware.RabbitMQHandler(self.host)
        self.input_handler.subscribe_to_exchange(exchange_name, routing_keys, callback=self._handle_message,queue_name=f"{exchange_name}_{replica_id}",)

    def _create_seq_exchange_input_handler(self, exchange_name, routing_key, control_exchange_name, control_routing_key, replica_id):
        """Entrada por exchange con afinidad por seq + el exchange de control de la etapa."""
        self.control_exchange_name = control_exchange_name
        self.control_routing_key = control_routing_key
        self.input_handler = middleware.RabbitMQHandler(self.host)
        self.input_handler.subscribe_to_exchange(exchange_name, [routing_key], callback=self._handle_message, queue_name=f"{exchange_name}_{replica_id}")
        self.input_handler.subscribe_to_exchange(control_exchange_name, [control_routing_key], callback=self._handle_message, queue_name=f"{control_exchange_name}_{replica_id}")

    def _publish_control_message(self, payload, client_id):
        message = msg.ControlMessageType(payload, client_id)
        serialized_message = message_protocol.internal.TLVSerializer.serialize_message(message)

        self.input_handler.send(self.control_exchange_name, serialized_message, routing_keys=[self.control_routing_key])

    def suscribe_signal(self):
        def signal_handler(signum, frame):
            if getattr(self, "_stopping", False):
                return
            self._stopping = True
            logging.info(f"Received signal {signum}, stopping worker...")
            self.stop()
            sys.exit(0)
       
        signal.signal(signal.SIGTERM, signal_handler)
        signal.signal(signal.SIGINT, signal_handler)

    @abstractmethod
    def process_data(self, client_id, payload):
        pass



class YearFilter(BaseWorker):
    @abstractmethod
    def __init__(self, batch_size, host):
        pass

class LanguageFilter(BaseWorker):
    @abstractmethod
    def __init__(self, batch_size, host):
        pass

class AverageFilter(BaseWorker):
    @abstractmethod
    def __init__(self, batch_size, host):
        pass

class BiographyFilter(BaseWorker):
    @abstractmethod
    def __init__(self, batch_size, host):
        pass

class UniqueWordsFilter(BaseWorker):
    @abstractmethod
    def __init__(self, batch_size, host):
        pass

class Tokenizer(BaseWorker):
    @abstractmethod
    def __init__(self, batch_size, host):
        pass

class WordCounter(BaseWorker):
    @abstractmethod
    def __init__(self, batch_size, host):
        pass

class Hasher(BaseWorker):
    @abstractmethod
    def __init__(self, batch_size, host):
        pass

class Sum(BaseWorker):
    @abstractmethod
    def __init__(self, batch_size, host):
        pass

class SumJoin(BaseWorker):
    @abstractmethod
    def __init__(self, batch_size, host):
        pass

class Top20Filter(BaseWorker):
    @abstractmethod
    def __init__(self, batch_size, host):
        pass