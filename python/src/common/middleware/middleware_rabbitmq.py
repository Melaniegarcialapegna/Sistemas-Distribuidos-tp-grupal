import logging
import os
import pika
import random
import socket
import string
import time
from .middleware import (
    MessageMiddlewareQueue,
    MessageMiddlewareExchange,
    MessageMiddlewareMessageError,
    MessageMiddlewareDisconnectedError,
    MessageMiddlewareCloseError,
)

HEARTBEAT_TIMEOUT = int(os.environ.get("RABBITMQ_HEARTBEAT", 300))  # 5 minutos por defecto
CONNECT_MAX_ATTEMPTS = int(os.environ.get("RABBITMQ_CONNECT_RETRIES", 10))
CONNECT_RETRY_DELAY = float(os.environ.get("RABBITMQ_CONNECT_RETRY_DELAY", 0.5))
PREFETCH_COUNT = int(os.environ.get("RABBITMQ_PREFETCH_COUNT", 20))


class MessageMiddlewareRabbitMQ:
    PIKA_DISCONNECTION_ERRORS = (
    pika.exceptions.AMQPConnectionError,
    pika.exceptions.ConnectionClosed,
    pika.exceptions.ConnectionClosedByBroker,
    pika.exceptions.StreamLostError,
)
    """
    Abstract class that implements the common functionality of the MessageMiddlewareQueue and MessageMiddlewareExchange classes for RabbitMQ
    """
    def __init__(self, host):
        params = pika.ConnectionParameters(host=host, heartbeat=HEARTBEAT_TIMEOUT)
        for attempt in range(1, max(1, CONNECT_MAX_ATTEMPTS) + 1):
            try:
                self.connection = pika.BlockingConnection(params)
                self.channel = self.connection.channel()
                if PREFETCH_COUNT > 0:
                    self.channel.basic_qos(prefetch_count=PREFETCH_COUNT)
                self.consuming = False
                return
            except (socket.gaierror, OSError, *self.PIKA_DISCONNECTION_ERRORS) as error:
                if getattr(self, "connection", None) is not None:
                    try:
                        if self.connection.is_open:
                            self.connection.close()
                    except Exception:
                        pass
                    self.connection = None
                if attempt >= CONNECT_MAX_ATTEMPTS:
                    raise
                delay = min(CONNECT_RETRY_DELAY * attempt, 2.0)
                logging.warning(
                    f"RabbitMQ connection attempt {attempt}/{CONNECT_MAX_ATTEMPTS} to '{host}' failed ({error}); retrying in {delay:.1f}s..."
                )
                time.sleep(delay)

    def send(self, message):
        raise NotImplementedError("send method must be implemented in subclasses")

    def start_consuming(self, on_message_callback):
        # Transform the format of pika to the format of the middleware
        def _on_message_callback_internal(channel,method,propierties,body):
            def ack():
                channel.basic_ack(delivery_tag=method.delivery_tag)
            def nack():
                channel.basic_nack(delivery_tag=method.delivery_tag)

            # Who uses the middleware just need to call ack or nack
            # "abstracting" the details of the middleware
            on_message_callback(body, ack, nack)

        try:
            self.channel.basic_consume(queue=self.queue_name, on_message_callback=_on_message_callback_internal)
            self.consuming = True

            self.channel.start_consuming()

        except self.PIKA_DISCONNECTION_ERRORS as error:
            raise MessageMiddlewareDisconnectedError(str(error))
        
        except pika.exceptions.AMQPError as error:
            raise MessageMiddlewareMessageError(str(error))

        finally:
            # Warranty that always the consuming flag is going to
            # be false when the consuming finish or in case of error
            self.consuming = False

    def stop_consuming(self):
        if not self.consuming:
            return
        
        try: 
            self.channel.stop_consuming()

        except self.PIKA_DISCONNECTION_ERRORS as error:
            raise MessageMiddlewareDisconnectedError(str(error))

    def request_stop_consuming(self):
        if not self.consuming:
            return
        
        self.connection.add_callback_threadsafe(self.stop_consuming)

    def schedule_callback(self, callback):
        if self.connection and self.connection.is_open:
            self.connection.add_callback_threadsafe(callback)

    def close(self):
        try:
            if hasattr(self, "consuming") and self.consuming:
                try:
                    self.stop_consuming()
                except Exception:
                    pass
            if hasattr(self, "channel") and self.channel and self.channel.is_open:
                try:
                    self.channel.close()
                except Exception:
                    pass
            if hasattr(self, "connection") and self.connection and self.connection.is_open:
                self.connection.close()
        except pika.exceptions.AMQPError as error:
            raise MessageMiddlewareCloseError(str(error))
        except Exception:
            pass


class MessageMiddlewareQueueRabbitMQ(MessageMiddlewareRabbitMQ,MessageMiddlewareQueue):

    def __init__(self, host, queue_name):
        super().__init__(host)
        self.queue_name = queue_name

        # Declare a queue with the specified name
        self.channel.queue_declare(queue=self.queue_name,durable=True)

    def send(self, message):
        try:
            # In routing key goes the name of the queue to which the message will be sent
            self.channel.basic_publish(exchange='', routing_key=self.queue_name, body=message)

        except self.PIKA_DISCONNECTION_ERRORS as error:
            raise MessageMiddlewareDisconnectedError(str(error))
        
        except pika.exceptions.AMQPError as error:
            raise MessageMiddlewareMessageError(str(error))    
        
class MessageMiddlewareExchangeRabbitMQ(MessageMiddlewareRabbitMQ,MessageMiddlewareExchange):
    
    def __init__(self, host, exchange_name, routing_keys):
        super().__init__(host)
        self.exchange_name = exchange_name
        self.routing_keys = routing_keys

        # Declare an exchange of type direct, it will be directed the messages to the queue with the same routing key as it
        self.channel.exchange_declare(exchange=self.exchange_name, exchange_type='direct')

        # Just for consumer
        self.queue_name = None

    def send(self, message):
        try:
            # Publish the message to all the routing keys
            for routing_key in self.routing_keys:
                self.channel.basic_publish(exchange=self.exchange_name, routing_key=routing_key, body=message)

        except self.PIKA_DISCONNECTION_ERRORS as error:
            raise MessageMiddlewareDisconnectedError(str(error))
        
        except pika.exceptions.AMQPError as error:
            raise MessageMiddlewareMessageError(str(error))

    def start_consuming(self, on_message_callback):
        if self.queue_name is None:
            self._prepare_queue()

        super().start_consuming(on_message_callback)

    def _prepare_queue(self):
        # If is the firt time that the consumer is going to consume, it needs to create a anonimus queue and bind it to the exchange
        result = self.channel.queue_declare(queue='', durable=True, exclusive=True)
        self.queue_name = result.method.queue

        # Bind the queue to the exchange with all the routing keys
        for routing_key in self.routing_keys:
            self.channel.queue_bind(exchange=self.exchange_name, queue=self.queue_name, routing_key=routing_key)