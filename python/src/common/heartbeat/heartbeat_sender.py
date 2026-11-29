from __future__ import annotations
import logging
import time
from typing import TYPE_CHECKING

from common.message_protocol.internal import TLVSerializer
from common.message_protocol.msgtype import HeartbeatMessageType

if TYPE_CHECKING:
    from common.middleware.middleware_handler import MiddlewareHandler

logger = logging.getLogger(__name__)


class BaseHeartbeatSender:
    """
    Clase base con la lógica común para serializar y emitir heartbeats a través de RabbitMQ.
    """

    def __init__(
        self,
        middleware_handler: MiddlewareHandler,
        service_name: str,
        exchange_name: str,
        interval: float = 1.0,
    ):
        """
        :param middleware_handler: Instancia de MiddlewareHandler (RabbitMQHandler).
        :param service_name: Nombre o ID del servicio emisor (ej: 'word_counter_0', 'gateway').
        :param exchange_name: Nombre del exchange de destino (típicamente fanout).
        :param interval: Intervalo entre latidos en segundos.
        """
        self.middleware_handler = middleware_handler
        self.service_name = service_name
        self.exchange_name = exchange_name
        self.interval = float(interval)

    def send(self) -> None:
        """Serializa y publica un heartbeat en el exchange configurado."""
        try:
            conn = getattr(self.middleware_handler, "connection", None)
            if conn is not None and conn.is_open:
                conn.process_data_events(time_limit=0)
            message = HeartbeatMessageType(payload=[self.service_name])
            payload = TLVSerializer.serialize_message(message)
            self.middleware_handler.broadcast(self.exchange_name, payload)
        except Exception as e:
            logger.error(f"[{self.service_name}] Error enviando heartbeat: {e}")


class ManualHeartbeatSender(BaseHeartbeatSender):
    """
    Emisor de heartbeats bajo demanda para loops que no corren sobre el event loop de Pika
    (por ejemplo, un servidor bloqueado en socket.accept() con timeout).
    """

    def __init__(
        self,
        middleware_handler: MiddlewareHandler,
        service_name: str,
        exchange_name: str,
        interval: float = 1.0,
    ):
        super().__init__(middleware_handler, service_name, exchange_name, interval)
        self._last_sent_at: float | None = None

    def send(self) -> None:
        try:
            super().send()
        finally:
            self._last_sent_at = time.monotonic()

    def maybe_send(self) -> bool:
        """Envía un heartbeat solo si transcurrió al menos `interval` segundos desde el último."""
        now = time.monotonic()
        if self._last_sent_at is None or (now - self._last_sent_at) >= self.interval:
            self.send()
            return True
        return False


class HeartbeatSender(BaseHeartbeatSender):
    """
    Componente reutilizable para emitir heartbeats periódicos a través de RabbitMQ.
    Puede ser utilizado por Workers y Watchdogs con event loop de Pika.
    """

    def __init__(
        self,
        middleware_handler: MiddlewareHandler,
        service_name: str,
        exchange_name: str,
        interval: float = 1.0,
    ):
        super().__init__(middleware_handler, service_name, exchange_name, interval)
        self._running: bool = False
        self._stopping: bool = False

    def start(self) -> None:
        """
        Inicia el ciclo de envío periódico de heartbeats.
        Es idempotente: si ya está corriendo, no inicia un segundo ciclo.
        """
        if self._running:
            return
        self._running = True
        self._stopping = False
        self._send()

    def stop(self) -> None:
        """
        Detiene el ciclo periódico de heartbeats.
        """
        self._stopping = True
        self._running = False

    def _send(self) -> None:
        if self._stopping:
            return

        self.send()
        if not self._stopping:
            self.middleware_handler.call_later(self.interval, self._send)
