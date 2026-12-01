from __future__ import annotations
import logging
import socket
import time
from typing import Iterable, Optional, Tuple, TYPE_CHECKING

from common.message_protocol.internal import TLVSerializer
from common.message_protocol.msgtype import HeartbeatMessageType

if TYPE_CHECKING:
    from common.middleware.middleware_handler import MiddlewareHandler

logger = logging.getLogger(__name__)


class BaseHeartbeatSender:
    """
    Clase base con la lógica común para serializar y emitir heartbeats por UDP.
    """

    def __init__(
        self,
        targets: Iterable[Tuple[str, int]],
        service_name: str,
        interval: float = 1.0,
        middleware_handler: Optional[MiddlewareHandler] = None,
        sock: Optional[socket.socket] = None,
        log_intervals: bool = False,
    ):
        """
        :param targets: Destinos UDP (host, port) de los Watchdogs.
        :param service_name: Nombre o ID del servicio emisor (ej: 'word_counter_0', 'gateway').
        :param interval: Intervalo entre latidos en segundos.
        :param middleware_handler: Instancia opcional de MiddlewareHandler para scheduling con call_later.
        :param sock: Socket UDP opcional (inyectable para tests).
        :param log_intervals: Si es True, loguea el tiempo transcurrido entre envíos de heartbeats.
        """
        self.service_name = service_name
        self.interval = float(interval)
        self.middleware_handler = middleware_handler
        self.log_intervals = bool(log_intervals)
        self.targets = self._resolve_targets(targets)
        self._sock: Optional[socket.socket] = (
            sock if sock is not None else socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        )
        self._payload = TLVSerializer.serialize_message(
            HeartbeatMessageType(payload=[self.service_name])
        )
        self._last_sent_at: Optional[float] = None

    def _resolve_targets(self, targets: Iterable[Tuple[str, int]]) -> list[Tuple[str, int]]:
        """Resuelve hostnames a IPv4 una sola vez al iniciar para evitar bloqueos DNS en sendto()."""
        resolved: list[Tuple[str, int]] = []
        for host, port in targets:
            host_str = str(host)
            port_int = int(port)
            try:
                ip = socket.gethostbyname(host_str)
                resolved.append((ip, port_int))
            except OSError as e:
                logger.debug(f"[{self.service_name}] No se pudo resolver {host_str}: {e}")
                resolved.append((host_str, port_int))
        return resolved

    def send(self) -> None:
        """Envía un datagrama UDP de heartbeat a cada destino configurado."""
        if self._sock is None:
            return
        if self.log_intervals:
            if self._last_sent_at is None:
                logger.info(f"[{self.service_name}] Heartbeat enviado (inicial)")
            else:
                logger.info(
                    f"[{self.service_name}] Heartbeat enviado (delta={time.monotonic() - self._last_sent_at:.3f}s)"
                )
        try:
            for target in self.targets:
                try:
                    self._sock.sendto(self._payload, target)
                except OSError as e:
                    logger.debug(f"[{self.service_name}] Error enviando heartbeat UDP a {target}: {e}")
        finally:
            self._last_sent_at = time.monotonic()

    def maybe_send(self) -> bool:
        """Envía un heartbeat solo si transcurrió al menos `interval` segundos desde el último."""
        now = time.monotonic()
        if self._last_sent_at is None or (now - self._last_sent_at) >= self.interval:
            self.send()
            return True
        return False

    def close(self) -> None:
        """Cierra el socket UDP asociado."""
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
            finally:
                self._sock = None


class ManualHeartbeatSender(BaseHeartbeatSender):
    """
    Emisor de heartbeats bajo demanda por UDP para loops que no corren sobre el event loop de Pika
    (por ejemplo, un servidor bloqueado en socket.accept() con timeout).
    """


class HeartbeatSender(BaseHeartbeatSender):
    """
    Componente reutilizable para emitir heartbeats periódicos por UDP usando el timer
    `call_later` del MiddlewareHandler (Workers y Watchdogs).
    """

    def __init__(
        self,
        targets: Iterable[Tuple[str, int]],
        service_name: str,
        interval: float = 1.0,
        middleware_handler: Optional[MiddlewareHandler] = None,
        sock: Optional[socket.socket] = None,
        log_intervals: bool = False,
    ):
        super().__init__(
            targets=targets,
            service_name=service_name,
            interval=interval,
            middleware_handler=middleware_handler,
            sock=sock,
            log_intervals=log_intervals,
        )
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
        Detiene el ciclo periódico de heartbeats y cierra el socket UDP.
        """
        self._stopping = True
        self._running = False
        self.close()

    def _send(self) -> None:
        if self._stopping:
            return

        self.send()
        if not self._stopping and self.middleware_handler is not None:
            self.middleware_handler.call_later(self.interval, self._send)
