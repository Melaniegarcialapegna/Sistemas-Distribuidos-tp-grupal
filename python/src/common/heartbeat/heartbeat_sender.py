from __future__ import annotations
import logging
import socket
import threading
import time
from typing import Callable, Iterable, Optional, Tuple, TYPE_CHECKING

from common.message_protocol.internal import TLVSerializer
from common.message_protocol.msgtype import HeartbeatMessageType

if TYPE_CHECKING:
    from common.middleware.middleware_handler import MiddlewareHandler

logger = logging.getLogger(__name__)


class BaseHeartbeatSender:
    """
    Clase base con la lógica común para serializar y emitir heartbeats por TCP.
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
        :param targets: Destinos TCP (host, port) de los Watchdogs.
        :param service_name: Nombre o ID del servicio emisor (ej: 'word_counter_0', 'gateway').
        :param interval: Intervalo entre latidos en segundos.
        :param middleware_handler: Instancia opcional de MiddlewareHandler para scheduling con call_later.
        :param sock: Socket TCP opcional (inyectable para tests).
        :param log_intervals: Si es True, loguea el tiempo transcurrido entre envíos de heartbeats.
        """
        self.service_name = service_name
        self.interval = float(interval)
        self.middleware_handler = middleware_handler
        self.log_intervals = bool(log_intervals)
        self.targets = self._resolve_targets(targets)
        self._connections = self._create_connections(self.targets, sock) # {(host, port): socket}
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

    def _create_connections(self, targets: Iterable[Tuple[str, int]], sock: Optional[socket.socket]) -> dict[Tuple[str, int], socket.socket]:
        """Crea y conecta sockets TCP a los destinos especificados."""
        connections: dict[Tuple[str, int], socket.socket] = {}
        for host, port in targets:
            try:
                conn = self._connect_to(host, port) if sock is None else sock
                connections[(host, port)] = conn
            except OSError as e:
                logger.debug(f"[{self.service_name}] No se pudo conectar a {host}:{port}: {e}")
        return connections

    def _connect_to(self, host: str, port: int) -> Optional[socket.socket]:
        """Crea y conecta un socket TCP a un destino específico."""
        try:
            conn = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            conn.settimeout(0.5) # timeout de conexión corto para no bloquear el envío de heartbeats
            conn.connect((host, port))
            return conn
        except OSError as e:
            logger.debug(f"[{self.service_name}] No se pudo conectar a {host}:{port}: {e}")
            conn.close()
            return None

    def send(self) -> None:
        """Envía un datagrama TCP de heartbeat a cada destino configurado."""
        if self._connections is None:
            return
        if self.log_intervals:
            if self._last_sent_at is None:
                logger.info(f"[{self.service_name}] Heartbeat enviado (inicial)")
            else:
                logger.info(
                    f"[{self.service_name}] Heartbeat enviado (delta={time.monotonic() - self._last_sent_at:.3f}s)"
                )
        try:
            for (host, port), conn in self._connections.items():
                try:
                    if conn is None:
                        # si no hay conexión previa, intentamos reconectar
                        conn = self._connect_to(host, port)
                        if conn is not None:
                            self._connections[(host, port)] = conn
                        else:
                            # si vuelve a fallar la conexión, no se intenta enviar el heartbeat
                            continue
                    conn.sendall(self._payload)
                except OSError as e:
                    logger.debug(f"[{self.service_name}] Error enviando heartbeat TCP: {e}")
                    conn.close()
                    # tratamos de reconectar para el próximo heartbeat
                    self._connections[(host, port)] = self._connect_to(host, port)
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
        """Cierra el socket TCP asociado."""
        if self._connections is not None:
            for conn in self._connections.values():
                if conn is None:
                    continue
                try:
                    conn.close()
                except OSError:
                    pass
        self._connections = None
        self._sock = None


class ManualHeartbeatSender(BaseHeartbeatSender):
    """
    Emisor de heartbeats bajo demanda por TCP para loops que no corren sobre el event loop de Pika
    (por ejemplo, un servidor bloqueado en socket.accept() con timeout).
    """


class HeartbeatSender(BaseHeartbeatSender):
    """
    Componente reutilizable para emitir heartbeats periódicos por TCP desde un hilo daemon dedicado.
    """

    def __init__(
        self,
        targets: Iterable[Tuple[str, int]],
        service_name: str,
        interval: float = 1.0,
        middleware_handler: Optional[MiddlewareHandler] = None,
        sock: Optional[socket.socket] = None,
        log_intervals: bool = False,
        should_send: Optional[Callable[[], bool]] = None,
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
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        # funcion auxiliar opcional que devuelve True si se deben enviar heartbeats, False si no. Si es None, siempre se envían.
        # sirve por si hay que hacer algun chequeo de estado antes de enviar (monitoreo de hilo de responses en gateway por ej)
        self._should_send = should_send

    def start(self) -> None:
        """
        Inicia el hilo daemon de envío periódico de heartbeats.
        Es idempotente: si ya está corriendo, no inicia un segundo hilo.
        """
        if self._running:
            return
        self._running = True
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run,
            name=f"heartbeat-{self.service_name}",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        """
        Detiene el ciclo periódico de heartbeats y cierra el socket TCP.
        """
        self._running = False
        self._stop_event.set()
        if self._thread is not None and threading.current_thread() is not self._thread:
            self._thread.join(timeout=1.0)
        self._thread = None
        self.close()

    def _run(self) -> None:
        while not self._stop_event.is_set():
            if self._should_send is not None and not self._should_send():
                self._running = False
                break
            self.send()
            if self._stop_event.wait(self.interval):
                break
