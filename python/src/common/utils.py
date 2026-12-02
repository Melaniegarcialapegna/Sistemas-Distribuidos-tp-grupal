from dataclasses import dataclass
import os
from typing import Any, Callable, List, Optional, Tuple, TypeVar

T = TypeVar("T")
_MISSING = object()

FNV32_OFFSET, FNV32_PRIME = 0x811C9DC5, 0x01000193


def fnv1a_32(data: bytes) -> int:
    h = FNV32_OFFSET
    for byte in data:
        h ^= byte
        h = (h * FNV32_PRIME) & 0xFFFFFFFF
    return h


def get_env(name: str, cast: Callable[[str], T] = str, default: Any = _MISSING) -> T:
    """
    Lee una variable de entorno y la convierte con `cast`.
    Si no existe y no se especificó `default`, lanza KeyError.
    """
    if name not in os.environ:
        if default is not _MISSING:
            return default
        raise KeyError(f"Missing required environment variable: {name}")
    return cast(os.environ[name])


def get_env_list(name: str, sep: str = ",", default: Any = _MISSING) -> List[str]:
    """
    Lee una variable de entorno separada por `sep` y devuelve una lista de strings limpios.
    Si no existe y no se especificó `default`, lanza KeyError.
    """
    raw = get_env(name, str, default=default)
    if isinstance(raw, list):
        return raw
    return [item.strip() for item in raw.split(sep) if item.strip()]


@dataclass(frozen=True)
class ServiceInfo:
    rabbitmq_host: str
    replica_id: Any
    service_name: Optional[str] = None


@dataclass(frozen=True)
class HeartbeatConfig:
    targets: List[Tuple[str, int]]
    interval: float
    service_name: Optional[str] = None
    log_intervals: bool = False


@dataclass(frozen=True)
class ControlInfo:
    control_exchange_name: Optional[str]
    control_routing_key: str
    previous_stage_replicas: int
    next_stage_replicas: int


@dataclass(frozen=True)
class WorkerInfo:
    service: ServiceInfo
    control: ControlInfo
    batch_size: int
    input_queue_name: Optional[str] = None


@dataclass(frozen=True)
class WatchdogConfig:
    service: ServiceInfo
    heartbeat: HeartbeatConfig
    heartbeat_timeout: float
    initial_grace_period: float
    revive_grace_period: float
    watchlist: List[str]
    total_watchdogs: int
    election_timeout: float
    watchdog_exchange_name: str
    heartbeat_tcp_port: int = 9000


def get_service_info(
    replica_id_cast: Callable[[str], Any] = str,
    require_service_name: bool = False,
) -> ServiceInfo:
    """Lee la identidad y conexión base de un nodo (worker o watchdog)."""
    service_name = (
        get_env("SERVICE_NAME")
        if require_service_name
        else get_env("SERVICE_NAME", default=None)
    )
    return ServiceInfo(
        rabbitmq_host=get_env("RABBITMQ_HOST"),
        replica_id=get_env("REPLICA_ID", replica_id_cast),
        service_name=service_name,
    )


def _parse_heartbeat_targets(raw: str) -> List[Tuple[str, int]]:
    targets: List[Tuple[str, int]] = []
    for entry in raw.split(","):
        item = entry.strip()
        if not item:
            continue
        if ":" not in item:
            raise ValueError(f"Invalid HEARTBEAT_TARGETS entry (expected host:port): {item!r}")
        host, port_str = item.rsplit(":", 1)
        host = host.strip()
        if not host:
            raise ValueError(f"Invalid HEARTBEAT_TARGETS entry (empty host): {item!r}")
        targets.append((host, int(port_str.strip())))
    return targets


def get_heartbeat_config(
    required: bool = True,
    require_service_name: bool = True,
) -> Optional[HeartbeatConfig]:
    """
    Lee la configuración de heartbeats UDP (compartida por BaseWorker, Gateway y Watchdog).
    Si `required=False` y `HEARTBEAT_TARGETS` no está definida, retorna None.
    """
    raw_targets = (
        get_env("HEARTBEAT_TARGETS")
        if required
        else get_env("HEARTBEAT_TARGETS", default=None)
    )
    if not raw_targets:
        if required:
            raise ValueError("HEARTBEAT_TARGETS must not be empty")
        return None

    targets = _parse_heartbeat_targets(raw_targets)
    if not targets:
        if required:
            raise ValueError("HEARTBEAT_TARGETS must contain at least one host:port target")
        return None

    service_name = (
        get_env("SERVICE_NAME")
        if require_service_name
        else get_env("SERVICE_NAME", default=None)
    )
    log_raw = get_env("HEARTBEAT_LOG_INTERVALS", default="false")
    log_intervals = str(log_raw).strip().lower() in ("1", "true", "yes", "si")
    return HeartbeatConfig(
        targets=targets,
        interval=get_env("HEARTBEAT_INTERVAL", float),
        service_name=service_name,
        log_intervals=log_intervals,
    )


def get_control_info() -> ControlInfo:
    """Lee la configuración de control y topología de etapas de un worker."""
    return ControlInfo(
        control_exchange_name=get_env("CONTROL_EXCHANGE_NAME", default=None),
        control_routing_key=get_env("CONTROL_ROUTING_KEY", default=""),
        previous_stage_replicas=get_env("PREVIOUS_STAGE_REPLICAS", int, default=1),
        next_stage_replicas=get_env("NEXT_STAGE_REPLICAS", int, default=1),
    )


def get_worker_info(
    batch_size_default: int = 10,
    require_input_queue: bool = False,
) -> WorkerInfo:
    """Lee la configuración común de un worker (identidad, control, batch y cola de entrada)."""
    input_queue_name = (
        get_env("INPUT_QUEUE_NAME")
        if require_input_queue
        else get_env("INPUT_QUEUE_NAME", default=None)
    )
    return WorkerInfo(
        service=get_service_info(),
        control=get_control_info(),
        batch_size=get_env("BATCH_SIZE", int, default=batch_size_default),
        input_queue_name=input_queue_name,
    )


def get_watchdog_config() -> WatchdogConfig:
    """Lee toda la configuración requerida por el Watchdog (sin valores por defecto)."""
    return WatchdogConfig(
        service=get_service_info(replica_id_cast=int, require_service_name=False),
        heartbeat=get_heartbeat_config(required=True, require_service_name=False),
        heartbeat_timeout=get_env("HEARTBEAT_TIMEOUT", float),
        initial_grace_period=get_env("INITIAL_GRACE_PERIOD", float),
        revive_grace_period=get_env("REVIVE_GRACE_PERIOD", float),
        watchlist=get_env_list("WATCHLIST"),
        total_watchdogs=get_env("TOTAL_WATCHDOGS", int),
        election_timeout=get_env("ELECTION_TIMEOUT", float),
        watchdog_exchange_name=get_env("WATCHDOG_EXCHANGE_NAME"),
        heartbeat_tcp_port=get_env("HEARTBEAT_TCP_PORT", int, default=9000),
    )

def fnv1a_32(data: bytes) -> int:           
        h = FNV32_OFFSET
        for byte in data:
            h ^= byte
            h = (h * FNV32_PRIME) & 0xFFFFFFFF
        return h

def seq_replica_index(client_id, seq, replicas):
    return fnv1a_32(f"{client_id}:{seq}".encode("utf-8")) % replicas

def client_replica_index(client_id, replicas):
    return fnv1a_32(str(client_id).encode("utf-8")) % replicas