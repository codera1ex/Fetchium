"""Live operator telemetry probes for ping latency, proxy health, disk, and daily stats."""

import asyncio
import contextlib
import shutil
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from aiogram import Bot
from redis.asyncio import Redis

from core.config import Settings
from core.metrics import read_daily_telemetry


@dataclass(frozen=True, slots=True)
class ProxyHealthSnapshot:
    """Safe connectivity status for an operator proxy (credentials stripped)."""

    name: str
    configured: bool
    healthy: bool
    scheme: str | None
    endpoint_label: str
    latency_ms: float | None
    detail: str


@dataclass(frozen=True, slots=True)
class DiskStorageSnapshot:
    """Disk capacity and temporary workspace usage metrics."""

    mount_path: str
    total_gb: float
    used_gb: float
    free_gb: float
    used_pct: float
    temp_used_mb: float


@dataclass(frozen=True, slots=True)
class SystemTelemetrySnapshot:
    """Complete live operational telemetry snapshot for the Admin Control Center."""

    bot_ping_ms: float | None
    redis_ping_ms: float | None
    uptime_seconds: float | None
    disk: DiskStorageSnapshot | None
    youtube_proxy: ProxyHealthSnapshot
    terabox_proxy: ProxyHealthSnapshot
    daily_metrics: dict[str, int | float | None]


def redact_proxy_endpoint(proxy_url: str | None) -> tuple[str | None, str, str | None, int | None]:
    """Return (scheme, redacted host:port, host, port) without exposing user/password."""
    if not proxy_url or not proxy_url.strip():
        return None, "Direct (Not Set)", None, None
    parsed = urlsplit(proxy_url.strip())
    scheme = parsed.scheme.lower() or "http"
    host = parsed.hostname
    if not host:
        return scheme, "Invalid Proxy", None, None
    default_ports = {"http": 80, "https": 443, "socks5": 1080, "socks5h": 1080}
    port = parsed.port or default_ports.get(scheme)
    label = f"{scheme}://{host}:{port}" if port else f"{scheme}://{host}"
    return scheme, label, host, port


async def probe_proxy_health(
    name: str,
    proxy_url: str | None,
    *,
    timeout_seconds: float = 1.5,
) -> ProxyHealthSnapshot:
    """Probe TCP / SOCKS5 handshake reachability of an operator proxy safely."""
    scheme, label, host, port = redact_proxy_endpoint(proxy_url)
    if scheme is None:
        return ProxyHealthSnapshot(
            name=name,
            configured=False,
            healthy=True,
            scheme=None,
            endpoint_label="Direct IP",
            latency_ms=None,
            detail="unset",
        )
    if not host or not port:
        return ProxyHealthSnapshot(
            name=name,
            configured=True,
            healthy=False,
            scheme=scheme,
            endpoint_label=label,
            latency_ms=None,
            detail="invalid_endpoint",
        )

    started = time.perf_counter()
    writer: asyncio.StreamWriter | None = None
    try:
        reader, writer_conn = await asyncio.wait_for(
            asyncio.open_connection(host, port),
            timeout=timeout_seconds,
        )
        writer = writer_conn
        if scheme in {"socks5", "socks5h"}:
            # SOCKS5 handshake: version 5, 2 auth methods (no-auth=0x00, user/pass=0x02)
            writer_conn.write(b"\x05\x02\x00\x02")
            await asyncio.wait_for(writer_conn.drain(), timeout=timeout_seconds)
            reply = await asyncio.wait_for(reader.readexactly(2), timeout=timeout_seconds)
            if len(reply) != 2 or reply[0] != 0x05 or reply[1] == 0xFF:
                latency = round((time.perf_counter() - started) * 1000.0, 1)
                return ProxyHealthSnapshot(
                    name=name,
                    configured=True,
                    healthy=False,
                    scheme=scheme,
                    endpoint_label=label,
                    latency_ms=latency,
                    detail="socks5_handshake_rejected",
                )
        latency = round((time.perf_counter() - started) * 1000.0, 1)
        return ProxyHealthSnapshot(
            name=name,
            configured=True,
            healthy=True,
            scheme=scheme,
            endpoint_label=label,
            latency_ms=latency,
            detail="ok",
        )
    except (OSError, TimeoutError, asyncio.IncompleteReadError):
        return ProxyHealthSnapshot(
            name=name,
            configured=True,
            healthy=False,
            scheme=scheme,
            endpoint_label=label,
            latency_ms=None,
            detail="unreachable",
        )
    finally:
        if writer is not None:
            with contextlib.suppress(Exception):
                writer.close()
                await asyncio.wait_for(writer.wait_closed(), timeout=0.3)


def _dir_size_bytes(path: Path) -> int:
    if not path.exists() or not path.is_dir():
        return 0
    total = 0
    with contextlib.suppress(OSError):
        for item in path.rglob("*"):
            with contextlib.suppress(OSError):
                if item.is_file():
                    total += item.stat().st_size
    return total


def read_disk_storage(job_temp_root: Path | None = None) -> DiskStorageSnapshot | None:
    """Measure disk capacity and temporary workspace usage safely."""
    candidates: list[Path] = []
    if job_temp_root is not None:
        candidates.extend([job_temp_root, *job_temp_root.parents])
    candidates.append(Path.cwd())

    probe_target: Path | None = None
    for cand in candidates:
        if cand.exists():
            probe_target = cand
            break
    if probe_target is None:
        return None

    try:
        usage = shutil.disk_usage(probe_target)
    except OSError:
        return None

    gib = 1024**3
    total_gb = round(usage.total / gib, 2)
    used_gb = round(usage.used / gib, 2)
    free_gb = round(usage.free / gib, 2)
    used_pct = round((usage.used / usage.total) * 100.0, 1) if usage.total > 0 else 0.0

    temp_bytes = _dir_size_bytes(job_temp_root) if job_temp_root is not None else 0
    shm_dir = Path("/dev/shm/mediasaveo/jobs")
    if shm_dir != job_temp_root:
        temp_bytes += _dir_size_bytes(shm_dir)
    temp_used_mb = round(temp_bytes / (1024 * 1024), 2)

    return DiskStorageSnapshot(
        mount_path=str(probe_target),
        total_gb=total_gb,
        used_gb=used_gb,
        free_gb=free_gb,
        used_pct=used_pct,
        temp_used_mb=temp_used_mb,
    )


async def collect_system_telemetry(
    *,
    bot: Bot | None = None,
    redis_client: Redis | None = None,
    settings: Settings | None = None,
    bot_started_at: float | None = None,
) -> SystemTelemetrySnapshot:
    """Gather non-blocking ping, proxy health, disk usage, and daily throughput metrics."""
    bot_ping_ms: float | None = None
    if bot is not None:
        t0 = time.perf_counter()
        with contextlib.suppress(Exception):
            get_me = getattr(bot, "get_me", None)
            if callable(get_me):
                await asyncio.wait_for(get_me(), timeout=3.0)
                bot_ping_ms = round((time.perf_counter() - t0) * 1000.0, 1)

    redis_ping_ms: float | None = None
    if redis_client is not None:
        t1 = time.perf_counter()
        with contextlib.suppress(Exception):
            ping_fn: Any = getattr(redis_client, "ping", None)
            if callable(ping_fn):
                await asyncio.wait_for(ping_fn(), timeout=1.5)
                redis_ping_ms = round((time.perf_counter() - t1) * 1000.0, 1)

    yt_proxy_url = settings.operator_youtube_proxy_url if settings is not None else None
    tb_proxy_url = settings.operator_terabox_proxy_url if settings is not None else None

    yt_health, tb_health, daily_metrics = await asyncio.gather(
        probe_proxy_health("YouTube Proxy", yt_proxy_url),
        probe_proxy_health("TeraBox Proxy", tb_proxy_url),
        read_daily_telemetry(redis_client),
    )

    temp_root = settings.job_temp_root if settings is not None else None
    disk = read_disk_storage(temp_root)
    uptime_seconds = max(0.0, time.time() - bot_started_at) if bot_started_at is not None else None

    return SystemTelemetrySnapshot(
        bot_ping_ms=bot_ping_ms,
        redis_ping_ms=redis_ping_ms,
        uptime_seconds=uptime_seconds,
        disk=disk,
        youtube_proxy=yt_health,
        terabox_proxy=tb_health,
        daily_metrics=daily_metrics,
    )
