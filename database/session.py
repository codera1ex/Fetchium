"""Async SQLAlchemy engine and session factory."""

import asyncio
import contextlib
import socket
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import TYPE_CHECKING, Any

import asyncpg  # type: ignore[import-untyped]
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from core.logging import get_logger
from core.network import install_dns_fallback

if TYPE_CHECKING:
    from core.config import Settings

logger = get_logger("database.session")

_NON_TRANSIENT_CONNECT_ERRORS: tuple[type[BaseException], ...] = (
    socket.gaierror,
    asyncpg.PostgresError,
    ValueError,
)


def _iter_exception_chain(exc: BaseException) -> list[BaseException]:
    chain: list[BaseException] = []
    seen: set[int] = set()
    stack: list[BaseException] = [exc]
    while stack:
        cur = stack.pop()
        if id(cur) in seen:
            continue
        seen.add(id(cur))
        chain.append(cur)
        for nxt in (
            cur.__cause__,
            cur.__context__,
            getattr(cur, "orig", None),
        ):
            if isinstance(nxt, BaseException) and id(nxt) not in seen:
                stack.append(nxt)
    return chain


def is_transient_connect_error(exc: BaseException) -> bool:
    """Return True for transient connect TimeoutError/OSError, False for invalid host/auth."""
    chain = _iter_exception_chain(exc)
    if any(isinstance(err, _NON_TRANSIENT_CONNECT_ERRORS) for err in chain):
        return False
    return any(isinstance(err, (TimeoutError, ConnectionError, OSError)) for err in chain)


async def run_with_connect_retry[T](
    operation: Callable[[], Awaitable[T]],
    *,
    max_attempts: int = 3,
    base_delay_seconds: float = 0.5,
    max_delay_seconds: float = 4.0,
) -> T:
    """Retry transient TimeoutError/OSError during DB connect while failing fast on auth/DNS."""
    attempts = max(1, max_attempts)
    for attempt in range(1, attempts + 1):
        try:
            return await operation()
        except Exception as exc:
            if attempt >= attempts or not is_transient_connect_error(exc):
                raise
            delay = min(max_delay_seconds, base_delay_seconds * (2 ** (attempt - 1)))
            logger.warning(
                "db_connect_transient_retry",
                attempt=attempt,
                max_attempts=attempts,
                delay_seconds=delay,
                error_type=type(exc).__name__,
            )
            await asyncio.sleep(delay)
    raise AssertionError("Unreachable")


def create_engine(
    database_url: str,
    *,
    pool_size: int = 5,
    max_overflow: int = 10,
    min_size: int | None = None,
    max_size: int | None = None,
    pool_recycle: int = 300,
    pool_timeout: float = 15.0,
    connect_timeout_seconds: int = 20,
    statement_timeout_ms: int = 15_000,
    connect_retry_attempts: int = 3,
    connect_retry_base_delay_seconds: float = 0.5,
) -> AsyncEngine:
    """Create a configured async SQLAlchemy engine tuned for Neon PostgreSQL."""
    install_dns_fallback()
    lowered = database_url.lower()
    if lowered.startswith("sqlite"):
        return create_async_engine(database_url, pool_pre_ping=True)

    effective_pool_size = max(1, min_size) if min_size is not None else pool_size
    effective_max_overflow = (
        max(0, max_size - effective_pool_size) if max_size is not None else max_overflow
    )

    connect_args: dict[str, Any] = {}
    if "asyncpg" in lowered:

        async def _asyncpg_connect_with_retry(*args: Any, **kwargs: Any) -> asyncpg.Connection:
            conn = await run_with_connect_retry(
                lambda: asyncpg.connect(*args, **kwargs),
                max_attempts=connect_retry_attempts,
                base_delay_seconds=connect_retry_base_delay_seconds,
            )
            transport = getattr(conn, "_transport", None)
            sock = transport.get_extra_info("socket") if transport is not None else None
            if sock is not None:
                with contextlib.suppress(OSError, AttributeError):
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
            return conn

        connect_args = {
            "timeout": connect_timeout_seconds,
            "command_timeout": max(
                float(connect_timeout_seconds),
                statement_timeout_ms / 1000.0 + 2.0,
            ),
            "server_settings": {
                "statement_timeout": str(statement_timeout_ms),
                "application_name": "mediasaveo",
            },
            "async_creator_fn": _asyncpg_connect_with_retry,
        }

    return create_async_engine(
        database_url,
        pool_pre_ping=True,
        pool_use_lifo=True,
        pool_size=effective_pool_size,
        max_overflow=effective_max_overflow,
        pool_recycle=pool_recycle,
        pool_timeout=pool_timeout,
        connect_args=connect_args,
    )


def create_engine_from_settings(settings: "Settings") -> AsyncEngine:
    """Create an async SQLAlchemy engine tuned from application Settings."""
    return create_engine(
        settings.database_url,
        pool_size=settings.db_pool_size,
        max_overflow=settings.db_max_overflow,
        pool_recycle=settings.db_pool_recycle_seconds,
        connect_timeout_seconds=settings.db_connect_timeout_seconds,
        statement_timeout_ms=settings.db_statement_timeout_ms,
    )


async def warmup_engine(
    engine: AsyncEngine,
    *,
    max_attempts: int = 3,
    base_delay_seconds: float = 0.5,
    warm_connections: int = 1,
) -> None:
    """Verify initial database connectivity and pre-warm pooled connections concurrently."""

    async def _probe() -> None:
        async with engine.connect() as conn:
            await conn.exec_driver_sql("SELECT 1")

    async def _probe_batch() -> None:
        count = max(1, min(warm_connections, 4))
        await asyncio.gather(*(_probe() for _ in range(count)))

    await run_with_connect_retry(
        _probe_batch,
        max_attempts=max_attempts,
        base_delay_seconds=base_delay_seconds,
    )


async def create_warm_engine_from_settings(settings: "Settings") -> AsyncEngine:
    """Create a configured engine and warm initial connectivity with transient retry."""
    engine = create_engine_from_settings(settings)
    try:
        await warmup_engine(engine, warm_connections=2)
    except Exception:
        await engine.dispose()
        raise
    return engine


def create_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """Create an async session factory bound to the given engine."""
    return async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)


async def get_session(
    session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[AsyncSession]:
    """Yield an async database session after ensuring transient connect recovery."""
    async with session_factory() as session:
        await run_with_connect_retry(session.connection)
        yield session
