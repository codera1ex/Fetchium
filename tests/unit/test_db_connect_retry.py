"""Unit tests for PostgreSQL / asyncpg transient connect TimeoutError retry and fast-fail."""

import socket
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import asyncpg
import pytest

from core.config import Settings
from database.session import (
    create_engine,
    create_engine_from_settings,
    create_warm_engine_from_settings,
    is_transient_connect_error,
    run_with_connect_retry,
    warmup_engine,
)


def test_default_connect_timeout_and_error_classification(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import database.session as session_mod

    settings = Settings(bot_token="123456:ABCDEF")  # type: ignore[arg-type]
    assert settings.db_connect_timeout_seconds == 20
    assert settings.db_pool_size == 5
    assert settings.db_max_overflow == 10

    captured: dict[str, object] = {}
    orig_create = session_mod.create_async_engine

    def spy_create(url: str, **kwargs: object) -> object:
        captured.update(kwargs.get("connect_args", {}))  # type: ignore[arg-type]
        return orig_create(url, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr("database.session.create_async_engine", spy_create)
    eng = create_engine_from_settings(settings)
    assert captured["timeout"] == 20
    assert callable(captured["async_creator_fn"])
    import asyncio

    asyncio.run(eng.dispose())

    assert is_transient_connect_error(TimeoutError("connect timed out")) is True
    assert is_transient_connect_error(OSError("network unreachable")) is True
    assert is_transient_connect_error(socket.gaierror(-2, "Name or service not known")) is False
    assert is_transient_connect_error(asyncpg.InvalidPasswordError("bad password")) is False
    # Wrapped socket.gaierror should still fail fast
    wrapped = OSError("connect failed")
    wrapped.__cause__ = socket.gaierror(-2, "invalid host")
    assert is_transient_connect_error(wrapped) is False

    # SQLAlchemy DBAPIError-like `.orig` wrapper preserving transient TimeoutError
    dbapi_like = Exception("DBAPI timeout wrapper")
    dbapi_like.orig = TimeoutError("connect stalled")  # type: ignore[attr-defined]
    assert is_transient_connect_error(dbapi_like) is True


@pytest.mark.asyncio
async def test_asyncpg_connect_retry_recovers_from_transient_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import database.session as session_mod

    attempts = 0
    seen_timeouts: list[object] = []
    fake_conn = MagicMock()

    async def fake_asyncpg_connect(*_args: object, **kwargs: object) -> object:
        nonlocal attempts
        attempts += 1
        seen_timeouts.append(kwargs.get("timeout"))
        if attempts < 3:
            raise TimeoutError("Neon compute cold start timeout")
        return fake_conn

    captured_connect_args: dict[str, object] = {}
    orig_create_async_engine = session_mod.create_async_engine

    def spy_create_async_engine(url: str, **kwargs: object) -> object:
        captured_connect_args.update(kwargs.get("connect_args", {}))  # type: ignore[arg-type]
        return orig_create_async_engine(url, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr("database.session.asyncpg.connect", fake_asyncpg_connect)
    monkeypatch.setattr("database.session.create_async_engine", spy_create_async_engine)

    engine = create_engine(
        "postgresql+asyncpg://user:pass@ep-demo.neon.tech:5432/mediasaveo",
        connect_timeout_seconds=20,
        connect_retry_attempts=3,
        connect_retry_base_delay_seconds=0.0,
    )
    try:
        assert attempts == 0
        assert captured_connect_args["timeout"] == 20
        creator_fn = captured_connect_args["async_creator_fn"]
        assert callable(creator_fn)
        conn = await creator_fn(timeout=captured_connect_args["timeout"])
        assert conn is fake_conn
        assert attempts == 3
        assert seen_timeouts == [20, 20, 20]
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_connect_retry_fails_fast_on_invalid_host_and_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dns_attempts = 0

    async def fake_dns_fail(*_args: object, **_kwargs: object) -> object:
        nonlocal dns_attempts
        dns_attempts += 1
        raise socket.gaierror(-2, "Name or service not known")

    monkeypatch.setattr("database.session.asyncpg.connect", fake_dns_fail)
    with pytest.raises(socket.gaierror):
        await run_with_connect_retry(
            lambda: asyncpg.connect("postgresql://badhost/db"),
            max_attempts=3,
            base_delay_seconds=0.0,
        )
    assert dns_attempts == 1

    auth_attempts = 0

    async def fake_auth_fail(*_args: object, **_kwargs: object) -> object:
        nonlocal auth_attempts
        auth_attempts += 1
        raise asyncpg.InvalidPasswordError("password authentication failed")

    monkeypatch.setattr("database.session.asyncpg.connect", fake_auth_fail)
    with pytest.raises(asyncpg.InvalidPasswordError):
        await run_with_connect_retry(
            lambda: asyncpg.connect("postgresql://baduser@host/db"),
            max_attempts=3,
            base_delay_seconds=0.0,
        )
    assert auth_attempts == 1


@pytest.mark.asyncio
async def test_warmup_engine_and_dispose_on_permanent_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = 0

    class _ConnCtx:
        async def __aenter__(self) -> SimpleNamespace:
            nonlocal calls
            calls += 1
            if calls == 1:
                raise TimeoutError("transient connect stall")
            return SimpleNamespace(exec_driver_sql=AsyncMock())

        async def __aexit__(self, *_exc: object) -> None:
            return None

    fake_engine = MagicMock()
    fake_engine.connect = MagicMock(return_value=_ConnCtx())
    fake_engine.dispose = AsyncMock()

    await warmup_engine(fake_engine, max_attempts=3, base_delay_seconds=0.0)
    assert calls == 2

    # Permanent error disposes engine cleanly and propagates without lingering pools
    settings = Settings(bot_token="123456:ABCDEF")  # type: ignore[arg-type]
    stub_engine = MagicMock()
    stub_engine.dispose = AsyncMock()
    monkeypatch.setattr("database.session.create_engine_from_settings", lambda _s: stub_engine)
    monkeypatch.setattr(
        "database.session.warmup_engine",
        AsyncMock(side_effect=socket.gaierror(-2, "bad host")),
    )
    with pytest.raises(socket.gaierror):
        await create_warm_engine_from_settings(settings)
    stub_engine.dispose.assert_awaited_once()
