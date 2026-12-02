"""Unit tests for static 'Please wait' UI and automated PostgreSQL backups."""

import asyncio
import gzip
import os
import time
from collections.abc import AsyncIterator
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from aiogram.types import CallbackQuery, Message

from bot.handlers.admin import (
    _admin_menu_keyboard,
    handle_admin_backup_db,
    handle_admin_callback,
)
from bot.handlers.callbacks import handle_media_callback
from bot.handlers.urls import handle_url_message
from bot.main import _progress_listener
from bot.services.callback_store import CallbackPayload, InMemoryCallbackStore, make_callback_data
from core.config import Settings
from core.contracts.media import (
    DiscoveryCountKind,
    DiscoveryResult,
    MediaFormat,
    MediaItem,
    OutputKind,
)
from core.queue.job_queue import ProgressEvent
from database.backup import (
    DAILY_BACKUP_INTERVAL_SECONDS,
    DAILY_BACKUP_LAST_RUN_KEY,
    DAILY_BACKUP_LOCK_KEY,
    DatabaseBackupError,
    create_postgres_backup,
    parse_pg_dump_target,
    resolve_backup_chat_id,
)
from workers.cleanup_worker import maybe_run_daily_backup


class _MemRedis:
    def __init__(self) -> None:
        self.kv: dict[str, str] = {}

    async def get(self, key: str) -> str | None:
        return self.kv.get(key)

    async def set(
        self,
        key: str,
        value: str,
        ex: int | None = None,
        nx: bool = False,
    ) -> bool:
        _ = ex
        if nx and key in self.kv:
            return False
        self.kv[key] = str(value)
        return True

    async def delete(self, *keys: str) -> int:
        deleted = 0
        for key in keys:
            if key in self.kv:
                del self.kv[key]
                deleted += 1
        return deleted


class _FakeStdout:
    def __init__(self, chunks: list[bytes]) -> None:
        self._chunks = list(chunks)

    async def read(self, _n: int = -1) -> bytes:
        if not self._chunks:
            return b""
        return self._chunks.pop(0)


class _FakeStderr:
    def __init__(self, data: bytes) -> None:
        self._data = data

    async def read(self) -> bytes:
        return self._data


class _FakeProc:
    def __init__(
        self, *, stdout_chunks: list[bytes], stderr: bytes = b"", returncode: int = 0
    ) -> None:
        self.stdout = _FakeStdout(stdout_chunks)
        self.stderr = _FakeStderr(stderr)
        self.returncode = returncode
        self.killed = False

    async def wait(self) -> int:
        return self.returncode

    def kill(self) -> None:
        self.killed = True


# ---------------------------------------------------------------------------
# 1. Static "Please wait" UI (no progress edits, no inline Cancel button)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_static_please_wait_ui_direct_and_callback_flows_without_cancel_button() -> None:
    store = InMemoryCallbackStore()
    job_service = MagicMock()
    job_service.supports_direct_download = True
    job_service.enqueue_direct_download = AsyncMock(return_value="job-static-1")

    # Direct URL intake sends static "Please wait" without inline Cancel button
    url_msg = MagicMock(spec=Message)
    url_msg.text = "https://example.com/clip.mp4"
    url_msg.caption = None
    url_msg.date = None
    url_msg.from_user = SimpleNamespace(id=501)
    url_msg.chat = SimpleNamespace(id=501, type="private", title=None, username=None)
    url_msg.bot = None
    status_msg = MagicMock(spec=Message)
    status_msg.message_id = 77
    status_msg.edit_text = AsyncMock()
    status_msg.edit_reply_markup = AsyncMock()
    url_msg.answer = AsyncMock(return_value=status_msg)

    await handle_url_message(url_msg, job_service=job_service, callback_store=store)
    await asyncio.sleep(0)

    sent_text = url_msg.answer.call_args.args[0]
    assert "Please wait" in sent_text
    assert "Downloading" not in sent_text
    assert url_msg.answer.call_args.kwargs.get("reply_markup") is None
    status_msg.edit_reply_markup.assert_not_awaited()
    status_msg.edit_text.assert_not_awaited()

    # Post-delivery "alt" callback sends static "Please wait" with no Cancel button
    alt_tok = await store.create_token(
        CallbackPayload(
            user_id=501,
            job_id="job-prev",
            action="alt",
            format_signature="mp3_audio",
            source_url="https://example.com/clip.mp4",
        )
    )
    alt_cb = MagicMock(spec=CallbackQuery)
    alt_cb.from_user = SimpleNamespace(id=501)
    alt_cb.data = make_callback_data(alt_tok)
    alt_cb.bot = None
    alt_cb.answer = AsyncMock()
    alt_status = MagicMock(spec=Message)
    alt_status.message_id = 88
    alt_status.edit_reply_markup = AsyncMock()
    alt_cb_msg = MagicMock(spec=Message)
    alt_cb_msg.chat = SimpleNamespace(id=501)
    alt_cb_msg.bot = None
    alt_cb_msg.answer = AsyncMock(return_value=alt_status)
    alt_cb.message = alt_cb_msg

    await handle_media_callback(alt_cb, callback_store=store, job_service=job_service)
    assert "Please wait" in alt_cb_msg.answer.call_args.args[0]
    assert alt_cb_msg.answer.call_args.kwargs.get("reply_markup") is None
    alt_status.edit_reply_markup.assert_not_awaited()

    # Format picker "fmt" callback swaps menu for static "Please wait" and removes keyboard
    fmt_item = MediaItem(
        item_index=0,
        title="Sample Track",
        source_url="https://example.com/track",
        formats=[
            MediaFormat(
                format_id="22",
                format_signature="mp4_720p",
                label="720p MP4",
                ext="mp4",
                output_kind=OutputKind.VIDEO_MP4,
            )
        ],
    )
    discovery = DiscoveryResult(
        provider_id="ytdlp",
        normalized_url="https://example.com/track",
        url_hash="h" * 64,
        count_kind=DiscoveryCountKind.SINGLE,
        items=[fmt_item],
        total_available_count=1,
    )
    job_service.get_discovery = AsyncMock(return_value=discovery)
    job_service.enqueue_processing = AsyncMock()

    fmt_tok = await store.create_token(
        CallbackPayload(
            user_id=501,
            job_id="job-fmt-1",
            action="fmt",
            item_index=0,
            format_signature="mp4_720p",
        )
    )
    fmt_cb = MagicMock(spec=CallbackQuery)
    fmt_cb.from_user = SimpleNamespace(id=501)
    fmt_cb.data = make_callback_data(fmt_tok)
    fmt_cb.answer = AsyncMock()
    fmt_msg = MagicMock(spec=Message)
    fmt_msg.message_id = 99
    fmt_msg.chat = SimpleNamespace(id=501)
    fmt_msg.edit_text = AsyncMock()
    fmt_cb.message = fmt_msg

    await handle_media_callback(fmt_cb, callback_store=store, job_service=job_service)
    assert "Please wait" in fmt_msg.edit_text.call_args.args[0]
    assert fmt_msg.edit_text.call_args.kwargs["reply_markup"] is None


@pytest.mark.asyncio
async def test_progress_listener_deletes_on_complete_and_edits_on_cancel() -> None:
    events = [
        {
            "type": "message",
            "data": ProgressEvent(
                job_id="j1",
                chat_id=10,
                message_id=201,
                stage="Downloading",
                percent=50.0,
            ).model_dump_json(),
        },
        {
            "type": "message",
            "data": ProgressEvent(
                job_id="j1",
                chat_id=10,
                message_id=201,
                stage="Uploading",
                percent=90.0,
            ).model_dump_json(),
        },
        {
            "type": "message",
            "data": ProgressEvent(
                job_id="j1",
                chat_id=10,
                message_id=201,
                stage="Completed",
                completed=True,
            ).model_dump_json(),
        },
        {
            "type": "message",
            "data": ProgressEvent(
                job_id="j2",
                chat_id=10,
                message_id=202,
                stage="Cancelled",
                detail="This job was cancelled.",
                completed=True,
            ).model_dump_json(),
        },
    ]

    class _FakePubSub:
        async def subscribe(self, _ch: str) -> None:
            return None

        async def listen(self) -> AsyncIterator[dict[str, object]]:
            for item in events:
                yield item
            raise asyncio.CancelledError

        async def unsubscribe(self, _ch: str) -> None:
            return None

        async def aclose(self) -> None:
            return None

    fake_redis = MagicMock()
    fake_redis.pubsub.return_value = _FakePubSub()
    bot = MagicMock()
    bot.delete_message = AsyncMock()
    bot.edit_message_text = AsyncMock()
    bot.send_sticker = AsyncMock()

    with pytest.raises(asyncio.CancelledError):
        await _progress_listener(bot=bot, redis_client=fake_redis)

    bot.delete_message.assert_awaited_once_with(chat_id=10, message_id=201)
    assert bot.edit_message_text.await_count == 1
    assert bot.edit_message_text.call_args.kwargs["message_id"] == 202
    assert "cancelled" in bot.edit_message_text.call_args.kwargs["text"].lower()


# ---------------------------------------------------------------------------
# 2. PostgreSQL Backup Service, Config, Admin Panel, and 24h Scheduler
# ---------------------------------------------------------------------------


def test_backup_settings_and_dsn_parsing() -> None:
    s_default = Settings(bot_token="123456:ABCDEF", backup_dir="   ", backup_chat_id="")  # type: ignore[arg-type]
    assert s_default.backup_dir == Path("/home/RAGHU/backups")
    assert s_default.backup_chat_id is None

    s_custom = Settings(
        bot_token="123456:ABCDEF",  # type: ignore[arg-type]
        backup_dir="/tmp/custom_backups",  # type: ignore[arg-type]
        backup_chat_id=-100999888,
    )
    assert s_custom.backup_dir == Path("/tmp/custom_backups")
    assert resolve_backup_chat_id(s_custom, requesting_chat_id=42) == -100999888

    clean_dsn, env = parse_pg_dump_target(
        "postgresql+asyncpg://mediasaveo:s3cr3t%40pw@db.internal:5432/mediasaveo"
    )
    assert clean_dsn == "postgresql://mediasaveo@db.internal:5432/mediasaveo"
    assert env == {"PGPASSWORD": "s3cr3t@pw"}

    with pytest.raises(DatabaseBackupError):
        parse_pg_dump_target("sqlite+aiosqlite:///tmp/test.db")


@pytest.mark.asyncio
async def test_create_postgres_backup_compresses_prunes_to_7_and_redacts_errors(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Seed 8 existing backup files so creating a 9th prunes 2 and leaves 7 total
    base_ts = time.time() - 10_000
    for idx in range(8):
        p = tmp_path / f"mediasaveo_backup_20261201_00000{idx}.sql.gz"
        p.write_bytes(gzip.compress(f"-- old {idx}\n".encode()))
        os.utime(p, (base_ts + idx * 10, base_ts + idx * 10))

    captured_cmd: list[str] = []
    captured_env: dict[str, str] = {}

    async def _fake_exec(*cmd: str, **kwargs: object) -> _FakeProc:
        captured_cmd.extend(cmd)
        env_arg = kwargs.get("env")
        if isinstance(env_arg, dict):
            captured_env.update(env_arg)
        return _FakeProc(stdout_chunks=[b"CREATE TABLE users (id BIGINT);\n", b"COMMIT;\n"])

    monkeypatch.setattr("database.backup.asyncio.create_subprocess_exec", _fake_exec)

    artifact = await create_postgres_backup(
        database_url="postgresql+asyncpg://msuser:topsecret@localhost:5432/mediasaveo",
        backup_dir=tmp_path,
        keep_last=7,
    )
    assert artifact.file_path.exists()
    assert artifact.file_path.name.startswith("mediasaveo_backup_")
    assert artifact.file_path.name.endswith(".sql.gz")
    assert artifact.pruned_count == 2
    assert gzip.decompress(artifact.file_path.read_bytes()) == (
        b"CREATE TABLE users (id BIGINT);\nCOMMIT;\n"
    )
    remaining = sorted(tmp_path.glob("mediasaveo_backup_*.sql.gz"))
    assert len(remaining) == 7
    assert captured_env.get("PGPASSWORD") == "topsecret"
    assert "topsecret" not in " ".join(captured_cmd)

    # Error stderr redaction and clean .tmp cleanup
    async def _failing_exec(*_cmd: str, **_kwargs: object) -> _FakeProc:
        return _FakeProc(
            stdout_chunks=[],
            stderr=b"pg_dump: error connecting postgresql://msuser:secretpass@localhost:5432/db",
            returncode=1,
        )

    monkeypatch.setattr("database.backup.asyncio.create_subprocess_exec", _failing_exec)
    with pytest.raises(DatabaseBackupError) as err:
        await create_postgres_backup(
            database_url="postgresql+asyncpg://msuser:secretpass@localhost:5432/db",
            backup_dir=tmp_path,
        )
    assert "secretpass" not in str(err.value)
    assert "[REDACTED]@" in str(err.value)
    assert not list(tmp_path.glob(".*.tmp"))


@pytest.mark.asyncio
async def test_admin_backupdb_command_and_button_rbac_and_delivery(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    kb = _admin_menu_keyboard(paused=False)
    btn_callbacks = [btn.callback_data for row in kb.inline_keyboard for btn in row]
    assert "adm:backupdb" in btn_callbacks

    async def _fake_exec(*_cmd: str, **_kwargs: object) -> _FakeProc:
        return _FakeProc(stdout_chunks=[b"-- users, groups, referrals, stars\n"])

    monkeypatch.setattr("database.backup.asyncio.create_subprocess_exec", _fake_exec)

    settings = Settings(
        bot_token="123456:ABCDEF",  # type: ignore[arg-type]
        admin_user_ids=[999],
        database_url="postgresql+asyncpg://ms:pw@localhost:5432/ms",
        backup_dir=tmp_path,
    )
    admin_repo = MagicMock()
    admin_repo.record_audit_log = AsyncMock()
    bot = MagicMock()
    bot.send_document = AsyncMock()

    # Non-admin blocked cleanly
    unauth_msg = MagicMock(spec=Message)
    unauth_msg.from_user = SimpleNamespace(id=111)
    unauth_msg.chat = SimpleNamespace(id=111)
    unauth_msg.answer = AsyncMock()
    await handle_admin_backup_db(
        unauth_msg,
        settings=settings,
        admin_repo=admin_repo,
        admin_user_ids=[999],
    )
    unauth_msg.answer.assert_not_awaited()
    bot.send_document.assert_not_awaited()

    # Admin /backupdb triggers pg_dump and sends .sql.gz document to admin
    admin_msg = MagicMock(spec=Message)
    admin_msg.from_user = SimpleNamespace(id=999)
    admin_msg.chat = SimpleNamespace(id=999)
    admin_msg.bot = bot
    wait_notice = MagicMock(spec=Message)
    wait_notice.delete = AsyncMock()
    admin_msg.answer = AsyncMock(return_value=wait_notice)

    await handle_admin_backup_db(
        admin_msg,
        settings=settings,
        admin_repo=admin_repo,
        admin_user_ids=[999],
    )
    bot.send_document.assert_awaited_once()
    assert bot.send_document.call_args.kwargs["chat_id"] == 999
    assert bot.send_document.call_args.kwargs["document"].filename.endswith(".sql.gz")
    admin_repo.record_audit_log.assert_awaited()

    # Admin inline button "adm:backupdb" routes to BACKUP_CHAT_ID when configured
    bot.send_document.reset_mock()
    settings_chat = Settings(
        bot_token="123456:ABCDEF",  # type: ignore[arg-type]
        admin_user_ids=[999],
        database_url="postgresql+asyncpg://ms:pw@localhost:5432/ms",
        backup_dir=tmp_path,
        backup_chat_id=-100777,
    )
    cb = MagicMock(spec=CallbackQuery)
    cb.from_user = SimpleNamespace(id=999)
    cb.data = "adm:backupdb"
    cb.bot = bot
    cb.answer = AsyncMock()
    cb_msg = MagicMock(spec=Message)
    cb_msg.chat = SimpleNamespace(id=999)
    cb_msg.answer = AsyncMock()
    cb.message = cb_msg

    await handle_admin_callback(
        cb,
        admin_repo=admin_repo,
        settings=settings_chat,
        admin_user_ids=[999],
    )
    bot.send_document.assert_awaited_once()
    assert bot.send_document.call_args.kwargs["chat_id"] == -100777
    assert "Sent to Chat" in cb_msg.answer.call_args.args[0]


@pytest.mark.asyncio
async def test_daily_automated_backup_runs_once_per_24h_with_redis_lock(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = 0

    async def _fake_exec(*_cmd: str, **_kwargs: object) -> _FakeProc:
        nonlocal calls
        calls += 1
        return _FakeProc(stdout_chunks=[b"-- daily dump\n"])

    monkeypatch.setattr("database.backup.asyncio.create_subprocess_exec", _fake_exec)

    redis = _MemRedis()
    bot = MagicMock()
    bot.send_document = AsyncMock()
    settings = Settings(
        bot_token="123456:ABCDEF",  # type: ignore[arg-type]
        admin_user_ids=[555],
        database_url="postgresql+asyncpg://ms:pw@localhost:5432/ms",
        backup_dir=tmp_path,
    )

    t0 = 1_700_000_000.0
    first = await maybe_run_daily_backup(
        bot=bot,
        redis_client=redis,  # type: ignore[arg-type]
        settings=settings,
        now_ts=t0,
    )
    assert first is not None
    assert calls == 1
    assert DAILY_BACKUP_LAST_RUN_KEY in redis.kv
    assert DAILY_BACKUP_LOCK_KEY not in redis.kv
    bot.send_document.assert_awaited_once()
    assert bot.send_document.call_args.kwargs["chat_id"] == 555

    # Within 24h window -> skipped cleanly
    second = await maybe_run_daily_backup(
        bot=bot,
        redis_client=redis,  # type: ignore[arg-type]
        settings=settings,
        now_ts=t0 + 3600.0,
    )
    assert second is None
    assert calls == 1

    # After 24h -> runs again
    third = await maybe_run_daily_backup(
        bot=bot,
        redis_client=redis,  # type: ignore[arg-type]
        settings=settings,
        now_ts=t0 + DAILY_BACKUP_INTERVAL_SECONDS + 5.0,
    )
    assert third is not None
    assert calls == 2
