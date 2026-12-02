"""Tests for TeraBox 1-hour retention, group/DAU telemetry, and hardened Admin Panel."""

from __future__ import annotations

import asyncio
import time
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import openpyxl
import pytest
from aiogram.types import CallbackQuery, FSInputFile, Message

from bot.handlers.admin import (
    handle_admin_callback,
    handle_admin_stats,
    handle_unauthorized_admin_callback,
    handle_unauthorized_admin_command,
)
from bot.middlewares.auth_admin import AdminOnlyFilter
from bot.services.system_telemetry import probe_proxy_health
from core.contracts.media import MediaFormat, OutputKind, ProcessedOutput
from core.delivery.auto_delete import pop_due_autodeletes
from core.delivery.router import DeliveryResult
from core.providers.source_classifier import (
    TERABOX_RETENTION_SECONDS,
    build_delivery_caption,
    classify_source,
)
from core.queue.job_queue import ProcessingTask, RedisJobQueue
from workers.processing_worker import process_media_task


class _InMemoryTelemetryRedis:
    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.sets: dict[str, set[str]] = {}
        self.zsets: dict[str, dict[str, float]] = {}

    async def ping(self) -> bool:
        return True

    async def get(self, key: str) -> str | None:
        return self.kv.get(key)

    async def set(self, key: str, val: str, ex: int | None = None) -> bool:
        _ = ex
        self.kv[key] = val
        return True

    async def incr(self, key: str) -> int:
        val = int(self.kv.get(key, "0")) + 1
        self.kv[key] = str(val)
        return val

    async def sadd(self, key: str, *members: str) -> int:
        bucket = self.sets.setdefault(key, set())
        before = len(bucket)
        bucket.update(members)
        return len(bucket) - before

    async def scard(self, key: str) -> int:
        return len(self.sets.get(key, set()))

    async def expire(self, key: str, ttl: int) -> bool:
        _ = (key, ttl)
        return True

    async def srem(self, key: str, *members: str) -> int:
        bucket = self.sets.get(key, set())
        removed = 0
        for m in members:
            if m in bucket:
                bucket.remove(m)
                removed += 1
        return removed

    async def zadd(self, key: str, mapping: dict[str, float]) -> int:
        z = self.zsets.setdefault(key, {})
        added = 0
        for member, score in mapping.items():
            if member not in z:
                added += 1
            z[member] = float(score)
        return added

    async def zrangebyscore(self, key: str, _min_s: str, max_s: float) -> list[str]:
        return [m for m, score in self.zsets.get(key, {}).items() if score <= max_s]

    async def zrem(self, key: str, *members: str) -> int:
        z = self.zsets.get(key, {})
        removed = 0
        for m in members:
            if m in z:
                del z[m]
                removed += 1
        return removed

    async def publish(self, _ch: str, _msg: str) -> int:
        return 1


def test_terabox_classified_with_one_hour_retention() -> None:
    cls = classify_source("https://1024terabox.com/s/1abcXYZ")
    assert cls.source_name == "TeraBox"
    assert cls.is_core_trusted is False
    assert cls.auto_delete_seconds == TERABOX_RETENTION_SECONDS == 3600

    cap = build_delivery_caption("Course Archive.zip", cls)
    assert "TeraBox" in cap
    assert "1 hour" in cap
    assert "1 minute" not in cap


@pytest.mark.asyncio
async def test_processing_worker_terabox_schedules_1h_autodelete_and_group_metrics(
    tmp_path: Path,
) -> None:
    fake_redis = _InMemoryTelemetryRedis()
    queue = RedisJobQueue(fake_redis)  # type: ignore[arg-type]
    job_uuid = uuid4()

    fmt = MediaFormat(
        format_id="501",
        format_signature="terabox_document",
        label="PDF",
        ext="pdf",
        output_kind=OutputKind.DOCUMENT,
        direct_url="https://d.1024terabox.com/file/Guide.pdf",
    )
    job_obj = SimpleNamespace(
        id=job_uuid,
        user_id=44,
        normalized_url="https://1024terabox.com/s/1doc",
        url_hash="t" * 64,
        provider_id="terabox",
        media_items=[
            SimpleNamespace(
                item_index=0,
                title="Guide.pdf",
                source_media_url="https://1024terabox.com/s/1doc",
                available_formats={"formats": [fmt.model_dump(mode="json")]},
            )
        ],
    )

    job_repo = MagicMock()
    job_repo.get_owned_job = AsyncMock(return_value=job_obj)
    job_repo.update_status = AsyncMock()
    group_repo = MagicMock()
    group_repo.record_group_download = AsyncMock()

    async def _fake_dl(_req: object, ws_dir: Path, **_kw: object) -> Path:
        f = ws_dir / "Guide.pdf"
        f.write_bytes(b"%PDF-1.4")
        return f

    adapter = MagicMock()
    adapter.provider_id = "terabox"
    adapter.download = AsyncMock(side_effect=_fake_dl)
    registry = MagicMock()
    registry.get_by_id.return_value = adapter

    processor = MagicMock()
    processor.process = AsyncMock(
        side_effect=lambda _req, raw, _ws: ProcessedOutput(
            file_path=raw,
            output_kind=OutputKind.DOCUMENT,
            file_size_bytes=8,
        )
    )

    delivery_router = MagicMock()
    delivery_router.try_deliver_cached = AsyncMock(return_value=None)
    delivery_router.deliver_file = AsyncMock(
        return_value=DeliveryResult(
            via="bot_api",
            telegram_file_id="tb_fid",
            telegram_file_unique_id="tb_u",
            delivered_message_ids=(910,),
        )
    )

    started_ts = time.time()
    await process_media_task(
        ProcessingTask(
            job_id=str(job_uuid),
            user_id=44,
            chat_id=-100777,
            status_message_id=12,
            item_index=0,
            format_signature="terabox_document",
        ),
        job_repo=job_repo,
        group_repo=group_repo,
        queue=queue,
        registry=registry,
        processor=processor,
        delivery_router=delivery_router,
        temp_root=tmp_path,
        max_file_size_bytes=50_000_000,
    )

    # Not deleted at 65s or 3500s; deleted only after >= 3600s!
    assert (
        await pop_due_autodeletes(fake_redis, now_ts=started_ts + 65.0)  # type: ignore[arg-type]
        == []
    )
    assert (
        await pop_due_autodeletes(fake_redis, now_ts=started_ts + 3500.0)  # type: ignore[arg-type]
        == []
    )
    due = await pop_due_autodeletes(
        fake_redis,
        now_ts=started_ts + 3610.0,  # type: ignore[arg-type]
    )
    assert len(due) == 1
    assert due[0].message_id == 910
    assert "1 hour" in delivery_router.deliver_file.call_args.kwargs["caption"]
    group_repo.record_group_download.assert_awaited_once_with(-100777)
    assert not (tmp_path / str(job_uuid)).exists()


@pytest.mark.asyncio
async def test_proxy_health_probe_checks_socks5_and_redacts_secrets(tmp_path: Path) -> None:
    async def _fake_socks5_server(
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        _greeting = await reader.readexactly(4)
        writer.write(b"\x05\x00")
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(_fake_socks5_server, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    try:
        healthy = await probe_proxy_health(
            "TeraBox Proxy",
            f"socks5://secretuser:secretpass@127.0.0.1:{port}",
            timeout_seconds=2.0,
        )
        assert healthy.configured is True
        assert healthy.healthy is True
        assert healthy.endpoint_label == f"socks5://127.0.0.1:{port}"
        assert "secretpass" not in healthy.endpoint_label
        assert "secretuser" not in healthy.endpoint_label
    finally:
        server.close()
        await server.wait_closed()

    unset = await probe_proxy_health("YouTube Proxy", None)
    assert unset.configured is False
    assert unset.healthy is True


@pytest.mark.asyncio
async def test_admin_panel_telemetry_groups_and_strict_security(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    warn_events: list[tuple[str, dict[str, object]]] = []
    monkeypatch.setattr(
        "bot.handlers.admin.logger.warning",
        lambda event, **kw: warn_events.append((event, kw)),
    )

    flt = AdminOnlyFilter()
    unauth_msg = MagicMock(spec=Message)
    unauth_msg.from_user = SimpleNamespace(id=5555)
    unauth_msg.chat = SimpleNamespace(id=5555)
    unauth_msg.text = "/admin"
    assert await flt(unauth_msg, admin_user_ids=[999]) is False

    await handle_unauthorized_admin_command(unauth_msg)
    assert any(
        ev == "unauthorized_admin_attempt" and kw.get("user_id") == 5555 for ev, kw in warn_events
    )

    unauth_cb = MagicMock(spec=CallbackQuery)
    unauth_cb.from_user = SimpleNamespace(id=5555)
    unauth_cb.data = "adm:health"
    unauth_cb.message = unauth_msg
    unauth_cb.answer = AsyncMock()
    await handle_unauthorized_admin_callback(unauth_cb)
    unauth_cb.answer.assert_awaited_once_with("⛔ Admin access required.", show_alert=True)

    admin_repo = MagicMock()
    admin_repo.get_stats_24h = AsyncMock(
        return_value={
            "total_users": 120,
            "dau_24h": 34,
            "total_groups": 14,
            "daily_active_groups": 6,
            "group_downloads_total": 88,
            "group_interactions_total": 140,
            "total_jobs_24h": 50,
            "completed_jobs_24h": 45,
            "cache_hits_24h": 12,
            "failed_jobs_24h": 5,
            "active_jobs": 2,
            "cached_entries": 75,
        }
    )
    admin_repo.list_recent_errors = AsyncMock(return_value=[])
    top_sample = [
        SimpleNamespace(
            telegram_chat_id=-100111,
            title="Film Guild",
            is_active=True,
            total_downloads=42,
            total_interactions=60,
            added_at=datetime(2026, 12, 1, 10, 0, tzinfo=UTC),
            last_active_at=datetime(2026, 12, 2, 10, 0, tzinfo=UTC),
        ),
        SimpleNamespace(
            telegram_chat_id=-100112,
            title="Music Hub",
            is_active=True,
            total_downloads=31,
            total_interactions=45,
            added_at=datetime(2026, 12, 1, 11, 0, tzinfo=UTC),
            last_active_at=datetime(2026, 12, 2, 9, 0, tzinfo=UTC),
        ),
        SimpleNamespace(
            telegram_chat_id=-100113,
            title="Anime Vault",
            is_active=True,
            total_downloads=25,
            total_interactions=30,
            added_at=datetime(2026, 12, 1, 12, 0, tzinfo=UTC),
            last_active_at=datetime(2026, 12, 2, 8, 0, tzinfo=UTC),
        ),
        SimpleNamespace(
            telegram_chat_id=-100114,
            title="Docs Share",
            is_active=True,
            total_downloads=18,
            total_interactions=22,
            added_at=datetime(2026, 12, 1, 13, 0, tzinfo=UTC),
            last_active_at=datetime(2026, 12, 2, 7, 0, tzinfo=UTC),
        ),
        SimpleNamespace(
            telegram_chat_id=-100115,
            title="ShouldBeTruncatedGroup",
            is_active=True,
            total_downloads=9,
            total_interactions=12,
            added_at=datetime(2026, 12, 1, 14, 0, tzinfo=UTC),
            last_active_at=datetime(2026, 12, 2, 6, 0, tzinfo=UTC),
        ),
    ]
    admin_repo.list_top_groups = AsyncMock(side_effect=lambda limit=4: top_sample[:limit])
    all_groups_sample = [
        *top_sample,
        SimpleNamespace(
            telegram_chat_id=-100116,
            title="=MALICIOUS_FORMULA()",
            is_active=False,
            total_downloads=2,
            total_interactions=5,
            added_at=datetime(2026, 11, 30, 14, 0, tzinfo=UTC),
            last_active_at=datetime(2026, 12, 1, 6, 0, tzinfo=UTC),
        ),
    ]
    admin_repo.list_all_groups = AsyncMock(return_value=all_groups_sample)
    admin_repo.record_audit_log = AsyncMock()

    redis_conn = _InMemoryTelemetryRedis()
    redis_conn.kv["metrics:net:recent_speed"] = "12.50|1700000000"

    bot = MagicMock()
    bot.get_me = AsyncMock(return_value=SimpleNamespace(username="MediaSaveoBot"))

    settings = SimpleNamespace(
        operator_youtube_proxy_url="socks5://ytuser:ytsecret@127.0.0.1:40000",
        operator_terabox_proxy_url=None,
        operator_terabox_cookie=SimpleNamespace(get_secret_value=lambda: "ndus=super_secret_ndus"),
        operator_cookies_path=tmp_path / "missing_cookies.txt",
        operator_po_token=None,
        job_temp_root=tmp_path,
    )

    admin_msg = MagicMock(spec=Message)
    admin_msg.from_user = SimpleNamespace(id=999)
    admin_msg.bot = bot
    admin_msg.answer = AsyncMock()

    await handle_admin_stats(
        admin_msg,
        admin_repo=admin_repo,
        redis_client=redis_conn,  # type: ignore[arg-type]
        settings=settings,  # type: ignore[arg-type]
        bot_started_at=time.time() - 3665,
        admin_user_ids=[999],
    )
    overview_html = admin_msg.answer.call_args.args[0]
    assert "Users: <b>120</b>" in overview_html
    assert "DAU (24h): <b>34</b>" in overview_html
    assert "Groups: <b>14</b>" in overview_html
    assert "Group Downloads: <b>88</b>" in overview_html
    assert "100.0 Mbps" in overview_html
    assert "ytsecret" not in overview_html
    assert "ytuser" not in overview_html
    assert "super_secret_ndus" not in overview_html

    # Test Health and Groups subviews
    cb = MagicMock(spec=CallbackQuery)
    cb.from_user = SimpleNamespace(id=999)
    cb.bot = bot
    cb.message = MagicMock(spec=Message)
    cb.message.edit_text = AsyncMock()
    cb.answer = AsyncMock()

    cb.data = "adm:health"
    await handle_admin_callback(
        cb,
        admin_repo=admin_repo,
        redis_client=redis_conn,  # type: ignore[arg-type]
        settings=settings,  # type: ignore[arg-type]
        bot_started_at=time.time() - 120,
        admin_user_ids=[999],
    )
    health_html = cb.message.edit_text.call_args.args[0]
    assert "System &amp; Network Health" in health_html
    assert "Bot API Ping" in health_html
    assert "ytsecret" not in health_html
    assert "super_secret_ndus" not in health_html

    cb.data = "adm:groups"
    await handle_admin_callback(
        cb,
        admin_repo=admin_repo,
        redis_client=redis_conn,  # type: ignore[arg-type]
        settings=settings,  # type: ignore[arg-type]
        admin_user_ids=[999],
    )
    groups_html = cb.message.edit_text.call_args.args[0]
    groups_kb = cb.message.edit_text.call_args.kwargs["reply_markup"]
    assert "Total Active Groups: <b>14</b>" in groups_html
    assert "Top 4 Active Groups" in groups_html
    assert "Film Guild" in groups_html
    assert "Docs Share" in groups_html
    assert "ShouldBeTruncatedGroup" not in groups_html
    assert any(
        btn.callback_data == "adm:groups_export" for row in groups_kb.inline_keyboard for btn in row
    )

    # Excel export sends valid .xlsx workbook of all groups and cleans up temp file
    captured_docs: list[tuple[str, list[list[object]]]] = []

    async def _fake_answer_document(**kwargs: object) -> None:
        doc = kwargs["document"]
        assert isinstance(doc, FSInputFile)
        path_obj = Path(doc.path)
        assert path_obj.exists()
        wb = openpyxl.load_workbook(path_obj)
        ws = wb.active
        assert ws is not None
        rows = [list(row) for row in ws.iter_rows(values_only=True)]
        captured_docs.append((str(path_obj), rows))
        wb.close()

    cb.message.answer_document = AsyncMock(side_effect=_fake_answer_document)
    cb.data = "adm:groups_export"
    await handle_admin_callback(
        cb,
        admin_repo=admin_repo,
        redis_client=redis_conn,  # type: ignore[arg-type]
        settings=settings,  # type: ignore[arg-type]
        admin_user_ids=[999],
    )
    assert len(captured_docs) == 1
    temp_path_str, sheet_rows = captured_docs[0]
    assert not Path(temp_path_str).exists()
    assert not Path(temp_path_str).parent.exists()
    assert sheet_rows[0] == [
        "Chat ID",
        "Title",
        "Status (Active/Inactive)",
        "Total Downloads",
        "Total Interactions",
        "Added At",
        "Last Active",
    ]
    assert len(sheet_rows) == 1 + len(all_groups_sample)
    assert sheet_rows[1][0] == -100111
    assert sheet_rows[1][2] == "Active"
    assert sheet_rows[-1][2] == "Inactive"
    assert str(sheet_rows[-1][1]).startswith("'=")

    # Unauthorized user cannot trigger adm:groups_export
    unauth_export_cb = MagicMock(spec=CallbackQuery)
    unauth_export_cb.from_user = SimpleNamespace(id=5555)
    unauth_export_cb.data = "adm:groups_export"
    unauth_export_cb.message = cb.message
    unauth_export_cb.answer = AsyncMock()
    cb.message.answer_document.reset_mock()
    await handle_admin_callback(
        unauth_export_cb,
        admin_repo=admin_repo,
        admin_user_ids=[999],
    )
    unauth_export_cb.answer.assert_awaited_once_with("⛔ Admin access required.", show_alert=True)
    cb.message.answer_document.assert_not_awaited()
