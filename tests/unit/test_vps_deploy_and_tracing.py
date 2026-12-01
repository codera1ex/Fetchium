"""Tests for VPS systemd deployment readiness, cross-platform paths, and request_id tracing."""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import pytest
from aiogram.types import Message

from bot.handlers.callbacks import handle_media_callback
from bot.handlers.urls import handle_url_message
from bot.services.callback_store import InMemoryCallbackStore
from bot.services.delivery_transport import AiogramDeliveryTransport
from bot.services.orchestrator import OrchestratorJobService
from core.config import Settings
from core.contracts.media import (
    DiscoveryCountKind,
    DiscoveryResult,
    MediaFormat,
    MediaItem,
    OutputKind,
    ProcessedOutput,
)
from core.delivery.router import HybridDeliveryRouter
from core.logging import clear_request_context, configure_logging
from core.queue.job_queue import DiscoveryTask, ProcessingTask, RedisJobQueue
from core.security.cookies import clear_cookies_warning_cache, resolve_operator_cookies_path
from workers.discovery_worker import process_discovery_task
from workers.processing_worker import process_media_task


def test_cross_platform_settings_and_optional_blank_values(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BOT_TOKEN", "12345:test_token")
    monkeypatch.setenv("BOT_MODE", "polling")
    monkeypatch.setenv("WEBHOOK_URL", "   ")
    monkeypatch.setenv("WEBHOOK_SECRET", "")
    monkeypatch.setenv("OPERATOR_PO_TOKEN", " ")
    monkeypatch.setenv("OPERATOR_COOKIES_PATH", '  ""  ')

    settings = Settings(_env_file=None)
    assert settings.bot_mode == "polling"
    assert settings.webhook_url is None
    assert settings.webhook_secret is None
    assert settings.operator_po_token is None
    assert settings.operator_cookies_path is None

    clear_cookies_warning_cache()
    # Missing Windows and Linux VPS paths degrade gracefully without raising
    assert resolve_operator_cookies_path(r"C:\Users\kshit\fetchium\missing_cookies.txt") is None
    assert resolve_operator_cookies_path("/opt/fetchium/missing_cookies.txt") is None
    assert resolve_operator_cookies_path("/home/RAGHU/missing_cookies.txt") is None
    assert resolve_operator_cookies_path("") is None

    valid_cookies = tmp_path / "cookies.txt"
    valid_cookies.write_text(
        "# Netscape HTTP Cookie File\n.youtube.com\tTRUE\t/\tTRUE\t2147483647\tSID\tvalue123\n",
        encoding="utf-8",
    )
    resolved = resolve_operator_cookies_path(f'"{valid_cookies}"')
    assert resolved == valid_cookies


def test_systemd_units_match_entrypoints_raghu_user_and_sigterm() -> None:
    repo_root = Path(__file__).resolve().parents[2]
    systemd_dir = repo_root / "deploy" / "systemd"
    expected_units = {
        "fetchium-bot.service": ("bot.main", "bot/main.py"),
        "fetchium-cleanup.service": ("workers.cleanup_worker", "workers/cleanup_worker.py"),
        "fetchium-discovery@.service": ("workers.discovery_worker", "workers/discovery_worker.py"),
        "fetchium-processing@.service": (
            "workers.processing_worker",
            "workers/processing_worker.py",
        ),
        "fetchium-browser@.service": ("workers.browser_worker", "workers/browser_worker.py"),
    }

    for unit_name, (module_name, rel_file) in expected_units.items():
        unit_text = (systemd_dir / unit_name).read_text(encoding="utf-8")
        assert (repo_root / rel_file).is_file()
        assert "User=RAGHU" in unit_text
        assert "Group=RAGHU" in unit_text
        assert "WorkingDirectory=/opt/fetchium" in unit_text
        assert "EnvironmentFile=/opt/fetchium/.env" in unit_text
        assert f"ExecStart=/opt/fetchium/.venv/bin/python -m {module_name}" in unit_text
        assert "KillSignal=SIGTERM" in unit_text


@pytest.mark.asyncio
async def test_request_id_propagation_and_granular_timings_across_pipeline(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clear_request_context()
    log_stream = StringIO()
    monkeypatch.setattr("sys.stdout", log_stream)
    configure_logging(log_level="INFO", log_format="json")
    monkeypatch.setattr("bot.services.orchestrator.validate_url", AsyncMock(return_value=None))

    class _MemRedis:
        def __init__(self) -> None:
            self.kv: dict[str, str] = {}
            self.sets: dict[str, set[str]] = {}
            self.lists: dict[str, list[str]] = {}

        async def get(self, key: str) -> str | None:
            return self.kv.get(key)

        async def set(self, key: str, value: str, ex: int | None = None, nx: bool = False) -> bool:
            _ = ex
            if nx and key in self.kv:
                return False
            self.kv[key] = value
            return True

        async def incr(self, key: str) -> int:
            val = int(self.kv.get(key, "0")) + 1
            self.kv[key] = str(val)
            return val

        async def expire(self, _k: str, _ttl: int) -> bool:
            return True

        async def delete(self, *keys: str) -> int:
            removed = 0
            for k in keys:
                if self.kv.pop(k, None) is not None:
                    removed += 1
                if self.sets.pop(k, None) is not None:
                    removed += 1
                if self.lists.pop(k, None) is not None:
                    removed += 1
            return removed

        async def sadd(self, key: str, *members: str) -> int:
            s = self.sets.setdefault(key, set())
            before = len(s)
            s.update(members)
            return len(s) - before

        async def srem(self, key: str, *members: str) -> int:
            s = self.sets.get(key, set())
            before = len(s)
            for m in members:
                s.discard(m)
            return before - len(s)

        async def scard(self, key: str) -> int:
            return len(self.sets.get(key, set()))

        async def smembers(self, key: str) -> set[str]:
            return set(self.sets.get(key, set()))

        async def lpush(self, key: str, value: str) -> int:
            lst = self.lists.setdefault(key, [])
            lst.insert(0, value)
            return len(lst)

        async def llen(self, key: str) -> int:
            return len(self.lists.get(key, []))

        async def publish(self, _ch: str, _msg: str) -> int:
            return 1

    class _MemRepo:
        def __init__(self) -> None:
            self.jobs: dict[UUID, SimpleNamespace] = {}

        async def upsert_user(self, _uid: int) -> None:
            return None

        async def create_job(
            self,
            *,
            job_id: UUID,
            user_id: int,
            chat_id: int,
            raw_url_redacted: str,
            normalized_url: str,
            url_hash: str,
            provider_id: str | None = None,
            status: str = "PENDING",
        ) -> SimpleNamespace:
            job = SimpleNamespace(
                id=job_id,
                user_id=user_id,
                chat_id=chat_id,
                raw_url_redacted=raw_url_redacted,
                normalized_url=normalized_url,
                url_hash=url_hash,
                provider_id=provider_id,
                status=status,
                status_message_id=None,
                media_items=[],
            )
            self.jobs[job_id] = job
            return job

        async def save_media_items(
            self,
            *,
            job_id: UUID,
            items: list[MediaItem],
            provider_id: str,
        ) -> None:
            job = self.jobs[job_id]
            job.provider_id = provider_id
            job.status = "AWAITING_SELECTION"
            job.media_items = [
                SimpleNamespace(
                    item_index=it.item_index,
                    title=it.title,
                    duration_seconds=it.duration_seconds,
                    source_media_url=it.source_url,
                    thumbnail_url=it.thumbnail_url,
                    available_formats={"formats": [f.model_dump(mode="json") for f in it.formats]},
                )
                for it in items
            ]

        async def get_job_by_id(self, job_id: UUID) -> SimpleNamespace | None:
            return self.jobs.get(job_id)

        async def get_owned_job(self, *, job_id: UUID, user_id: int) -> SimpleNamespace | None:
            j = self.jobs.get(job_id)
            return j if j and j.user_id == user_id else None

        async def update_status(self, *, job_id: UUID, status: str, **_kwargs: object) -> None:
            if job_id in self.jobs:
                self.jobs[job_id].status = status

        async def list_active_user_jobs(self, *, user_id: int) -> list[SimpleNamespace]:
            return [j for j in self.jobs.values() if j.user_id == user_id]

        async def purge_job(self, *, job_id: UUID) -> None:
            self.jobs.pop(job_id, None)

    redis = _MemRedis()
    repo = _MemRepo()
    queue = RedisJobQueue(redis)  # type: ignore[arg-type]
    cb_store = InMemoryCallbackStore()

    discovery = DiscoveryResult(
        provider_id="ytdlp",
        normalized_url="https://www.instagram.com/reel/TRACE1/",
        url_hash="t" * 64,
        count_kind=DiscoveryCountKind.SINGLE,
        items=[
            MediaItem(
                item_index=0,
                title="Traced Reel",
                source_url="https://www.instagram.com/reel/TRACE1/",
                formats=[
                    MediaFormat(
                        format_id="720",
                        format_signature="mp4_720p",
                        label="720p MP4",
                        ext="mp4",
                        output_kind=OutputKind.VIDEO_MP4,
                    )
                ],
            )
        ],
        total_available_count=1,
        redirect_ms=42.5,
        extract_ms=310.25,
    )
    adapter = MagicMock()
    adapter.provider_id = "ytdlp"
    adapter.discover = AsyncMock(return_value=discovery)

    async def _download(_req: object, ws_dir: Path, progress_cb: object = None) -> Path:
        _ = progress_cb
        out = ws_dir / "raw.mp4"
        out.write_bytes(b"video-bytes")
        return out

    adapter.download = AsyncMock(side_effect=_download)
    registry = MagicMock()
    registry.resolve.return_value = adapter
    registry.get_by_id.return_value = adapter

    orchestrator = OrchestratorJobService(
        user_repo=repo,  # type: ignore[arg-type]
        job_repo=repo,  # type: ignore[arg-type]
        queue=queue,
        registry=registry,
    )

    msg = MagicMock(spec=Message)
    msg.from_user = SimpleNamespace(id=55)
    msg.chat = SimpleNamespace(id=55, type="private")
    msg.date = datetime.now(UTC)
    msg.text = "https://www.instagram.com/reel/TRACE1/"
    msg.caption = None
    status_msg = MagicMock(spec=Message)
    status_msg.message_id = 88
    status_msg.chat = SimpleNamespace(id=55, type="private")
    status_msg.edit_text = AsyncMock()
    msg.answer = AsyncMock(return_value=status_msg)

    await handle_url_message(msg, job_service=orchestrator, callback_store=cb_store)

    # User taps format button on inline keyboard -> payload carries original request_id
    sent_markup = status_msg.edit_text.call_args.kwargs["reply_markup"]
    first_btn_data = sent_markup.inline_keyboard[0][0].callback_data
    callback = MagicMock()
    callback.from_user = SimpleNamespace(id=55)
    callback.data = first_btn_data
    callback.message = status_msg
    callback.answer = AsyncMock()
    await handle_media_callback(callback, callback_store=cb_store, job_service=orchestrator)

    queued_task = ProcessingTask.model_validate_json(redis.lists["queue:process"][0])
    assert queued_task.request_id is not None
    assert queued_task.redirect_ms == 42.5
    assert queued_task.extract_ms == 310.25

    # Simulate realistic 250ms queue wait before processing worker dequeues task
    queued_task = queued_task.model_copy(update={"enqueued_at": time.time() - 0.25})

    async def _proc(req: object, _in: Path, ws: object) -> ProcessedOutput:
        kind = getattr(req, "output_kind", OutputKind.VIDEO_MP4)
        out = ws.safe_path("out.mp4")  # type: ignore[attr-defined]
        out.write_bytes(b"muxed-bytes")
        return ProcessedOutput(
            file_path=out,
            output_kind=kind,
            file_size_bytes=256,
            audio_codec=None,
        )

    processor = MagicMock()
    processor.probe = AsyncMock(return_value=SimpleNamespace(audio_codec=None))
    processor.process = AsyncMock(side_effect=_proc)
    bot = MagicMock()
    bot.send_video = AsyncMock(
        return_value=SimpleNamespace(
            message_id=901,
            video=SimpleNamespace(file_id="f_tr", file_unique_id="u_tr"),
        )
    )
    router = HybridDeliveryRouter(transport=AiogramDeliveryTransport(bot))

    await process_media_task(
        queued_task,
        job_repo=repo,  # type: ignore[arg-type]
        queue=queue,
        registry=registry,
        processor=processor,
        delivery_router=router,
        temp_root=tmp_path,
        max_file_size_bytes=50_000_000,
    )

    # Also test discovery worker timing fields directly
    dw_uuid = uuid4()
    await repo.create_job(
        job_id=dw_uuid,
        user_id=55,
        chat_id=55,
        raw_url_redacted="https://www.instagram.com/reel/TRACE1/",
        normalized_url="https://www.instagram.com/reel/TRACE1/",
        url_hash="t" * 64,
    )
    await process_discovery_task(
        DiscoveryTask(
            job_id=str(dw_uuid),
            user_id=55,
            chat_id=55,
            url="https://www.instagram.com/reel/TRACE1/",
            enqueued_at=time.time() - 0.15,
            request_id=queued_task.request_id,
        ),
        registry=registry,
        job_repo=repo,  # type: ignore[arg-type]
        queue=queue,
    )

    events = [json.loads(line) for line in log_stream.getvalue().splitlines() if line.strip()]
    by_name = {ev.get("event"): ev for ev in events if isinstance(ev, dict)}

    disc_ev = by_name["discovery_completed"]
    proc_ev = by_name["processing_pipeline_timings"]
    dw_ev = by_name["discovery_worker_task_completed"]

    assert disc_ev["request_id"] == queued_task.request_id
    assert proc_ev["request_id"] == queued_task.request_id
    assert dw_ev["request_id"] == queued_task.request_id
    assert disc_ev["redirect_ms"] == 42.5
    assert disc_ev["extract_ms"] == 310.25
    assert disc_ev["db_ms"] >= 0.0

    for key in (
        "queue_wait_ms",
        "redirect_ms",
        "extract_ms",
        "db_ms",
        "download_ms",
        "mux_ms",
        "telegram_upload_ms",
        "exec_ms",
        "external_wait_ms",
        "total_ms",
    ):
        assert key in proc_ev
        assert float(proc_ev[key]) >= 0.0
    assert float(proc_ev["queue_wait_ms"]) >= 150.0
    assert float(dw_ev["queue_wait_ms"]) >= 100.0
