"""Unit tests for sub-2s discovery optimizations, direct stream reuse, and stage timings."""

import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import httpx
import pytest

from bot.services.orchestrator import OrchestratorJobService
from core.contracts.media import (
    DiscoveryCountKind,
    DiscoveryResult,
    MediaFormat,
    MediaItem,
    OutputKind,
    ProcessedOutput,
    ProcessingRequest,
)
from core.delivery.router import HybridDeliveryRouter
from core.errors.taxonomy import ErrorCode, FetchiumError
from core.processing.ffmpeg_processor import FFmpegProcessor
from core.processing.workspace import JobWorkspace, resolve_fast_temp_root
from core.providers.format_normalizer import normalize_ytdlp_formats
from core.providers.webpage_fallback import (
    close_shared_http_client,
    expand_short_url_safely,
    get_shared_http_client,
)
from core.providers.ytdlp_adapter import YtDlpAdapter
from core.queue.job_queue import ProcessingTask, RedisJobQueue
from core.security.ssrf import ValidatedTarget
from workers.processing_worker import process_media_task


class _DiscoveryCacheRedis:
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

    async def delete(self, key: str) -> int:
        return 1 if self.kv.pop(key, None) is not None else 0

    async def scard(self, key: str) -> int:
        return len(self.sets.get(key, set()))

    async def sadd(self, key: str, member: str) -> int:
        s = self.sets.setdefault(key, set())
        s.add(member)
        return 1

    async def srem(self, key: str, member: str) -> int:
        s = self.sets.setdefault(key, set())
        s.discard(member)
        return 1

    async def expire(self, _key: str, _ttl: int) -> bool:
        return True

    async def lpush(self, key: str, val: str) -> int:
        lst = self.lists.setdefault(key, [])
        lst.insert(0, val)
        return len(lst)

    async def llen(self, key: str) -> int:
        return len(self.lists.get(key, []))

    async def incr(self, key: str) -> int:
        val = int(self.kv.get(key, "0")) + 1
        self.kv[key] = str(val)
        return val

    async def publish(self, _ch: str, _msg: str) -> int:
        return 1


@pytest.mark.asyncio
async def test_shared_http_client_and_head_shortlink_expansion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    c1 = get_shared_http_client()
    c2 = get_shared_http_client()
    assert c1 is c2
    await close_shared_http_client()

    methods: list[str] = []

    async def fake_validate(url: str, **_kwargs: object) -> ValidatedTarget:
        return ValidatedTarget(
            url=url,
            scheme="https",
            hostname="pin.it",
            port=443,
            resolved_ips=("93.184.216.34",),
            pinned_ip="93.184.216.34",
        )

    async def fake_hop(loc: str, _cur: str, **_kw: object) -> ValidatedTarget:
        return ValidatedTarget(
            url=loc,
            scheme="https",
            hostname="www.pinterest.com",
            port=443,
            resolved_ips=("93.184.216.34",),
            pinned_ip="93.184.216.34",
        )

    monkeypatch.setattr("core.providers.webpage_fallback.validate_url", fake_validate)
    monkeypatch.setattr("core.providers.webpage_fallback.validate_redirect_hop", fake_hop)
    monkeypatch.setattr("core.providers.webpage_fallback.verify_pinned_ip", AsyncMock())

    def handler(request: httpx.Request) -> httpx.Response:
        methods.append(request.method)
        if str(request.url).startswith("https://pin.it/"):
            return httpx.Response(302, headers={"location": "https://www.pinterest.com/pin/123/"})
        return httpx.Response(200, headers={"content-type": "text/html"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        expanded = await expand_short_url_safely("https://pin.it/abc123", http_client=client)
    assert expanded == "https://www.pinterest.com/pin/123/"
    assert methods == ["HEAD", "HEAD"]


@pytest.mark.asyncio
async def test_orchestrator_caches_discovery_in_redis_and_records_discovery_ms(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake_validate(url: str, **_kwargs: object) -> ValidatedTarget:
        return ValidatedTarget(
            url=url,
            scheme="https",
            hostname="instagram.com",
            port=443,
            resolved_ips=("93.184.216.34",),
            pinned_ip="93.184.216.34",
        )

    monkeypatch.setattr("bot.services.orchestrator.validate_url", fake_validate)

    redis = _DiscoveryCacheRedis()
    queue = RedisJobQueue(redis)  # type: ignore[arg-type]
    user_repo = MagicMock()
    user_repo.upsert_user = AsyncMock()
    job_repo = MagicMock()
    job_repo.create_job = AsyncMock()
    job_repo.save_media_items = AsyncMock()
    job_repo.list_active_user_jobs = AsyncMock(return_value=[])
    job_repo.update_status = AsyncMock()
    job_repo.get_owned_job = AsyncMock(return_value=SimpleNamespace(status="AWAITING_SELECTION"))

    sample_discovery = DiscoveryResult(
        provider_id="ytdlp",
        normalized_url="https://www.instagram.com/reel/XYZ/",
        url_hash="a" * 64,
        count_kind=DiscoveryCountKind.SINGLE,
        items=[
            MediaItem(
                item_index=0,
                title="Fast Reel",
                source_url="https://www.instagram.com/reel/XYZ/",
                formats=[
                    MediaFormat(
                        format_id="mp4_720",
                        format_signature="mp4_720p",
                        label="720p MP4",
                        ext="mp4",
                        direct_url="https://cdn.example.com/reel.mp4",
                    )
                ],
            )
        ],
        total_available_count=1,
    )
    adapter = MagicMock()
    adapter.discover = AsyncMock(return_value=sample_discovery)
    registry = MagicMock()
    registry.resolve.return_value = adapter

    svc = OrchestratorJobService(
        user_repo=user_repo,
        job_repo=job_repo,
        queue=queue,
        registry=registry,
        discovery_cache_ttl_seconds=600,
    )

    # First run calls adapter and does NOT retain Redis discovery cache under zero-retention
    job_id_1, res1 = await svc.start_discovery(
        user_id=1,
        chat_id=1,
        url="https://www.instagram.com/reel/XYZ/",
    )
    assert res1.items[0].title == "Fast Reel"
    assert adapter.discover.await_count == 1
    assert not any(k.startswith("cache:discovery:") for k in redis.kv)

    # Enqueue attaches discovery_ms onto ProcessingTask
    await svc.enqueue_processing(
        user_id=1,
        chat_id=1,
        status_message_id=10,
        job_id=job_id_1,
        item_index=0,
        format_signature="mp4_720p",
    )
    queued_task = ProcessingTask.model_validate_json(redis.lists["queue:process"][0])
    assert queued_task.discovery_ms is not None and queued_task.discovery_ms >= 0.0

    # Second run performs fresh discovery rather than reading persisted URL metadata
    _job_id_2, res2 = await svc.start_discovery(
        user_id=2,
        chat_id=2,
        url="https://www.instagram.com/reel/XYZ/",
    )
    assert res2.items[0].title == "Fast Reel"
    assert adapter.discover.await_count == 2


@pytest.mark.asyncio
async def test_ytdlp_preserves_direct_url_streams_without_second_extract_and_falls_back(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raw = [
        {
            "format_id": "V_720P",
            "ext": "mp4",
            "height": 720,
            "vcodec": "h264",
            "acodec": "aac",
            "protocol": "https",
            "url": "https://cdn.example.com/progressive_720.mp4",
            "tbr": 1500,
        }
    ]
    formats = normalize_ytdlp_formats(raw, duration_seconds=12)
    f720 = next(f for f in formats if f.format_signature == "mp4_720p")
    assert f720.direct_url == "https://cdn.example.com/progressive_720.mp4"

    async def fake_validate(url: str, **_kwargs: object) -> ValidatedTarget:
        return ValidatedTarget(
            url=url,
            scheme="https",
            hostname="cdn.example.com",
            port=443,
            resolved_ips=("93.184.216.34",),
            pinned_ip="93.184.216.34",
        )

    monkeypatch.setattr("core.providers.ytdlp_adapter.validate_url", fake_validate)
    monkeypatch.setattr("core.providers.ytdlp_adapter.verify_pinned_ip", AsyncMock())

    # 1. Direct stream succeeds -> _download_sync is NOT invoked!
    def ok_handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            content=b"direct-mp4-stream-payload",
            headers={"content-type": "video/mp4", "content-length": "25"},
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(ok_handler)) as ok_client:
        monkeypatch.setattr(
            "core.providers.ytdlp_adapter.get_shared_http_client",
            lambda: ok_client,
        )
        monkeypatch.setattr(
            YtDlpAdapter,
            "_download_sync",
            MagicMock(side_effect=AssertionError("Should NOT re-extract via yt-dlp")),
        )
        adapter = YtDlpAdapter()
        opts = adapter._base_ydl_opts()
        assert opts["socket_timeout"] == 8
        assert opts["retries"] == 2
        assert opts["fragment_retries"] == 2

        req = ProcessingRequest(
            job_id="job-direct",
            provider_id="ytdlp",
            source_url="https://www.instagram.com/reel/XYZ/",
            selected_format=f720,
        )
        path = await adapter.download(req, tmp_path)
        assert path.exists()
        assert path.read_bytes() == b"direct-mp4-stream-payload"

    # 2. Expired/403 direct_url falls back seamlessly to yt-dlp _download_sync
    def expired_handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(403, text="expired signature")

    async with httpx.AsyncClient(transport=httpx.MockTransport(expired_handler)) as exp_client:
        monkeypatch.setattr(
            "core.providers.ytdlp_adapter.get_shared_http_client",
            lambda: exp_client,
        )
        fallback_out = tmp_path / "ytdlp_fallback.mp4"
        fallback_out.write_bytes(b"recovered-via-ytdlp")
        dl_spy = MagicMock(return_value=fallback_out)
        monkeypatch.setattr(YtDlpAdapter, "_download_sync", dl_spy)

        adapter = YtDlpAdapter()
        req = ProcessingRequest(
            job_id="job-expired",
            provider_id="ytdlp",
            source_url="https://www.instagram.com/reel/XYZ/",
            selected_format=f720,
        )
        res = await adapter.download(req, tmp_path)
        assert res == fallback_out
        dl_spy.assert_called_once()


@pytest.mark.asyncio
async def test_ffmpeg_rejects_zero_dimension_and_zero_duration_video_and_logs_timings(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def zero_dim_runner(cmd: list[str], _timeout: int) -> tuple[int, bytes, bytes]:
        if cmd[0] == "ffprobe":
            payload = {
                "format": {"duration": "0.0", "format_name": "mp4"},
                "streams": [{"codec_type": "video", "codec_name": "h264", "width": 0, "height": 0}],
            }
            return 0, json.dumps(payload).encode("utf-8"), b""
        raise AssertionError("ffmpeg should not run for 0x0 video")

    processor = FFmpegProcessor(runner=zero_dim_runner)
    async with JobWorkspace(tmp_path, "job-0dim") as ws:
        bad = ws.safe_path("black.mp4")
        bad.write_bytes(b"black-screen")
        req = ProcessingRequest(
            job_id="job-0dim",
            provider_id="ytdlp",
            source_url="https://example.com/v",
            selected_format=MediaFormat(
                format_id="18",
                format_signature="mp4_360p",
                label="360p",
                ext="mp4",
                output_kind=OutputKind.VIDEO_MP4,
            ),
            output_kind=OutputKind.VIDEO_MP4,
        )
        with pytest.raises(FetchiumError) as exc_info:
            await processor.process(req, bad, ws)
        assert exc_info.value.code == ErrorCode.FORMAT_UNAVAILABLE

    # /dev/shm fast temp root fallback behavior on non-Linux
    configured = tmp_path / "jobs"
    monkeypatch.setattr("core.processing.workspace.sys.platform", "win32")
    assert resolve_fast_temp_root(configured, use_tmpfs=True) == configured

    # Pipeline stage timing log emitted in process_media_task
    recorded_logs: list[tuple[str, dict[str, object]]] = []
    monkeypatch.setattr(
        "workers.processing_worker.logger.info",
        lambda event, **kw: recorded_logs.append((event, kw)),
    )
    job_id = uuid4()
    fmt = MediaFormat(
        format_id="22",
        format_signature="mp4_720p",
        label="720p MP4",
        ext="mp4",
        output_kind=OutputKind.VIDEO_MP4,
    )
    fake_job = SimpleNamespace(
        id=job_id,
        url_hash="h_timing",
        normalized_url="https://example.com/short",
        provider_id="ytdlp",
        media_items=[
            SimpleNamespace(
                item_index=0,
                title="Short",
                source_media_url="https://example.com/short",
                available_formats={"formats": [fmt.model_dump(mode="json")]},
            )
        ],
    )
    job_repo = MagicMock()
    job_repo.get_owned_job = AsyncMock(return_value=fake_job)
    job_repo.update_status = AsyncMock()
    queue = MagicMock()
    queue.is_cancelled = AsyncMock(return_value=False)
    queue.publish_progress = AsyncMock()
    queue.release_user_slot = AsyncMock()
    raw_file = tmp_path / "in.mp4"
    raw_file.write_bytes(b"vbytes")
    out_file = tmp_path / "out.mp4"
    out_file.write_bytes(b"obytes")
    adapter = MagicMock()
    adapter.provider_id = "ytdlp"
    adapter.download = AsyncMock(return_value=raw_file)
    registry = MagicMock()
    registry.get_by_id.return_value = adapter
    proc_mock = MagicMock()
    proc_mock.process = AsyncMock(
        return_value=ProcessedOutput(
            file_path=out_file,
            output_kind=OutputKind.VIDEO_MP4,
            file_size_bytes=6,
            width=720,
            height=1280,
            duration_seconds=10,
            audio_codec="aac",
        )
    )
    router = MagicMock(spec=HybridDeliveryRouter)
    router.try_deliver_cached = AsyncMock(return_value=None)
    router.deliver_file = AsyncMock(
        return_value=SimpleNamespace(via="bot_api", delivered_message_ids=(1,))
    )

    await process_media_task(
        ProcessingTask(
            job_id=str(job_id),
            user_id=9,
            chat_id=9,
            status_message_id=5,
            item_index=0,
            format_signature="mp4_720p",
            discovery_ms=420.5,
        ),
        job_repo=job_repo,
        queue=queue,
        registry=registry,
        processor=proc_mock,
        delivery_router=router,
        temp_root=tmp_path,
        max_file_size_bytes=50_000_000,
    )
    timing_events = [kw for ev, kw in recorded_logs if ev == "processing_pipeline_timings"]
    assert len(timing_events) == 1
    assert timing_events[0]["discovery_ms"] == 420.5
    assert "download_ms" in timing_events[0]
    assert "mux_ms" in timing_events[0]
    assert "upload_ms" in timing_events[0]
    assert "total_ms" in timing_events[0]
