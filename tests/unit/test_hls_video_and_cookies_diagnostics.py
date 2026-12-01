"""Regression tests for HLS Conflicting range, audio-only video prevention, and cookie logs."""

import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
import yt_dlp  # type: ignore[import-untyped]

from bot.services.delivery_transport import AiogramDeliveryTransport
from core.contracts.media import MediaFormat, OutputKind, ProcessedOutput, ProcessingRequest
from core.delivery.router import HybridDeliveryRouter
from core.errors.taxonomy import ErrorCode, MediaSaveoError
from core.processing.ffmpeg_processor import FFmpegProcessor
from core.processing.workspace import JobWorkspace
from core.providers.format_normalizer import normalize_ytdlp_formats
from core.providers.ytdlp_adapter import YtDlpAdapter
from core.security.cookies import clear_cookies_warning_cache, resolve_operator_cookies_path
from workers.processing_worker import process_media_task


def test_normalize_ytdlp_formats_never_emits_bare_bestaudio_for_video() -> None:
    raw = [
        {
            "format_id": "V_HLSV3_MOBILE-293",
            "ext": "mp4",
            "height": 720,
            "vcodec": "avc1",
            "acodec": "none",
            "protocol": "m3u8_native",
            "tbr": 900,
        },
        {
            "format_id": "A_128",
            "ext": "m4a",
            "vcodec": "none",
            "acodec": "mp4a.40.2",
            "abr": 128,
        },
    ]
    formats = normalize_ytdlp_formats(raw, duration_seconds=20)
    video_fmt = next(f for f in formats if f.format_signature == "mp4_720p")
    branches = video_fmt.format_id.split("/")
    assert "bestaudio" not in branches
    assert branches[0] == "V_HLSV3_MOBILE-293+bestaudio[ext=m4a]"
    assert branches[1] == "V_HLSV3_MOBILE-293+bestaudio"
    assert branches[2] == "V_HLSV3_MOBILE-293"


@pytest.mark.asyncio
async def test_ytdlp_hls_sanitizes_legacy_bestaudio_and_retries_silent_empty_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("core.providers.ytdlp_adapter.validate_url", AsyncMock(return_value=None))
    monkeypatch.setattr("core.providers.ytdlp_adapter.shutil.which", lambda _name: None)

    attempts: list[dict[str, object]] = []

    def fake_download_sync(_self: YtDlpAdapter, _url: str, opts: dict[str, object]) -> Path:
        attempts.append(dict(opts))
        out = tmp_path / "pin_hls.mp4"
        if len(attempts) == 1:
            # Simulate Conflicting range returning a 0-byte empty file without raising
            out.write_bytes(b"")
            return out
        if len(attempts) == 2:
            raise yt_dlp.utils.DownloadError("Conflicting range. (start=876 > end=875)")
        out.write_bytes(b"valid-hls-mp4-video-bytes")
        return out

    monkeypatch.setattr(YtDlpAdapter, "_download_sync", fake_download_sync)

    adapter = YtDlpAdapter(concurrent_fragments=6)
    req = ProcessingRequest(
        job_id="job-legacy-hls",
        provider_id="ytdlp",
        source_url="https://www.pinterest.com/pin/123456/",
        selected_format=MediaFormat(
            format_id="V_HLSV3_MOBILE-293+bestaudio[ext=m4a]/bestaudio/V_HLSV3_MOBILE-293",
            format_signature="mp4_720p",
            label="720p MP4",
            ext="mp4",
            output_kind=OutputKind.VIDEO_MP4,
            needs_merge=True,
        ),
    )

    result = await adapter.download(req, tmp_path)
    assert result.exists()
    assert result.stat().st_size > 0
    assert len(attempts) == 3

    # Bare '/bestaudio/' must be stripped from every attempt, and http_chunk_size omitted for HLS
    for attempt in attempts:
        fmt_branches = str(attempt["format"]).split("/")
        assert "bestaudio" not in fmt_branches
        assert "http_chunk_size" not in attempt
    assert attempts[2]["hls_prefer_native"] is False
    assert attempts[2]["external_downloader"] == {"m3u8": "ffmpeg"}


@pytest.mark.asyncio
async def test_ffmpeg_rejects_audio_only_video_input_and_router_rejects_empty_output(
    tmp_path: Path,
) -> None:
    async def audio_only_probe_runner(cmd: list[str], _timeout: int) -> tuple[int, bytes, bytes]:
        if cmd[0] == "ffprobe":
            payload = {
                "format": {"duration": "15.0", "format_name": "mp4"},
                "streams": [{"codec_type": "audio", "codec_name": "aac"}],
            }
            return 0, json.dumps(payload).encode("utf-8"), b""
        raise AssertionError("ffmpeg should not run when input lacks video stream")

    processor = FFmpegProcessor(runner=audio_only_probe_runner)
    async with JobWorkspace(tmp_path, "job-no-video") as ws:
        bad_in = ws.safe_path("audio_only.mp4")
        bad_in.write_bytes(b"aac-only-payload")
        req = ProcessingRequest(
            job_id="job-no-video",
            provider_id="ytdlp",
            source_url="https://example.com/v",
            selected_format=MediaFormat(
                format_id="V_HLSV3_MOBILE-293",
                format_signature="mp4_720p",
                label="720p MP4",
                ext="mp4",
                output_kind=OutputKind.VIDEO_MP4,
            ),
            output_kind=OutputKind.VIDEO_MP4,
        )
        with pytest.raises(MediaSaveoError) as exc_info:
            await processor.process(req, bad_in, ws)
        assert exc_info.value.code == ErrorCode.FORMAT_UNAVAILABLE

    empty_file = tmp_path / "empty.mp4"
    empty_file.write_bytes(b"")
    router = HybridDeliveryRouter(transport=AiogramDeliveryTransport(MagicMock()))
    with pytest.raises(MediaSaveoError) as deliver_exc:
        await router.deliver_file(
            chat_id=1,
            url_hash="h1",
            format_signature="mp4_720p",
            output=ProcessedOutput(
                file_path=empty_file,
                output_kind=OutputKind.VIDEO_MP4,
                file_size_bytes=128,
            ),
        )
    assert deliver_exc.value.code == ErrorCode.PROCESSING_FAILED


@pytest.mark.asyncio
async def test_processing_worker_switches_to_fallback_when_video_stream_missing(
    tmp_path: Path,
) -> None:
    job_id = uuid4()
    hls_fmt = MediaFormat(
        format_id="V_HLSV3_MOBILE-293",
        format_signature="mp4_720p",
        label="720p MP4",
        ext="mp4",
        output_kind=OutputKind.VIDEO_MP4,
        height=720,
        needs_merge=True,
    )
    prog_fmt = MediaFormat(
        format_id="V_480P",
        format_signature="mp4_480p",
        label="480p MP4",
        ext="mp4",
        output_kind=OutputKind.VIDEO_MP4,
        height=480,
        needs_merge=False,
    )
    fake_job = SimpleNamespace(
        id=job_id,
        url_hash="pinhash",
        normalized_url="https://www.pinterest.com/pin/1/",
        provider_id="ytdlp",
        media_items=[
            SimpleNamespace(
                item_index=0,
                title="Pin Video",
                source_media_url="https://www.pinterest.com/pin/1/",
                available_formats={
                    "formats": [hls_fmt.model_dump(mode="json"), prog_fmt.model_dump(mode="json")]
                },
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

    downloaded_formats: list[str] = []

    async def fake_download(
        req: ProcessingRequest,
        ws_dir: Path,
        **_kwargs: object,
    ) -> Path:
        downloaded_formats.append(req.selected_format.format_id)
        p = ws_dir / f"{req.selected_format.format_id}.mp4"
        p.write_bytes(b"bytes")
        return p

    adapter = MagicMock()
    adapter.provider_id = "ytdlp"
    adapter.download = AsyncMock(side_effect=fake_download)
    registry = MagicMock()
    registry.get_by_id.return_value = adapter

    out_ok = tmp_path / "ok.mp4"
    out_ok.write_bytes(b"real-video")

    async def fake_process(
        req: ProcessingRequest, _raw: Path, _ws: JobWorkspace
    ) -> ProcessedOutput:
        if req.selected_format.format_id == "V_HLSV3_MOBILE-293":
            raise MediaSaveoError(ErrorCode.FORMAT_UNAVAILABLE, "no video stream")
        return ProcessedOutput(
            file_path=out_ok,
            output_kind=OutputKind.VIDEO_MP4,
            file_size_bytes=len(b"real-video"),
            width=854,
            height=480,
            duration_seconds=10,
            audio_codec="aac",
        )

    processor = MagicMock()
    processor.process = AsyncMock(side_effect=fake_process)

    delivery_router = MagicMock(spec=HybridDeliveryRouter)
    delivery_router.try_deliver_cached = AsyncMock(return_value=None)
    delivery_router.deliver_file = AsyncMock(
        return_value=SimpleNamespace(delivered_message_ids=(901,))
    )

    from core.queue.job_queue import ProcessingTask

    await process_media_task(
        ProcessingTask(
            job_id=str(job_id),
            user_id=55,
            chat_id=55,
            status_message_id=12,
            item_index=0,
            format_signature="mp4_720p",
        ),
        job_repo=job_repo,
        queue=queue,
        registry=registry,
        processor=processor,
        delivery_router=delivery_router,
        temp_root=tmp_path,
        max_file_size_bytes=50_000_000,
    )
    assert downloaded_formats == ["V_HLSV3_MOBILE-293", "V_480P"]
    assert delivery_router.deliver_file.await_count >= 1


def test_missing_cookies_logs_clear_diagnostic_once(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clear_cookies_warning_cache()
    missing = tmp_path / "missing_cookies.txt"

    warn_calls: list[tuple[str, dict[str, object]]] = []
    debug_calls: list[tuple[str, dict[str, object]]] = []
    monkeypatch.setattr(
        "core.security.cookies.logger.warning",
        lambda event, **kw: warn_calls.append((event, kw)),
    )
    monkeypatch.setattr(
        "core.security.cookies.logger.debug",
        lambda event, **kw: debug_calls.append((event, kw)),
    )

    assert resolve_operator_cookies_path(missing) is None
    assert resolve_operator_cookies_path(missing) is None

    assert len(warn_calls) == 1
    event, fields = warn_calls[0]
    assert event == "operator_cookies_unavailable"
    assert fields["status"] == "missing"
    assert "OPERATOR_COOKIES_PATH" in str(fields["hint"])
    assert len(debug_calls) == 1
    clear_cookies_warning_cache()


@pytest.mark.asyncio
async def test_ytdlp_pinterest_range_conflict_recovers_via_plain_http_stream(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("core.providers.ytdlp_adapter.validate_url", AsyncMock(return_value=None))
    monkeypatch.setattr("core.providers.ytdlp_adapter.shutil.which", lambda _name: None)

    attempts: list[dict[str, object]] = []

    def fake_download_always_range_conflict(
        _self: YtDlpAdapter,
        _url: str,
        opts: dict[str, object],
    ) -> Path:
        attempts.append(dict(opts))
        raise yt_dlp.utils.DownloadError("Conflicting range. (start=876 > end=875)")

    def fake_extract_info(
        _self: YtDlpAdapter,
        _url: str,
        _opts: dict[str, object],
    ) -> dict[str, object]:
        return {
            "id": "pin123",
            "formats": [
                {
                    "url": "https://v1.pinimg.com/videos/mc/720p/pin123.mp4",
                    "ext": "mp4",
                    "vcodec": "h264",
                    "acodec": "aac",
                    "height": 720,
                    "protocol": "https",
                }
            ],
        }

    recovered_path = tmp_path / "direct_stream.mp4"

    async def fake_direct_stream(
        _self: YtDlpAdapter,
        req: ProcessingRequest,
        workspace_dir: Path,
        progress_cb: object = None,
    ) -> Path | None:
        _ = (workspace_dir, progress_cb)
        if not req.selected_format.direct_url:
            return None
        assert req.selected_format.direct_url == "https://v1.pinimg.com/videos/mc/720p/pin123.mp4"
        recovered_path.write_bytes(b"clean-pinterest-mp4")
        return recovered_path

    monkeypatch.setattr(YtDlpAdapter, "_download_sync", fake_download_always_range_conflict)
    monkeypatch.setattr(YtDlpAdapter, "_extract_info_sync", fake_extract_info)
    monkeypatch.setattr(YtDlpAdapter, "_try_download_direct_stream", fake_direct_stream)

    adapter = YtDlpAdapter(concurrent_fragments=6, http_chunk_size=10_485_760)
    req = ProcessingRequest(
        job_id="job-pin-range-http",
        provider_id="ytdlp",
        source_url="https://www.pinterest.com/pin/123456/",
        selected_format=MediaFormat(
            format_id="bestvideo[height<=720][ext=mp4]+bestaudio[ext=m4a]/best[height<=720]/best",
            format_signature="mp4_720p",
            label="720p MP4",
            ext="mp4",
            output_kind=OutputKind.VIDEO_MP4,
        ),
    )

    out = await adapter.download(req, tmp_path)
    assert out == recovered_path
    assert len(attempts) == 3
    assert "http_chunk_size" not in attempts[0]
    assert attempts[0]["continuedl"] is False


@pytest.mark.asyncio
async def test_processing_worker_direct_mode_falls_back_to_webpage_media_when_ytdlp_unsupported(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from core.contracts.media import DiscoveryCountKind, DiscoveryResult, MediaItem
    from core.queue.job_queue import ProcessingTask

    job_id = uuid4()
    queue = MagicMock()
    queue.is_cancelled = AsyncMock(return_value=False)
    queue.publish_progress = AsyncMock()
    queue.release_user_slot = AsyncMock()

    ytdlp_adapter = MagicMock()
    ytdlp_adapter.provider_id = "ytdlp"
    ytdlp_adapter.download = AsyncMock(
        side_effect=MediaSaveoError(ErrorCode.SOURCE_UNSUPPORTED, "Unsupported URL")
    )

    gallery_adapter = MagicMock()
    gallery_adapter.provider_id = "gallery_dl"
    gallery_adapter.discover = AsyncMock(
        side_effect=MediaSaveoError(ErrorCode.SOURCE_UNSUPPORTED, "No suitable extractor")
    )

    direct_file = tmp_path / "fallback.mp4"

    async def fake_direct_download(
        _req: ProcessingRequest,
        workspace_dir: Path,
        progress_cb: object = None,
    ) -> Path:
        _ = progress_cb
        out = workspace_dir / "fallback.mp4"
        out.write_bytes(b"mp4-fallback-bytes")
        return out

    direct_adapter = MagicMock()
    direct_adapter.provider_id = "direct_media"
    direct_adapter.download = AsyncMock(side_effect=fake_direct_download)

    registry = MagicMock()
    registry.resolve.return_value = ytdlp_adapter
    registry.get_by_id.side_effect = lambda pid: {
        "ytdlp": ytdlp_adapter,
        "gallery_dl": gallery_adapter,
        "direct_media": direct_adapter,
    }[pid]

    async def fake_webpage_fallback(_url: str) -> DiscoveryResult:
        return DiscoveryResult(
            provider_id="direct_media",
            normalized_url="https://example.com/post/42",
            url_hash="f" * 64,
            count_kind=DiscoveryCountKind.SINGLE,
            items=[
                MediaItem(
                    item_index=0,
                    title="Embedded Clip",
                    source_url="https://cdn.example.com/embed.mp4",
                    webpage_url="https://example.com/post/42",
                    formats=[
                        MediaFormat(
                            format_id="direct_video",
                            format_signature="mp4_720p",
                            label="MP4 Video",
                            ext="mp4",
                            output_kind=OutputKind.VIDEO_MP4,
                            direct_url="https://cdn.example.com/embed.mp4",
                        )
                    ],
                )
            ],
            total_available_count=1,
        )

    monkeypatch.setattr(
        "workers.processing_worker.discover_webpage_fallback", fake_webpage_fallback
    )

    processor = MagicMock()
    processor.process = AsyncMock(
        return_value=ProcessedOutput(
            file_path=direct_file,
            output_kind=OutputKind.VIDEO_MP4,
            file_size_bytes=18,
            duration_seconds=5,
            width=720,
            height=1280,
            audio_codec="aac",
        )
    )
    direct_file.write_bytes(b"mp4-fallback-bytes")

    delivery_router = MagicMock(spec=HybridDeliveryRouter)
    delivery_router.try_deliver_cached = AsyncMock(return_value=None)
    delivery_router.deliver_file = AsyncMock(
        return_value=SimpleNamespace(via="bot_api", delivered_message_ids=(902,))
    )

    await process_media_task(
        ProcessingTask(
            job_id=str(job_id),
            user_id=77,
            chat_id=77,
            status_message_id=15,
            item_index=0,
            format_signature="mp4_720p",
            direct_mode=True,
            source_url="https://example.com/post/42",
            url_hash="f" * 64,
        ),
        job_repo=MagicMock(),
        queue=queue,
        registry=registry,
        processor=processor,
        delivery_router=delivery_router,
        temp_root=tmp_path,
        max_file_size_bytes=50_000_000,
    )

    direct_adapter.download.assert_awaited_once()
    delivery_router.deliver_file.assert_awaited_once()


def test_empty_cookies_startup_logs_not_configured_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from core.security.cookies import log_cookies_startup_status

    clear_cookies_warning_cache()
    info_calls: list[tuple[str, dict[str, object]]] = []
    monkeypatch.setattr(
        "core.security.cookies.logger.info",
        lambda event, **kw: info_calls.append((event, kw)),
    )

    status1 = log_cookies_startup_status(None, service_name="processing_worker")
    status2 = log_cookies_startup_status("", service_name="discovery_worker")

    assert status1.configured is False
    assert status2.configured is False
    assert status1.status == "not_configured"
    assert len(info_calls) == 1
    assert info_calls[0][0] == "operator_cookies_not_configured"
    clear_cookies_warning_cache()


@pytest.mark.asyncio
async def test_direct_mode_youtube_bot_check_skips_fallbacks(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from core.queue.job_queue import ProcessingTask

    job_id = uuid4()
    queue = MagicMock()
    queue.is_cancelled = AsyncMock(return_value=False)
    queue.publish_progress = AsyncMock()
    queue.release_user_slot = AsyncMock()

    ytdlp_adapter = MagicMock()
    ytdlp_adapter.provider_id = "ytdlp"
    ytdlp_adapter.download = AsyncMock(
        side_effect=MediaSaveoError(
            code=ErrorCode.ACCESS_RESTRICTED,
            detail="youtube bot check",
            user_message="YouTube requested bot verification on this server IP.",
        )
    )

    gallery_adapter = MagicMock()
    gallery_adapter.provider_id = "gallery_dl"
    gallery_adapter.discover = AsyncMock()

    direct_adapter = MagicMock()
    direct_adapter.provider_id = "direct_media"
    direct_adapter.download = AsyncMock()

    registry = MagicMock()
    registry.resolve.return_value = ytdlp_adapter
    registry.get_by_id.side_effect = lambda pid: {
        "ytdlp": ytdlp_adapter,
        "gallery_dl": gallery_adapter,
        "direct_media": direct_adapter,
    }[pid]

    webpage_fallback_mock = AsyncMock()
    monkeypatch.setattr(
        "workers.processing_worker.discover_webpage_fallback",
        webpage_fallback_mock,
    )

    processor = MagicMock()
    delivery_router = MagicMock(spec=HybridDeliveryRouter)
    delivery_router.try_deliver_cached = AsyncMock(return_value=None)

    await process_media_task(
        ProcessingTask(
            job_id=str(job_id),
            user_id=77,
            chat_id=77,
            status_message_id=15,
            item_index=0,
            format_signature="mp4_720p",
            direct_mode=True,
            source_url="https://www.youtube.com/watch?v=dQw4w9WgXcQ",
            url_hash="a" * 64,
        ),
        job_repo=MagicMock(),
        queue=queue,
        registry=registry,
        processor=processor,
        delivery_router=delivery_router,
        temp_root=tmp_path,
        max_file_size_bytes=50_000_000,
    )

    failed_events = [
        call.args[0]
        for call in queue.publish_progress.await_args_list
        if call.args and call.args[0].stage.lower() == "failed"
    ]
    assert len(failed_events) == 1
    assert "bot verification" in failed_events[0].detail.lower()
    gallery_adapter.discover.assert_not_awaited()
    webpage_fallback_mock.assert_not_awaited()
    direct_adapter.download.assert_not_awaited()


@pytest.mark.asyncio
async def test_direct_mode_non_youtube_processing_failed_uses_webpage_fallback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from core.contracts.media import DiscoveryCountKind, DiscoveryResult, MediaItem
    from core.queue.job_queue import ProcessingTask

    job_id = uuid4()
    queue = MagicMock()
    queue.is_cancelled = AsyncMock(return_value=False)
    queue.publish_progress = AsyncMock()
    queue.release_user_slot = AsyncMock()

    ytdlp_adapter = MagicMock()
    ytdlp_adapter.provider_id = "ytdlp"
    ytdlp_adapter.download = AsyncMock(
        side_effect=MediaSaveoError(
            code=ErrorCode.PROCESSING_FAILED,
            detail="ytdlp extractor crash",
            user_message="Could not download media.",
        )
    )

    gallery_adapter = MagicMock()
    gallery_adapter.provider_id = "gallery_dl"
    gallery_adapter.discover = AsyncMock(
        side_effect=MediaSaveoError(
            code=ErrorCode.SOURCE_UNSUPPORTED,
            detail="not supported",
            user_message="Unsupported",
        )
    )

    direct_file = tmp_path / "recovered.mp4"

    async def fake_direct_download(
        _req: ProcessingRequest,
        workspace_dir: Path,
        progress_cb: object = None,
    ) -> Path:
        _ = progress_cb
        out = workspace_dir / "recovered.mp4"
        out.write_bytes(b"mp4-fallback-bytes")
        return out

    direct_adapter = MagicMock()
    direct_adapter.provider_id = "direct_media"
    direct_adapter.download = AsyncMock(side_effect=fake_direct_download)

    registry = MagicMock()
    registry.resolve.return_value = ytdlp_adapter
    registry.get_by_id.side_effect = lambda pid: {
        "ytdlp": ytdlp_adapter,
        "gallery_dl": gallery_adapter,
        "direct_media": direct_adapter,
    }[pid]

    async def fake_webpage_fallback(_url: str) -> DiscoveryResult:
        return DiscoveryResult(
            provider_id="direct_media",
            normalized_url="https://example.com/post/99",
            url_hash="b" * 64,
            count_kind=DiscoveryCountKind.SINGLE,
            items=[
                MediaItem(
                    item_index=0,
                    title="Recovered Video",
                    source_url="https://cdn.example.com/recovered.mp4",
                    webpage_url="https://example.com/post/99",
                    formats=[
                        MediaFormat(
                            format_id="direct_video",
                            format_signature="mp4_720p",
                            label="MP4 Video",
                            ext="mp4",
                            output_kind=OutputKind.VIDEO_MP4,
                            direct_url="https://cdn.example.com/recovered.mp4",
                        )
                    ],
                )
            ],
            total_available_count=1,
        )

    monkeypatch.setattr(
        "workers.processing_worker.discover_webpage_fallback", fake_webpage_fallback
    )

    processor = MagicMock()
    processor.process = AsyncMock(
        return_value=ProcessedOutput(
            file_path=direct_file,
            output_kind=OutputKind.VIDEO_MP4,
            file_size_bytes=18,
            duration_seconds=5,
            width=720,
            height=1280,
            audio_codec="aac",
        )
    )
    direct_file.write_bytes(b"mp4-fallback-bytes")

    delivery_router = MagicMock(spec=HybridDeliveryRouter)
    delivery_router.try_deliver_cached = AsyncMock(return_value=None)
    delivery_router.deliver_file = AsyncMock(
        return_value=SimpleNamespace(via="bot_api", delivered_message_ids=(903,))
    )

    await process_media_task(
        ProcessingTask(
            job_id=str(job_id),
            user_id=77,
            chat_id=77,
            status_message_id=15,
            item_index=0,
            format_signature="mp4_720p",
            direct_mode=True,
            source_url="https://example.com/post/99",
            url_hash="b" * 64,
        ),
        job_repo=MagicMock(),
        queue=queue,
        registry=registry,
        processor=processor,
        delivery_router=delivery_router,
        temp_root=tmp_path,
        max_file_size_bytes=50_000_000,
    )

    direct_adapter.download.assert_awaited_once()
    delivery_router.deliver_file.assert_awaited_once()
