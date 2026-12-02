"""Unit and integration tests for TeraBox discovery, download, routing, and cleanup."""

import os
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import httpx
import pytest

from core.config import Settings
from core.contracts.media import (
    DiscoveryCountKind,
    MediaFormat,
    OutputKind,
    ProcessingRequest,
)
from core.delivery.router import HybridDeliveryRouter
from core.errors.taxonomy import ErrorCode, MediaSaveoError
from core.processing.ffmpeg_processor import FFmpegProcessor
from core.providers.direct_media_adapter import DirectMediaAdapter
from core.providers.registry import ProviderRegistry
from core.providers.terabox_provider import (
    TeraboxProvider,
    extract_terabox_surl,
    is_terabox_url,
    normalize_terabox_url,
)
from core.queue.job_queue import DiscoveryTask, ProcessingTask
from workers.cleanup_worker import reap_orphaned_workspaces
from workers.discovery_worker import process_discovery_task
from workers.processing_worker import process_media_task


def test_terabox_url_detection_surl_extraction_and_non_regression() -> None:
    assert is_terabox_url("https://www.terabox.com/sharing/link?surl=abc123XYZ") is True
    assert is_terabox_url("https://1024terabox.com/s/1XyZ_9876") is True
    assert is_terabox_url("https://teraboxlink.com/s/1shortKey") is True
    assert is_terabox_url("https://terasharelink.com/s/1mirrorKey") is True
    assert is_terabox_url("https://nephobox.com/wap/share/filelist?surl=folder99") is True

    # Normal platforms and lookalike domains must NOT match TeraBox
    assert is_terabox_url("https://www.youtube.com/watch?v=kba70yIngds") is False
    assert is_terabox_url("https://youtu.be/kba70yIngds") is False
    assert is_terabox_url("https://www.instagram.com/reel/XYZ/") is False
    assert is_terabox_url("https://www.pinterest.com/pin/12345/") is False
    assert is_terabox_url("https://notterabox.com/s/1abc") is False
    assert is_terabox_url("ftp://terabox.com/s/1abc") is False
    assert is_terabox_url("") is False
    assert is_terabox_url(None) is False

    assert extract_terabox_surl("https://www.terabox.com/sharing/link?surl=abc123") == "abc123"
    assert extract_terabox_surl("https://1024terabox.com/s/1XyZ_9876") == "1XyZ_9876"
    normalized = normalize_terabox_url(
        "https://www.terabox.com/sharing/link?surl=abc123&utm_source=tg&fbclid=xyz#frag"
    )
    assert normalized == "https://www.terabox.com/sharing/link?surl=abc123"


def test_terabox_optional_settings_default_to_none_and_keep_youtube_proxy_intact(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BOT_TOKEN", "12345:test_token")
    monkeypatch.delenv("TERABOX_PROXY_URL", raising=False)
    monkeypatch.delenv("OPERATOR_TERABOX_PROXY_URL", raising=False)
    monkeypatch.delenv("TERABOX_COOKIE", raising=False)
    monkeypatch.delenv("OPERATOR_TERABOX_COOKIE", raising=False)
    monkeypatch.setenv("OPERATOR_YOUTUBE_PROXY_URL", "socks5://yt:pw@yt-proxy:1080")

    defaults = Settings(_env_file=None)
    assert defaults.operator_terabox_proxy_url is None
    assert defaults.operator_terabox_cookie is None
    assert defaults.operator_youtube_proxy_url == "socks5://yt:pw@yt-proxy:1080"

    monkeypatch.setenv("TERABOX_PROXY_URL", '  "http://tb:pw@tb-proxy:8080"  ')
    monkeypatch.setenv("TERABOX_COOKIE", '  "ndus=secret_cookie"  ')
    configured = Settings(_env_file=None)
    assert configured.operator_terabox_proxy_url == "http://tb:pw@tb-proxy:8080"
    assert configured.operator_terabox_cookie is not None
    assert configured.operator_terabox_cookie.get_secret_value() == "ndus=secret_cookie"
    assert configured.operator_youtube_proxy_url == "socks5://yt:pw@yt-proxy:1080"


@pytest.mark.asyncio
async def test_terabox_single_and_folder_discovery_and_share_download_resolution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "core.providers.terabox_provider.validate_url",
        AsyncMock(side_effect=lambda url, **_kw: SimpleNamespace(url=url)),
    )
    monkeypatch.setattr(
        "core.providers.terabox_provider.verify_pinned_ip", AsyncMock(return_value=None)
    )

    seen_requests: list[tuple[str, str, dict[str, str]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_requests.append((request.method, str(request.url), dict(request.headers)))
        url_str = str(request.url)
        if "/s/1single" in url_str:
            return httpx.Response(
                200,
                text="<script>fn%28%22ABCDEF1234567890ABCDEF1234567890%22%29</script>",
            )
        if "/api/shorturlinfo" in url_str and "shorturl=1single" in url_str:
            return httpx.Response(
                200,
                json={
                    "errno": 0,
                    "shareid": 9001,
                    "uk": 777,
                    "sign": "sig_single",
                    "timestamp": 1700000100,
                    "list": [
                        {
                            "fs_id": 111,
                            "isdir": 0,
                            "server_filename": "Demo Clip.mp4",
                            "size": 12_500_000,
                            "dlink": "https://d.terabox.com/file/demo_clip.mp4",
                            "thumbs": {"url3": "https://img.terabox.com/t.jpg"},
                        }
                    ],
                },
            )
        if "/s/1folder" in url_str or ("/sharing/link" in url_str and "1folder" in url_str):
            return httpx.Response(200, text="<html><body>TeraBox Share</body></html>")
        if "/api/shorturlinfo" in url_str and "shorturl=1folder" in url_str:
            return httpx.Response(
                200,
                json={
                    "errno": 0,
                    "shareid": 9002,
                    "uk": 888,
                    "sign": "sig_folder",
                    "timestamp": 1700000200,
                    "list": [{"fs_id": 200, "isdir": 1, "path": "/CoursePack"}],
                },
            )
        if "/share/list" in url_str:
            return httpx.Response(
                200,
                json={
                    "errno": 0,
                    "list": [
                        {
                            "fs_id": 201,
                            "isdir": 0,
                            "server_filename": "Notes.pdf",
                            "size": 2_048_000,
                        },
                        {
                            "fs_id": 202,
                            "isdir": 0,
                            "server_filename": "Cover.jpg",
                            "size": 512_000,
                            "dlink": "https://d.1024tera.com/file/cover.jpg",
                        },
                    ],
                },
            )
        if "/share/download" in url_str:
            return httpx.Response(
                200,
                json={
                    "errno": 0,
                    "list": [{"fs_id": 201, "dlink": "https://d.terabox.com/file/notes.pdf"}],
                },
            )
        return httpx.Response(404, json={"errno": -7})

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    provider = TeraboxProvider(
        operator_terabox_cookie="ndus=test_cookie_val",
        http_client=client,
    )
    try:
        single_res = await provider.discover("https://www.terabox.com/s/1single")
        assert single_res.provider_id == "terabox"
        assert single_res.count_kind == DiscoveryCountKind.SINGLE
        assert single_res.items[0].title == "Demo Clip.mp4"
        assert single_res.items[0].formats[0].output_kind == OutputKind.VIDEO_MP4
        assert (
            single_res.items[0].formats[0].direct_url == "https://d.terabox.com/file/demo_clip.mp4"
        )
        assert single_res.items[0].thumbnail_url == "https://img.terabox.com/t.jpg"

        folder_res = await provider.discover("https://1024terabox.com/sharing/link?surl=1folder")
        assert folder_res.count_kind == DiscoveryCountKind.MULTIPLE
        assert [it.title for it in folder_res.items] == ["Notes.pdf", "Cover.jpg"]
        assert folder_res.items[0].formats[0].output_kind == OutputKind.DOCUMENT
        assert folder_res.items[0].formats[0].direct_url == "https://d.terabox.com/file/notes.pdf"
        assert folder_res.items[1].formats[0].output_kind == OutputKind.IMAGE
        # Verify configured TeraBox cookie is forwarded to TeraBox API requests
        assert any(
            "api/shorturlinfo" in url and hdrs.get("cookie") == "ndus=test_cookie_val"
            for _m, url, hdrs in seen_requests
        )
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_terabox_size_limit_enforcement_and_error_mapping(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "core.providers.terabox_provider.validate_url",
        AsyncMock(side_effect=lambda url, **_kw: SimpleNamespace(url=url)),
    )
    monkeypatch.setattr(
        "core.providers.terabox_provider.verify_pinned_ip", AsyncMock(return_value=None)
    )

    def handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        if "oversized" in url_str:
            return httpx.Response(
                200,
                json={
                    "errno": 0,
                    "list": [
                        {
                            "fs_id": 301,
                            "isdir": 0,
                            "server_filename": "Huge.mkv",
                            "size": 5_000_000_000,
                            "dlink": "https://d.terabox.com/huge.mkv",
                        }
                    ],
                },
            )
        if "passcode" in url_str:
            return httpx.Response(200, text="<html>Please enter the extraction code</html>")
        if "expired" in url_str:
            return httpx.Response(200, json={"errno": 115, "errmsg": "share link expired"})
        if "empty" in url_str:
            return httpx.Response(200, json={"errno": 0, "list": []})
        if "timeout_link" in url_str:
            raise httpx.ReadTimeout("timed out")
        if "/cdn/html_trap" in url_str:
            return httpx.Response(
                200,
                headers={"content-type": "text/html"},
                content=b"<!DOCTYPE html><html>Captcha check</html>",
            )
        if "/s/1oversized_stream" in url_str:
            return httpx.Response(200, text="<html>ok</html>")
        return httpx.Response(200, text="<html>ok</html>")

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    provider = TeraboxProvider(max_file_size_bytes=2_000_000_000, http_client=client)
    try:
        with pytest.raises(MediaSaveoError) as exc_large:
            await provider.discover("https://www.terabox.com/s/1oversized")
        assert exc_large.value.code == ErrorCode.FILE_TOO_LARGE

        with pytest.raises(MediaSaveoError) as exc_pass:
            await provider.discover("https://www.terabox.com/s/1passcode")
        assert exc_pass.value.code == ErrorCode.ACCESS_RESTRICTED

        with pytest.raises(MediaSaveoError) as exc_exp:
            await provider.discover("https://www.terabox.com/s/1expired")
        assert exc_exp.value.code == ErrorCode.SOURCE_UNAVAILABLE

        with pytest.raises(MediaSaveoError) as exc_empty:
            await provider.discover("https://www.terabox.com/s/1empty")
        assert exc_empty.value.code == ErrorCode.NO_MEDIA_FOUND

        with pytest.raises(MediaSaveoError) as exc_to:
            await provider.discover("https://www.terabox.com/s/1timeout_link")
        assert exc_to.value.code == ErrorCode.JOB_TIMEOUT

        # Download catches HTML trap page and size overruns before/during stream
        trap_req = ProcessingRequest(
            job_id="job-tb-trap",
            provider_id="terabox",
            source_url="https://www.terabox.com/s/1trap",
            title="Report.pdf",
            selected_format=MediaFormat(
                format_id="401",
                format_signature="terabox_document",
                label="PDF",
                ext="pdf",
                output_kind=OutputKind.DOCUMENT,
                direct_url="https://d.terabox.com/cdn/html_trap",
            ),
            output_kind=OutputKind.DOCUMENT,
            max_file_size_bytes=5_000_000,
        )
        with pytest.raises(MediaSaveoError) as exc_trap:
            await provider.download(trap_req, tmp_path)
        assert exc_trap.value.code == ErrorCode.ACCESS_RESTRICTED

        oversize_dl_req = trap_req.model_copy(
            update={
                "selected_format": trap_req.selected_format.model_copy(
                    update={"filesize_bytes": 10_000_000}
                )
            }
        )
        with pytest.raises(MediaSaveoError) as exc_dl_large:
            await provider.download(oversize_dl_req, tmp_path)
        assert exc_dl_large.value.code == ErrorCode.FILE_TOO_LARGE
    finally:
        await client.aclose()


@pytest.mark.asyncio
async def test_discovery_and_registry_route_terabox_without_affecting_normal_urls() -> None:
    terabox_mock = MagicMock()
    terabox_mock.provider_id = "terabox"
    terabox_mock.can_handle.side_effect = is_terabox_url
    terabox_mock.discover = AsyncMock(
        return_value=SimpleNamespace(
            provider_id="terabox",
            normalized_url="https://www.terabox.com/sharing/link?surl=abc",
            url_hash="t" * 64,
            count_kind=DiscoveryCountKind.SINGLE,
            items=[],
            total_available_count=0,
            redirect_ms=0.0,
            extract_ms=10.0,
        )
    )

    ytdlp_mock = MagicMock()
    ytdlp_mock.provider_id = "ytdlp"
    ytdlp_mock.can_handle.return_value = True
    ytdlp_mock.discover = AsyncMock(
        return_value=SimpleNamespace(
            provider_id="ytdlp",
            normalized_url="https://www.youtube.com/watch?v=kba70yIngds",
            url_hash="y" * 64,
            count_kind=DiscoveryCountKind.ZERO,
            items=[],
            total_available_count=0,
            redirect_ms=0.0,
            extract_ms=5.0,
        )
    )

    registry = ProviderRegistry([DirectMediaAdapter(), terabox_mock, ytdlp_mock])

    # Non-TeraBox URL resolves to yt-dlp cleanly
    assert registry.resolve("https://www.youtube.com/watch?v=kba70yIngds") is ytdlp_mock
    assert registry.resolve("https://www.terabox.com/sharing/link?surl=abc") is terabox_mock

    # Discovery worker routes TeraBox URL directly to TeraboxProvider and never calls yt-dlp
    queue = MagicMock()
    queue.is_cancelled = AsyncMock(return_value=False)
    job_repo = MagicMock()
    job_repo.update_status = AsyncMock()
    job_repo.purge_job = AsyncMock()
    job_repo.save_media_items = AsyncMock()

    await process_discovery_task(
        DiscoveryTask(
            job_id=str(uuid4()),
            user_id=10,
            chat_id=10,
            url="https://www.terabox.com/sharing/link?surl=abc&utm_source=ig",
        ),
        registry=registry,
        job_repo=job_repo,
        queue=queue,
        enable_discovery_cache=False,
    )
    terabox_mock.discover.assert_awaited_once_with("https://www.terabox.com/sharing/link?surl=abc")
    ytdlp_mock.discover.assert_not_awaited()

    # TeraBox errors in registry.discover_with_fallback do NOT fall through to yt-dlp
    terabox_mock.discover = AsyncMock(
        side_effect=MediaSaveoError(ErrorCode.FILE_TOO_LARGE, "too large")
    )
    with pytest.raises(MediaSaveoError) as exc_info:
        await registry.discover_with_fallback("https://www.terabox.com/s/1big")
    assert exc_info.value.code == ErrorCode.FILE_TOO_LARGE
    ytdlp_mock.discover.assert_not_awaited()


@pytest.mark.asyncio
async def test_processing_worker_terabox_direct_mode_document_delivery_and_cleanup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "core.providers.terabox_provider.validate_url",
        AsyncMock(side_effect=lambda url, **_kw: SimpleNamespace(url=url)),
    )
    monkeypatch.setattr(
        "core.providers.terabox_provider.verify_pinned_ip", AsyncMock(return_value=None)
    )

    pdf_bytes = b"%PDF-1.4\n1 0 obj\n<<>>\nendobj\ntrailer\n<<>>\n%%EOF"

    def handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        if "/s/1doc" in url_str:
            return httpx.Response(200, text="<html>ok</html>")
        if "/api/shorturlinfo" in url_str:
            return httpx.Response(
                200,
                json={
                    "errno": 0,
                    "list": [
                        {
                            "fs_id": 501,
                            "isdir": 0,
                            "server_filename": "Guide.pdf",
                            "size": len(pdf_bytes),
                            "dlink": "https://d.terabox.com/file/Guide.pdf",
                        }
                    ],
                },
            )
        if "/file/Guide.pdf" in url_str:
            return httpx.Response(
                200,
                headers={
                    "content-type": "application/pdf",
                    "content-length": str(len(pdf_bytes)),
                },
                content=pdf_bytes,
            )
        return httpx.Response(404)

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    terabox_provider = TeraboxProvider(http_client=client)
    registry = ProviderRegistry([DirectMediaAdapter(), terabox_provider])

    job_id = uuid4()
    queue = MagicMock()
    queue.is_cancelled = AsyncMock(return_value=False)
    queue.publish_progress = AsyncMock()
    queue.release_user_slot = AsyncMock()
    queue.purge_job_artifacts = AsyncMock()

    delivered_outputs: list[tuple[OutputKind, Path, int]] = []

    async def fake_deliver_file(**kwargs: object) -> SimpleNamespace:
        out = kwargs["output"]
        assert isinstance(out.file_path, Path) and out.file_path.exists()
        delivered_outputs.append((out.output_kind, out.file_path, out.file_size_bytes))
        return SimpleNamespace(via="bot_api", delivered_message_ids=(880,))

    delivery_router = MagicMock(spec=HybridDeliveryRouter)
    delivery_router.try_deliver_cached = AsyncMock(return_value=None)
    delivery_router.deliver_file = AsyncMock(side_effect=fake_deliver_file)

    processor = FFmpegProcessor()
    try:
        await process_media_task(
            ProcessingTask(
                job_id=str(job_id),
                user_id=99,
                chat_id=99,
                status_message_id=21,
                item_index=0,
                format_signature="auto_720p_50mb",
                direct_mode=True,
                source_url="https://www.terabox.com/s/1doc",
                url_hash="d" * 64,
            ),
            job_repo=MagicMock(),
            queue=queue,
            registry=registry,
            processor=processor,
            delivery_router=delivery_router,
            temp_root=tmp_path,
            max_file_size_bytes=50_000_000,
        )
    finally:
        await client.aclose()

    assert len(delivered_outputs) == 1
    out_kind, _out_path, out_size = delivered_outputs[0]
    assert out_kind == OutputKind.DOCUMENT
    assert out_size == len(pdf_bytes)
    assert delivery_router.deliver_file.await_args.kwargs.get("reply_markup") is None
    # JobWorkspace removes all temp files right after delivery finishes
    assert not (tmp_path / str(job_id)).exists()


def test_reap_orphaned_workspaces_keeps_active_downloads_past_10min_dir_age(
    tmp_path: Path,
) -> None:
    now = time.time()
    active_ws = tmp_path / "active_terabox_dl"
    active_ws.mkdir()
    part_file = active_ws / "large_video.mp4"
    part_file.write_bytes(b"downloading")
    # Simulate dir created 15 minutes ago (>10 min) while file inside was written 5s ago
    os.utime(active_ws, (now - 900, now - 900))
    os.utime(part_file, (now - 5, now - 5))

    stale_ws = tmp_path / "abandoned_ws"
    stale_ws.mkdir()
    stale_file = stale_ws / "old.tmp"
    stale_file.write_bytes(b"stale")
    os.utime(stale_ws, (now - 900, now - 900))
    os.utime(stale_file, (now - 900, now - 900))

    removed = reap_orphaned_workspaces(tmp_path, ttl_seconds=600, now_ts=now)
    assert removed == 1
    assert active_ws.exists()
    assert not stale_ws.exists()
