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


@pytest.mark.asyncio
async def test_terabox_empty_dlink_resolved_via_root_share_list_and_headers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "core.providers.terabox_provider.validate_url",
        AsyncMock(side_effect=lambda url, **_kw: SimpleNamespace(url=url)),
    )
    monkeypatch.setattr(
        "core.providers.terabox_provider.verify_pinned_ip", AsyncMock(return_value=None)
    )

    seen_calls: list[tuple[str, str, dict[str, str], dict[str, str]]] = []
    share_download_called = False

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal share_download_called
        url_str = str(request.url)
        query = dict(request.url.params)
        seen_calls.append((request.method, url_str, query, dict(request.headers)))

        if request.url.path == "/s/1emptydlink":
            return httpx.Response(
                200,
                headers={"Set-Cookie": "csrfToken=sess_tok_99; Path=/"},
                text="<script>fn%28%22DEAD1234BEEF5678DEAD1234BEEF5678%22%29</script>",
            )
        if request.url.path == "/api/shorturlinfo":
            return httpx.Response(
                200,
                json={
                    "errno": 0,
                    "shareid": 9100,
                    "uk": 1234,
                    "sign": "sig_empty",
                    "timestamp": 1700000300,
                    "list": [
                        {
                            "fs_id": 701,
                            "isdir": 0,
                            "server_filename": "Lecture.mp4",
                            "size": 5_000_000,
                            "dlink": "",
                        }
                    ],
                },
            )
        if request.url.path == "/share/list":
            return httpx.Response(
                200,
                json={
                    "errno": 0,
                    "list": [
                        {
                            "fs_id": 701,
                            "isdir": 0,
                            "server_filename": "Lecture.mp4",
                            "size": 5_000_000,
                            "dlink": "https://d.1024terabox.com/file/Lecture.mp4",
                        }
                    ],
                },
            )
        if request.url.path == "/share/download":
            share_download_called = True
        return httpx.Response(404)

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    provider = TeraboxProvider(
        operator_terabox_cookie="ndus=operator_secret_val",
        http_client=client,
    )
    try:
        res = await provider.discover("https://1024terabox.com/s/1emptydlink")
    finally:
        await client.aclose()

    assert share_download_called is False
    assert len(res.items) == 1
    assert res.items[0].formats[0].direct_url == "https://d.1024terabox.com/file/Lecture.mp4"

    list_calls = [call for call in seen_calls if "/share/list" in call[1]]
    assert len(list_calls) == 1
    _method, _url, params, hdrs = list_calls[0]
    assert params["shorturl"] == "1emptydlink"
    assert params["root"] == "1"
    assert params["jsToken"] == "DEAD1234BEEF5678DEAD1234BEEF5678"
    assert params["app_id"] == "250528"
    assert params["web"] == "1"
    assert params["channel"] == "dubox"
    assert params["clienttype"] == "0"
    assert hdrs.get("referer") == "https://1024terabox.com/s/1emptydlink"
    assert hdrs.get("origin") == "https://1024terabox.com"
    assert "accept-language" in hdrs and "user-agent" in hdrs and "accept" in hdrs
    cookie_hdr = hdrs.get("cookie", "")
    assert "ndus=operator_secret_val" in cookie_hdr
    assert "csrfToken=sess_tok_99" in cookie_hdr


@pytest.mark.asyncio
async def test_terabox_share_download_errno_2_logs_and_surfaces_structured_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "core.providers.terabox_provider.validate_url",
        AsyncMock(side_effect=lambda url, **_kw: SimpleNamespace(url=url)),
    )
    monkeypatch.setattr(
        "core.providers.terabox_provider.verify_pinned_ip", AsyncMock(return_value=None)
    )

    logged_warnings: list[tuple[str, dict[str, object]]] = []

    def fake_warning(event: str, **kwargs: object) -> None:
        logged_warnings.append((event, kwargs))

    monkeypatch.setattr("core.providers.terabox_provider.logger.warning", fake_warning)

    dl_requests: list[tuple[str, str, dict[str, str]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/s/1dlerr2":
            return httpx.Response(200, text="<html>ok</html>")
        if request.url.path == "/api/shorturlinfo":
            return httpx.Response(
                200,
                json={
                    "errno": 0,
                    "shareid": 9200,
                    "uk": 555,
                    "sign": "sig_err2",
                    "timestamp": 1700000400,
                    "list": [
                        {
                            "fs_id": 750,
                            "isdir": 0,
                            "server_filename": "Archive.zip",
                            "size": 2_000_000,
                            "dlink": "",
                        }
                    ],
                },
            )
        if request.url.path == "/share/list":
            return httpx.Response(
                200,
                json={
                    "errno": 0,
                    "list": [
                        {
                            "fs_id": 750,
                            "isdir": 0,
                            "server_filename": "Archive.zip",
                            "size": 2_000_000,
                            "dlink": "",
                        }
                    ],
                },
            )
        if request.url.path == "/share/download":
            dl_requests.append(
                (request.method, request.content.decode("utf-8"), dict(request.headers))
            )
            return httpx.Response(200, json={"errno": 2, "errmsg": "param error"})
        return httpx.Response(404)

    secret_cookie = "ndus=super_secret_cookie_should_never_log"
    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    provider = TeraboxProvider(operator_terabox_cookie=secret_cookie, http_client=client)
    try:
        with pytest.raises(MediaSaveoError) as exc_info:
            await provider.discover("https://1024terabox.com/s/1dlerr2")
    finally:
        await client.aclose()

    assert exc_info.value.code == ErrorCode.FORMAT_UNAVAILABLE
    assert "errno=2" in exc_info.value.detail

    # Verify POST /share/download included form fields & browser Origin/Referer headers
    assert any(
        method == "POST"
        and "encrypt=0" in body
        and "product=share" in body
        and "fid_list=%5B750%5D" in body
        for method, body, _hdrs in dl_requests
    )
    assert any(
        hdrs.get("origin") == "https://1024terabox.com"
        and hdrs.get("referer") == "https://1024terabox.com/s/1dlerr2"
        for _m, _b, hdrs in dl_requests
    )

    # Verify errno/errmsg & endpoint are logged without leaking raw cookie strings
    assert any(
        ev == "terabox_api_error"
        and kw.get("endpoint") == "/share/download"
        and kw.get("errno") == 2
        and kw.get("errmsg") == "param error"
        for ev, kw in logged_warnings
    )
    assert all(secret_cookie not in repr(kw) for _ev, kw in logged_warnings)


@pytest.mark.asyncio
async def test_terabox_share_list_400141_need_verify_maps_to_access_restricted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "core.providers.terabox_provider.validate_url",
        AsyncMock(side_effect=lambda url, **_kw: SimpleNamespace(url=url)),
    )
    monkeypatch.setattr(
        "core.providers.terabox_provider.verify_pinned_ip", AsyncMock(return_value=None)
    )

    logged_warnings: list[tuple[str, dict[str, object]]] = []
    monkeypatch.setattr(
        "core.providers.terabox_provider.logger.warning",
        lambda event, **kwargs: logged_warnings.append((event, kwargs)),
    )

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/s/1needverify":
            return httpx.Response(200, text="<html>ok</html>")
        if request.url.path == "/api/shorturlinfo":
            return httpx.Response(
                200,
                json={
                    "errno": 0,
                    "shareid": 9300,
                    "uk": 666,
                    "sign": "sig_verify",
                    "timestamp": 1700000500,
                    "list": [
                        {
                            "fs_id": 801,
                            "isdir": 0,
                            "server_filename": "Video.mp4",
                            "size": 10_000_000,
                            "dlink": "",
                        }
                    ],
                },
            )
        if request.url.path == "/share/list":
            return httpx.Response(200, json={"errno": 400141, "errmsg": "need verify"})
        if request.url.path == "/share/download":
            return httpx.Response(200, json={"errno": 2, "errmsg": "param error"})
        return httpx.Response(404)

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    provider = TeraboxProvider(operator_terabox_cookie="ndus=verify_cookie", http_client=client)
    try:
        with pytest.raises(MediaSaveoError) as exc_info:
            await provider.discover("https://1024terabox.com/s/1needverify")
    finally:
        await client.aclose()

    assert exc_info.value.code == ErrorCode.ACCESS_RESTRICTED
    assert "400141" in exc_info.value.detail
    assert "OPERATOR_TERABOX_PROXY_URL" in exc_info.value.detail
    assert any(
        ev == "terabox_api_error"
        and kw.get("endpoint") == "/share/list"
        and kw.get("errno") == 400141
        and kw.get("errmsg") == "need verify"
        for ev, kw in logged_warnings
    )


@pytest.mark.asyncio
async def test_terabox_socks5_proxy_client_configuration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for proxy_url in (
        "socks5://127.0.0.1:40000",
        "socks5h://proxyuser:proxypass@127.0.0.1:40000",
    ):
        provider = TeraboxProvider(operator_terabox_proxy_url=proxy_url)
        client = provider._create_managed_client(timeout_seconds=15.0)
        try:
            mount_pools = [
                (str(pattern.pattern), type(transport._pool).__name__)
                for pattern, transport in client._mounts.items()
            ]
            assert ("all://", "AsyncSOCKSProxy") in mount_pools
        finally:
            await client.aclose()

    # Fallback error does not leak proxy credentials when SOCKS transport is unavailable
    provider_fallback = TeraboxProvider(
        operator_terabox_proxy_url="socks5://secretuser:secretpass@127.0.0.1:40000"
    )

    def _raise_socks_import_error(*_args: object, **_kwargs: object) -> httpx.AsyncClient:
        raise ImportError("socksio missing")

    monkeypatch.setattr(
        "core.providers.terabox_provider.httpx.AsyncClient", _raise_socks_import_error
    )
    monkeypatch.setattr(
        "core.providers.terabox_provider.importlib.import_module",
        MagicMock(side_effect=ImportError("httpx_socks missing")),
    )
    with pytest.raises(MediaSaveoError) as exc_socks:
        provider_fallback._create_managed_client(timeout_seconds=15.0)
    assert exc_socks.value.code == ErrorCode.PROCESSING_FAILED
    assert "secretpass" not in exc_socks.value.detail
    assert "secretuser" not in exc_socks.value.detail
