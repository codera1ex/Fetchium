"""Unit tests for Pinterest 403/pin.it resilience and share.google webpage image fallback."""

from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch
from urllib.parse import urlsplit
from uuid import uuid4

import httpx
import pytest
import yt_dlp  # type: ignore[import-untyped]

from core.contracts.media import DiscoveryCountKind, MediaFormat, OutputKind, ProcessingRequest
from core.delivery.router import DeliveryResult
from core.errors.taxonomy import ErrorCode, MediaSaveoError
from core.processing.ffmpeg_processor import FFmpegProcessor
from core.providers.direct_media_adapter import DirectMediaAdapter
from core.providers.gallery_adapter import GalleryDlAdapter
from core.providers.registry import ProviderRegistry
from core.providers.webpage_fallback import (
    DEFAULT_BROWSER_USER_AGENT,
    build_request_headers,
    discover_webpage_fallback,
    extract_google_imgres_url,
)
from core.providers.ytdlp_adapter import YtDlpAdapter
from core.queue.job_queue import ProcessingTask, RedisJobQueue
from core.security.ssrf import SSRFError, ValidatedTarget
from workers.processing_worker import process_media_task


def _fake_target(url: str) -> ValidatedTarget:
    return ValidatedTarget(
        url=url,
        scheme="https",
        hostname="www.pinterest.com",
        port=443,
        resolved_ips=("93.184.216.34",),
        pinned_ip="93.184.216.34",
    )


@pytest.mark.asyncio
async def test_pin_it_expansion_headers_and_pinterest_403_html_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    headers = build_request_headers("https://www.pinterest.com/pin/12345/")
    assert headers["User-Agent"] == DEFAULT_BROWSER_USER_AGENT
    assert headers["Referer"] == "https://www.pinterest.com/"

    gallery = GalleryDlAdapter()
    gal_cmd = gallery._build_base_cmd("https://www.pinterest.com/pin/12345/", range_end=5)
    assert "--user-agent" in gal_cmd
    assert "headers.Referer=https://www.pinterest.com/" in gal_cmd

    captured_opts: dict[str, Any] = {}

    def fake_extract_403(
        _self: YtDlpAdapter,
        url: str,
        opts: dict[str, Any],
    ) -> dict[str, Any]:
        captured_opts.update(opts)
        captured_opts["expanded_url"] = url
        raise yt_dlp.utils.DownloadError("ERROR: HTTP Error 403: Forbidden")

    monkeypatch.setattr("core.providers.ytdlp_adapter.validate_url", lambda u, **_: _async_val(u))

    async def fake_expand(url: str, **_kwargs: object) -> str:
        assert "pin.it" in url
        return "https://www.pinterest.com/pin/987654321/"

    monkeypatch.setattr("core.providers.ytdlp_adapter.expand_short_url_safely", fake_expand)
    monkeypatch.setattr(YtDlpAdapter, "_extract_info_sync", fake_extract_403)

    # 1. Public pin HTML has og:video -> rescues into VIDEO_MP4 direct_media discovery
    async def fake_pin_video_fallback(url: str, **_kwargs: object) -> Any:
        assert url == "https://www.pinterest.com/pin/987654321/"
        html = (
            "<html><head><title>Pin Vid</title>"
            '<meta property="og:video:secure_url" content="https://v1.pinimg.com/videos/mc/720p/a.mp4">'
            '<meta property="og:image" content="https://i.pinimg.com/736x/a.jpg">'
            "</head></html>"
        )
        transport = httpx.MockTransport(
            lambda _req: httpx.Response(200, headers={"content-type": "text/html"}, text=html)
        )
        async with httpx.AsyncClient(transport=transport) as client:
            with (
                patch("core.providers.webpage_fallback.validate_url", side_effect=_async_target),
                patch(
                    "core.providers.webpage_fallback.verify_pinned_ip",
                    side_effect=_async_ip,
                ),
            ):
                return await discover_webpage_fallback(url, http_client=client)

    monkeypatch.setattr(
        "core.providers.ytdlp_adapter.discover_webpage_fallback",
        fake_pin_video_fallback,
    )

    adapter = YtDlpAdapter()
    res_vid = await adapter.discover("https://pin.it/abc123")
    assert captured_opts["expanded_url"] == "https://www.pinterest.com/pin/987654321/"
    assert captured_opts["http_headers"]["Referer"] == "https://www.pinterest.com/"
    assert res_vid.provider_id == "direct_media"
    assert res_vid.items[0].formats[0].output_kind == OutputKind.VIDEO_MP4
    assert res_vid.items[0].source_url == "https://v1.pinimg.com/videos/mc/720p/a.mp4"

    # 2. If fallback also has no media (still 403/private), ACCESS_RESTRICTED is raised
    async def fake_pin_403_none(_url: str, **_kwargs: object) -> None:
        return None

    monkeypatch.setattr(
        "core.providers.ytdlp_adapter.discover_webpage_fallback",
        fake_pin_403_none,
    )
    with pytest.raises(MediaSaveoError) as exc_info:
        await adapter.discover("https://www.pinterest.com/pin/private999/")
    assert exc_info.value.code == ErrorCode.ACCESS_RESTRICTED


@pytest.mark.asyncio
async def test_registry_share_google_redirect_and_og_image_fallback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == "https://share.google/demo123":
            return httpx.Response(
                302,
                headers={"location": "https://news.example.com/story/photo-article"},
            )
        if url == "https://news.example.com/story/photo-article":
            return httpx.Response(
                200,
                headers={"content-type": "text/html"},
                text=(
                    "<html><head><title>Article Photo</title>"
                    '<meta name="twitter:image" content="https://cdn.example.com/pic_redir.jpg">'
                    "</head></html>"
                ),
            )
        if url == "https://cdn.example.com/pic_redir.jpg":
            return httpx.Response(
                302,
                headers={"location": "https://img.example.com/final.jpg"},
            )
        if url == "https://img.example.com/final.jpg":
            return httpx.Response(
                200,
                headers={"content-type": "image/jpeg", "content-length": "9"},
                content=b"jpegbytes",
            )
        return httpx.Response(404)

    class _UnsupportedYtDlp(YtDlpAdapter):
        async def discover(self, url: str, *, max_items: int = 25) -> Any:
            _ = (url, max_items)
            raise MediaSaveoError(ErrorCode.SOURCE_UNSUPPORTED, "Unsupported URL")

    class _UnsupportedGallery(GalleryDlAdapter):
        async def discover(self, url: str, *, max_items: int = 20) -> Any:
            _ = (url, max_items)
            raise MediaSaveoError(ErrorCode.SOURCE_UNSUPPORTED, "Unsupported URL")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        direct = DirectMediaAdapter(http_client=client)
        registry = ProviderRegistry(
            [direct, _UnsupportedYtDlp(), _UnsupportedGallery()],
            max_redirect_hops=5,
            http_client=client,
        )
        with (
            patch("core.providers.webpage_fallback.validate_url", side_effect=_async_target),
            patch(
                "core.providers.webpage_fallback.validate_redirect_hop",
                side_effect=_async_redirect,
            ),
            patch(
                "core.providers.webpage_fallback.verify_pinned_ip",
                side_effect=_async_ip,
            ),
            patch("core.providers.direct_media_adapter.validate_url", side_effect=_async_target),
            patch(
                "core.providers.direct_media_adapter.validate_redirect_hop",
                side_effect=_async_redirect,
            ),
            patch(
                "core.providers.direct_media_adapter.verify_pinned_ip",
                side_effect=_async_ip,
            ),
        ):
            res = await registry.discover_with_fallback("https://share.google/demo123")
            assert res.count_kind == DiscoveryCountKind.SINGLE
            assert res.provider_id == "direct_media"
            item = res.items[0]
            assert item.title == "Article Photo"
            assert item.formats[0].output_kind == OutputKind.IMAGE
            assert item.source_url == "https://cdn.example.com/pic_redir.jpg"

            req = ProcessingRequest(
                job_id="job-share-google",
                provider_id="direct_media",
                source_url=item.source_url,
                selected_format=MediaFormat(
                    format_id="direct_image",
                    format_signature="image_best",
                    label="Photo (JPG)",
                    ext="jpg",
                    output_kind=OutputKind.IMAGE,
                ),
                output_kind=OutputKind.IMAGE,
                title=item.title,
            )
            dl_path = await direct.download(req, tmp_path)
            assert dl_path.read_bytes() == b"jpegbytes"

    # SSRF guardrail still rejects og:image pointing to localhost
    ssrf_html = '<meta property="og:image" content="http://127.0.0.1/secret.jpg">'
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _r: httpx.Response(200, headers={"content-type": "text/html"}, text=ssrf_html)
        )
    ) as ssrf_client:

        async def _selective_validate(url: str, **_kwargs: object) -> ValidatedTarget:
            if "127.0.0.1" in url:
                raise SSRFError("UNSAFE_IP", "Blocked internal IP")
            return _fake_target(url)

        monkeypatch.setattr("core.providers.webpage_fallback.validate_url", _selective_validate)
        monkeypatch.setattr(
            "core.providers.webpage_fallback.verify_pinned_ip",
            _async_ip,
        )
        blocked_res = await discover_webpage_fallback(
            "https://share.google/bad-meta",
            http_client=ssrf_client,
        )
        assert blocked_res is None


@pytest.mark.asyncio
async def test_google_imgres_fast_extraction_without_html_download(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    direct_imgres = (
        "https://www.google.com/imgres?imgurl=https%3A%2F%2Fcdn.example.com%2Fhero.webp"
        "&imgrefurl=https%3A%2F%2Fexample.com%2Fpost"
    )
    assert extract_google_imgres_url(direct_imgres) == "https://cdn.example.com/hero.webp"

    requested_urls: list[str] = []

    def share_handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))
        if str(request.url) == "https://share.google/fast-img":
            return httpx.Response(302, headers={"location": direct_imgres})
        raise AssertionError(f"Should not fetch {request.url} HTML when imgres URL is resolved!")

    monkeypatch.setattr("core.providers.webpage_fallback.validate_url", _async_target)
    monkeypatch.setattr(
        "core.providers.webpage_fallback.validate_redirect_hop",
        _async_redirect,
    )
    monkeypatch.setattr("core.providers.webpage_fallback.verify_pinned_ip", _async_ip)

    async with httpx.AsyncClient(transport=httpx.MockTransport(share_handler)) as client:
        res = await discover_webpage_fallback(
            "https://share.google/fast-img",
            http_client=client,
        )

    assert requested_urls == ["https://share.google/fast-img"]
    assert res is not None
    assert res.provider_id == "direct_media"
    assert res.items[0].source_url == "https://cdn.example.com/hero.webp"
    assert res.items[0].formats[0].output_kind == OutputKind.IMAGE
    assert res.items[0].formats[0].ext == "webp"

    # Also verify SSRF check on imgurl inside imgres
    async def _reject_local(url: str, **_kwargs: object) -> ValidatedTarget:
        if urlsplit(url).hostname == "127.0.0.1":
            raise SSRFError("UNSAFE_IP", "Blocked internal IP")
        return _fake_target(url)

    monkeypatch.setattr("core.providers.webpage_fallback.validate_url", _reject_local)
    unsafe_imgres = "https://www.google.co.in/imgres?imgurl=http%3A%2F%2F127.0.0.1%2Fsecret.png"
    assert await discover_webpage_fallback(unsafe_imgres) is None


@pytest.mark.asyncio
async def test_processing_worker_image_passthrough_skips_audio_and_schedules_autodelete(
    tmp_path: Path,
) -> None:
    class _Redis:
        def __init__(self) -> None:
            self.zsets: dict[str, dict[str, float]] = {}

        async def get(self, _k: str) -> str | None:
            return None

        async def srem(self, _k: str, _v: str) -> int:
            return 1

        async def publish(self, _ch: str, _msg: str) -> int:
            return 1

        async def zadd(self, key: str, mapping: dict[str, float]) -> int:
            z = self.zsets.setdefault(key, {})
            z.update(mapping)
            return len(mapping)

    redis = _Redis()
    queue = RedisJobQueue(redis)  # type: ignore[arg-type]
    job_uuid = uuid4()
    img_fmt = MediaFormat(
        format_id="direct_image",
        format_signature="image_best",
        label="Photo (JPG)",
        ext="jpg",
        output_kind=OutputKind.IMAGE,
    )
    job_obj = SimpleNamespace(
        id=job_uuid,
        user_id=77,
        normalized_url="https://share.google/demo123",
        url_hash="s" * 64,
        provider_id="direct_media",
        media_items=[
            SimpleNamespace(
                item_index=0,
                title="Shared Graphic",
                source_media_url="https://cdn.example.com/pic.jpg",
                available_formats={"formats": [img_fmt.model_dump(mode="json")]},
            )
        ],
    )
    job_repo = MagicMock()
    job_repo.get_owned_job = AsyncMock(return_value=job_obj)
    job_repo.update_status = AsyncMock()

    async def _dl(_req: object, ws_dir: Path, progress_cb: object = None) -> Path:
        _ = progress_cb
        p = ws_dir / "direct_media.jpg"
        p.write_bytes(b"\xff\xd8\xff\xe0jpegbytes")
        return p

    adapter = MagicMock()
    adapter.provider_id = "direct_media"
    adapter.download = AsyncMock(side_effect=_dl)
    reg = MagicMock()
    reg.get_by_id.return_value = adapter

    delivery_router = MagicMock()
    delivery_router.try_deliver_cached = AsyncMock(return_value=None)
    delivery_router.deliver_file = AsyncMock(
        return_value=DeliveryResult(
            via="bot_api",
            telegram_file_id="img_fid",
            telegram_file_unique_id="img_u",
            delivered_message_ids=(909,),
        )
    )

    # Uses real FFmpegProcessor without mocked subprocesses!
    processor = FFmpegProcessor()
    await process_media_task(
        ProcessingTask(
            job_id=str(job_uuid),
            user_id=77,
            chat_id=77,
            status_message_id=10,
            item_index=0,
            format_signature="image_best",
        ),
        job_repo=job_repo,
        queue=queue,
        registry=reg,
        processor=processor,
        delivery_router=delivery_router,
        temp_root=tmp_path,
        max_file_size_bytes=2_000_000_000,
    )

    delivery_router.deliver_file.assert_awaited_once()
    delivered_out = delivery_router.deliver_file.call_args.kwargs["output"]
    assert delivered_out.output_kind == OutputKind.IMAGE
    assert delivered_out.mime_type == "image/jpeg"
    cap = delivery_router.deliver_file.call_args.kwargs["caption"]
    assert "1 minute" in cap
    assert len(redis.zsets["autodelete:messages"]) == 1
    assert not (tmp_path / str(job_uuid)).exists()


async def _async_val(url: str) -> None:
    _ = url


async def _async_target(url: str, **_kwargs: object) -> ValidatedTarget:
    return _fake_target(url)


async def _async_redirect(location: str, current_url: str, **_kwargs: object) -> ValidatedTarget:
    _ = current_url
    return _fake_target(location)


async def _async_ip(target: ValidatedTarget, **_kwargs: object) -> str:
    return target.pinned_ip
