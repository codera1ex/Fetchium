"""Integration tests for BrowserDiscoveryAdapter and isolated browser_worker."""

import asyncio
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from core.contracts.media import DiscoveryCountKind
from core.errors.taxonomy import ErrorCode, MediaSaveoError
from core.providers.browser_adapter import BrowserDiscoveryAdapter, _detect_drm_or_login
from core.queue.job_queue import DiscoveryTask
from workers.browser_worker import process_browser_discovery_task


class _FakePage:
    def __init__(
        self, dom_payload: dict[str, Any], sniffed_responses: list[Any] | None = None
    ) -> None:
        self._dom_payload = dom_payload
        self._sniffed_responses = sniffed_responses or []
        self._response_handlers: list[Callable[[Any], None]] = []
        self.route = AsyncMock()
        self.wait_for_load_state = AsyncMock()
        self.close = AsyncMock()

    def on(self, event: str, handler: Callable[[Any], None]) -> None:
        if event == "response":
            self._response_handlers.append(handler)

    async def goto(self, url: str, **_kwargs: object) -> None:
        _ = url
        for resp in self._sniffed_responses:
            for handler in self._response_handlers:
                handler(resp)

    async def evaluate(self, _script: str) -> dict[str, Any]:
        return self._dom_payload


class _FakeContext:
    def __init__(self, page: _FakePage) -> None:
        self._page = page
        self.new_page = AsyncMock(return_value=page)
        self.close = AsyncMock()


class _FakeBrowser:
    def __init__(self, context: _FakeContext) -> None:
        self._context = context
        self.new_context = AsyncMock(return_value=context)
        self.close = AsyncMock()


@pytest.mark.asyncio
async def test_browser_adapter_discovers_deduplicated_multi_videos_and_cleans_up(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake_validate(url: str, **_kwargs: object) -> None:
        _ = url

    monkeypatch.setattr("core.providers.browser_adapter.validate_url", fake_validate)

    page = _FakePage(
        dom_payload={
            "videos": [
                {"url": "https://cdn.example.com/v1.mp4", "title": "Clip One", "duration": 30},
                {"url": "https://cdn.example.com/v1.mp4", "title": "Duplicate", "duration": 30},
                {"url": "/media/v2.webm", "title": "Clip Two", "duration": 45},
                {"url": "http://127.0.0.1/private.mp4", "title": "Unsafe", "duration": 10},
            ],
            "ogVideo": "",
            "ogTitle": "Gallery Page",
            "ogImage": "https://cdn.example.com/poster.jpg",
            "bodyText": "Public gallery",
        },
        sniffed_responses=[
            SimpleNamespace(
                url="https://cdn.example.com/hls/master.m3u8",
                headers={"content-type": "application/vnd.apple.mpegurl"},
            )
        ],
    )

    # Only allow public URLs; reject 127.0.0.1 inside deduplication loop too.
    async def selective_validate(url: str, **_kwargs: object) -> None:
        if "127.0.0.1" in url:
            from core.security.ssrf import SSRFError

            raise SSRFError("BLOCKED_IP", "blocked")

    monkeypatch.setattr("core.providers.browser_adapter.validate_url", selective_validate)

    ctx = _FakeContext(page)
    browser = _FakeBrowser(ctx)

    async def launcher() -> _FakeBrowser:
        return browser

    adapter = BrowserDiscoveryAdapter(browser_launcher=launcher)
    result = await adapter.discover("https://example.com/gallery")

    assert result.count_kind == DiscoveryCountKind.MULTIPLE
    assert len(result.items) == 3  # v1.mp4 (deduped), v2.webm, master.m3u8 (127.0.0.1 filtered)
    assert result.items[1].source_url == "https://example.com/media/v2.webm"
    page.close.assert_awaited_once()
    ctx.close.assert_awaited_once()
    browser.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_browser_adapter_maps_drm_to_access_restricted_and_cleans_up(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake_validate(url: str, **_kwargs: object) -> None:
        _ = url

    monkeypatch.setattr("core.providers.browser_adapter.validate_url", fake_validate)

    page = _FakePage(
        dom_payload={
            "videos": [],
            "ogVideo": "",
            "ogTitle": "Protected",
            "ogImage": "",
            "bodyText": "Please sign in to watch this members-only content.",
        },
        sniffed_responses=[
            SimpleNamespace(url="https://license.example.com/widevine/drm", headers={})
        ],
    )
    ctx = _FakeContext(page)
    browser = _FakeBrowser(ctx)

    async def launcher() -> _FakeBrowser:
        return browser

    adapter = BrowserDiscoveryAdapter(browser_launcher=launcher)
    with pytest.raises(MediaSaveoError) as exc_info:
        await adapter.discover("https://example.com/protected")

    assert exc_info.value.code == ErrorCode.ACCESS_RESTRICTED
    page.close.assert_awaited_once()
    ctx.close.assert_awaited_once()
    browser.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_browser_adapter_enforces_timeout_and_cleans_up(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake_validate(url: str, **_kwargs: object) -> None:
        _ = url

    monkeypatch.setattr("core.providers.browser_adapter.validate_url", fake_validate)

    page = _FakePage(dom_payload={})

    async def slow_goto(_url: str, **_kwargs: object) -> None:
        await asyncio.sleep(5)

    monkeypatch.setattr(page, "goto", slow_goto)
    ctx = _FakeContext(page)
    browser = _FakeBrowser(ctx)

    async def launcher() -> _FakeBrowser:
        return browser

    adapter = BrowserDiscoveryAdapter(timeout_seconds=0.05, browser_launcher=launcher)  # type: ignore[arg-type]
    with pytest.raises(MediaSaveoError) as exc_info:
        await adapter.discover("https://example.com/slow")

    assert exc_info.value.code == ErrorCode.JOB_TIMEOUT
    page.close.assert_awaited_once()
    ctx.close.assert_awaited_once()
    browser.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_browser_worker_respects_cancellation_and_persists_results() -> None:
    job_uuid = uuid4()
    task = DiscoveryTask(
        job_id=str(job_uuid),
        user_id=1,
        chat_id=1,
        url="https://example.com/page",
    )
    queue = MagicMock()
    queue.is_cancelled = AsyncMock(return_value=True)
    queue.purge_job_artifacts = AsyncMock()
    job_repo = MagicMock()
    job_repo.update_status = AsyncMock()
    job_repo.purge_job = AsyncMock()
    adapter = MagicMock()

    res = await process_browser_discovery_task(
        task,
        adapter=adapter,
        job_repo=job_repo,
        queue=queue,
    )
    assert res is None
    job_repo.purge_job.assert_awaited_once_with(job_id=job_uuid)
    queue.purge_job_artifacts.assert_awaited_once_with(job_id=str(job_uuid), keep_cancel_flag=False)


@pytest.mark.asyncio
async def test_browser_drm_detection_ignores_prose_and_flags_encrypted_manifests(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake_validate(url: str, **_kwargs: object) -> None:
        _ = url

    monkeypatch.setattr("core.providers.browser_adapter.validate_url", fake_validate)

    # 1. Body prose mentioning Widevine/PlayReady/FairPlay/paywall or a .js helper is NOT DRM
    assert (
        _detect_drm_or_login(
            [],
            "Learn how Widevine, PlayReady, FairPlay and paywall subscriptions work.",
            has_playable_media=False,
        )
        is False
    )

    page_public = _FakePage(
        dom_payload={
            "videos": [
                {
                    "url": "https://cdn.example.com/public.mp4",
                    "title": "Public Video",
                    "duration": 20,
                }
            ],
            "ogVideo": "",
            "ogTitle": "Public Video",
            "ogImage": "",
            "bodyText": "Widevine PlayReady FairPlay info. Subscribe to unlock premium perks.",
        },
        sniffed_responses=[
            SimpleNamespace(
                url="https://cdn.example.com/assets/drm-analytics.js",
                headers={"content-type": "application/javascript"},
                status=200,
            ),
            SimpleNamespace(
                url="https://cdn.example.com/public.mp4",
                headers={"content-type": "video/mp4"},
                status=200,
            ),
        ],
    )
    ctx_public = _FakeContext(page_public)
    browser_public = _FakeBrowser(ctx_public)

    async def launcher_public() -> _FakeBrowser:
        return browser_public

    adapter_public = BrowserDiscoveryAdapter(browser_launcher=launcher_public)
    res_public = await adapter_public.discover("https://example.com/article-with-video")
    assert res_public.count_kind == DiscoveryCountKind.SINGLE
    assert res_public.items[0].source_url == "https://cdn.example.com/public.mp4"

    # 2. Actual HLS SAMPLE-AES manifest response triggers ACCESS_RESTRICTED even if URL has .m3u8
    async def encrypted_manifest() -> str:
        return '#EXTM3U\n#EXT-X-KEY:METHOD=SAMPLE-AES,KEYFORMAT="com.widevine.alpha"\n'

    page_drm = _FakePage(
        dom_payload={
            "videos": [{"url": "https://cdn.example.com/stream.m3u8", "title": "Protected"}],
            "ogVideo": "",
            "ogTitle": "Protected",
            "ogImage": "",
            "bodyText": "Watch now",
        },
        sniffed_responses=[
            SimpleNamespace(
                url="https://cdn.example.com/stream.m3u8",
                headers={"content-type": "application/vnd.apple.mpegurl"},
                status=200,
                text=encrypted_manifest,
            )
        ],
    )
    ctx_drm = _FakeContext(page_drm)
    browser_drm = _FakeBrowser(ctx_drm)

    async def launcher_drm() -> _FakeBrowser:
        return browser_drm

    adapter_drm = BrowserDiscoveryAdapter(browser_launcher=launcher_drm)
    with pytest.raises(MediaSaveoError) as exc_info:
        await adapter_drm.discover("https://example.com/encrypted-stream")
    assert exc_info.value.code == ErrorCode.ACCESS_RESTRICTED
