"""Isolated Playwright + Chromium multi-video webpage discovery adapter (EXT-03)."""

import asyncio
import contextlib
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlsplit

from core.contracts.media import (
    DiscoveryCountKind,
    DiscoveryResult,
    MediaFormat,
    MediaItem,
    OutputKind,
    ProcessingRequest,
)
from core.errors.taxonomy import ErrorCode, MediaSaveoError
from core.providers.base import BaseProviderAdapter, ProgressCallback
from core.providers.browser_ssrf import handle_ssrf_route
from core.security.ssrf import SSRFError, validate_url
from core.security.url_normalizer import normalize_url

_MEDIA_URL_EXTENSIONS = (".mp4", ".webm", ".m3u8", ".mpd", ".m4v", ".mov")
_MANIFEST_URL_EXTENSIONS = (".m3u8", ".mpd")
_STATIC_ASSET_EXTENSIONS = (
    ".js",
    ".mjs",
    ".css",
    ".png",
    ".jpg",
    ".jpeg",
    ".gif",
    ".webp",
    ".svg",
    ".ico",
    ".woff",
    ".woff2",
)

_DRM_MANIFEST_MARKERS = (
    "com.widevine.alpha",
    "com.microsoft.playready",
    "com.apple.fps",
    "com.apple.streamingkeydelivery",
    "edef8ba9-79d6-4ace-a3c8-27dcd51d21ed",
    "9a04f079-9840-4286-ab92-e65be0885f95",
    "eme_encrypted",
    "ext-x-key:method=sample-aes",
    "method=sample-aes-ctr",
    "method=sample-aes-cenc",
    "<contentprotection",
    "cenc:default_kid",
)

_DRM_SIGNAL_URL_MARKERS = (
    "widevine",
    "playready",
    "fairplay",
    "/drm/",
    "/drm?",
    "drm-license",
)

_LOGIN_WALL_MARKERS = (
    "sign in to watch",
    "log in to view",
    "members-only content",
    "subscribe to unlock",
    "behind a paywall",
    "subscription required",
    "this video is private",
    "account is private",
)


def _is_media_stream_url(url: str) -> bool:
    path = urlsplit(url).path.lower()
    return any(path.endswith(ext) for ext in _MEDIA_URL_EXTENSIONS)


def _is_manifest_response(url: str, content_type: str) -> bool:
    path = urlsplit(url).path.lower()
    if any(path.endswith(ext) for ext in _MANIFEST_URL_EXTENSIONS):
        return True
    return any(
        token in content_type
        for token in (
            "application/vnd.apple.mpegurl",
            "application/x-mpegurl",
            "application/dash+xml",
        )
    )


def _is_static_asset_url(url: str) -> bool:
    path = urlsplit(url).path.lower()
    return any(path.endswith(ext) for ext in _STATIC_ASSET_EXTENSIONS)


def _extract_manifest_drm_markers(manifest_text: str) -> list[str]:
    """Extract genuine EME/HLS-SAMPLE-AES/DASH ContentProtection DRM markers from manifests."""
    lowered = manifest_text.lower()
    return [marker for marker in _DRM_MANIFEST_MARKERS if marker in lowered]


def _detect_drm_or_login(
    signals: list[str],
    body_text: str,
    *,
    has_playable_media: bool = False,
) -> bool:
    """Detect active DRM signals in manifests/license URLs or login gates when no media loaded."""
    joined_signals = " ".join(signals).lower()
    if any(marker in joined_signals for marker in _DRM_MANIFEST_MARKERS) or any(
        marker in joined_signals for marker in _DRM_SIGNAL_URL_MARKERS
    ):
        return True
    if has_playable_media:
        return False
    lower_body = body_text.lower()
    return any(marker in lower_body for marker in _LOGIN_WALL_MARKERS)


class BrowserDiscoveryAdapter(BaseProviderAdapter):
    """Discovers publicly embedded videos on JS-rendered webpages using isolated Chromium."""

    provider_id = "browser"

    def __init__(
        self,
        *,
        allow_non_standard_ports: bool = False,
        timeout_seconds: int = 45,
        browser_launcher: Callable[[], Awaitable[Any]] | None = None,
    ) -> None:
        self._allow_non_standard_ports = allow_non_standard_ports
        self._timeout_seconds = timeout_seconds
        self._browser_launcher = browser_launcher

    def can_handle(self, url: str) -> bool:
        return url.strip().lower().startswith(("http://", "https://"))

    async def _launch_browser(self) -> tuple[Any, Any]:
        """Launch Playwright Chromium lazily so non-browser services never import playwright."""
        if self._browser_launcher is not None:
            browser = await self._browser_launcher()
            return None, browser

        from playwright.async_api import async_playwright  # type: ignore[import-not-found]

        pw = await async_playwright().start()
        browser = await pw.chromium.launch(
            headless=True,
            args=["--disable-dev-shm-usage", "--no-first-run"],
        )
        return pw, browser

    async def discover(self, url: str, *, max_items: int = 25) -> DiscoveryResult:
        try:
            await validate_url(
                url,
                allow_non_standard_ports=self._allow_non_standard_ports,
            )
            norm = normalize_url(url)
        except SSRFError as exc:
            code = (
                ErrorCode.INVALID_URL
                if exc.reason_code in {"INVALID_URL", "INVALID_SCHEME"}
                else ErrorCode.UNSAFE_DESTINATION
            )
            raise MediaSaveoError(code, str(exc)) from exc
        except ValueError as exc:
            raise MediaSaveoError(ErrorCode.INVALID_URL, str(exc)) from exc

        pw: Any = None
        browser: Any = None
        context: Any = None
        page: Any = None

        sniffed_urls: list[str] = []
        drm_signals: list[str] = []
        manifest_tasks: list[asyncio.Task[None]] = []
        auth_http_blocked = False

        try:
            pw, browser = await self._launch_browser()
            context = await browser.new_context(
                java_script_enabled=True,
                ignore_https_errors=False,
            )
            page = await context.new_page()

            async def _on_route(route: Any) -> None:
                await handle_ssrf_route(
                    route,
                    allow_non_standard_ports=self._allow_non_standard_ports,
                )

            await page.route("**/*", _on_route)

            async def _inspect_manifest_response(resp: Any) -> None:
                text_fn = getattr(resp, "text", None)
                if not callable(text_fn):
                    return
                with contextlib.suppress(Exception):
                    manifest_body = await text_fn()
                    if isinstance(manifest_body, str) and len(manifest_body) <= 524_288:
                        drm_signals.extend(_extract_manifest_drm_markers(manifest_body))

            def _on_response(response: Any) -> None:
                nonlocal auth_http_blocked
                resp_url = str(getattr(response, "url", ""))
                headers = getattr(response, "headers", {}) or {}
                ctype = str(headers.get("content-type", "")).lower()
                status_code = getattr(response, "status", None)
                if status_code in {401, 403} and resp_url.rstrip("/") == norm.normalized_url.rstrip(
                    "/"
                ):
                    auth_http_blocked = True
                if _is_media_stream_url(resp_url) or any(
                    token in ctype
                    for token in ("video/", "application/vnd.apple.mpegurl", "application/dash+xml")
                ):
                    sniffed_urls.append(resp_url)
                if _is_manifest_response(resp_url, ctype) and callable(
                    getattr(response, "text", None)
                ):
                    with contextlib.suppress(RuntimeError):
                        manifest_tasks.append(
                            asyncio.create_task(_inspect_manifest_response(response))
                        )
                lowered_url = resp_url.lower()
                if not _is_static_asset_url(lowered_url) and any(
                    marker in lowered_url for marker in _DRM_SIGNAL_URL_MARKERS
                ):
                    drm_signals.append(resp_url)

            page.on("response", _on_response)

            async def _render_and_extract() -> dict[str, Any]:
                await page.goto(
                    norm.normalized_url,
                    wait_until="domcontentloaded",
                    timeout=self._timeout_seconds * 1000,
                )
                with contextlib.suppress(Exception):
                    await page.wait_for_load_state("networkidle", timeout=5000)

                dom_data: dict[str, Any] = await page.evaluate(
                    """() => {
                        const videos = [];
                        document.querySelectorAll('video').forEach((v) => {
                            const src = v.currentSrc || v.src || '';
                            const poster = v.poster || '';
                            const title = v.getAttribute('title')
                                || v.getAttribute('aria-label') || '';
                            const dur = Number.isFinite(v.duration)
                                ? Math.floor(v.duration) : null;
                            if (src) videos.push({ url: src, title, poster, duration: dur });
                            v.querySelectorAll('source').forEach((s) => {
                                if (s.src) {
                                    videos.push({ url: s.src, title, poster, duration: dur });
                                }
                            });
                        });
                        const qMeta = (prop) =>
                            document.querySelector(`meta[property="${prop}"]`)?.content || '';
                        const ogVideo = qMeta('og:video');
                        const ogTitle = qMeta('og:title') || document.title || '';
                        const ogImage = qMeta('og:image');
                        const bodyText = (document.body?.innerText || '').slice(0, 2000);
                        return { videos, ogVideo, ogTitle, ogImage, bodyText };
                    }"""
                )
                return dom_data

            dom = await asyncio.wait_for(_render_and_extract(), timeout=self._timeout_seconds)
            if manifest_tasks:
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(
                        asyncio.gather(*manifest_tasks, return_exceptions=True),
                        timeout=2.0,
                    )

        except TimeoutError as exc:
            raise MediaSaveoError(ErrorCode.JOB_TIMEOUT, "Browser discovery timed out.") from exc
        except MediaSaveoError:
            raise
        except Exception as exc:
            raise MediaSaveoError(
                ErrorCode.SOURCE_UNAVAILABLE,
                f"Browser discovery failed: {exc}",
            ) from exc
        finally:
            if page is not None:
                with contextlib.suppress(Exception):
                    await page.close()
            if context is not None:
                with contextlib.suppress(Exception):
                    await context.close()
            if browser is not None:
                with contextlib.suppress(Exception):
                    await browser.close()
            if pw is not None:
                with contextlib.suppress(Exception):
                    await pw.stop()

        body_text = str(dom.get("bodyText") or "")

        candidates: list[dict[str, Any]] = []
        for entry in dom.get("videos") or []:
            if isinstance(entry, dict) and entry.get("url"):
                candidates.append(entry)

        og_video = dom.get("ogVideo")
        if isinstance(og_video, str) and og_video.strip():
            candidates.append(
                {
                    "url": og_video.strip(),
                    "title": dom.get("ogTitle") or "Embedded Video",
                    "poster": dom.get("ogImage") or None,
                }
            )

        for sniffed in sniffed_urls:
            candidates.append(
                {
                    "url": sniffed,
                    "title": dom.get("ogTitle") or "Discovered Stream",
                    "poster": dom.get("ogImage") or None,
                }
            )

        # Deduplicate resolved URLs while validating each candidate against SSRF.
        seen_urls: set[str] = set()
        valid_items: list[MediaItem] = []
        total_discovered = 0

        for cand in candidates:
            resolved_url = urljoin(norm.normalized_url, str(cand["url"]).strip())
            if resolved_url in seen_urls or resolved_url.startswith("blob:"):
                continue
            try:
                await validate_url(
                    resolved_url,
                    allow_non_standard_ports=self._allow_non_standard_ports,
                )
            except SSRFError:
                continue

            seen_urls.add(resolved_url)
            total_discovered += 1
            if len(valid_items) >= max_items:
                continue

            ext = "mp4"
            lower_path = urlsplit(resolved_url).path.lower()
            if lower_path.endswith(".webm"):
                ext = "webm"

            fmt = MediaFormat(
                format_id="browser_auto",
                format_signature=f"browser_{ext}",
                label=f"Video ({ext.upper()})",
                ext=ext,
                output_kind=OutputKind.VIDEO_MP4,
                is_audio_only=False,
                needs_merge=False,
            )
            title_raw = str(cand.get("title") or dom.get("ogTitle") or f"Video {total_discovered}")
            valid_items.append(
                MediaItem(
                    item_index=len(valid_items),
                    title=title_raw[:512],
                    source_url=resolved_url,
                    webpage_url=norm.normalized_url,
                    thumbnail_url=str(cand["poster"]) if cand.get("poster") else None,
                    duration_seconds=cand.get("duration")
                    if isinstance(cand.get("duration"), int)
                    else None,
                    formats=[fmt],
                )
            )

        if _detect_drm_or_login(
            drm_signals,
            body_text,
            has_playable_media=bool(valid_items),
        ) or (not valid_items and auth_http_blocked):
            raise MediaSaveoError(
                ErrorCode.ACCESS_RESTRICTED,
                "Detected DRM protection or private login wall on webpage.",
            )

        if not valid_items:
            count_kind = DiscoveryCountKind.ZERO
        elif len(valid_items) == 1:
            count_kind = DiscoveryCountKind.SINGLE
        else:
            count_kind = DiscoveryCountKind.MULTIPLE

        return DiscoveryResult(
            provider_id=self.provider_id,
            normalized_url=norm.normalized_url,
            url_hash=norm.url_hash,
            count_kind=count_kind,
            items=valid_items,
            total_available_count=total_discovered,
            was_truncated=total_discovered > len(valid_items),
        )

    async def download(
        self,
        request: ProcessingRequest,
        workspace_dir: Path,
        *,
        progress_cb: ProgressCallback | None = None,
    ) -> Path:
        """Browser adapter is discovery-only; actual download is handled by yt-dlp/direct."""
        _ = (request, workspace_dir, progress_cb)
        raise MediaSaveoError(
            ErrorCode.SOURCE_UNSUPPORTED,
            "BrowserDiscoveryAdapter handles discovery only; download via yt-dlp or direct_media.",
        )
