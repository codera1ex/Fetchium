"""Controlled gallery-dl adapter for public photo posts and carousels/albums."""

import contextlib
import json
import time
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from core.contracts.media import (
    DiscoveryCountKind,
    DiscoveryResult,
    MediaFormat,
    MediaItem,
    OutputKind,
    ProcessingRequest,
)
from core.errors.taxonomy import ErrorCode, MediaSaveoError
from core.processing.ffmpeg_processor import default_subprocess_runner
from core.providers.base import BaseProviderAdapter, ProgressCallback
from core.providers.webpage_fallback import (
    DEFAULT_BROWSER_USER_AGENT,
    discover_webpage_fallback,
    expand_short_url_with_cache,
    is_instagram_url,
    is_pin_shortlink,
    is_pinterest_url,
    resolve_redirects_safely,
)
from core.security.cookies import resolve_operator_cookies_path
from core.security.ssrf import SSRFError, validate_url
from core.security.url_normalizer import normalize_url

RunnerFn = Callable[[list[str], int], Awaitable[tuple[int, bytes, bytes]]]


def _classify_gallery_error(stderr_text: str) -> MediaSaveoError:
    lowered = stderr_text.lower()
    if any(marker in lowered for marker in ("cloudflare", "anti-bot", "just a moment", "cf-ray")):
        return MediaSaveoError(
            ErrorCode.SOURCE_UNAVAILABLE,
            stderr_text,
            user_message=(
                "This website blocked automated extraction (Cloudflare / anti-bot challenge). "
                "Please try again later."
            ),
        )
    if any(
        marker in lowered
        for marker in (
            "login",
            "sign in",
            "private",
            "authentication",
            "cookies",
            "account is private",
        )
    ):
        return MediaSaveoError(
            ErrorCode.ACCESS_RESTRICTED,
            stderr_text,
            user_message=(
                "This media is private, paywalled, or requires account login, "
                "which is not supported."
            ),
        )
    if any(marker in lowered for marker in ("401 unauthorized", "403 forbidden")):
        return MediaSaveoError(
            ErrorCode.ACCESS_RESTRICTED,
            stderr_text,
            user_message="Access was denied by the upstream server (HTTP 403/401).",
        )
    if "unsupported" in lowered or "no suitable extractor" in lowered:
        return MediaSaveoError(ErrorCode.SOURCE_UNSUPPORTED, stderr_text)
    return MediaSaveoError(ErrorCode.SOURCE_UNAVAILABLE, stderr_text)


class GalleryDlAdapter(BaseProviderAdapter):
    """Extracts public photo posts and multi-image carousels via gallery-dl."""

    provider_id = "gallery_dl"

    def __init__(
        self,
        *,
        gallery_dl_bin: str = "gallery-dl",
        operator_cookies_path: Path | None = None,
        allow_non_standard_ports: bool = False,
        max_images_per_post: int = 20,
        timeout_seconds: int = 60,
        runner: RunnerFn | None = None,
    ) -> None:
        self._bin = gallery_dl_bin
        self._operator_cookies_path = operator_cookies_path
        self._allow_non_standard_ports = allow_non_standard_ports
        self._max_images = max_images_per_post
        self._timeout = timeout_seconds
        self._custom_runner = runner is not None
        self._runner = runner or default_subprocess_runner

    def can_handle(self, url: str) -> bool:
        return url.strip().lower().startswith(("http://", "https://"))

    def _build_cmd(self, url: str, *, primary_flag: str, range_end: int) -> list[str]:
        cmd = [
            self._bin,
            primary_flag,
            "--user-agent",
            DEFAULT_BROWSER_USER_AGENT,
            "--range",
            f"1-{range_end}",
        ]
        if is_pinterest_url(url):
            cmd.extend(["-o", "headers.Referer=https://www.pinterest.com/"])
        elif is_instagram_url(url):
            cmd.extend(["-o", "headers.Referer=https://www.instagram.com/"])
        cookies_file = resolve_operator_cookies_path(
            self._operator_cookies_path,
            require_valid_netscape=False,
        )
        if cookies_file is not None:
            cmd.extend(["--cookies", str(cookies_file)])
        cmd.extend(["--", url])
        return cmd

    def _build_base_cmd(self, url: str, *, range_end: int) -> list[str]:
        return self._build_cmd(url, primary_flag="--no-mtime", range_end=range_end)

    async def _try_webpage_fallback(self, url: str) -> DiscoveryResult | None:
        if not (is_pinterest_url(url) or is_instagram_url(url)):
            return None
        with contextlib.suppress(MediaSaveoError):
            fallback = await discover_webpage_fallback(
                url,
                allow_non_standard_ports=self._allow_non_standard_ports,
            )
            if fallback is not None and fallback.count_kind != DiscoveryCountKind.ZERO:
                return fallback
        return None

    async def discover(self, url: str, *, max_items: int = 20) -> DiscoveryResult:
        cap = min(max_items, self._max_images)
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

        target_url = norm.normalized_url
        redirect_ms = 0.0
        if is_pin_shortlink(target_url):
            t_redir = time.perf_counter()
            target_url, redirect_cache_hit = await expand_short_url_with_cache(
                target_url,
                allow_non_standard_ports=self._allow_non_standard_ports,
            )
            redirect_ms = (
                0.0 if redirect_cache_hit else round((time.perf_counter() - t_redir) * 1000.0, 2)
            )
        if not self._custom_runner:
            try:
                resolved_page = await resolve_redirects_safely(
                    target_url,
                    allow_non_standard_ports=self._allow_non_standard_ports,
                    read_html=False,
                )
                target_url = resolved_page.final_url
            except SSRFError as exc:
                raise MediaSaveoError(ErrorCode.UNSAFE_DESTINATION, str(exc)) from exc
            except MediaSaveoError as exc:
                if exc.code == ErrorCode.UNSAFE_DESTINATION:
                    raise
            except Exception:
                # Upstream site may reject httpx HEAD/GET headers while gallery-dl succeeds.
                pass

        cmd = self._build_cmd(target_url, primary_flag="--dump-json", range_end=cap + 1)
        t_extract = time.perf_counter()

        try:
            returncode, stdout, stderr = await self._runner(cmd, self._timeout)
        except OSError as exc:
            fallback = await self._try_webpage_fallback(target_url)
            if fallback is not None:
                fb_ms = round((time.perf_counter() - t_extract) * 1000.0, 2)
                return fallback.model_copy(update={"redirect_ms": redirect_ms, "extract_ms": fb_ms})
            raise MediaSaveoError(ErrorCode.SOURCE_UNAVAILABLE, str(exc)) from exc

        if returncode != 0:
            classified = _classify_gallery_error(stderr.decode("utf-8", errors="replace"))
            if classified.code in {
                ErrorCode.ACCESS_RESTRICTED,
                ErrorCode.SOURCE_UNSUPPORTED,
                ErrorCode.SOURCE_UNAVAILABLE,
            }:
                fallback = await self._try_webpage_fallback(target_url)
                if fallback is not None:
                    fb_ms = round((time.perf_counter() - t_extract) * 1000.0, 2)
                    return fallback.model_copy(
                        update={"redirect_ms": redirect_ms, "extract_ms": fb_ms}
                    )
            raise classified

        image_urls: list[str] = []
        title = "Photo Post"
        try:
            parsed: Any = json.loads(stdout.decode("utf-8"))
        except ValueError:
            parsed = []

        if isinstance(parsed, list):
            for entry in parsed:
                # gallery-dl --dump-json emits tuples [type_code, url_or_meta, ...]
                if isinstance(entry, list) and len(entry) >= 2 and entry[0] == 3:
                    media_url = str(entry[1])
                    if media_url.startswith(("http://", "https://")):
                        try:
                            await validate_url(
                                media_url,
                                allow_non_standard_ports=self._allow_non_standard_ports,
                            )
                        except SSRFError as exc:
                            raise MediaSaveoError(ErrorCode.UNSAFE_DESTINATION, str(exc)) from exc
                        image_urls.append(media_url)
                    elif "://" in media_url:
                        raise MediaSaveoError(
                            ErrorCode.UNSAFE_DESTINATION,
                            f"Blocked unsafe media URL scheme from extractor: {media_url[:64]}",
                        )
                    if len(entry) >= 3 and isinstance(entry[2], dict):
                        meta_title = entry[2].get("title") or entry[2].get("description")
                        if isinstance(meta_title, str) and meta_title.strip():
                            title = meta_title.strip()[:200]

        if not image_urls:
            fallback = await self._try_webpage_fallback(target_url)
            if fallback is not None:
                fb_ms = round((time.perf_counter() - t_extract) * 1000.0, 2)
                return fallback.model_copy(update={"redirect_ms": redirect_ms, "extract_ms": fb_ms})
            extract_ms = round((time.perf_counter() - t_extract) * 1000.0, 2)
            return DiscoveryResult(
                provider_id=self.provider_id,
                normalized_url=norm.normalized_url,
                url_hash=norm.url_hash,
                count_kind=DiscoveryCountKind.ZERO,
                items=[],
                total_available_count=0,
                redirect_ms=redirect_ms,
                extract_ms=extract_ms,
            )

        extract_ms = round((time.perf_counter() - t_extract) * 1000.0, 2)
        was_truncated = len(image_urls) > cap
        capped_urls = image_urls[:cap]
        is_album = len(capped_urls) > 1
        out_kind = OutputKind.ALBUM if is_album else OutputKind.IMAGE
        label = f"Photo Album ({len(capped_urls)} images)" if is_album else "Photo (JPG/PNG)"
        sig = f"album_{len(capped_urls)}" if is_album else "image_best"

        fmt = MediaFormat(
            format_id="gallery_best",
            format_signature=sig,
            label=label,
            ext="jpg",
            output_kind=out_kind,
            is_audio_only=False,
            needs_merge=False,
        )
        item = MediaItem(
            item_index=0,
            title=title,
            source_url=norm.normalized_url,
            webpage_url=norm.normalized_url,
            thumbnail_url=capped_urls[0],
            formats=[fmt],
        )
        return DiscoveryResult(
            provider_id=self.provider_id,
            normalized_url=norm.normalized_url,
            url_hash=norm.url_hash,
            count_kind=DiscoveryCountKind.SINGLE,
            items=[item],
            total_available_count=len(image_urls),
            was_truncated=was_truncated,
            redirect_ms=redirect_ms,
            extract_ms=extract_ms,
        )

    async def download(
        self,
        request: ProcessingRequest,
        workspace_dir: Path,
        *,
        progress_cb: ProgressCallback | None = None,
    ) -> Path:
        _ = progress_cb
        try:
            await validate_url(
                request.source_url,
                allow_non_standard_ports=self._allow_non_standard_ports,
            )
            dl_target = request.source_url
            if not self._custom_runner:
                try:
                    resolved_page = await resolve_redirects_safely(
                        dl_target,
                        allow_non_standard_ports=self._allow_non_standard_ports,
                        read_html=False,
                    )
                    dl_target = resolved_page.final_url
                except SSRFError:
                    raise
                except MediaSaveoError as exc:
                    if exc.code == ErrorCode.UNSAFE_DESTINATION:
                        raise
                except Exception:
                    pass
        except SSRFError as exc:
            raise MediaSaveoError(ErrorCode.UNSAFE_DESTINATION, str(exc)) from exc

        cmd = self._build_base_cmd(dl_target, range_end=self._max_images)
        cmd[1:1] = ["-D", str(workspace_dir)]

        returncode, _stdout, stderr = await self._runner(cmd, self._timeout)
        if returncode != 0:
            raise _classify_gallery_error(stderr.decode("utf-8", errors="replace"))

        files = sorted(p for p in workspace_dir.rglob("*") if p.is_file())
        if not files:
            raise MediaSaveoError(ErrorCode.NO_MEDIA_FOUND, "No images were downloaded.")
        return files[0]
