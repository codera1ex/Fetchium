"""SSRF-hardened direct HTTP/HTTPS media file adapter."""

import time
from pathlib import Path
from urllib.parse import urlsplit

import httpx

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
from core.providers.webpage_fallback import build_request_headers, get_shared_http_client
from core.security.ssrf import (
    SSRFError,
    ValidatedTarget,
    validate_redirect_hop,
    validate_url,
    verify_pinned_ip,
)
from core.security.url_normalizer import normalize_url

_DIRECT_MEDIA_EXTENSIONS: dict[str, tuple[OutputKind, bool]] = {
    ".mp4": (OutputKind.VIDEO_MP4, False),
    ".m4v": (OutputKind.VIDEO_MP4, False),
    ".mov": (OutputKind.VIDEO_MP4, False),
    ".webm": (OutputKind.VIDEO_MP4, False),
    ".mkv": (OutputKind.VIDEO_MP4, False),
    ".mp3": (OutputKind.AUDIO_MP3, True),
    ".m4a": (OutputKind.AUDIO_M4A, True),
    ".ogg": (OutputKind.VOICE_OPUS, True),
    ".opus": (OutputKind.VOICE_OPUS, True),
    ".jpg": (OutputKind.IMAGE, False),
    ".jpeg": (OutputKind.IMAGE, False),
    ".png": (OutputKind.IMAGE, False),
    ".webp": (OutputKind.IMAGE, False),
}

_IMAGE_MIME_TO_EXT: dict[str, str] = {
    "image/jpeg": ".jpg",
    "image/jpg": ".jpg",
    "image/png": ".png",
    "image/webp": ".webp",
}


def _extract_extension(url: str) -> str:
    path = urlsplit(url).path.lower()
    for ext in _DIRECT_MEDIA_EXTENSIONS:
        if path.endswith(ext):
            return ext
    return ""


class DirectMediaAdapter(BaseProviderAdapter):
    """Handles direct HTTP/HTTPS media links with hop-by-hop SSRF validation."""

    provider_id = "direct_media"

    def __init__(
        self,
        *,
        allow_non_standard_ports: bool = False,
        max_redirect_hops: int = 5,
        max_file_size_bytes: int = 2_097_152_000,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._allow_non_standard_ports = allow_non_standard_ports
        self._max_redirect_hops = max_redirect_hops
        self._max_file_size_bytes = max_file_size_bytes
        self._http_client = http_client

    def can_handle(self, url: str) -> bool:
        return bool(_extract_extension(url))

    async def _resolve_safe_head(
        self,
        client: httpx.AsyncClient,
        url: str,
    ) -> tuple[ValidatedTarget, httpx.Response]:
        target = await validate_url(
            url,
            allow_non_standard_ports=self._allow_non_standard_ports,
        )
        current_url = target.url
        for hop in range(1, self._max_redirect_hops + 2):
            await verify_pinned_ip(target)
            response = await client.head(
                current_url,
                headers=build_request_headers(current_url),
                follow_redirects=False,
            )
            if response.is_redirect and "location" in response.headers:
                target = await validate_redirect_hop(
                    response.headers["location"],
                    current_url,
                    hop_count=hop,
                    max_hops=self._max_redirect_hops,
                    allow_non_standard_ports=self._allow_non_standard_ports,
                )
                current_url = target.url
                continue
            return target, response

        raise SSRFError("TOO_MANY_REDIRECTS", "Exceeded maximum redirect hops.")

    async def discover(self, url: str, *, max_items: int = 25) -> DiscoveryResult:
        _ = max_items
        t_redir = time.perf_counter()
        try:
            norm = normalize_url(url)
            client = self._http_client or get_shared_http_client()
            target, response = await self._resolve_safe_head(client, norm.normalized_url)
        except SSRFError as exc:
            code = (
                ErrorCode.INVALID_URL
                if exc.reason_code in {"INVALID_URL", "INVALID_SCHEME"}
                else ErrorCode.UNSAFE_DESTINATION
            )
            raise MediaSaveoError(code, str(exc)) from exc
        except ValueError as exc:
            raise MediaSaveoError(ErrorCode.INVALID_URL, str(exc)) from exc
        except httpx.HTTPError as exc:
            raise MediaSaveoError(ErrorCode.SOURCE_UNAVAILABLE, str(exc)) from exc
        head_ms = round((time.perf_counter() - t_redir) * 1000.0, 2)
        redirect_ms = head_ms if response.history else 0.0
        extract_ms = head_ms

        if response.status_code >= 400:
            raise MediaSaveoError(
                ErrorCode.SOURCE_UNAVAILABLE,
                f"Upstream returned HTTP {response.status_code}.",
            )

        content_length_raw = response.headers.get("content-length")
        content_length = int(content_length_raw) if content_length_raw else None
        if content_length is not None and content_length > self._max_file_size_bytes:
            raise MediaSaveoError(ErrorCode.FILE_TOO_LARGE, "Remote media exceeds 2 GB limit.")

        ext = _extract_extension(target.url)
        if not ext:
            ctype = response.headers.get("content-type", "").split(";")[0].strip().lower()
            ext = _IMAGE_MIME_TO_EXT.get(ctype, ".mp4")
        output_kind, is_audio = _DIRECT_MEDIA_EXTENSIONS.get(ext, (OutputKind.VIDEO_MP4, False))
        filename = Path(urlsplit(target.url).path).name or f"media{ext}"

        fmt = MediaFormat(
            format_id="direct",
            format_signature=f"direct_{ext.lstrip('.')}",
            label=f"Direct {ext.lstrip('.').upper()}",
            ext=ext.lstrip("."),
            output_kind=output_kind,
            filesize_bytes=content_length,
            is_audio_only=is_audio,
            needs_merge=False,
        )
        item = MediaItem(
            item_index=0,
            title=filename[:512],
            source_url=target.url,
            webpage_url=norm.normalized_url,
            formats=[fmt],
        )
        return DiscoveryResult(
            provider_id=self.provider_id,
            normalized_url=norm.normalized_url,
            url_hash=norm.url_hash,
            count_kind=DiscoveryCountKind.SINGLE,
            items=[item],
            total_available_count=1,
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
        try:
            target = await validate_url(
                request.source_url,
                allow_non_standard_ports=self._allow_non_standard_ports,
            )
            await verify_pinned_ip(target)
        except SSRFError as exc:
            raise MediaSaveoError(ErrorCode.UNSAFE_DESTINATION, str(exc)) from exc

        ext = request.selected_format.ext or "mp4"
        dest_path = workspace_dir / f"direct_media.{ext}"

        async def _stream_to_file(client: httpx.AsyncClient) -> None:
            nonlocal target
            current_url = target.url
            for hop in range(1, self._max_redirect_hops + 2):
                await verify_pinned_ip(target)
                headers = build_request_headers(current_url)
                async with client.stream(
                    "GET", current_url, headers=headers, follow_redirects=False
                ) as resp:
                    if resp.is_redirect and "location" in resp.headers:
                        try:
                            target = await validate_redirect_hop(
                                resp.headers["location"],
                                current_url,
                                hop_count=hop,
                                max_hops=self._max_redirect_hops,
                                allow_non_standard_ports=self._allow_non_standard_ports,
                            )
                        except SSRFError as exc:
                            raise MediaSaveoError(ErrorCode.UNSAFE_DESTINATION, str(exc)) from exc
                        current_url = target.url
                        continue
                    if resp.status_code >= 400:
                        raise MediaSaveoError(
                            ErrorCode.SOURCE_UNAVAILABLE,
                            f"Download failed with HTTP {resp.status_code}.",
                        )
                    total_raw = resp.headers.get("content-length")
                    total_bytes = int(total_raw) if total_raw else None
                    if total_bytes is not None and total_bytes > request.max_file_size_bytes:
                        raise MediaSaveoError(
                            ErrorCode.FILE_TOO_LARGE, "Remote media exceeds max size."
                        )

                    bytes_written = 0
                    with dest_path.open("wb") as handle:
                        async for chunk in resp.aiter_bytes(chunk_size=65_536):
                            bytes_written += len(chunk)
                            if bytes_written > request.max_file_size_bytes:
                                raise MediaSaveoError(
                                    ErrorCode.FILE_TOO_LARGE,
                                    "Streamed media exceeded maximum file size.",
                                )
                            handle.write(chunk)
                            if progress_cb is not None:
                                await progress_cb(bytes_written, total_bytes)
                    return

            raise MediaSaveoError(ErrorCode.UNSAFE_DESTINATION, "Exceeded maximum redirect hops.")

        try:
            client = self._http_client or get_shared_http_client()
            await _stream_to_file(client)
        except httpx.HTTPError as exc:
            raise MediaSaveoError(ErrorCode.SOURCE_UNAVAILABLE, str(exc)) from exc

        if not dest_path.exists() or dest_path.stat().st_size == 0:
            raise MediaSaveoError(ErrorCode.PROCESSING_FAILED, "Downloaded file is empty.")

        return dest_path
