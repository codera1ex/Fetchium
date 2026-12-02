"""Async, SSRF-hardened TeraBox share discovery and download provider."""

import contextlib
import json
import os
import re
import time
from collections.abc import Iterable
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urljoin, urlsplit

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
from core.logging import get_logger
from core.processing.workspace import sanitize_filename
from core.providers.base import BaseProviderAdapter, ProgressCallback
from core.providers.webpage_fallback import DEFAULT_BROWSER_USER_AGENT
from core.security.ssrf import (
    SSRFError,
    ValidatedTarget,
    validate_redirect_hop,
    validate_url,
    verify_pinned_ip,
)
from core.security.url_normalizer import normalize_url

logger = get_logger("core.providers.terabox")

_TERABOX_DOMAINS: frozenset[str] = frozenset(
    {
        "terabox.com",
        "1024terabox.com",
        "1024tera.com",
        "teraboxapp.com",
        "teraboxlink.com",
        "terasharelink.com",
        "teraboxshare.com",
        "teraboxurl.com",
        "mirrobox.com",
        "nephobox.com",
        "freeterabox.com",
        "4funbox.com",
        "4funbox.co",
        "momerybox.com",
        "tibibox.com",
        "terabox.app",
        "terabox.fun",
        "dubox.com",
        "gibox.com",
    }
)

_TERABOX_CDN_KEYWORDS = ("terabox", "1024tera", "baidupcs", "dubox")

_SURL_PATH_RE = re.compile(
    r"^/(?:wap/share/)?(?:s|sharing)/(?:link/)?([A-Za-z0-9_-]{4,128})(?:/|$)",
    re.IGNORECASE,
)
_JS_TOKEN_PATTERNS = (
    re.compile(r"fn%28%22([A-F0-9]{16,128})%22%29", re.IGNORECASE),
    re.compile(r'["\']jsToken["\']\s*[:=]\s*["\']([A-Za-z0-9_-]{16,128})["\']'),
)
_YUNDATA_RE = re.compile(r"window\.yunData\s*=\s*(\{.*?\});", re.DOTALL)

_VIDEO_EXTS = frozenset({"mp4", "mkv", "mov", "webm", "avi", "m4v", "flv", "ts"})
_IMAGE_EXTS = frozenset({"jpg", "jpeg", "png", "webp", "gif", "bmp"})
_AUDIO_M4A_EXTS = frozenset({"m4a", "aac", "flac", "wav"})
_AUDIO_OPUS_EXTS = frozenset({"ogg", "opus"})

_ACCESS_RESTRICTED_ERRNOS = frozenset({-1, -6, -9, 105, 400141, 4000020})
_EXPIRED_OR_INVALID_ERRNOS = frozenset({-2, -3, -7, 110, 112, 115, 116, 117, 118, 121, 9019, 31024})
_HTML_PREFIXES = (b"<!doctype", b"<html", b"<head", b"<script", b"<body")

_TOUCH_INTERVAL_SECONDS = 30.0


def _clean_optional_value(raw_value: str | None) -> str | None:
    if not raw_value:
        return None
    cleaned = raw_value.strip()
    if len(cleaned) >= 2 and cleaned[0] == cleaned[-1] and cleaned[0] in {"'", '"'}:
        cleaned = cleaned[1:-1].strip()
    return cleaned or None


def _host_matches_domain(host: str, domains: Iterable[str]) -> bool:
    clean = host.strip().lower().rstrip(".")
    if not clean:
        return False
    return any(clean == dom or clean.endswith(f".{dom}") for dom in domains)


def is_terabox_url(url: str | None) -> bool:
    """Return True only when url points to a recognized TeraBox or official mirror domain."""
    if not url or not isinstance(url, str):
        return False
    cleaned = url.strip()
    if not cleaned:
        return False
    parts = urlsplit(cleaned)
    if parts.scheme.lower() not in {"http", "https"}:
        return False
    return _host_matches_domain(parts.hostname or "", _TERABOX_DOMAINS)


def _is_terabox_or_cdn_host(url: str) -> bool:
    host = (urlsplit(url).hostname or "").strip().lower().rstrip(".")
    if _host_matches_domain(host, _TERABOX_DOMAINS):
        return True
    return any(keyword in host for keyword in _TERABOX_CDN_KEYWORDS)


def extract_terabox_surl(url: str) -> str | None:
    """Extract the TeraBox short share key (`surl` / `/s/<id>`) from a TeraBox URL."""
    parts = urlsplit(url.strip())
    query = parse_qs(parts.query)
    for key in ("surl", "shorturl"):
        vals = query.get(key)
        if vals:
            candidate = vals[0].strip()
            if candidate:
                return candidate
    match = _SURL_PATH_RE.match(parts.path or "")
    if match:
        return match.group(1)
    return None


def normalize_terabox_url(url: str) -> str:
    """Normalize a TeraBox URL while preserving share `surl` or `/s/<id>` identifiers."""
    return normalize_url(url).normalized_url


def _format_human_size(num_bytes: int | None) -> str:
    if num_bytes is None or num_bytes <= 0:
        return "~?"
    mb = num_bytes / (1024 * 1024)
    if mb >= 1024:
        return f"~{mb / 1024:.2f} GB"
    if mb >= 1:
        return f"~{mb:.1f} MB"
    return f"~{max(1, num_bytes // 1024)} KB"


def _infer_output_spec(filename: str) -> tuple[OutputKind, bool, str, str]:
    suffix = Path(filename).suffix.lstrip(".").lower()
    if suffix in _VIDEO_EXTS:
        return OutputKind.VIDEO_MP4, False, suffix, "mp4_720p"
    if suffix == "mp3":
        return OutputKind.AUDIO_MP3, True, "mp3", "mp3_audio"
    if suffix in _AUDIO_M4A_EXTS:
        return OutputKind.AUDIO_M4A, True, "m4a", "m4a_audio"
    if suffix in _AUDIO_OPUS_EXTS:
        return OutputKind.VOICE_OPUS, True, "ogg", "voice_opus"
    if suffix in _IMAGE_EXTS:
        return OutputKind.IMAGE, False, suffix, "terabox_image"
    return OutputKind.DOCUMENT, False, (suffix or "bin"), "terabox_document"


def _map_terabox_errno(errno: int, errmsg: str = "") -> MediaSaveoError:
    msg_lower = errmsg.lower()
    if errno in _ACCESS_RESTRICTED_ERRNOS or any(
        tok in msg_lower for tok in ("password", "passcode", "need pass", "captcha", "login")
    ):
        return MediaSaveoError(
            ErrorCode.ACCESS_RESTRICTED,
            f"TeraBox share restricted (errno={errno}): {errmsg or 'access denied'}",
            user_message=(
                "This TeraBox link is password-protected, private, or requires verification."
            ),
        )
    if errno in _EXPIRED_OR_INVALID_ERRNOS or any(
        tok in msg_lower for tok in ("expired", "not exist", "deleted", "invalid", "cancel")
    ):
        return MediaSaveoError(
            ErrorCode.SOURCE_UNAVAILABLE,
            f"TeraBox link invalid or expired (errno={errno}): {errmsg or 'not found'}",
            user_message="This TeraBox link is invalid, expired, or has been removed.",
        )
    return MediaSaveoError(
        ErrorCode.FORMAT_UNAVAILABLE,
        f"TeraBox extraction failed (errno={errno}): {errmsg or 'unavailable'}",
        user_message="Unable to extract downloadable files from this TeraBox link right now.",
    )


def _extract_js_token(html_text: str) -> str | None:
    for pattern in _JS_TOKEN_PATTERNS:
        match = pattern.search(html_text)
        if match:
            return match.group(1)
    return None


def _extract_embedded_yundata(html_text: str) -> dict[str, Any] | None:
    match = _YUNDATA_RE.search(html_text)
    if not match:
        return None
    try:
        parsed = json.loads(match.group(1))
        return parsed if isinstance(parsed, dict) else None
    except ValueError:
        return None


def _detect_html_block_error(html_text: str) -> MediaSaveoError | None:
    lowered = html_text.lower()
    if any(
        tok in lowered
        for tok in (
            "please enter the extraction code",
            "enter extraction code",
            "share_pwd",
            "needpass",
            "verifycode",
        )
    ):
        return MediaSaveoError(
            ErrorCode.ACCESS_RESTRICTED,
            "TeraBox share requires an extraction password or verification.",
            user_message=(
                "This TeraBox link is password-protected or requires verification, which is not "
                "supported."
            ),
        )
    if any(
        tok in lowered
        for tok in (
            "share link has expired",
            "link has been cancelled",
            "file does not exist",
            "the link you visited has expired",
        )
    ):
        return MediaSaveoError(
            ErrorCode.SOURCE_UNAVAILABLE,
            "TeraBox share link expired or does not exist.",
            user_message="This TeraBox link is invalid, expired, or has been removed.",
        )
    return None


class TeraboxProvider(BaseProviderAdapter):
    """Async TeraBox share resolver and SSRF-hardened file downloader."""

    provider_id = "terabox"

    def __init__(
        self,
        *,
        operator_terabox_cookie: str | None = None,
        operator_terabox_proxy_url: str | None = None,
        allow_non_standard_ports: bool = False,
        max_redirect_hops: int = 5,
        max_file_size_bytes: int = 2_097_152_000,
        request_timeout_seconds: float = 20.0,
        download_timeout_seconds: int = 900,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._operator_terabox_cookie = _clean_optional_value(operator_terabox_cookie)
        self._operator_terabox_proxy_url = _clean_optional_value(operator_terabox_proxy_url)
        self._allow_non_standard_ports = allow_non_standard_ports
        self._max_redirect_hops = max_redirect_hops
        self._max_file_size_bytes = max_file_size_bytes
        self._request_timeout_seconds = request_timeout_seconds
        self._download_timeout_seconds = download_timeout_seconds
        self._http_client = http_client

    def can_handle(self, url: str) -> bool:
        return is_terabox_url(url)

    def _build_headers(self, target_url: str, *, referer: str | None = None) -> dict[str, str]:
        headers = {
            "User-Agent": DEFAULT_BROWSER_USER_AGENT,
            "Accept": "application/json, text/html;q=0.9, */*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9",
        }
        if referer:
            headers["Referer"] = referer
        if self._operator_terabox_cookie and _is_terabox_or_cdn_host(target_url):
            headers["Cookie"] = self._operator_terabox_cookie
        return headers

    def _create_managed_client(self, *, timeout_seconds: float) -> httpx.AsyncClient:
        kwargs: dict[str, Any] = {
            "timeout": httpx.Timeout(
                connect=10.0,
                read=timeout_seconds,
                write=15.0,
                pool=10.0,
            ),
            "follow_redirects": False,
        }
        if self._operator_terabox_proxy_url:
            kwargs["proxy"] = self._operator_terabox_proxy_url
        return httpx.AsyncClient(**kwargs)

    async def _request_with_redirects(
        self,
        client: httpx.AsyncClient,
        method: str,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        referer: str | None = None,
    ) -> tuple[ValidatedTarget, httpx.Response]:
        target = await validate_url(
            url,
            allow_non_standard_ports=self._allow_non_standard_ports,
        )
        current_url = target.url
        current_params = params
        for hop in range(1, self._max_redirect_hops + 2):
            await verify_pinned_ip(target)
            response = await client.request(
                method,
                current_url,
                params=current_params,
                headers=self._build_headers(current_url, referer=referer),
                follow_redirects=False,
            )
            if response.is_redirect and "location" in response.headers:
                next_raw = urljoin(current_url, response.headers["location"])
                target = await validate_redirect_hop(
                    next_raw,
                    current_url,
                    hop_count=hop,
                    max_hops=self._max_redirect_hops,
                    allow_non_standard_ports=self._allow_non_standard_ports,
                )
                current_url = target.url
                current_params = None
                continue
            return target, response
        raise SSRFError("TOO_MANY_REDIRECTS", "Exceeded maximum redirect hops.")

    def _shorturl_candidates(self, url: str) -> list[str]:
        surl = extract_terabox_surl(url)
        if not surl:
            return []
        if surl.startswith("1") and len(surl) > 1:
            return [surl, surl[1:]]
        return [f"1{surl}", surl]

    async def _fetch_share_info(
        self,
        client: httpx.AsyncClient,
        share_url: str,
        *,
        max_items: int,
    ) -> tuple[str, list[dict[str, Any]], dict[str, Any]]:
        parts = urlsplit(share_url)
        base_origin = f"{parts.scheme}://{parts.netloc}"
        js_token: str | None = None
        embedded: dict[str, Any] | None = None

        # Step 1: Fetch share page HTML for jsToken / embedded yunData / early block signals
        with contextlib.suppress(httpx.HTTPError, SSRFError):
            final_page, page_resp = await self._request_with_redirects(
                client,
                "GET",
                share_url,
            )
            parts = urlsplit(final_page.url)
            base_origin = f"{parts.scheme}://{parts.netloc}"
            share_url = final_page.url
            if page_resp.status_code in {401, 403}:
                raise MediaSaveoError(
                    ErrorCode.ACCESS_RESTRICTED,
                    f"TeraBox share page returned HTTP {page_resp.status_code}.",
                    user_message=(
                        "TeraBox denied access to this share link (login or cookie required)."
                    ),
                )
            if page_resp.status_code in {404, 410}:
                raise MediaSaveoError(
                    ErrorCode.SOURCE_UNAVAILABLE,
                    f"TeraBox share page returned HTTP {page_resp.status_code}.",
                    user_message="This TeraBox link is invalid, expired, or has been removed.",
                )
            html_text = page_resp.text
            block_err = _detect_html_block_error(html_text)
            if block_err is not None:
                raise block_err
            js_token = _extract_js_token(html_text)
            embedded = _extract_embedded_yundata(html_text)

        candidates = self._shorturl_candidates(share_url)
        if not candidates and isinstance(embedded, dict) and embedded.get("shorturl"):
            candidates = [str(embedded["shorturl"])]
        if not candidates:
            raise MediaSaveoError(
                ErrorCode.INVALID_URL,
                "Could not extract TeraBox share identifier (surl) from URL.",
                user_message="Please provide a valid TeraBox share link containing a share code.",
            )

        payload: dict[str, Any] | None = None
        used_shorturl = candidates[0]
        api_url = f"{base_origin}/api/shorturlinfo"
        for short_cand in candidates:
            api_params: dict[str, Any] = {
                "app_id": "250528",
                "web": "1",
                "channel": "dubox",
                "clienttype": "0",
                "shorturl": short_cand,
                "root": "1",
            }
            if js_token:
                api_params["jsToken"] = js_token
            _, api_resp = await self._request_with_redirects(
                client,
                "GET",
                api_url,
                params=api_params,
                referer=share_url,
            )
            if api_resp.status_code in {401, 403}:
                raise MediaSaveoError(
                    ErrorCode.ACCESS_RESTRICTED,
                    f"TeraBox API returned HTTP {api_resp.status_code}.",
                    user_message="TeraBox denied access to this link.",
                )
            if api_resp.status_code >= 400:
                raise MediaSaveoError(
                    ErrorCode.SOURCE_UNAVAILABLE,
                    f"TeraBox API returned HTTP {api_resp.status_code}.",
                )
            try:
                data = api_resp.json()
            except ValueError:
                continue
            if not isinstance(data, dict):
                continue
            errno = int(data.get("errno") or 0)
            if errno == 0:
                payload = data
                used_shorturl = short_cand
                break
            # Retry alternate shorturl form (1<surl> vs <surl>) on parameter errors only
            if short_cand != candidates[-1] and errno in {2, -7, -9}:
                payload = data
                continue
            raise _map_terabox_errno(errno, str(data.get("errmsg") or ""))

        if payload is None:
            if isinstance(embedded, dict) and embedded.get("file_list"):
                payload = {
                    "errno": 0,
                    "title": embedded.get("title") or "",
                    "shareid": embedded.get("shareid"),
                    "uk": embedded.get("uk"),
                    "sign": embedded.get("sign"),
                    "timestamp": embedded.get("timestamp"),
                    "list": embedded.get("file_list"),
                }
            else:
                raise MediaSaveoError(
                    ErrorCode.FORMAT_UNAVAILABLE,
                    "TeraBox returned an unrecognized share metadata response.",
                    user_message="Unable to parse file metadata from this TeraBox link.",
                )

        if int(payload.get("errno") or 0) != 0:
            raise _map_terabox_errno(
                int(payload.get("errno") or -1),
                str(payload.get("errmsg") or ""),
            )

        raw_list = payload.get("list")
        entries: list[dict[str, Any]] = (
            [item for item in raw_list if isinstance(item, dict)]
            if isinstance(raw_list, list)
            else []
        )

        files: list[dict[str, Any]] = []
        pending_dirs: list[tuple[str, int]] = []
        for entry in entries:
            if int(entry.get("isdir") or 0) == 1 and entry.get("path"):
                pending_dirs.append((str(entry["path"]), 1))
            else:
                files.append(entry)

        list_url = f"{base_origin}/share/list"
        while pending_dirs and len(files) < max_items:
            dir_path, depth = pending_dirs.pop(0)
            list_params: dict[str, Any] = {
                "app_id": "250528",
                "web": "1",
                "channel": "dubox",
                "clienttype": "0",
                "shorturl": used_shorturl,
                "root": "0",
                "dir": dir_path,
                "page": "1",
                "num": str(max_items),
            }
            if payload.get("shareid"):
                list_params["shareid"] = str(payload["shareid"])
            if payload.get("uk"):
                list_params["uk"] = str(payload["uk"])
            if js_token:
                list_params["jsToken"] = js_token

            _, list_resp = await self._request_with_redirects(
                client,
                "GET",
                list_url,
                params=list_params,
                referer=share_url,
            )
            if list_resp.status_code >= 400:
                continue
            try:
                list_data = list_resp.json()
            except ValueError:
                continue
            if not isinstance(list_data, dict) or int(list_data.get("errno") or 0) != 0:
                continue
            sub_entries = list_data.get("list")
            if not isinstance(sub_entries, list):
                continue
            for sub in sub_entries:
                if not isinstance(sub, dict):
                    continue
                if int(sub.get("isdir") or 0) == 1 and sub.get("path") and depth < 3:
                    pending_dirs.append((str(sub["path"]), depth + 1))
                elif int(sub.get("isdir") or 0) == 0:
                    files.append(sub)
                if len(files) >= max_items:
                    break

        files = [f for f in files if int(f.get("isdir") or 0) == 0][:max_items]
        if js_token:
            payload["_js_token"] = js_token
        payload["_base_origin"] = base_origin
        payload["_share_url"] = share_url
        return share_url, files, payload

    async def _resolve_dlink_for_entry(
        self,
        client: httpx.AsyncClient,
        entry: dict[str, Any],
        payload: dict[str, Any],
    ) -> str | None:
        raw_dlink = entry.get("dlink")
        if isinstance(raw_dlink, str) and raw_dlink.strip().startswith(("http://", "https://")):
            return raw_dlink.strip()

        fs_id = entry.get("fs_id")
        sign = payload.get("sign")
        timestamp = payload.get("timestamp")
        shareid = payload.get("shareid")
        uk = payload.get("uk")
        base_origin = str(payload.get("_base_origin") or "https://www.terabox.com")
        share_url = str(payload.get("_share_url") or base_origin)
        if not (fs_id and sign and timestamp and shareid and uk):
            return None

        dl_params: dict[str, Any] = {
            "app_id": "250528",
            "web": "1",
            "channel": "dubox",
            "clienttype": "0",
            "primaryid": str(shareid),
            "uk": str(uk),
            "sign": str(sign),
            "timestamp": str(timestamp),
            "fid_list": f"[{fs_id}]",
        }
        if payload.get("_js_token"):
            dl_params["jsToken"] = str(payload["_js_token"])

        _, dl_resp = await self._request_with_redirects(
            client,
            "GET",
            f"{base_origin}/share/download",
            params=dl_params,
            referer=share_url,
        )
        if dl_resp.status_code >= 400:
            return None
        try:
            dl_json = dl_resp.json()
        except ValueError:
            return None
        if not isinstance(dl_json, dict) or int(dl_json.get("errno") or 0) != 0:
            return None

        dlink_val = dl_json.get("dlink")
        if isinstance(dlink_val, str) and dlink_val.strip().startswith(("http://", "https://")):
            return dlink_val.strip()
        dl_list = dl_json.get("list")
        if isinstance(dl_list, list):
            for item in dl_list:
                if isinstance(item, dict):
                    cand = item.get("dlink")
                    if isinstance(cand, str) and cand.strip().startswith(("http://", "https://")):
                        return cand.strip()
        return None

    async def discover(self, url: str, *, max_items: int = 25) -> DiscoveryResult:
        t_start = time.perf_counter()
        if not is_terabox_url(url):
            raise MediaSaveoError(
                ErrorCode.SOURCE_UNSUPPORTED,
                "URL does not match a recognized TeraBox share domain.",
            )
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

        async def _run_discover(client: httpx.AsyncClient) -> DiscoveryResult:
            t_ext = time.perf_counter()
            resolved_share_url, entries, payload = await self._fetch_share_info(
                client,
                norm.normalized_url,
                max_items=max_items,
            )
            if not entries:
                raise MediaSaveoError(
                    ErrorCode.NO_MEDIA_FOUND,
                    "No downloadable files found in this TeraBox share.",
                    user_message="No downloadable files were found in this TeraBox link.",
                )

            items: list[MediaItem] = []
            oversized_count = 0
            for idx, entry in enumerate(entries):
                filename = str(
                    entry.get("server_filename")
                    or entry.get("filename")
                    or payload.get("title")
                    or f"terabox_file_{idx + 1}"
                ).strip()
                raw_size = entry.get("size")
                try:
                    file_size = int(raw_size) if raw_size is not None else None
                except (TypeError, ValueError):
                    file_size = None

                if file_size is not None and file_size > self._max_file_size_bytes:
                    oversized_count += 1
                    continue

                dlink = await self._resolve_dlink_for_entry(client, entry, payload)
                if dlink is not None:
                    await validate_url(
                        dlink,
                        allow_non_standard_ports=self._allow_non_standard_ports,
                    )

                out_kind, is_audio, ext, fmt_sig = _infer_output_spec(filename)
                fs_id = str(entry.get("fs_id") or f"item_{len(items)}")
                thumbs = entry.get("thumbs")
                thumb_url = None
                if isinstance(thumbs, dict):
                    for tk in ("url3", "url2", "url1", "icon"):
                        tval = thumbs.get(tk)
                        if isinstance(tval, str) and tval.startswith(("http://", "https://")):
                            thumb_url = tval
                            break

                fmt = MediaFormat(
                    format_id=fs_id,
                    format_signature=fmt_sig,
                    label=f"TeraBox {ext.upper()} ({_format_human_size(file_size)})",
                    ext=ext,
                    output_kind=out_kind,
                    filesize_bytes=file_size,
                    is_audio_only=is_audio,
                    needs_merge=False,
                    direct_url=dlink,
                )
                items.append(
                    MediaItem(
                        item_index=len(items),
                        source_id=fs_id,
                        title=filename[:512],
                        source_url=resolved_share_url,
                        webpage_url=norm.normalized_url,
                        thumbnail_url=thumb_url,
                        formats=[fmt],
                    )
                )

            if not items and oversized_count > 0:
                raise MediaSaveoError(
                    ErrorCode.FILE_TOO_LARGE,
                    f"TeraBox file exceeds configured limit ({self._max_file_size_bytes} bytes).",
                )
            if not items:
                raise MediaSaveoError(
                    ErrorCode.FORMAT_UNAVAILABLE,
                    "No downloadable formats resolved from TeraBox link.",
                )

            extract_ms = round((time.perf_counter() - t_ext) * 1000.0, 2)
            count_kind = (
                DiscoveryCountKind.SINGLE if len(items) == 1 else DiscoveryCountKind.MULTIPLE
            )
            logger.info(
                "terabox_discovery_completed",
                item_count=len(items),
                has_terabox_proxy=bool(self._operator_terabox_proxy_url),
                has_terabox_cookie=bool(self._operator_terabox_cookie),
                extract_ms=extract_ms,
                total_ms=round((time.perf_counter() - t_start) * 1000.0, 2),
            )
            return DiscoveryResult(
                provider_id=self.provider_id,
                normalized_url=norm.normalized_url,
                url_hash=norm.url_hash,
                count_kind=count_kind,
                items=items,
                total_available_count=len(entries),
                was_truncated=len(entries) > len(items),
                extract_ms=extract_ms,
            )

        try:
            if self._http_client is not None:
                return await _run_discover(self._http_client)
            async with self._create_managed_client(
                timeout_seconds=self._request_timeout_seconds
            ) as client:
                return await _run_discover(client)
        except MediaSaveoError:
            raise
        except SSRFError as exc:
            raise MediaSaveoError(ErrorCode.UNSAFE_DESTINATION, str(exc)) from exc
        except httpx.TimeoutException as exc:
            raise MediaSaveoError(
                ErrorCode.JOB_TIMEOUT,
                f"TeraBox metadata request timed out: {exc}",
            ) from exc
        except (httpx.HTTPError, OSError) as exc:
            raise MediaSaveoError(
                ErrorCode.SOURCE_UNAVAILABLE,
                f"TeraBox network error during discovery: {exc}",
            ) from exc

    async def download(
        self,
        request: ProcessingRequest,
        workspace_dir: Path,
        *,
        progress_cb: ProgressCallback | None = None,
        metadata_out: dict[str, Any] | None = None,
    ) -> Path:
        effective_max_bytes = min(request.max_file_size_bytes, self._max_file_size_bytes)
        chosen_format = request.selected_format
        chosen_title = request.title
        dlink = chosen_format.direct_url

        if (
            chosen_format.filesize_bytes is not None
            and chosen_format.filesize_bytes > effective_max_bytes
        ):
            raise MediaSaveoError(
                ErrorCode.FILE_TOO_LARGE,
                f"TeraBox file size ({chosen_format.filesize_bytes} bytes) exceeds limit.",
            )

        if not dlink:
            disc = await self.discover(request.source_url, max_items=25)
            candidate_item = next(
                (
                    it
                    for it in disc.items
                    if it.formats
                    and (it.item_index == 0 or it.formats[0].format_id == chosen_format.format_id)
                    and (
                        it.formats[0].filesize_bytes is None
                        or it.formats[0].filesize_bytes <= effective_max_bytes
                    )
                ),
                None,
            )
            if candidate_item is None or not candidate_item.formats:
                raise MediaSaveoError(
                    ErrorCode.FORMAT_UNAVAILABLE,
                    "No downloadable file within size limits in TeraBox link.",
                )
            chosen_format = candidate_item.formats[0]
            chosen_title = candidate_item.title
            dlink = chosen_format.direct_url
            if metadata_out is not None:
                metadata_out.update(
                    {
                        "title": chosen_title,
                        "output_kind": chosen_format.output_kind,
                        "selected_format": chosen_format,
                    }
                )

        if not dlink:
            raise MediaSaveoError(
                ErrorCode.FORMAT_UNAVAILABLE,
                "TeraBox did not provide a direct download URL for this file.",
                user_message=(
                    "Could not resolve a direct download link for this TeraBox file. "
                    "An operator cookie or proxy may be required."
                ),
            )

        if (
            chosen_format.filesize_bytes is not None
            and chosen_format.filesize_bytes > effective_max_bytes
        ):
            raise MediaSaveoError(
                ErrorCode.FILE_TOO_LARGE,
                f"TeraBox file size ({chosen_format.filesize_bytes} bytes) exceeds limit.",
            )

        safe_name = sanitize_filename(chosen_title)
        expected_ext = f".{chosen_format.ext}" if chosen_format.ext else ""
        if expected_ext and not safe_name.lower().endswith(expected_ext.lower()):
            safe_name = f"{safe_name}{expected_ext}"
        dest_path = workspace_dir / safe_name

        async def _stream_download(client: httpx.AsyncClient) -> Path:
            target = await validate_url(
                dlink,
                allow_non_standard_ports=self._allow_non_standard_ports,
            )
            current_url = target.url
            last_touch_at = time.monotonic()

            for hop in range(1, self._max_redirect_hops + 2):
                await verify_pinned_ip(target)
                async with client.stream(
                    "GET",
                    current_url,
                    headers=self._build_headers(current_url, referer=request.source_url),
                    follow_redirects=False,
                ) as resp:
                    if resp.is_redirect and "location" in resp.headers:
                        next_url = urljoin(current_url, resp.headers["location"])
                        target = await validate_redirect_hop(
                            next_url,
                            current_url,
                            hop_count=hop,
                            max_hops=self._max_redirect_hops,
                            allow_non_standard_ports=self._allow_non_standard_ports,
                        )
                        current_url = target.url
                        continue

                    if resp.status_code in {401, 403}:
                        raise MediaSaveoError(
                            ErrorCode.ACCESS_RESTRICTED,
                            f"TeraBox download link returned HTTP {resp.status_code}.",
                            user_message=(
                                "TeraBox denied file download (verification or cookie required)."
                            ),
                        )
                    if resp.status_code in {404, 410}:
                        raise MediaSaveoError(
                            ErrorCode.SOURCE_UNAVAILABLE,
                            f"TeraBox download link returned HTTP {resp.status_code}.",
                            user_message=(
                                "This TeraBox download link expired or is no longer available."
                            ),
                        )
                    if resp.status_code >= 400:
                        raise MediaSaveoError(
                            ErrorCode.SOURCE_UNAVAILABLE,
                            f"TeraBox download returned HTTP {resp.status_code}.",
                        )

                    total_raw = resp.headers.get("content-length")
                    total_bytes = int(total_raw) if total_raw and total_raw.isdigit() else None
                    if total_bytes is not None and total_bytes > effective_max_bytes:
                        raise MediaSaveoError(
                            ErrorCode.FILE_TOO_LARGE,
                            f"TeraBox file ({total_bytes} bytes) exceeds limit.",
                        )

                    ctype = resp.headers.get("content-type", "").split(";")[0].strip().lower()
                    bytes_written = 0
                    first_chunk_checked = False
                    with dest_path.open("wb") as handle:
                        async for chunk in resp.aiter_bytes(chunk_size=65_536):
                            if not chunk:
                                continue
                            if not first_chunk_checked:
                                first_chunk_checked = True
                                prefix = chunk[:64].lstrip().lower()
                                if (
                                    "text/html" in ctype
                                    and expected_ext not in {".html", ".htm"}
                                    and any(prefix.startswith(h) for h in _HTML_PREFIXES)
                                ):
                                    raise MediaSaveoError(
                                        ErrorCode.ACCESS_RESTRICTED,
                                        "TeraBox returned an HTML challenge page.",
                                        user_message=(
                                            "TeraBox returned a verification page instead of "
                                            "the file."
                                        ),
                                    )
                            bytes_written += len(chunk)
                            if bytes_written > effective_max_bytes:
                                raise MediaSaveoError(
                                    ErrorCode.FILE_TOO_LARGE,
                                    "TeraBox streamed file exceeded maximum allowed size.",
                                )
                            handle.write(chunk)
                            now_m = time.monotonic()
                            if (now_m - last_touch_at) >= _TOUCH_INTERVAL_SECONDS:
                                with contextlib.suppress(OSError):
                                    os.utime(workspace_dir, None)
                                last_touch_at = now_m
                            if progress_cb is not None:
                                await progress_cb(bytes_written, total_bytes)

                    if not dest_path.exists() or dest_path.stat().st_size == 0:
                        raise MediaSaveoError(
                            ErrorCode.FORMAT_UNAVAILABLE,
                            "Downloaded TeraBox file was empty.",
                        )
                    return dest_path

            raise MediaSaveoError(
                ErrorCode.UNSAFE_DESTINATION,
                "Exceeded maximum redirect hops during TeraBox download.",
            )

        try:
            if self._http_client is not None:
                return await _stream_download(self._http_client)
            async with self._create_managed_client(
                timeout_seconds=float(self._download_timeout_seconds)
            ) as client:
                return await _stream_download(client)
        except MediaSaveoError:
            dest_path.unlink(missing_ok=True)
            raise
        except SSRFError as exc:
            dest_path.unlink(missing_ok=True)
            raise MediaSaveoError(ErrorCode.UNSAFE_DESTINATION, str(exc)) from exc
        except httpx.TimeoutException as exc:
            dest_path.unlink(missing_ok=True)
            raise MediaSaveoError(
                ErrorCode.JOB_TIMEOUT,
                f"TeraBox download timed out: {exc}",
            ) from exc
        except (httpx.HTTPError, OSError) as exc:
            dest_path.unlink(missing_ok=True)
            raise MediaSaveoError(
                ErrorCode.SOURCE_UNAVAILABLE,
                f"TeraBox download failed: {exc}",
            ) from exc
