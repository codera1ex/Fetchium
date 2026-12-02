"""Async, SSRF-hardened TeraBox share discovery and download provider."""

import asyncio
import contextlib
import importlib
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

_TERABOX_CDN_DOMAINS: frozenset[str] = frozenset(
    {
        "baidupcs.com",
        "teraboxcdn.com",
        "terabox-cdn.com",
        "1024teraboxcdn.com",
        "duboxcdn.com",
    }
)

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
    if not host:
        return False
    if _host_matches_domain(host, _TERABOX_DOMAINS):
        return True
    return _host_matches_domain(host, _TERABOX_CDN_DOMAINS)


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


def _parse_cookie_string(raw_cookie: str | None) -> dict[str, str]:
    parsed: dict[str, str] = {}
    if not raw_cookie:
        return parsed
    for segment in raw_cookie.split(";"):
        part = segment.strip()
        if not part or "=" not in part:
            continue
        key, val = part.split("=", 1)
        clean_key = key.strip()
        if clean_key:
            parsed[clean_key] = val.strip()
    return parsed


def _error_priority(err: MediaSaveoError) -> int:
    if err.code == ErrorCode.ACCESS_RESTRICTED:
        return 3
    if err.code == ErrorCode.SOURCE_UNAVAILABLE:
        return 2
    if err.code == ErrorCode.FILE_TOO_LARGE:
        return 2
    return 1


def _pick_higher_priority_error(
    current: MediaSaveoError | None,
    candidate: MediaSaveoError | None,
) -> MediaSaveoError | None:
    if candidate is None:
        return current
    if current is None:
        return candidate
    if _error_priority(candidate) > _error_priority(current):
        return candidate
    return current


def _map_terabox_errno(errno: int, errmsg: str = "") -> MediaSaveoError:
    msg_lower = errmsg.lower()
    if errno == 400141 or "need verify" in msg_lower:
        return MediaSaveoError(
            ErrorCode.ACCESS_RESTRICTED,
            f"TeraBox anti-bot verification required (errno={errno}): {errmsg or 'need verify'}. "
            "Configure OPERATOR_TERABOX_PROXY_URL or refresh OPERATOR_TERABOX_COOKIE.",
            user_message=(
                "TeraBox requested anti-bot verification from this server IP. "
                "Please try again later or ask the operator to update the TeraBox proxy/cookie."
            ),
        )
    if errno in _ACCESS_RESTRICTED_ERRNOS or any(
        tok in msg_lower
        for tok in ("password", "passcode", "need pass", "captcha", "login", "verify", "anti-bot")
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
        self._pooled_client: httpx.AsyncClient | None = None
        self._pooled_loop: asyncio.AbstractEventLoop | None = None
        self._client_lock = asyncio.Lock()

    def can_handle(self, url: str) -> bool:
        return is_terabox_url(url)

    def _log_api_error(
        self,
        endpoint: str,
        *,
        errno: int | None = None,
        errmsg: str = "",
        status_code: int | None = None,
        detail: str | None = None,
    ) -> None:
        logger.warning(
            "terabox_api_error",
            endpoint=endpoint,
            errno=errno,
            errmsg=errmsg or None,
            status_code=status_code,
            detail=detail,
            has_terabox_cookie=bool(self._operator_terabox_cookie),
            has_terabox_proxy=bool(self._operator_terabox_proxy_url),
        )

    def _cookie_header_for_url(
        self,
        target_url: str,
        client: httpx.AsyncClient | None = None,
    ) -> str | None:
        if not _is_terabox_or_cdn_host(target_url):
            return None
        cookies = _parse_cookie_string(self._operator_terabox_cookie)
        if client is not None:
            target_host = (urlsplit(target_url).hostname or "").strip().lower().rstrip(".")
            for jar_cookie in client.cookies.jar:
                if not jar_cookie.name or jar_cookie.value is None:
                    continue
                domain = (jar_cookie.domain or "").lstrip(".").lower()
                domain_matches = (
                    not domain
                    or target_host == domain
                    or (bool(target_host) and target_host.endswith(f".{domain}"))
                )
                if domain_matches and (
                    jar_cookie.name not in cookies or jar_cookie.name.lower() != "ndus"
                ):
                    cookies[jar_cookie.name] = jar_cookie.value
        if not cookies:
            return None
        return "; ".join(f"{key}={val}" for key, val in cookies.items())

    def _build_headers(
        self,
        target_url: str,
        *,
        referer: str | None = None,
        origin: str | None = None,
        accept: str | None = None,
        client: httpx.AsyncClient | None = None,
    ) -> dict[str, str]:
        headers = {
            "User-Agent": DEFAULT_BROWSER_USER_AGENT,
            "Accept": accept or "application/json, text/plain, */*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9",
        }
        if referer:
            headers["Referer"] = referer
        resolved_origin = origin
        if not resolved_origin and referer:
            ref_parts = urlsplit(referer)
            if ref_parts.scheme and ref_parts.netloc:
                resolved_origin = f"{ref_parts.scheme}://{ref_parts.netloc}"
        if resolved_origin:
            headers["Origin"] = resolved_origin
        cookie_header = self._cookie_header_for_url(target_url, client)
        if cookie_header:
            headers["Cookie"] = cookie_header
        return headers

    def _create_managed_client(self, *, timeout_seconds: float) -> httpx.AsyncClient:
        timeout = httpx.Timeout(
            connect=10.0,
            read=timeout_seconds,
            write=15.0,
            pool=10.0,
        )
        base_kwargs: dict[str, Any] = {
            "timeout": timeout,
            "follow_redirects": False,
            "limits": httpx.Limits(max_connections=20, max_keepalive_connections=10),
        }
        proxy_url = self._operator_terabox_proxy_url
        if not proxy_url:
            return httpx.AsyncClient(**base_kwargs)

        try:
            return httpx.AsyncClient(proxy=proxy_url, **base_kwargs)
        except ImportError as exc:
            try:
                httpx_socks = importlib.import_module("httpx_socks")
                transport = httpx_socks.AsyncProxyTransport.from_url(proxy_url)
                return httpx.AsyncClient(transport=transport, **base_kwargs)
            except ImportError:
                raise MediaSaveoError(
                    ErrorCode.PROCESSING_FAILED,
                    "OPERATOR_TERABOX_PROXY_URL uses a SOCKS proxy, but neither 'socksio' "
                    "('httpx[socks]') nor 'httpx-socks' is installed.",
                    user_message=(
                        "TeraBox SOCKS proxy support requires 'httpx[socks]' or 'httpx-socks' "
                        "to be installed on the server."
                    ),
                ) from exc
        except ValueError as exc:
            raise MediaSaveoError(
                ErrorCode.PROCESSING_FAILED,
                "OPERATOR_TERABOX_PROXY_URL is invalid or uses an unsupported proxy scheme.",
                user_message="TeraBox proxy configuration is invalid.",
            ) from exc

    async def _acquire_shared_client(self) -> httpx.AsyncClient:
        """Return injected or lazily pooled AsyncClient bound to the current event loop."""
        if self._http_client is not None:
            return self._http_client
        loop = asyncio.get_running_loop()
        async with self._client_lock:
            if (
                self._pooled_client is not None
                and not self._pooled_client.is_closed
                and self._pooled_loop is loop
            ):
                return self._pooled_client
            if self._pooled_client is not None and not self._pooled_client.is_closed:
                with contextlib.suppress(Exception):
                    await self._pooled_client.aclose()
            self._pooled_client = self._create_managed_client(
                timeout_seconds=self._request_timeout_seconds
            )
            self._pooled_loop = loop
            return self._pooled_client

    async def aclose(self) -> None:
        """Close the internally managed pooled HTTP client, if open."""
        async with self._client_lock:
            if self._pooled_client is not None and not self._pooled_client.is_closed:
                with contextlib.suppress(Exception):
                    await self._pooled_client.aclose()
            self._pooled_client = None
            self._pooled_loop = None

    async def _request_with_redirects(
        self,
        client: httpx.AsyncClient,
        method: str,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        data: dict[str, Any] | None = None,
        referer: str | None = None,
        origin: str | None = None,
        accept: str | None = None,
    ) -> tuple[ValidatedTarget, httpx.Response]:
        target = await validate_url(
            url,
            allow_non_standard_ports=self._allow_non_standard_ports,
        )
        current_method = method.upper()
        current_url = target.url
        current_params = params
        current_data = data
        current_referer = referer
        for hop in range(1, self._max_redirect_hops + 2):
            await verify_pinned_ip(target)
            response = await client.request(
                current_method,
                current_url,
                params=current_params,
                data=current_data,
                headers=self._build_headers(
                    current_url,
                    referer=current_referer,
                    origin=origin,
                    accept=accept,
                    client=client,
                ),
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
                if response.status_code in {301, 302, 303} and current_method == "POST":
                    current_method = "GET"
                    current_data = None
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
                origin=base_origin,
            )
            if api_resp.status_code in {401, 403}:
                self._log_api_error("/api/shorturlinfo", status_code=api_resp.status_code)
                raise MediaSaveoError(
                    ErrorCode.ACCESS_RESTRICTED,
                    f"TeraBox API returned HTTP {api_resp.status_code}.",
                    user_message="TeraBox denied access to this link.",
                )
            if api_resp.status_code >= 400:
                self._log_api_error("/api/shorturlinfo", status_code=api_resp.status_code)
                raise MediaSaveoError(
                    ErrorCode.SOURCE_UNAVAILABLE,
                    f"TeraBox API returned HTTP {api_resp.status_code}.",
                )
            try:
                data = api_resp.json()
            except ValueError:
                self._log_api_error(
                    "/api/shorturlinfo",
                    status_code=api_resp.status_code,
                    detail="invalid_json",
                )
                continue
            if not isinstance(data, dict):
                self._log_api_error(
                    "/api/shorturlinfo",
                    status_code=api_resp.status_code,
                    detail="non_object_json",
                )
                continue
            errno = int(data.get("errno") or 0)
            errmsg = str(data.get("errmsg") or "")
            if errno == 0:
                payload = data
                used_shorturl = short_cand
                break
            self._log_api_error(
                "/api/shorturlinfo",
                errno=errno,
                errmsg=errmsg,
                status_code=api_resp.status_code,
                detail=f"shorturl={short_cand}",
            )
            # Retry alternate shorturl form (1<surl> vs <surl>) on parameter errors only
            if short_cand != candidates[-1] and errno in {2, -7, -9}:
                payload = data
                continue
            raise _map_terabox_errno(errno, errmsg)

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
                origin=base_origin,
            )
            if list_resp.status_code in {401, 403}:
                self._log_api_error("/share/list", status_code=list_resp.status_code)
                raise MediaSaveoError(
                    ErrorCode.ACCESS_RESTRICTED,
                    f"TeraBox share list returned HTTP {list_resp.status_code}.",
                    user_message="TeraBox denied access to list files in this link.",
                )
            if list_resp.status_code >= 400:
                self._log_api_error("/share/list", status_code=list_resp.status_code)
                continue
            try:
                list_data = list_resp.json()
            except ValueError:
                self._log_api_error(
                    "/share/list",
                    status_code=list_resp.status_code,
                    detail="invalid_json",
                )
                continue
            if not isinstance(list_data, dict):
                self._log_api_error(
                    "/share/list",
                    status_code=list_resp.status_code,
                    detail="non_object_json",
                )
                continue
            list_errno = int(list_data.get("errno") or 0)
            list_errmsg = str(list_data.get("errmsg") or "")
            if list_errno != 0:
                self._log_api_error(
                    "/share/list",
                    errno=list_errno,
                    errmsg=list_errmsg,
                    status_code=list_resp.status_code,
                )
                if list_errno in _ACCESS_RESTRICTED_ERRNOS or "need verify" in list_errmsg.lower():
                    raise _map_terabox_errno(list_errno, list_errmsg)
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
        payload["_shorturl"] = used_shorturl
        payload["_shorturl_candidates"] = candidates
        payload["_max_items"] = max_items
        return share_url, files, payload

    @staticmethod
    def _extract_dlink_from_payload(
        data: dict[str, Any],
        *,
        target_fs_id: str | None = None,
    ) -> str | None:
        raw_list = data.get("list")
        if isinstance(raw_list, list):
            if target_fs_id is not None:
                for item in raw_list:
                    if isinstance(item, dict) and str(item.get("fs_id") or "") == target_fs_id:
                        cand = item.get("dlink")
                        if isinstance(cand, str) and cand.strip().startswith(
                            ("http://", "https://")
                        ):
                            return cand.strip()
            for item in raw_list:
                if isinstance(item, dict) and (target_fs_id is None or len(raw_list) == 1):
                    cand = item.get("dlink")
                    if isinstance(cand, str) and cand.strip().startswith(("http://", "https://")):
                        return cand.strip()
        for key in ("dlink", "lurl"):
            val = data.get(key)
            if isinstance(val, str) and val.strip().startswith(("http://", "https://")):
                return val.strip()
        return None

    async def _fetch_root_share_list_dlinks(
        self,
        client: httpx.AsyncClient,
        payload: dict[str, Any],
    ) -> MediaSaveoError | None:
        if payload.get("_root_list_attempted"):
            cached = payload.get("_root_list_error")
            return cached if isinstance(cached, MediaSaveoError) else None
        payload["_root_list_attempted"] = True

        base_origin = str(payload.get("_base_origin") or "https://www.terabox.com")
        share_url = str(payload.get("_share_url") or base_origin)
        used_shorturl = str(payload.get("_shorturl") or "")
        raw_candidates = payload.get("_shorturl_candidates")
        candidates: list[str] = (
            [str(c) for c in raw_candidates if c]
            if isinstance(raw_candidates, list) and raw_candidates
            else ([used_shorturl] if used_shorturl else [])
        )
        if used_shorturl and used_shorturl in candidates and candidates[0] != used_shorturl:
            candidates = [used_shorturl, *[c for c in candidates if c != used_shorturl]]
        if not candidates:
            return None

        max_items = int(payload.get("_max_items") or 25)
        list_url = f"{base_origin}/share/list"
        dlink_map: dict[str, str] = {}
        fallback_list: list[dict[str, Any]] = []
        last_err: MediaSaveoError | None = None

        for short_cand in candidates:
            list_params: dict[str, Any] = {
                "shorturl": short_cand,
                "root": "1",
                "app_id": "250528",
                "web": "1",
                "channel": "dubox",
                "clienttype": "0",
                "page": "1",
                "num": str(max(20, min(max_items, 100))),
                "order": "time",
                "desc": "1",
                "showempty": "0",
            }
            if payload.get("_js_token"):
                list_params["jsToken"] = str(payload["_js_token"])
            if payload.get("shareid"):
                list_params["shareid"] = str(payload["shareid"])
            if payload.get("uk"):
                list_params["uk"] = str(payload["uk"])

            _, list_resp = await self._request_with_redirects(
                client,
                "GET",
                list_url,
                params=list_params,
                referer=share_url,
                origin=base_origin,
            )
            if list_resp.status_code in {401, 403}:
                self._log_api_error("/share/list", status_code=list_resp.status_code)
                last_err = _pick_higher_priority_error(
                    last_err,
                    MediaSaveoError(
                        ErrorCode.ACCESS_RESTRICTED,
                        f"TeraBox /share/list returned HTTP {list_resp.status_code}.",
                        user_message="TeraBox denied access to this share link.",
                    ),
                )
                break
            if list_resp.status_code >= 400:
                self._log_api_error("/share/list", status_code=list_resp.status_code)
                last_err = _pick_higher_priority_error(
                    last_err,
                    MediaSaveoError(
                        ErrorCode.SOURCE_UNAVAILABLE,
                        f"TeraBox /share/list returned HTTP {list_resp.status_code}.",
                    ),
                )
                break
            try:
                list_data = list_resp.json()
            except ValueError:
                self._log_api_error(
                    "/share/list",
                    status_code=list_resp.status_code,
                    detail="invalid_json",
                )
                break
            if not isinstance(list_data, dict):
                self._log_api_error(
                    "/share/list",
                    status_code=list_resp.status_code,
                    detail="non_object_json",
                )
                break

            list_errno = int(list_data.get("errno") or 0)
            list_errmsg = str(list_data.get("errmsg") or "")
            if list_errno != 0:
                self._log_api_error(
                    "/share/list",
                    errno=list_errno,
                    errmsg=list_errmsg,
                    status_code=list_resp.status_code,
                    detail=f"root=1,shorturl={short_cand}",
                )
                mapped = _map_terabox_errno(list_errno, list_errmsg)
                last_err = _pick_higher_priority_error(last_err, mapped)
                if mapped.code == ErrorCode.ACCESS_RESTRICTED:
                    break
                if short_cand != candidates[-1] and list_errno in {2, -7, -9}:
                    continue
                break

            # Backfill missing share metadata if /share/list returned them
            for meta_key in ("sign", "timestamp", "shareid", "uk"):
                if not payload.get(meta_key) and list_data.get(meta_key):
                    payload[meta_key] = list_data[meta_key]

            raw_items = list_data.get("list")
            if isinstance(raw_items, list):
                fallback_list = [it for it in raw_items if isinstance(it, dict)]
                for it in fallback_list:
                    cand = it.get("dlink")
                    if (
                        it.get("fs_id") is not None
                        and isinstance(cand, str)
                        and cand.strip().startswith(("http://", "https://"))
                    ):
                        dlink_map[str(it["fs_id"])] = cand.strip()
                if not dlink_map and fallback_list:
                    self._log_api_error(
                        "/share/list",
                        errno=0,
                        detail="missing_dlink_in_root_list",
                    )
            break

        payload["_root_list_dlinks"] = dlink_map
        payload["_root_list_items"] = fallback_list
        payload["_root_list_error"] = last_err
        return last_err

    async def _try_share_streaming_dlink(
        self,
        client: httpx.AsyncClient,
        *,
        base_origin: str,
        share_url: str,
        fs_id: Any,
        shareid: Any,
        uk: Any,
        sign: Any,
        timestamp: Any,
        js_token: str | None,
    ) -> tuple[str | None, MediaSaveoError | None]:
        if not (fs_id and shareid and uk):
            return None, None
        stream_params: dict[str, Any] = {
            "app_id": "250528",
            "web": "1",
            "channel": "dubox",
            "clienttype": "0",
            "uk": str(uk),
            "shareid": str(shareid),
            "type": "M3U8_AUTO_720",
            "fid": str(fs_id),
            "isplayer": "1",
            "check_blue": "1",
        }
        if sign:
            stream_params["sign"] = str(sign)
        if timestamp:
            stream_params["timestamp"] = str(timestamp)
        if js_token:
            stream_params["jsToken"] = js_token

        stream_url = f"{base_origin}/share/streaming"
        target = await validate_url(
            stream_url,
            allow_non_standard_ports=self._allow_non_standard_ports,
        )
        await verify_pinned_ip(target)
        async with client.stream(
            "GET",
            target.url,
            params=stream_params,
            headers=self._build_headers(
                target.url,
                referer=share_url,
                origin=base_origin,
                client=client,
            ),
            follow_redirects=False,
        ) as resp:
            if resp.is_redirect and "location" in resp.headers:
                next_url = urljoin(target.url, resp.headers["location"])
                hop_target = await validate_redirect_hop(
                    next_url,
                    target.url,
                    hop_count=1,
                    max_hops=self._max_redirect_hops,
                    allow_non_standard_ports=self._allow_non_standard_ports,
                )
                if ".m3u8" not in hop_target.url.lower():
                    return hop_target.url, None
                self._log_api_error(
                    "/share/streaming",
                    status_code=resp.status_code,
                    detail="hls_redirect_only",
                )
                return None, None

            if resp.status_code in {401, 403}:
                self._log_api_error("/share/streaming", status_code=resp.status_code)
                return None, MediaSaveoError(
                    ErrorCode.ACCESS_RESTRICTED,
                    f"TeraBox /share/streaming returned HTTP {resp.status_code}.",
                )
            if resp.status_code >= 400:
                self._log_api_error("/share/streaming", status_code=resp.status_code)
                return None, None

            ctype = resp.headers.get("content-type", "").lower()
            clen_raw = resp.headers.get("content-length")
            if "json" in ctype or (clen_raw and clen_raw.isdigit() and int(clen_raw) <= 65_536):
                body = await resp.aread()
                stripped = body.lstrip()
                if stripped.startswith(b"{"):
                    try:
                        stream_json = json.loads(stripped.decode("utf-8", errors="replace"))
                    except ValueError:
                        self._log_api_error("/share/streaming", detail="invalid_json")
                        return None, None
                    if isinstance(stream_json, dict):
                        s_errno = int(stream_json.get("errno") or 0)
                        s_errmsg = str(stream_json.get("errmsg") or "")
                        if s_errno != 0:
                            self._log_api_error(
                                "/share/streaming",
                                errno=s_errno,
                                errmsg=s_errmsg,
                                status_code=resp.status_code,
                            )
                            return None, _map_terabox_errno(s_errno, s_errmsg)
                        cand = self._extract_dlink_from_payload(
                            stream_json,
                            target_fs_id=str(fs_id),
                        )
                        if cand and ".m3u8" not in cand.lower():
                            return cand, None
        return None, None

    async def _resolve_dlink_for_entry(
        self,
        client: httpx.AsyncClient,
        entry: dict[str, Any],
        payload: dict[str, Any],
        *,
        output_kind: OutputKind = OutputKind.DOCUMENT,
    ) -> tuple[str | None, MediaSaveoError | None]:
        raw_dlink = entry.get("dlink")
        if isinstance(raw_dlink, str) and raw_dlink.strip().startswith(("http://", "https://")):
            return raw_dlink.strip(), None

        fs_id = entry.get("fs_id")
        fs_id_str = str(fs_id) if fs_id is not None else None
        base_origin = str(payload.get("_base_origin") or "https://www.terabox.com")
        share_url = str(payload.get("_share_url") or base_origin)
        best_err: MediaSaveoError | None = None

        # Step 1: Query root /share/list (with root=1) when /api/shorturlinfo returned empty dlink
        list_err = await self._fetch_root_share_list_dlinks(client, payload)
        best_err = _pick_higher_priority_error(best_err, list_err)
        root_dlinks = payload.get("_root_list_dlinks")
        if isinstance(root_dlinks, dict) and fs_id_str and fs_id_str in root_dlinks:
            return str(root_dlinks[fs_id_str]), None
        root_items = payload.get("_root_list_items")
        if isinstance(root_items, list) and len(root_items) == 1:
            cand = root_items[0].get("dlink")
            if isinstance(cand, str) and cand.strip().startswith(("http://", "https://")):
                return cand.strip(), None

        sign = payload.get("sign")
        timestamp = payload.get("timestamp")
        shareid = payload.get("shareid")
        uk = payload.get("uk")
        js_token = str(payload["_js_token"]) if payload.get("_js_token") else None
        if not (fs_id and shareid and uk):
            return None, best_err

        # Step 2: Try /share/download variants (POST web, GET web, POST mobile clienttype=5)
        download_attempts: list[tuple[str, str, dict[str, Any], dict[str, Any] | None]] = []
        if sign and timestamp:
            web_params: dict[str, Any] = {
                "app_id": "250528",
                "web": "1",
                "channel": "dubox",
                "clienttype": "0",
                "sign": str(sign),
                "timestamp": str(timestamp),
            }
            if js_token:
                web_params["jsToken"] = js_token
            web_form: dict[str, Any] = {
                "encrypt": "0",
                "product": "share",
                "uk": str(uk),
                "primaryid": str(shareid),
                "shareid": str(shareid),
                "fid_list": f"[{fs_id}]",
                "type": "dlink",
            }
            download_attempts.append(("POST", "web_post", web_params, web_form))
            download_attempts.append(
                (
                    "GET",
                    "web_get",
                    {**web_params, **web_form},
                    None,
                )
            )

        mobile_params: dict[str, Any] = {
            "app_id": "250528",
            "web": "1",
            "channel": "dubox",
            "clienttype": "5",
        }
        if sign and timestamp:
            mobile_params["sign"] = str(sign)
            mobile_params["timestamp"] = str(timestamp)
        if js_token:
            mobile_params["jsToken"] = js_token
        mobile_form: dict[str, Any] = {
            "encrypt": "0",
            "product": "share",
            "uk": str(uk),
            "primaryid": str(shareid),
            "shareid": str(shareid),
            "fid_list": f"[{fs_id}]",
        }
        download_attempts.append(("POST", "mobile_post", mobile_params, mobile_form))

        for method, variant, req_params, req_data in download_attempts:
            _, dl_resp = await self._request_with_redirects(
                client,
                method,
                f"{base_origin}/share/download",
                params=req_params,
                data=req_data,
                referer=share_url,
                origin=base_origin,
            )
            if dl_resp.status_code in {401, 403}:
                self._log_api_error(
                    "/share/download",
                    status_code=dl_resp.status_code,
                    detail=variant,
                )
                best_err = _pick_higher_priority_error(
                    best_err,
                    MediaSaveoError(
                        ErrorCode.ACCESS_RESTRICTED,
                        f"TeraBox /share/download returned HTTP {dl_resp.status_code}.",
                        user_message="TeraBox denied file download access.",
                    ),
                )
                break
            if dl_resp.status_code >= 400:
                self._log_api_error(
                    "/share/download",
                    status_code=dl_resp.status_code,
                    detail=variant,
                )
                best_err = _pick_higher_priority_error(
                    best_err,
                    MediaSaveoError(
                        ErrorCode.SOURCE_UNAVAILABLE,
                        f"TeraBox /share/download returned HTTP {dl_resp.status_code}.",
                    ),
                )
                continue
            try:
                dl_json = dl_resp.json()
            except ValueError:
                self._log_api_error(
                    "/share/download",
                    status_code=dl_resp.status_code,
                    detail=f"{variant}:invalid_json",
                )
                continue
            if not isinstance(dl_json, dict):
                self._log_api_error(
                    "/share/download",
                    status_code=dl_resp.status_code,
                    detail=f"{variant}:non_object_json",
                )
                continue

            dl_errno = int(dl_json.get("errno") or 0)
            dl_errmsg = str(dl_json.get("errmsg") or "")
            if dl_errno != 0:
                self._log_api_error(
                    "/share/download",
                    errno=dl_errno,
                    errmsg=dl_errmsg,
                    status_code=dl_resp.status_code,
                    detail=variant,
                )
                mapped = _map_terabox_errno(dl_errno, dl_errmsg)
                best_err = _pick_higher_priority_error(best_err, mapped)
                if mapped.code == ErrorCode.ACCESS_RESTRICTED:
                    break
                continue

            dlink = self._extract_dlink_from_payload(dl_json, target_fs_id=fs_id_str)
            if dlink:
                return dlink, None
            self._log_api_error(
                "/share/download",
                errno=0,
                errmsg=dl_errmsg,
                status_code=dl_resp.status_code,
                detail=f"{variant}:missing_dlink",
            )

        # Step 3: Probe /share/streaming for direct video stream fallback if not access-blocked
        if output_kind == OutputKind.VIDEO_MP4 and (
            best_err is None or best_err.code != ErrorCode.ACCESS_RESTRICTED
        ):
            stream_dlink, stream_err = await self._try_share_streaming_dlink(
                client,
                base_origin=base_origin,
                share_url=share_url,
                fs_id=fs_id,
                shareid=shareid,
                uk=uk,
                sign=sign,
                timestamp=timestamp,
                js_token=js_token,
            )
            if stream_dlink:
                return stream_dlink, None
            best_err = _pick_higher_priority_error(best_err, stream_err)

        return None, best_err

    async def discover(
        self,
        url: str,
        *,
        max_items: int = 25,
        target_fs_id: str | None = None,
    ) -> DiscoveryResult:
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

            total_available = len(entries)
            work_entries = entries
            if target_fs_id:
                matched_entries = [
                    e for e in entries if str(e.get("fs_id") or "").strip() == target_fs_id
                ]
                if matched_entries:
                    work_entries = matched_entries

            items: list[MediaItem] = []
            oversized_count = 0
            best_resolve_err: MediaSaveoError | None = None
            for idx, entry in enumerate(work_entries):
                if len(items) >= max_items:
                    break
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

                out_kind, is_audio, ext, fmt_sig = _infer_output_spec(filename)
                dlink, resolve_err = await self._resolve_dlink_for_entry(
                    client,
                    entry,
                    payload,
                    output_kind=out_kind,
                )
                if dlink is None:
                    best_resolve_err = _pick_higher_priority_error(best_resolve_err, resolve_err)
                    continue
                await validate_url(
                    dlink,
                    allow_non_standard_ports=self._allow_non_standard_ports,
                )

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
            if not items and best_resolve_err is not None:
                raise best_resolve_err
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
                total_available_count=total_available,
                was_truncated=total_available > len(items),
                extract_ms=extract_ms,
            )

        try:
            shared_client = await self._acquire_shared_client()
            return await _run_discover(shared_client)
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
            target_fs_id = (
                chosen_format.format_id.strip()
                if chosen_format.format_id and chosen_format.format_id.strip().isdigit()
                else None
            )
            disc = await self.discover(
                request.source_url,
                max_items=1,
                target_fs_id=target_fs_id,
            )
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

            stream_timeout = httpx.Timeout(
                connect=10.0,
                read=float(self._download_timeout_seconds),
                write=15.0,
                pool=10.0,
            )
            for hop in range(1, self._max_redirect_hops + 2):
                await verify_pinned_ip(target)
                stream_kwargs: dict[str, Any] = {
                    "headers": self._build_headers(
                        current_url,
                        referer=request.source_url,
                        accept="*/*",
                        client=client,
                    ),
                    "follow_redirects": False,
                }
                if self._http_client is None:
                    stream_kwargs["timeout"] = stream_timeout
                async with client.stream(
                    "GET",
                    current_url,
                    **stream_kwargs,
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
            shared_client = await self._acquire_shared_client()
            return await _stream_download(shared_client)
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
