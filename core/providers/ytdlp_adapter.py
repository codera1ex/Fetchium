"""Controlled, SSRF-hardened yt-dlp provider adapter."""

import asyncio
import contextlib
import importlib.util
import re
import shutil
import threading
import time
from collections.abc import Sequence
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import httpx
import yt_dlp  # type: ignore[import-untyped]

from core.contracts.media import (
    DiscoveryCountKind,
    DiscoveryResult,
    MediaItem,
    ProcessingRequest,
)
from core.errors.taxonomy import ErrorCode, MediaSaveoError
from core.logging import get_logger
from core.providers.base import BaseProviderAdapter, ProgressCallback
from core.providers.format_normalizer import (
    is_storyboard_only_formats,
    normalize_ytdlp_formats,
)
from core.providers.webpage_fallback import (
    DEFAULT_BROWSER_USER_AGENT,
    build_request_headers,
    discover_webpage_fallback,
    expand_short_url_safely,
    expand_short_url_with_cache,
    get_shared_http_client,
    is_pin_shortlink,
    is_pinterest_url,
    is_youtube_url,
)
from core.security.cookies import inspect_operator_cookies
from core.security.redactor import redact_sensitive_text
from core.security.ssrf import (
    SSRFError,
    validate_redirect_hop,
    validate_url,
    validate_url_sync,
    verify_pinned_ip,
)
from core.security.url_normalizer import normalize_url

_DEFAULT_EXPAND_SHORT_URL_SAFELY = expand_short_url_safely
logger = get_logger("core.providers.ytdlp")

_DRM_MARKERS = (
    "[drm]",
    "drm protected",
    "use drm protection",
    "is drm",
    "has drm",
    "widevine",
    "fairplay",
    "playready",
)

_CLOUDFLARE_CHALLENGE_MARKERS = (
    "cloudflare",
    "anti-bot",
    "just a moment",
    "cf-ray",
    "try again with --extractor-args",
    "generic:impersonate",
    "impersonate target",
    "impersonate",
)

_GEO_MARKERS = (
    "geo-restricted",
    "not available in your country",
)

_LOGIN_OR_PRIVATE_MARKERS = (
    "private video",
    "this video is private",
    "sign in",
    "log in to",
    "login required",
    "members-only",
    "members only",
    "subscription",
    "paywall",
    "use --cookies",
    "cookies are needed",
)

_YOUTUBE_BOT_CHECK_MARKERS = (
    "confirm you're not a bot",
    "confirm you\u2019re not a bot",
    "confirm you are not a bot",
)

_HTTP_AUTH_STATUS_MARKERS = (
    "http error 403",
    "http error 401",
)

_RESTRICTED_MARKERS = (
    *_DRM_MARKERS,
    *_GEO_MARKERS,
    *_LOGIN_OR_PRIVATE_MARKERS,
    *_YOUTUBE_BOT_CHECK_MARKERS,
    *_HTTP_AUTH_STATUS_MARKERS,
)


_TRANSIENT_RANGE_CONN_MARKERS = (
    "conflicting range",
    "10054",
    "connectionreseterror",
    "connection reset",
    "connection aborted",
    "remote end closed",
    "incomplete read",
    "http error 416",
    "requested range not satisfiable",
    "unable to download video data",
    "downloaded file is empty",
    "empty file",
    "fragment",
    "timed out",
    "timeout",
    "aria2c",
)


_JS_RUNTIME_BINARIES: tuple[tuple[str, str], ...] = (
    ("deno", "deno"),
    ("node", "node"),
    ("bun", "bun"),
    ("qjs", "quickjs"),
)
_LOGGED_JS_STARTUP_STATES: set[str] = set()
_SCRUB_QUERY_RE = re.compile(r"(https?://[^\s?#]+)\?[^\s\"']+")
_SCRUB_GOT_TOKEN_RE = re.compile(r'(got\s+")[^"]+(")', re.IGNORECASE)

_N_CHALLENGE_MARKERS = (
    "n challenge solving failed",
    "n challenge",
    "challenge solver script",
    "supported javascript runtime",
    "remote component challenge solver",
)
_SABR_MARKERS = (
    "sabr-only streaming",
    "forcing sabr streaming",
)
_ROTATED_COOKIES_MARKERS = (
    "cookies are no longer valid",
    "rotated in the browser",
    "export youtube cookies",
)
_PO_TOKEN_ISSUE_MARKERS = (
    "invalid po_token configuration",
    "po token should be a base64url-encoded string",
    "po token required",
    "unable to fetch gvs po token",
    "unable to fetch player po token",
    "missing a po token",
)


def _clean_optional_config_str(raw_value: str | None) -> str | None:
    """Strip whitespace and matching quotes from optional config strings; empty becomes None."""
    if not raw_value:
        return None
    cleaned = raw_value.strip()
    if len(cleaned) >= 2 and cleaned[0] == cleaned[-1] and cleaned[0] in {"'", '"'}:
        cleaned = cleaned[1:-1].strip()
    return cleaned or None


def _first_youtube_url(*urls: str) -> str | None:
    """Return the first YouTube URL from candidate strings, or None when none match."""
    return next((candidate for candidate in urls if is_youtube_url(candidate)), None)


def clear_ytdlp_js_diagnostic_cache() -> None:
    """Reset deduplicated yt-dlp JS runtime startup diagnostics (for isolated tests)."""
    _LOGGED_JS_STARTUP_STATES.clear()


@dataclass(frozen=True, slots=True)
class YtdlpJsCapabilities:
    """Detected host JavaScript runtimes and yt-dlp EJS challenge solver availability."""

    js_runtimes: tuple[str, ...]
    has_ejs_package: bool
    remote_components: tuple[str, ...]

    @property
    def can_solve_challenges(self) -> bool:
        return bool(self.js_runtimes) and (self.has_ejs_package or bool(self.remote_components))


def inspect_ytdlp_js_capabilities() -> YtdlpJsCapabilities:
    """Inspect installed JS runtimes (deno/node/bun/quickjs) and yt_dlp_ejs availability."""
    found: list[str] = []
    for binary_name, runtime_key in _JS_RUNTIME_BINARIES:
        if shutil.which(binary_name) is not None and runtime_key not in found:
            found.append(runtime_key)
    has_ejs = importlib.util.find_spec("yt_dlp_ejs") is not None
    remote_components: tuple[str, ...] = ("ejs:github",) if (found and not has_ejs) else ()
    return YtdlpJsCapabilities(
        js_runtimes=tuple(found),
        has_ejs_package=has_ejs,
        remote_components=remote_components,
    )


def log_ytdlp_js_startup_status(
    *,
    service_name: str = "worker",
    has_po_token: bool = False,
    has_youtube_proxy: bool = False,
) -> YtdlpJsCapabilities:
    """Emit a once-per-process diagnostic summarizing yt-dlp JS runtime & EJS solver health."""
    caps = inspect_ytdlp_js_capabilities()
    if not caps.js_runtimes:
        key = (
            f"{service_name}:no_js_runtime:{caps.has_ejs_package}"
            f":{has_po_token}:{has_youtube_proxy}"
        )
        if key not in _LOGGED_JS_STARTUP_STATES:
            _LOGGED_JS_STARTUP_STATES.add(key)
            logger.warning(
                "ytdlp_js_solver_unavailable",
                service=service_name,
                js_runtimes=[],
                has_ejs_package=caps.has_ejs_package,
                has_po_token=has_po_token,
                has_youtube_proxy=has_youtube_proxy,
                hint=(
                    "Install Deno or Node.js (>=22) and yt-dlp[default] (yt-dlp-ejs) so "
                    "YouTube n-challenge solving does not fall back to storyboard-only responses."
                ),
            )
    elif not caps.has_ejs_package:
        key = (
            f"{service_name}:missing_ejs:{','.join(caps.js_runtimes)}"
            f":{has_po_token}:{has_youtube_proxy}"
        )
        if key not in _LOGGED_JS_STARTUP_STATES:
            _LOGGED_JS_STARTUP_STATES.add(key)
            logger.warning(
                "ytdlp_ejs_package_missing",
                service=service_name,
                js_runtimes=list(caps.js_runtimes),
                has_ejs_package=False,
                has_po_token=has_po_token,
                has_youtube_proxy=has_youtube_proxy,
                remote_components=list(caps.remote_components),
                hint=(
                    "Using remote EJS fallback because yt-dlp-ejs is not installed; "
                    "install yt-dlp[default] to bundle the YouTube JS challenge solver locally."
                ),
            )
    else:
        key = (
            f"{service_name}:ready:{','.join(caps.js_runtimes)}:{has_po_token}:{has_youtube_proxy}"
        )
        if key not in _LOGGED_JS_STARTUP_STATES:
            _LOGGED_JS_STARTUP_STATES.add(key)
            logger.info(
                "ytdlp_js_solver_ready",
                service=service_name,
                js_runtimes=list(caps.js_runtimes),
                has_ejs_package=True,
                has_po_token=has_po_token,
                has_youtube_proxy=has_youtube_proxy,
            )
    return caps


@dataclass(frozen=True, slots=True)
class YtdlpDiagnosticSignals:
    """Structured diagnostic flags extracted from yt-dlp warnings, errors, and formats."""

    n_challenge_failed: bool = False
    sabr_only: bool = False
    images_only: bool = False
    storyboard_only: bool = False
    cookies_rotated: bool = False
    po_token_issue: bool = False

    @property
    def has_extraction_issue(self) -> bool:
        return (
            self.n_challenge_failed
            or self.sabr_only
            or self.images_only
            or self.storyboard_only
            or self.cookies_rotated
            or self.po_token_issue
        )


class _YtdlpCallLogger:
    """Per-invocation silent yt-dlp logger capturing sanitized warnings and errors."""

    def __init__(self, *, max_entries: int = 30) -> None:
        self._max_entries = max_entries
        self.warnings: list[str] = []
        self.errors: list[str] = []

    @staticmethod
    def _scrub(message: Any) -> str:
        text = redact_sensitive_text(str(message or "").strip())
        text = _SCRUB_QUERY_RE.sub(r"\1?...", text)
        text = _SCRUB_GOT_TOKEN_RE.sub(r"\1<redacted>\2", text)
        return text[:400]

    def debug(self, _message: Any) -> None:
        return None

    def warning(self, message: Any) -> None:
        if len(self.warnings) < self._max_entries:
            self.warnings.append(self._scrub(message))

    def error(self, message: Any) -> None:
        if len(self.errors) < self._max_entries:
            self.errors.append(self._scrub(message))


def analyze_ytdlp_diagnostics(
    warnings: Sequence[str],
    errors: Sequence[str] = (),
    *,
    formats: Sequence[dict[str, Any]] | None = None,
) -> YtdlpDiagnosticSignals:
    """Classify yt-dlp JS challenge, SABR, rotated cookies, PO token, and storyboard signals."""
    combined = "\n".join([*warnings, *errors]).lower()
    n_challenge_failed = any(marker in combined for marker in _N_CHALLENGE_MARKERS) or (
        "js challenges" in combined and ("skipped" in combined or "failed" in combined)
    )
    sabr_only = any(marker in combined for marker in _SABR_MARKERS) or (
        "sabr" in combined and "missing a url" in combined
    )
    storyboard_only = formats is not None and bool(formats) and is_storyboard_only_formats(formats)
    images_only = storyboard_only or ("only images are available" in combined)
    cookies_rotated = any(marker in combined for marker in _ROTATED_COOKIES_MARKERS)
    po_token_issue = any(marker in combined for marker in _PO_TOKEN_ISSUE_MARKERS)
    return YtdlpDiagnosticSignals(
        n_challenge_failed=n_challenge_failed,
        sabr_only=sabr_only,
        images_only=images_only,
        storyboard_only=storyboard_only,
        cookies_rotated=cookies_rotated,
        po_token_issue=po_token_issue,
    )


def resolve_external_downloader(preference: str | None) -> str | None:
    """Resolve optional external downloader binary (e.g., aria2c) if installed on PATH."""
    if not preference:
        return None
    normalized = preference.strip().lower()
    if normalized in {"none", "native", "off", "false"}:
        return None
    if normalized in {"auto", "aria2c"}:
        return "aria2c" if shutil.which("aria2c") is not None else None
    return preference if shutil.which(preference) is not None else None


def is_cloudflare_or_bot_403_error(exc: Exception) -> bool:
    """Return True when yt-dlp failed on a Cloudflare or anti-bot HTTP 403 challenge."""
    msg = str(exc).lower()
    if any(marker in msg for marker in _CLOUDFLARE_CHALLENGE_MARKERS):
        return True
    return "http error 403" in msg and "challenge" in msg


def resolve_impersonate_target(preferred: str = "chrome") -> Any | None:
    """Return a yt-dlp ImpersonateTarget if curl_cffi / impersonation is available."""
    if importlib.util.find_spec("curl_cffi") is None:
        return None
    try:
        from yt_dlp.networking.impersonate import ImpersonateTarget  # type: ignore[import-untyped]

        probe_ydl = yt_dlp.YoutubeDL({"quiet": True, "no_warnings": True})
        available_getter = getattr(probe_ydl, "_get_available_impersonate_targets", None)
        if callable(available_getter):
            available = available_getter()
            if not available:
                return None
            if any(getattr(target, "client", None) == preferred for target, _handler in available):
                return ImpersonateTarget.from_str(preferred)
            return available[0][0]
        return ImpersonateTarget.from_str(preferred)
    except Exception:
        return None


def _build_impersonate_opts(base_opts: dict[str, Any], target: Any) -> dict[str, Any]:
    """Build yt-dlp options for Cloudflare impersonation without conflicting custom UA headers."""
    imp_opts = dict(base_opts)
    imp_opts["impersonate"] = target
    imp_opts.pop("http_chunk_size", None)
    imp_opts.pop("external_downloader", None)
    imp_opts.pop("external_downloader_args", None)

    target_str = str(target) if target is not None else "chrome"
    existing_args = dict(imp_opts.get("extractor_args") or {})
    generic_args = dict(existing_args.get("generic") or {})
    generic_args["impersonate"] = [target_str]
    existing_args["generic"] = generic_args
    imp_opts["extractor_args"] = existing_args

    raw_headers = dict(imp_opts.get("http_headers") or {})
    referer = raw_headers.get("Referer") or raw_headers.get("referer")
    if referer:
        imp_opts["http_headers"] = {"Referer": referer}
    else:
        imp_opts.pop("http_headers", None)
    return imp_opts


def is_youtube_bot_check_error(exc: Exception) -> bool:
    """Return True when yt-dlp failed on YouTube's bot-verification challenge."""
    msg = str(exc).lower()
    if any(marker in msg for marker in _YOUTUBE_BOT_CHECK_MARKERS):
        return True
    return "[youtube]" in msg and (
        ("sign in" in msg and "bot" in msg) or "not a bot" in msg or "cookies-from-browser" in msg
    )


def is_transient_range_or_conn_error(exc: Exception) -> bool:
    """Return True for chunked-range, reset, fragment, or stall errors (never hard timeouts)."""
    if isinstance(exc, TimeoutError):
        return False
    if isinstance(exc, ConnectionResetError):
        return True
    if is_cloudflare_or_bot_403_error(exc) or is_youtube_bot_check_error(exc):
        return False
    msg = str(exc).lower()
    if any(marker in msg for marker in _RESTRICTED_MARKERS):
        return False
    return any(marker in msg for marker in _TRANSIENT_RANGE_CONN_MARKERS)


def _format_po_token_arg(token: str) -> str:
    cleaned = token.strip()
    if "+" in cleaned:
        client_part, _, token_part = cleaned.partition("+")
        if "." not in client_part:
            return f"{client_part.lower()}.gvs+{token_part}"
        return f"{client_part.lower()}+{token_part}"
    return f"web.gvs+{cleaned}"


def _format_po_token_args(raw_token: str | None) -> list[str]:
    """Parse one or more PO Token specs from OPERATOR_PO_TOKEN cleanly."""
    if not raw_token:
        return []
    cleaned = raw_token.strip()
    if len(cleaned) >= 2 and cleaned[0] == cleaned[-1] and cleaned[0] in {"'", '"'}:
        cleaned = cleaned[1:-1].strip()
    if not cleaned:
        return []
    return [_format_po_token_arg(part) for part in re.split(r"[\s,;]+", cleaned) if part.strip()]


def _build_youtube_client_fallback_opts(
    base_opts: dict[str, Any],
    *,
    drop_cookies: bool = False,
) -> dict[str, Any]:
    """Build YouTube fallback options trying alternate player clients cleanly."""
    fallback_opts = dict(base_opts)
    existing_args = dict(fallback_opts.get("extractor_args") or {})
    yt_args = dict(existing_args.get("youtube") or {})
    yt_args["player_client"] = ["android_vr", "tv"]
    existing_args["youtube"] = yt_args
    fallback_opts["extractor_args"] = existing_args
    if drop_cookies:
        fallback_opts.pop("cookiefile", None)
    fallback_opts.pop("http_chunk_size", None)
    fallback_opts.pop("external_downloader", None)
    fallback_opts.pop("external_downloader_args", None)
    return fallback_opts


def _clean_partial_files(workspace_dir: Path) -> None:
    for p in workspace_dir.iterdir():
        lower_name = p.name.lower()
        if p.is_file() and (
            lower_name.endswith((".part", ".ytdl", ".aria2", ".temp")) or ".frag" in lower_name
        ):
            p.unlink(missing_ok=True)


def _http_retry_sleep(n: int = 0, **kwargs: Any) -> float:
    _ = kwargs
    return float(min(0.5 + max(0, n) * 0.75, 2.5))


DEFAULT_720P_FORMAT_SELECTOR = (
    "bestvideo[height<=720][ext=mp4]+bestaudio[ext=m4a]/"
    "bestvideo[height<=720]+bestaudio/best[height<=720]/best"
)
DEFAULT_DIRECT_720P_FORMAT_SELECTOR = (
    "bestvideo[height<=720][filesize<50M][ext=mp4]+bestaudio[ext=m4a]/"
    "best[height<=720][filesize<50M][ext=mp4]/"
    "bestvideo[height<=720][ext=mp4]+bestaudio[ext=m4a]/"
    "bestvideo[height<=720]+bestaudio/best[height<=720]/best"
)
DEFAULT_HD_FORMAT_SELECTOR = (
    "bestvideo[height<=1080][ext=mp4]+bestaudio[ext=m4a]/"
    "bestvideo[height<=1080]+bestaudio/best[height<=1080]/bestvideo+bestaudio/best"
)
DEFAULT_AUDIO_FORMAT_SELECTOR = "bestaudio/best"


def _sanitize_video_format_selector(format_id: str) -> str:
    """Strip bare audio-only branches (e.g. '/bestaudio/') from video format selectors."""
    branches = [part.strip() for part in format_id.split("/") if part.strip()]
    kept = [
        branch
        for branch in branches
        if not (
            branch.lower() == "bestaudio"
            or (branch.lower().startswith("bestaudio[") and "+" not in branch)
        )
    ]
    if kept:
        return "/".join(kept)
    return DEFAULT_720P_FORMAT_SELECTOR


def _is_format_unavailable_retryable(exc: Exception) -> bool:
    """Return True when yt-dlp failed on a strict format selector (retry with resilient chain)."""
    msg = str(exc).lower()
    if "no video formats found" in msg or "no video could be found" in msg:
        return False
    return "requested format is not available" in msg or "format is not available" in msg


def _is_hls_format_selector(format_id: str) -> bool:
    lowered = format_id.lower()
    return "hls" in lowered or "m3u8" in lowered


def _resolve_nonempty_download(downloaded_path: Path, workspace_dir: Path) -> Path:
    """Return a non-empty downloaded file path or raise DownloadError for empty/missing output."""
    if downloaded_path.exists() and downloaded_path.stat().st_size > 0:
        return downloaded_path
    candidates = [p for p in workspace_dir.iterdir() if p.is_file() and p.stat().st_size > 0]
    if candidates:
        return max(candidates, key=lambda p: p.stat().st_size)
    raise yt_dlp.utils.DownloadError("ERROR: The downloaded file is empty")


def _classify_ytdlp_error(
    exc: Exception,
    *,
    cloudflare_challenged: bool = False,
    cookies_configured: bool = False,
    cookies_status: str | None = None,
    diagnostics: YtdlpDiagnosticSignals | None = None,
) -> MediaSaveoError:
    msg = str(exc).lower()
    if "ssrf_blocked:" in msg:
        return MediaSaveoError(ErrorCode.UNSAFE_DESTINATION, str(exc))
    diag = diagnostics or analyze_ytdlp_diagnostics((), (str(exc),))
    if is_youtube_bot_check_error(exc):
        if diag.cookies_rotated:
            user_msg = (
                "YouTube datacenter/server bot verification rejected the server cookies because "
                "YouTube rotated or invalidated the session. Re-export fresh Netscape cookies from "
                "an isolated private session (OPERATOR_COOKIES_PATH) or configure a valid PO token "
                "(OPERATOR_PO_TOKEN) on the server."
            )
        elif cookies_configured:
            user_msg = (
                "YouTube datacenter/server bot verification blocked extraction even with "
                "configured server cookies. A refreshed operator cookie file "
                "(OPERATOR_COOKIES_PATH) or PO token (OPERATOR_PO_TOKEN) is required on the server."
            )
        elif cookies_status in {"missing", "unreadable", "expired", "invalid_format"}:
            user_msg = (
                "YouTube datacenter/server bot verification blocked extraction because the "
                "configured operator cookie file (OPERATOR_COOKIES_PATH) is missing, unreadable, "
                "expired, or invalid. A valid operator cookie file (OPERATOR_COOKIES_PATH) or "
                "PO token (OPERATOR_PO_TOKEN) is required on the server."
            )
        else:
            user_msg = (
                "YouTube datacenter/server bot verification blocked extraction. An operator "
                "cookie file (OPERATOR_COOKIES_PATH) or PO token (OPERATOR_PO_TOKEN) is required "
                "on the server."
            )
        return MediaSaveoError(
            ErrorCode.ACCESS_RESTRICTED,
            str(exc),
            user_message=user_msg,
        )
    if is_cloudflare_or_bot_403_error(exc) or (
        cloudflare_challenged and ("http error 403" in msg or "403: forbidden" in msg)
    ):
        return MediaSaveoError(
            ErrorCode.SOURCE_UNAVAILABLE,
            str(exc),
            user_message=(
                "This website blocked automated extraction (Cloudflare / anti-bot challenge). "
                "Please try again later."
            ),
        )
    if any(marker in msg for marker in _DRM_MARKERS):
        return MediaSaveoError(ErrorCode.ACCESS_RESTRICTED, str(exc))
    if any(marker in msg for marker in _GEO_MARKERS):
        return MediaSaveoError(
            ErrorCode.ACCESS_RESTRICTED,
            str(exc),
            user_message="This media is geo-restricted and not available from the server region.",
        )
    if any(marker in msg for marker in _LOGIN_OR_PRIVATE_MARKERS):
        return MediaSaveoError(
            ErrorCode.ACCESS_RESTRICTED,
            str(exc),
            user_message=(
                "This media is private, paywalled, or requires account login, "
                "which is not supported."
            ),
        )
    if any(marker in msg for marker in _HTTP_AUTH_STATUS_MARKERS):
        return MediaSaveoError(
            ErrorCode.ACCESS_RESTRICTED,
            str(exc),
            user_message="Access to this media was denied by the upstream server (HTTP 403/401).",
        )
    if "unsupported url" in msg:
        return MediaSaveoError(ErrorCode.SOURCE_UNSUPPORTED, str(exc))
    if "timed out" in msg or "timeout" in msg:
        return MediaSaveoError(ErrorCode.JOB_TIMEOUT, str(exc))
    if (
        "requested format is not available" in msg
        or "format is not available" in msg
        or "no video formats found" in msg
        or "no video could be found" in msg
        or "only images are available" in msg
        or diag.n_challenge_failed
        or diag.sabr_only
        or diag.images_only
    ):
        if diag.n_challenge_failed:
            fmt_user_msg = (
                "YouTube stream extraction failed because the server JavaScript challenge solver "
                "could not unlock playable video or audio streams. Please try again later."
            )
            return MediaSaveoError(
                ErrorCode.FORMAT_UNAVAILABLE,
                str(exc),
                user_message=fmt_user_msg,
            )
        if diag.sabr_only or diag.images_only or diag.storyboard_only:
            fmt_user_msg = (
                "No downloadable video or audio streams were returned for this video "
                "(only storyboard previews or SABR-restricted streams were available for this "
                "session/IP). Please try another link or try again later."
            )
            return MediaSaveoError(
                ErrorCode.FORMAT_UNAVAILABLE,
                str(exc),
                user_message=fmt_user_msg,
            )
        return MediaSaveoError(ErrorCode.FORMAT_UNAVAILABLE, str(exc))
    return MediaSaveoError(ErrorCode.SOURCE_UNAVAILABLE, str(exc))


class YtDlpAdapter(BaseProviderAdapter):
    """Non-blocking yt-dlp adapter with SSRF validation, playlist caps, and operator cookies."""

    provider_id = "ytdlp"

    def __init__(
        self,
        *,
        operator_cookies_path: Path | None = None,
        operator_po_token: str | None = None,
        operator_youtube_proxy_url: str | None = None,
        allow_non_standard_ports: bool = False,
        discover_timeout_seconds: int = 45,
        download_timeout_seconds: int = 900,
        concurrent_fragments: int = 6,
        http_chunk_size: int = 10 * 1024 * 1024,
        external_downloader: str | None = "auto",
    ) -> None:
        self._operator_cookies_path = operator_cookies_path
        self._cookies_status_var: ContextVar[str] = ContextVar(
            f"ytdlp_cookies_status_{id(self)}",
            default="not_configured",
        )
        self._download_metadata_var: ContextVar[dict[str, Any] | None] = ContextVar(
            f"ytdlp_download_metadata_{id(self)}",
            default=None,
        )
        self._download_abort_var: ContextVar[threading.Event | None] = ContextVar(
            f"ytdlp_download_abort_{id(self)}",
            default=None,
        )
        self._operator_po_token: str | None = _clean_optional_config_str(operator_po_token)
        self._operator_youtube_proxy_url: str | None = _clean_optional_config_str(
            operator_youtube_proxy_url
        )
        self._allow_non_standard_ports = allow_non_standard_ports
        self._discover_timeout = discover_timeout_seconds
        self._download_timeout = download_timeout_seconds
        self._concurrent_fragments = max(1, concurrent_fragments)
        self._http_chunk_size = max(0, http_chunk_size)
        self._external_downloader = external_downloader

    def can_handle(self, url: str) -> bool:
        return url.strip().lower().startswith(("http://", "https://"))

    def _base_ydl_opts(self, *, target_url: str | None = None) -> dict[str, Any]:
        opts: dict[str, Any] = {
            "quiet": True,
            "no_warnings": True,
            "no_color": True,
            "restrictfilenames": True,
            "nopart": True,
            "continuedl": False,
            "overwrites": True,
            "socket_timeout": 8,
            "retries": 2,
            "fragment_retries": 2,
            "extractor_retries": 1,
            "file_access_retries": 2,
            "retry_sleep_functions": {
                "http": _http_retry_sleep,
                "fragment": _http_retry_sleep,
                "extractor": _http_retry_sleep,
                "file_access": _http_retry_sleep,
            },
            "concurrent_fragment_downloads": self._concurrent_fragments,
            "buffersize": 65_536,
            "http_headers": {
                "User-Agent": DEFAULT_BROWSER_USER_AGENT,
                "Accept-Language": "en-US,en;q=0.9",
            },
            "exec_cmd": None,
        }
        if self._http_chunk_size > 0:
            opts["http_chunk_size"] = self._http_chunk_size
        cookies_file, cookies_health = inspect_operator_cookies(
            self._operator_cookies_path,
            require_valid_netscape=True,
        )
        cookies_status_val = "active" if cookies_file is not None else cookies_health.status
        self._cookies_status_var.set(cookies_status_val)
        if cookies_file is not None:
            opts["cookiefile"] = str(cookies_file)
        js_caps = inspect_ytdlp_js_capabilities()
        if js_caps.js_runtimes:
            opts["js_runtimes"] = {rt: {} for rt in js_caps.js_runtimes}
        if js_caps.remote_components:
            opts["remote_components"] = list(js_caps.remote_components)
        po_tokens = _format_po_token_args(self._operator_po_token)
        if po_tokens:
            opts["extractor_args"] = {"youtube": {"po_token": po_tokens}}
        if target_url and is_youtube_url(target_url) and self._operator_youtube_proxy_url:
            opts["proxy"] = self._operator_youtube_proxy_url
        return opts

    def _log_extraction_diagnostics(
        self,
        *,
        stage: str,
        diagnostics: YtdlpDiagnosticSignals,
        cookies_configured: bool,
        cookies_status: str,
        job_id: str | None = None,
    ) -> None:
        """Emit structured diagnostics for JS n-challenge, SABR, rotated cookies, or PO token."""
        if not diagnostics.has_extraction_issue:
            return
        js_caps = inspect_ytdlp_js_capabilities()
        extra: dict[str, object] = {"job_id": job_id} if job_id is not None else {}
        if diagnostics.cookies_rotated:
            hint = (
                "YouTube reported rotated/invalidated account cookies; re-export cookies from a "
                "fresh incognito/private browser session and/or configure OPERATOR_PO_TOKEN."
            )
        elif diagnostics.po_token_issue:
            hint = (
                "Check OPERATOR_PO_TOKEN format (CLIENT.CONTEXT+TOKEN or bare base64url GVS token)."
            )
        elif diagnostics.n_challenge_failed:
            hint = (
                "Install Node.js (>=22) or Deno and yt-dlp[default] (yt-dlp-ejs) so YouTube "
                "n-challenge JS decoding succeeds cleanly."
            )
        elif diagnostics.sabr_only or diagnostics.images_only or diagnostics.storyboard_only:
            hint = (
                "YouTube returned SABR-restricted or storyboard-only formats for this session/IP; "
                "ensure JS runtime/yt-dlp-ejs and fresh OPERATOR_COOKIES_PATH or OPERATOR_PO_TOKEN."
            )
        else:
            hint = "Check JS runtime and operator YouTube configuration."
        logger.warning(
            "ytdlp_youtube_extraction_diagnostics",
            stage=stage,
            n_challenge_failed=diagnostics.n_challenge_failed,
            sabr_only=diagnostics.sabr_only,
            images_only=diagnostics.images_only,
            storyboard_only=diagnostics.storyboard_only,
            cookies_rotated=diagnostics.cookies_rotated,
            po_token_issue=diagnostics.po_token_issue,
            js_runtimes=list(js_caps.js_runtimes),
            has_ejs_package=js_caps.has_ejs_package,
            cookies_configured=cookies_configured,
            cookies_status=cookies_status,
            has_po_token=bool(self._operator_po_token),
            has_youtube_proxy=bool(self._operator_youtube_proxy_url),
            hint=hint,
            **extra,
        )

    def _wrap_ydl_ssrf_guard(self, ydl: Any, opts: dict[str, Any]) -> Any:
        has_proxy = bool(opts.get("proxy"))
        allow_ports = self._allow_non_standard_ports

        def _guard_url(candidate_url: object) -> None:
            if not isinstance(candidate_url, str) or not candidate_url:
                return
            try:
                validate_url_sync(
                    candidate_url,
                    allow_non_standard_ports=allow_ports,
                    skip_dns=has_proxy,
                )
            except SSRFError as exc:
                raise yt_dlp.utils.DownloadError(f"SSRF_BLOCKED: {exc}") from exc

        def _guard_abort() -> None:
            abort_ev = self._download_abort_var.get()
            if abort_ev is not None and abort_ev.is_set():
                raise yt_dlp.utils.DownloadCancelled("Download aborted by cancellation or timeout.")

        orig_urlopen = getattr(ydl, "urlopen", None)
        if callable(orig_urlopen):

            def guarded_urlopen(req: Any) -> Any:
                _guard_abort()
                req_url = req if isinstance(req, str) else getattr(req, "url", None)
                _guard_url(req_url)
                resp = orig_urlopen(req)
                final_url = getattr(resp, "url", None)
                try:
                    _guard_url(final_url)
                except Exception:
                    with contextlib.suppress(Exception):
                        resp.close()
                    raise
                return resp

            ydl.urlopen = guarded_urlopen

        director = getattr(ydl, "_request_director", None)
        orig_send = getattr(director, "send", None) if director is not None else None
        if director is not None and callable(orig_send):

            def guarded_send(req: Any) -> Any:
                _guard_abort()
                req_url = req if isinstance(req, str) else getattr(req, "url", None)
                _guard_url(req_url)
                resp = orig_send(req)
                final_url = getattr(resp, "url", None)
                try:
                    _guard_url(final_url)
                except Exception:
                    with contextlib.suppress(Exception):
                        resp.close()
                    raise
                return resp

            director.send = guarded_send
        return ydl

    def _validate_extracted_info_urls(self, info: dict[str, Any]) -> None:
        allow_ports = self._allow_non_standard_ports
        urls_to_check: list[str] = []
        for top_key in ("url", "manifest_url"):
            val = info.get(top_key)
            if isinstance(val, str) and val.strip():
                urls_to_check.append(val)
        formats = info.get("formats")
        if isinstance(formats, list):
            for fmt in formats:
                if not isinstance(fmt, dict):
                    continue
                for fmt_key in ("url", "manifest_url"):
                    val = fmt.get(fmt_key)
                    if isinstance(val, str) and val.strip():
                        urls_to_check.append(val)
        for candidate in urls_to_check:
            scheme = urlsplit(candidate.strip()).scheme.lower()
            if not scheme:
                continue
            try:
                validate_url_sync(
                    candidate,
                    allow_non_standard_ports=allow_ports,
                    skip_dns=True,
                )
            except SSRFError as exc:
                raise MediaSaveoError(ErrorCode.UNSAFE_DESTINATION, str(exc)) from exc

    def _extract_info_sync(self, url: str, opts: dict[str, Any]) -> dict[str, Any]:
        with yt_dlp.YoutubeDL(opts) as ydl:
            self._wrap_ydl_ssrf_guard(ydl, opts)
            info = ydl.extract_info(url, download=False)
            if not isinstance(info, dict):
                return {}
            try:
                self._validate_extracted_info_urls(info)
            except MediaSaveoError as exc:
                raise yt_dlp.utils.DownloadError(f"SSRF_BLOCKED: {exc.detail}") from exc
            return info

    def _download_sync(
        self,
        url: str,
        opts: dict[str, Any],
    ) -> Path:
        with yt_dlp.YoutubeDL(opts) as ydl:
            self._wrap_ydl_ssrf_guard(ydl, opts)
            info = ydl.extract_info(url, download=True)
            if not isinstance(info, dict):
                raise MediaSaveoError(
                    ErrorCode.PROCESSING_FAILED, "yt-dlp returned empty metadata."
                )
            duration_raw = info.get("duration")
            meta_payload: dict[str, Any] = {
                "title": str(info.get("title") or info.get("fulltitle") or "").strip()[:512],
                "duration_seconds": (
                    int(duration_raw) if isinstance(duration_raw, (int, float)) else None
                ),
                "webpage_url": str(info.get("webpage_url") or url),
                "ext": str(info.get("ext") or "mp4"),
                "extractor": str(info.get("extractor_key") or info.get("extractor") or ""),
            }
            bucket = self._download_metadata_var.get()
            if bucket is not None:
                bucket.clear()
                bucket.update(meta_payload)
            filename = ydl.prepare_filename(info)
            return Path(filename)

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

        t_start = time.perf_counter()
        target_url = norm.normalized_url
        redirect_ms = 0.0
        redirect_cache_hit = False
        if is_pin_shortlink(target_url):
            t_redir = time.perf_counter()
            if expand_short_url_safely is not _DEFAULT_EXPAND_SHORT_URL_SAFELY:
                target_url = await expand_short_url_safely(
                    target_url,
                    allow_non_standard_ports=self._allow_non_standard_ports,
                )
                redirect_cache_hit = False
            else:
                target_url, redirect_cache_hit = await expand_short_url_with_cache(
                    target_url,
                    allow_non_standard_ports=self._allow_non_standard_ports,
                )
            redirect_ms = (
                0.0 if redirect_cache_hit else round((time.perf_counter() - t_redir) * 1000.0, 2)
            )

        is_yt = is_youtube_url(target_url) or is_youtube_url(url)
        yt_proxy_target = _first_youtube_url(target_url, url)
        opts = self._base_ydl_opts(target_url=yt_proxy_target)
        ydl_logger = _YtdlpCallLogger()
        opts["logger"] = ydl_logger
        opts["http_headers"] = build_request_headers(target_url)
        opts.update(
            {
                "skip_download": True,
                "extract_flat": "in_playlist",
                "lazy_playlist": True,
                "playlistend": max_items,
                "writesubtitles": False,
                "writeautomaticsub": False,
                "getcomments": False,
            }
        )

        cookies_active = "cookiefile" in opts
        cookies_status = "active" if cookies_active else self._cookies_status_var.get()

        info: dict[str, Any] = {}
        diagnostics = YtdlpDiagnosticSignals()
        t_extract = time.perf_counter()
        try:
            info = await asyncio.wait_for(
                asyncio.to_thread(self._extract_info_sync, target_url, opts),
                timeout=self._discover_timeout,
            )
            raw_formats = (
                info.get("formats")
                if isinstance(info, dict) and isinstance(info.get("formats"), list)
                else []
            )
            diagnostics = analyze_ytdlp_diagnostics(
                ydl_logger.warnings,
                ydl_logger.errors,
                formats=raw_formats,
            )
            if is_yt and diagnostics.has_extraction_issue:
                self._log_extraction_diagnostics(
                    stage="discovery",
                    diagnostics=diagnostics,
                    cookies_configured=cookies_active,
                    cookies_status=cookies_status,
                )
                if diagnostics.storyboard_only or diagnostics.images_only:
                    fb_logger = _YtdlpCallLogger()
                    yt_fallback_opts = _build_youtube_client_fallback_opts(opts)
                    yt_fallback_opts["logger"] = fb_logger
                    try:
                        fb_info = await asyncio.wait_for(
                            asyncio.to_thread(
                                self._extract_info_sync, target_url, yt_fallback_opts
                            ),
                            timeout=self._discover_timeout,
                        )
                        fb_raw_formats = (
                            fb_info.get("formats")
                            if isinstance(fb_info, dict)
                            and isinstance(fb_info.get("formats"), list)
                            else []
                        )
                        fb_diag = analyze_ytdlp_diagnostics(
                            [*ydl_logger.warnings, *fb_logger.warnings],
                            [*ydl_logger.errors, *fb_logger.errors],
                            formats=fb_raw_formats,
                        )
                        if fb_info and not fb_diag.storyboard_only:
                            info = fb_info
                            diagnostics = fb_diag
                        else:
                            diagnostics = fb_diag
                            raise _classify_ytdlp_error(
                                yt_dlp.utils.DownloadError(
                                    "ERROR: Only images are available for download"
                                ),
                                cookies_configured=cookies_active,
                                cookies_status=cookies_status,
                                diagnostics=diagnostics,
                            )
                    except TimeoutError as yt_to_exc:
                        raise MediaSaveoError(
                            ErrorCode.JOB_TIMEOUT, "Metadata discovery timed out."
                        ) from yt_to_exc
                    except (yt_dlp.utils.DownloadError, yt_dlp.utils.YoutubeDLError) as yt_exc:
                        merged_diag = analyze_ytdlp_diagnostics(
                            [*ydl_logger.warnings, *fb_logger.warnings],
                            [*ydl_logger.errors, *fb_logger.errors, str(yt_exc)],
                        )
                        raise _classify_ytdlp_error(
                            yt_exc,
                            cookies_configured=cookies_active,
                            cookies_status=cookies_status,
                            diagnostics=merged_diag,
                        ) from yt_exc
        except TimeoutError as exc:
            raise MediaSaveoError(ErrorCode.JOB_TIMEOUT, "Metadata discovery timed out.") from exc
        except (yt_dlp.utils.DownloadError, yt_dlp.utils.YoutubeDLError) as exc:
            diagnostics = analyze_ytdlp_diagnostics(
                ydl_logger.warnings,
                [*ydl_logger.errors, str(exc)],
            )
            if is_yt and diagnostics.has_extraction_issue:
                self._log_extraction_diagnostics(
                    stage="discovery",
                    diagnostics=diagnostics,
                    cookies_configured=cookies_active,
                    cookies_status=cookies_status,
                )
            if is_yt and is_youtube_bot_check_error(exc):
                logger.warning(
                    "ytdlp_youtube_bot_check",
                    stage="discovery",
                    cookies_configured=cookies_active,
                    cookies_status=cookies_status,
                    cookies_rotated=diagnostics.cookies_rotated,
                    po_token_issue=diagnostics.po_token_issue,
                    has_po_token=self._operator_po_token is not None,
                    has_youtube_proxy=bool(self._operator_youtube_proxy_url),
                    hint=(
                        "Configure valid Netscape OPERATOR_COOKIES_PATH (from an isolated private "
                        "session) and OPERATOR_PO_TOKEN if YouTube datacenter bot verification "
                        "persists."
                    ),
                )
                fb_logger = _YtdlpCallLogger()
                yt_fallback_opts = _build_youtube_client_fallback_opts(
                    opts,
                    drop_cookies=diagnostics.cookies_rotated,
                )
                yt_fallback_opts["logger"] = fb_logger
                try:
                    info = await asyncio.wait_for(
                        asyncio.to_thread(self._extract_info_sync, target_url, yt_fallback_opts),
                        timeout=self._discover_timeout,
                    )
                except TimeoutError as yt_to_exc:
                    raise MediaSaveoError(
                        ErrorCode.JOB_TIMEOUT, "Metadata discovery timed out."
                    ) from yt_to_exc
                except (yt_dlp.utils.DownloadError, yt_dlp.utils.YoutubeDLError) as yt_exc:
                    diagnostics = analyze_ytdlp_diagnostics(
                        [*ydl_logger.warnings, *fb_logger.warnings],
                        [*ydl_logger.errors, *fb_logger.errors, str(yt_exc)],
                    )
                    exc = yt_exc
            elif is_yt and (
                diagnostics.has_extraction_issue or _is_format_unavailable_retryable(exc)
            ):
                fb_logger = _YtdlpCallLogger()
                yt_fallback_opts = _build_youtube_client_fallback_opts(opts)
                yt_fallback_opts["logger"] = fb_logger
                try:
                    fb_info = await asyncio.wait_for(
                        asyncio.to_thread(self._extract_info_sync, target_url, yt_fallback_opts),
                        timeout=self._discover_timeout,
                    )
                    fb_raw_formats = (
                        fb_info.get("formats")
                        if isinstance(fb_info, dict) and isinstance(fb_info.get("formats"), list)
                        else []
                    )
                    fb_diag = analyze_ytdlp_diagnostics(
                        [*ydl_logger.warnings, *fb_logger.warnings],
                        [*ydl_logger.errors, *fb_logger.errors],
                        formats=fb_raw_formats,
                    )
                    if fb_info and not fb_diag.storyboard_only:
                        info = fb_info
                        diagnostics = fb_diag
                    else:
                        diagnostics = fb_diag
                except TimeoutError as yt_to_exc:
                    raise MediaSaveoError(
                        ErrorCode.JOB_TIMEOUT, "Metadata discovery timed out."
                    ) from yt_to_exc
                except (yt_dlp.utils.DownloadError, yt_dlp.utils.YoutubeDLError) as yt_exc:
                    diagnostics = analyze_ytdlp_diagnostics(
                        [*ydl_logger.warnings, *fb_logger.warnings],
                        [*ydl_logger.errors, *fb_logger.errors, str(yt_exc)],
                    )
                    exc = yt_exc

            cloudflare_challenged = is_cloudflare_or_bot_403_error(exc)
            if not info and cloudflare_challenged:
                impersonate_target = resolve_impersonate_target()
                if impersonate_target is not None:
                    logger.warning(
                        "ytdlp_discovery_cloudflare_impersonate_retry",
                        error=str(exc),
                    )
                    imp_opts = _build_impersonate_opts(opts, impersonate_target)
                    try:
                        info = await asyncio.wait_for(
                            asyncio.to_thread(self._extract_info_sync, target_url, imp_opts),
                            timeout=self._discover_timeout,
                        )
                    except TimeoutError as imp_to_exc:
                        raise MediaSaveoError(
                            ErrorCode.JOB_TIMEOUT, "Metadata discovery timed out."
                        ) from imp_to_exc
                    except (yt_dlp.utils.DownloadError, yt_dlp.utils.YoutubeDLError) as imp_exc:
                        exc = imp_exc
                else:
                    logger.info("ytdlp_impersonate_unavailable", stage="discovery")

            if not info:
                classified = _classify_ytdlp_error(
                    exc,
                    cloudflare_challenged=cloudflare_challenged,
                    cookies_configured=cookies_active,
                    cookies_status=cookies_status,
                    diagnostics=diagnostics,
                )
                if (is_pinterest_url(target_url) or cloudflare_challenged) and classified.code in {
                    ErrorCode.ACCESS_RESTRICTED,
                    ErrorCode.SOURCE_UNSUPPORTED,
                    ErrorCode.SOURCE_UNAVAILABLE,
                    ErrorCode.FORMAT_UNAVAILABLE,
                }:
                    with contextlib.suppress(MediaSaveoError):
                        pin_fallback = await discover_webpage_fallback(
                            target_url,
                            allow_non_standard_ports=self._allow_non_standard_ports,
                        )
                        if pin_fallback is not None:
                            fb_extract_ms = round((time.perf_counter() - t_extract) * 1000.0, 2)
                            return pin_fallback.model_copy(
                                update={"redirect_ms": redirect_ms, "extract_ms": fb_extract_ms}
                            )
                raise classified from exc
        extract_ms = round((time.perf_counter() - t_extract) * 1000.0, 2)
        logger.info(
            "ytdlp_discovery_timings",
            redirect_ms=redirect_ms,
            redirect_cache_hit=redirect_cache_hit,
            extract_ms=extract_ms,
            discovery_ms=round((time.perf_counter() - t_start) * 1000.0, 2),
        )

        if not info and is_pinterest_url(target_url):
            with contextlib.suppress(MediaSaveoError):
                pin_fallback = await discover_webpage_fallback(
                    target_url,
                    allow_non_standard_ports=self._allow_non_standard_ports,
                )
                if pin_fallback is not None:
                    return pin_fallback.model_copy(
                        update={"redirect_ms": redirect_ms, "extract_ms": extract_ms}
                    )

        if not info:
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

        entries = info.get("entries")
        if isinstance(entries, list):
            capped_entries = [e for e in entries if isinstance(e, dict)][:max_items]
            total_count = int(info.get("playlist_count") or len(entries))
            was_truncated = total_count > len(capped_entries)
            items = [
                self._entry_to_media_item(entry, index=idx, fallback_url=norm.normalized_url)
                for idx, entry in enumerate(capped_entries)
            ]
        else:
            total_count = 1
            was_truncated = False
            items = [self._entry_to_media_item(info, index=0, fallback_url=norm.normalized_url)]

        if not items:
            count_kind = DiscoveryCountKind.ZERO
        elif len(items) == 1:
            count_kind = DiscoveryCountKind.SINGLE
        else:
            count_kind = DiscoveryCountKind.MULTIPLE

        return DiscoveryResult(
            provider_id=self.provider_id,
            normalized_url=norm.normalized_url,
            url_hash=norm.url_hash,
            count_kind=count_kind,
            items=items,
            total_available_count=total_count,
            was_truncated=was_truncated,
            redirect_ms=redirect_ms,
            extract_ms=extract_ms,
        )

    def _entry_to_media_item(
        self,
        entry: dict[str, Any],
        *,
        index: int,
        fallback_url: str,
    ) -> MediaItem:
        duration_raw = entry.get("duration")
        duration = int(duration_raw) if isinstance(duration_raw, (int, float)) else None
        raw_formats = entry.get("formats")
        formats = (
            normalize_ytdlp_formats(raw_formats, duration_seconds=duration)
            if isinstance(raw_formats, list)
            else []
        )
        source_url = str(entry.get("webpage_url") or entry.get("url") or fallback_url)
        return MediaItem(
            item_index=index,
            source_id=str(entry.get("id")) if entry.get("id") else None,
            title=str(entry.get("title") or f"Media {index + 1}")[:512],
            source_url=source_url,
            webpage_url=str(entry.get("webpage_url") or fallback_url),
            thumbnail_url=str(entry.get("thumbnail")) if entry.get("thumbnail") else None,
            uploader=str(entry.get("uploader")) if entry.get("uploader") else None,
            duration_seconds=duration,
            is_live=bool(entry.get("is_live", False)),
            formats=formats,
        )

    async def _try_download_direct_stream(
        self,
        request: ProcessingRequest,
        workspace_dir: Path,
        *,
        progress_cb: ProgressCallback | None = None,
    ) -> Path | None:
        """Stream pre-resolved direct HTTP/HTTPS progressive media URL, skipping 2nd yt-dlp run."""
        direct_url = request.selected_format.direct_url
        if not direct_url or request.selected_format.needs_merge:
            return None
        if _is_hls_format_selector(direct_url):
            return None

        ext = request.selected_format.ext or "mp4"
        dest_path = workspace_dir / f"direct_stream.{ext}"
        try:
            target = await validate_url(
                direct_url,
                allow_non_standard_ports=self._allow_non_standard_ports,
            )
            client = get_shared_http_client()
            current_url = target.url
            for hop in range(1, 7):
                await verify_pinned_ip(target)
                headers = build_request_headers(current_url)
                async with client.stream(
                    "GET",
                    current_url,
                    headers=headers,
                    follow_redirects=False,
                    timeout=httpx.Timeout(connect=3.0, read=15.0, write=5.0, pool=3.0),
                ) as resp:
                    if resp.is_redirect and "location" in resp.headers:
                        target = await validate_redirect_hop(
                            resp.headers["location"],
                            current_url,
                            hop_count=hop,
                            max_hops=5,
                            allow_non_standard_ports=self._allow_non_standard_ports,
                        )
                        current_url = target.url
                        continue
                    if resp.status_code >= 400:
                        return None
                    ctype = resp.headers.get("content-type", "").split(";")[0].strip().lower()
                    if "html" in ctype or ctype == "application/vnd.apple.mpegurl":
                        return None
                    total_raw = resp.headers.get("content-length")
                    total_bytes = int(total_raw) if total_raw and total_raw.isdigit() else None
                    if total_bytes is not None and total_bytes > request.max_file_size_bytes:
                        raise MediaSaveoError(
                            ErrorCode.FILE_TOO_LARGE, "Remote media exceeds max size."
                        )
                    written = 0
                    with dest_path.open("wb") as handle:
                        async for chunk in resp.aiter_bytes(chunk_size=65_536):
                            written += len(chunk)
                            if written > request.max_file_size_bytes:
                                dest_path.unlink(missing_ok=True)
                                raise MediaSaveoError(
                                    ErrorCode.FILE_TOO_LARGE,
                                    "Streamed media exceeded maximum file size.",
                                )
                            handle.write(chunk)
                            if progress_cb is not None:
                                await progress_cb(written, total_bytes)
                    if dest_path.exists() and dest_path.stat().st_size > 0:
                        return dest_path
                    return None
        except MediaSaveoError as exc:
            if exc.code == ErrorCode.FILE_TOO_LARGE:
                raise
            dest_path.unlink(missing_ok=True)
            return None
        except (SSRFError, httpx.HTTPError, ValueError, OSError):
            dest_path.unlink(missing_ok=True)
            return None
        return None

    async def download(
        self,
        request: ProcessingRequest,
        workspace_dir: Path,
        *,
        progress_cb: ProgressCallback | None = None,
        metadata_out: dict[str, Any] | None = None,
    ) -> Path:
        try:
            await validate_url(
                request.source_url,
                allow_non_standard_ports=self._allow_non_standard_ports,
            )
        except SSRFError as exc:
            raise MediaSaveoError(ErrorCode.UNSAFE_DESTINATION, str(exc)) from exc

        download_url = request.source_url
        if is_pin_shortlink(download_url):
            download_url, _redir_hit = await expand_short_url_with_cache(
                download_url,
                allow_non_standard_ports=self._allow_non_standard_ports,
            )

        is_yt_source = is_youtube_url(download_url) or is_youtube_url(request.source_url)
        yt_proxy_target = _first_youtube_url(download_url, request.source_url)
        fast_path: Path | None = None
        if not (is_yt_source and self._operator_youtube_proxy_url):
            fast_path = await self._try_download_direct_stream(
                request,
                workspace_dir,
                progress_cb=progress_cb,
            )
        if fast_path is not None:
            return fast_path

        loop = asyncio.get_running_loop()
        last_hook_emit = 0.0

        def _hook(data: dict[str, Any]) -> None:
            nonlocal last_hook_emit
            abort_ev = self._download_abort_var.get()
            if abort_ev is not None and abort_ev.is_set():
                raise yt_dlp.utils.DownloadCancelled("Download aborted by cancellation or timeout.")
            if progress_cb is None:
                return
            status = data.get("status")
            if status not in {"downloading", "finished"}:
                return
            now = time.monotonic()
            if status == "downloading" and last_hook_emit > 0.0 and (now - last_hook_emit) < 0.5:
                return
            last_hook_emit = now
            downloaded = int(data.get("downloaded_bytes") or 0)
            total = data.get("total_bytes") or data.get("total_bytes_estimate")
            total_int = int(total) if isinstance(total, (int, float)) else None
            if status == "finished" and total_int is not None and downloaded == 0:
                downloaded = total_int
            cb = progress_cb

            async def _emit() -> None:
                with contextlib.suppress(Exception):
                    await cb(downloaded, total_int)

            with contextlib.suppress(RuntimeError):
                asyncio.run_coroutine_threadsafe(_emit(), loop)

        req_fmt = (
            (request.selected_format.format_id or DEFAULT_AUDIO_FORMAT_SELECTOR)
            if request.selected_format.is_audio_only
            else _sanitize_video_format_selector(request.selected_format.format_id)
        )
        is_hls_req = _is_hls_format_selector(req_fmt)
        is_pin_source = is_pinterest_url(download_url) or is_pinterest_url(request.source_url)
        opts = self._base_ydl_opts(target_url=yt_proxy_target)
        ydl_logger = _YtdlpCallLogger()
        opts["logger"] = ydl_logger
        opts["http_headers"] = build_request_headers(download_url)
        if is_hls_req or is_pin_source:
            opts.pop("http_chunk_size", None)
        opts.update(
            {
                "format": req_fmt,
                "outtmpl": str(workspace_dir / "%(id)s.%(ext)s"),
                "max_filesize": request.max_file_size_bytes,
                "progress_hooks": [_hook],
                "noplaylist": True,
                "playlist_items": "1",
            }
        )
        if not request.selected_format.is_audio_only:
            opts["merge_output_format"] = "mp4"

        ext_dl = resolve_external_downloader(self._external_downloader)
        if (
            ext_dl == "aria2c"
            and "+" not in req_fmt
            and not is_hls_req
            and not is_pin_source
            and "proxy" not in opts
        ):
            opts["external_downloader"] = "aria2c"
            opts["external_downloader_args"] = {
                "default": [
                    "--max-connection-per-server=8",
                    "--split=8",
                    "--min-split-size=1M",
                    "--connect-timeout=15",
                    "--timeout=30",
                    "--summary-interval=0",
                ]
            }

        async def _execute_attempt(attempt_opts: dict[str, Any]) -> Path:
            meta_bucket: dict[str, Any] = {}
            abort_ev = threading.Event()
            meta_token = self._download_metadata_var.set(meta_bucket)
            abort_token = self._download_abort_var.set(abort_ev)
            try:
                candidate = await asyncio.wait_for(
                    asyncio.to_thread(self._download_sync, download_url, attempt_opts),
                    timeout=self._download_timeout,
                )
                resolved = _resolve_nonempty_download(candidate, workspace_dir)
                if metadata_out is not None and meta_bucket:
                    metadata_out.update(meta_bucket)
                return resolved
            except asyncio.CancelledError:
                abort_ev.set()
                _clean_partial_files(workspace_dir)
                raise
            except TimeoutError as to_exc:
                abort_ev.set()
                _clean_partial_files(workspace_dir)
                raise MediaSaveoError(
                    ErrorCode.JOB_TIMEOUT,
                    "Media download timed out.",
                ) from to_exc
            finally:
                abort_ev.set()
                self._download_abort_var.reset(abort_token)
                self._download_metadata_var.reset(meta_token)

        def _resilient_fallback_selector() -> str:
            if request.selected_format.is_audio_only:
                return DEFAULT_AUDIO_FORMAT_SELECTOR
            if (request.selected_format.height or 0) > 720 or (
                request.selected_format.format_signature == "best_hd"
            ):
                return DEFAULT_HD_FORMAT_SELECTOR
            return DEFAULT_720P_FORMAT_SELECTOR

        try:
            downloaded_path = await _execute_attempt(opts)
        except (TimeoutError, yt_dlp.utils.DownloadError, yt_dlp.utils.YoutubeDLError) as exc:
            cookies_active = "cookiefile" in opts
            cookies_status = "active" if cookies_active else self._cookies_status_var.get()
            diagnostics = analyze_ytdlp_diagnostics(
                ydl_logger.warnings,
                [*ydl_logger.errors, str(exc)],
            )
            if is_yt_source and diagnostics.has_extraction_issue:
                self._log_extraction_diagnostics(
                    stage="download",
                    job_id=request.job_id,
                    diagnostics=diagnostics,
                    cookies_configured=cookies_active,
                    cookies_status=cookies_status,
                )
            if isinstance(
                exc, (yt_dlp.utils.DownloadError, yt_dlp.utils.YoutubeDLError)
            ) and is_youtube_bot_check_error(exc):
                logger.warning(
                    "ytdlp_youtube_bot_check",
                    job_id=request.job_id,
                    stage="download",
                    cookies_configured=cookies_active,
                    cookies_status=cookies_status,
                    cookies_rotated=diagnostics.cookies_rotated,
                    po_token_issue=diagnostics.po_token_issue,
                    has_po_token=self._operator_po_token is not None,
                    has_youtube_proxy=bool(self._operator_youtube_proxy_url),
                    hint=(
                        "Configure valid Netscape OPERATOR_COOKIES_PATH (from an isolated private "
                        "session) and OPERATOR_PO_TOKEN if YouTube datacenter bot verification "
                        "persists."
                    ),
                )
                _clean_partial_files(workspace_dir)
                fb_logger = _YtdlpCallLogger()
                yt_fallback_opts = _build_youtube_client_fallback_opts(
                    opts,
                    drop_cookies=diagnostics.cookies_rotated,
                )
                yt_fallback_opts["logger"] = fb_logger
                try:
                    downloaded_path = await _execute_attempt(yt_fallback_opts)
                    if downloaded_path.stat().st_size > request.max_file_size_bytes:
                        raise MediaSaveoError(
                            ErrorCode.FILE_TOO_LARGE, "Downloaded file exceeds max size limit."
                        )
                    return downloaded_path
                except TimeoutError as yt_to_exc:
                    raise MediaSaveoError(
                        ErrorCode.JOB_TIMEOUT, "Media download timed out."
                    ) from yt_to_exc
                except (yt_dlp.utils.DownloadError, yt_dlp.utils.YoutubeDLError) as yt_dl_exc:
                    merged_diag = analyze_ytdlp_diagnostics(
                        [*ydl_logger.warnings, *fb_logger.warnings],
                        [*ydl_logger.errors, *fb_logger.errors, str(yt_dl_exc)],
                    )
                    raise _classify_ytdlp_error(
                        yt_dl_exc,
                        cookies_configured=cookies_active,
                        cookies_status=cookies_status,
                        diagnostics=merged_diag,
                    ) from yt_dl_exc

            if (
                is_yt_source
                and isinstance(exc, (yt_dlp.utils.DownloadError, yt_dlp.utils.YoutubeDLError))
                and diagnostics.has_extraction_issue
            ):
                _clean_partial_files(workspace_dir)
                fb_logger = _YtdlpCallLogger()
                yt_fallback_opts = _build_youtube_client_fallback_opts(opts)
                yt_fallback_opts["logger"] = fb_logger
                try:
                    downloaded_path = await _execute_attempt(yt_fallback_opts)
                    if downloaded_path.stat().st_size > request.max_file_size_bytes:
                        raise MediaSaveoError(
                            ErrorCode.FILE_TOO_LARGE, "Downloaded file exceeds max size limit."
                        )
                    return downloaded_path
                except TimeoutError as yt_to_exc:
                    raise MediaSaveoError(
                        ErrorCode.JOB_TIMEOUT, "Media download timed out."
                    ) from yt_to_exc
                except (yt_dlp.utils.DownloadError, yt_dlp.utils.YoutubeDLError) as yt_dl_exc:
                    merged_diag = analyze_ytdlp_diagnostics(
                        [*ydl_logger.warnings, *fb_logger.warnings],
                        [*ydl_logger.errors, *fb_logger.errors, str(yt_dl_exc)],
                    )
                    raise _classify_ytdlp_error(
                        yt_dl_exc,
                        cookies_configured=cookies_active,
                        cookies_status=cookies_status,
                        diagnostics=merged_diag,
                    ) from yt_dl_exc

            cloudflare_challenged = isinstance(
                exc, (yt_dlp.utils.DownloadError, yt_dlp.utils.YoutubeDLError)
            ) and is_cloudflare_or_bot_403_error(exc)
            if cloudflare_challenged:
                impersonate_target = resolve_impersonate_target()
                if impersonate_target is not None:
                    logger.warning(
                        "ytdlp_download_cloudflare_impersonate_retry",
                        job_id=request.job_id,
                        error=str(exc),
                    )
                    _clean_partial_files(workspace_dir)
                    imp_opts = _build_impersonate_opts(opts, impersonate_target)
                    try:
                        downloaded_path = await _execute_attempt(imp_opts)
                        if downloaded_path.stat().st_size > request.max_file_size_bytes:
                            raise MediaSaveoError(
                                ErrorCode.FILE_TOO_LARGE, "Downloaded file exceeds max size limit."
                            )
                        return downloaded_path
                    except TimeoutError as imp_to_exc:
                        raise MediaSaveoError(
                            ErrorCode.JOB_TIMEOUT, "Media download timed out."
                        ) from imp_to_exc
                    except (yt_dlp.utils.DownloadError, yt_dlp.utils.YoutubeDLError) as imp_dl_exc:
                        raise _classify_ytdlp_error(
                            imp_dl_exc,
                            cloudflare_challenged=True,
                            cookies_configured=cookies_active,
                            cookies_status=cookies_status,
                            diagnostics=diagnostics,
                        ) from imp_dl_exc
                else:
                    logger.info(
                        "ytdlp_impersonate_unavailable",
                        job_id=request.job_id,
                        stage="download",
                    )

            if isinstance(
                exc, (yt_dlp.utils.DownloadError, yt_dlp.utils.YoutubeDLError)
            ) and _is_format_unavailable_retryable(exc):
                resilient_fmt = _resilient_fallback_selector()
                if resilient_fmt != req_fmt:
                    logger.warning(
                        "ytdlp_format_unavailable_fallback",
                        job_id=request.job_id,
                        original_format=req_fmt,
                        fallback_format=resilient_fmt,
                    )
                    _clean_partial_files(workspace_dir)
                    fb_logger = _YtdlpCallLogger()
                    fmt_retry_opts = dict(opts)
                    fmt_retry_opts["logger"] = fb_logger
                    fmt_retry_opts["format"] = resilient_fmt
                    fmt_retry_opts.pop("external_downloader", None)
                    fmt_retry_opts.pop("external_downloader_args", None)
                    if not request.selected_format.is_audio_only:
                        fmt_retry_opts["merge_output_format"] = "mp4"
                    try:
                        downloaded_path = await _execute_attempt(fmt_retry_opts)
                        if downloaded_path.stat().st_size > request.max_file_size_bytes:
                            raise MediaSaveoError(
                                ErrorCode.FILE_TOO_LARGE, "Downloaded file exceeds max size limit."
                            )
                        return downloaded_path
                    except TimeoutError as fmt_to_exc:
                        raise MediaSaveoError(
                            ErrorCode.JOB_TIMEOUT, "Media download timed out."
                        ) from fmt_to_exc
                    except yt_dlp.utils.DownloadError as fmt_dl_exc:
                        merged_diag = analyze_ytdlp_diagnostics(
                            [*ydl_logger.warnings, *fb_logger.warnings],
                            [*ydl_logger.errors, *fb_logger.errors, str(fmt_dl_exc)],
                        )
                        if is_yt_source and merged_diag.has_extraction_issue:
                            self._log_extraction_diagnostics(
                                stage="download",
                                job_id=request.job_id,
                                diagnostics=merged_diag,
                                cookies_configured=cookies_active,
                                cookies_status=cookies_status,
                            )
                        if not is_transient_range_or_conn_error(fmt_dl_exc):
                            raise _classify_ytdlp_error(
                                fmt_dl_exc,
                                cookies_configured=cookies_active,
                                cookies_status=cookies_status,
                                diagnostics=merged_diag,
                            ) from fmt_dl_exc
                        diagnostics = merged_diag
                        exc = fmt_dl_exc

            if not is_transient_range_or_conn_error(exc):
                if isinstance(exc, TimeoutError):
                    raise MediaSaveoError(
                        ErrorCode.JOB_TIMEOUT, "Media download timed out."
                    ) from exc
                raise _classify_ytdlp_error(
                    exc,
                    cookies_configured=cookies_active,
                    cookies_status=cookies_status,
                    diagnostics=diagnostics,
                ) from exc

            logger.warning(
                "ytdlp_range_or_conn_fallback",
                job_id=request.job_id,
                error=str(exc),
                original_format=req_fmt,
            )
            _clean_partial_files(workspace_dir)

            fallback_fmt = (
                f"{req_fmt}/{DEFAULT_AUDIO_FORMAT_SELECTOR}"
                if request.selected_format.is_audio_only
                else f"{req_fmt}/{DEFAULT_720P_FORMAT_SELECTOR}"
            )

            initial_err_lower = str(exc).lower()

            def _build_retry_opts(
                *,
                hls_ffmpeg: bool = False,
                err_lower: str = initial_err_lower,
            ) -> dict[str, Any]:
                retry_opts = self._base_ydl_opts(target_url=yt_proxy_target)
                retry_opts["http_headers"] = build_request_headers(download_url)
                retry_opts.pop("http_chunk_size", None)
                retry_opts.pop("external_downloader", None)
                retry_opts.pop("external_downloader_args", None)
                retry_fmt = fallback_fmt
                if (
                    hls_ffmpeg
                    and not request.selected_format.is_audio_only
                    and not retry_fmt.endswith("/best")
                ):
                    retry_fmt = f"{retry_fmt}/best"
                retry_opts.update(
                    {
                        "concurrent_fragment_downloads": 1,
                        "nopart": True,
                        "continuedl": False,
                        "format": retry_fmt,
                        "outtmpl": str(workspace_dir / "%(id)s.%(ext)s"),
                        "max_filesize": request.max_file_size_bytes,
                        "progress_hooks": [_hook],
                        "noplaylist": True,
                        "playlist_items": "1",
                    }
                )
                if not request.selected_format.is_audio_only:
                    retry_opts["merge_output_format"] = "mp4"
                if hls_ffmpeg:
                    retry_opts["hls_prefer_native"] = False
                    if is_hls_req or "hls" in err_lower or "m3u8" in err_lower:
                        retry_opts["external_downloader"] = {"m3u8": "ffmpeg"}
                    else:
                        retry_opts["external_downloader"] = {
                            "m3u8": "ffmpeg",
                            "http": "ffmpeg",
                            "https": "ffmpeg",
                        }
                return retry_opts

            try:
                downloaded_path = await _execute_attempt(_build_retry_opts())
            except (TimeoutError, yt_dlp.utils.DownloadError) as retry_exc:
                if not is_transient_range_or_conn_error(retry_exc):
                    if isinstance(retry_exc, TimeoutError):
                        raise MediaSaveoError(
                            ErrorCode.JOB_TIMEOUT, "Media download timed out."
                        ) from retry_exc
                    raise _classify_ytdlp_error(
                        retry_exc,
                        cookies_configured=cookies_active,
                        cookies_status=cookies_status,
                    ) from retry_exc

                retry_err_lower = str(retry_exc).lower()
                logger.warning(
                    "ytdlp_hls_ffmpeg_fallback",
                    job_id=request.job_id,
                    error=str(retry_exc),
                )
                _clean_partial_files(workspace_dir)
                try:
                    downloaded_path = await _execute_attempt(
                        _build_retry_opts(hls_ffmpeg=True, err_lower=retry_err_lower)
                    )
                except TimeoutError as hls_exc:
                    raise MediaSaveoError(
                        ErrorCode.JOB_TIMEOUT, "Media download timed out."
                    ) from hls_exc
                except yt_dlp.utils.DownloadError as hls_exc:
                    direct_recovered = await self._try_download_from_extracted_info(
                        download_url=download_url,
                        request=request,
                        workspace_dir=workspace_dir,
                        progress_cb=progress_cb,
                    )
                    if direct_recovered is None:
                        raise _classify_ytdlp_error(
                            hls_exc,
                            cookies_configured=cookies_active,
                            cookies_status=cookies_status,
                        ) from hls_exc
                    downloaded_path = direct_recovered

        if downloaded_path.stat().st_size > request.max_file_size_bytes:
            raise MediaSaveoError(
                ErrorCode.FILE_TOO_LARGE, "Downloaded file exceeds max size limit."
            )

        return downloaded_path

    async def _try_download_from_extracted_info(
        self,
        *,
        download_url: str,
        request: ProcessingRequest,
        workspace_dir: Path,
        progress_cb: ProgressCallback | None = None,
    ) -> Path | None:
        """Last-resort plain HTTP GET on best progressive stream URL when yt-dlp Range fails."""
        extract_opts = self._base_ydl_opts(
            target_url=_first_youtube_url(download_url, request.source_url)
        )
        extract_opts["http_headers"] = build_request_headers(download_url)
        extract_opts.update({"skip_download": True, "noplaylist": True})
        try:
            info = await asyncio.wait_for(
                asyncio.to_thread(self._extract_info_sync, download_url, extract_opts),
                timeout=min(20, self._discover_timeout),
            )
        except Exception:
            return None

        if not isinstance(info, dict):
            return None
        formats = info.get("formats")
        candidates: list[dict[str, Any]] = (
            [f for f in formats if isinstance(f, dict)] if isinstance(formats, list) else []
        )
        direct_candidates: list[dict[str, Any]] = []
        for f in candidates:
            u = f.get("url")
            proto = str(f.get("protocol") or "").lower()
            if not isinstance(u, str) or not u.startswith(("http://", "https://")):
                continue
            if "m3u8" in proto or _is_hls_format_selector(u):
                continue
            vcodec = str(f.get("vcodec") or "none").lower()
            acodec = str(f.get("acodec") or "none").lower()
            if request.selected_format.is_audio_only:
                if acodec == "none":
                    continue
            elif vcodec == "none":
                continue
            direct_candidates.append(f)

        if not direct_candidates:
            top_url = info.get("url")
            if (
                isinstance(top_url, str)
                and top_url.startswith(("http://", "https://"))
                and not _is_hls_format_selector(top_url)
            ):
                direct_candidates = [
                    {
                        "url": top_url,
                        "ext": info.get("ext") or request.selected_format.ext or "mp4",
                        "height": info.get("height") or 0,
                    }
                ]

        if not direct_candidates:
            return None

        direct_candidates.sort(
            key=lambda f: (
                int(str(f.get("acodec") or "none").lower() != "none"),
                int(f.get("height") or 0),
                float(f.get("tbr") or 0.0),
            ),
            reverse=True,
        )
        chosen = direct_candidates[0]
        chosen_fmt = request.selected_format.model_copy(
            update={
                "direct_url": str(chosen["url"]),
                "needs_merge": False,
                "ext": str(chosen.get("ext") or request.selected_format.ext or "mp4"),
            }
        )
        stream_req = request.model_copy(update={"selected_format": chosen_fmt})
        return await self._try_download_direct_stream(
            stream_req,
            workspace_dir,
            progress_cb=progress_cb,
        )
