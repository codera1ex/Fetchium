"""Operator-managed server-side cookies.txt loader and health validator.

Strictly for operator-configured stability fallbacks (never end-user cookies).
"""

import time
from dataclasses import dataclass
from pathlib import Path

import structlog

logger = structlog.get_logger("core.security.cookies")

_WARNED_COOKIE_ISSUES: set[tuple[str, str]] = set()


def clear_cookies_warning_cache() -> None:
    """Reset deduplicated missing/unreadable cookie warnings (for isolated tests)."""
    _WARNED_COOKIE_ISSUES.clear()


@dataclass(frozen=True, slots=True)
class CookiesHealthStatus:
    """Health summary of the optional operator cookies.txt file."""

    configured: bool
    exists: bool
    is_valid: bool
    cookie_count: int
    expired_count: int
    status: str
    detail: str


def _normalize_cookies_path(cookies_path: Path | str | None) -> Path | None:
    """Normalize an optional cookies path string/Path and return None when blank."""
    if cookies_path is None:
        return None
    raw = str(cookies_path).strip()
    if len(raw) >= 2 and raw[0] == raw[-1] and raw[0] in {"'", '"'}:
        raw = raw[1:-1].strip()
    if not raw:
        return None
    return Path(raw).expanduser() if raw.startswith("~") else Path(raw)


def validate_netscape_cookies_file(
    cookies_path: Path | None,
    *,
    now_ts: int | None = None,
) -> CookiesHealthStatus:
    """Validate an operator cookies.txt file in Netscape format without exposing secrets."""
    if cookies_path is None:
        return CookiesHealthStatus(
            configured=False,
            exists=False,
            is_valid=True,
            cookie_count=0,
            expired_count=0,
            status="not_configured",
            detail="Optional operator cookies.txt is not configured.",
        )

    try:
        exists = cookies_path.exists()
        is_dir = exists and cookies_path.is_dir()
        is_file = exists and cookies_path.is_file()
    except OSError:
        return CookiesHealthStatus(
            configured=True,
            exists=False,
            is_valid=False,
            cookie_count=0,
            expired_count=0,
            status="unreadable",
            detail="Configured operator cookies path is inaccessible on this host.",
        )

    if is_dir:
        return CookiesHealthStatus(
            configured=True,
            exists=True,
            is_valid=False,
            cookie_count=0,
            expired_count=0,
            status="unreadable",
            detail="Configured operator cookies path is a directory, not a file.",
        )

    if not exists or not is_file:
        return CookiesHealthStatus(
            configured=True,
            exists=False,
            is_valid=False,
            cookie_count=0,
            expired_count=0,
            status="missing",
            detail="Configured operator cookies file was not found.",
        )

    try:
        content = cookies_path.read_text(encoding="utf-8-sig")
    except OSError:
        return CookiesHealthStatus(
            configured=True,
            exists=True,
            is_valid=False,
            cookie_count=0,
            expired_count=0,
            status="unreadable",
            detail="Configured operator cookies file cannot be read.",
        )
    except UnicodeDecodeError:
        return CookiesHealthStatus(
            configured=True,
            exists=True,
            is_valid=False,
            cookie_count=0,
            expired_count=0,
            status="invalid_format",
            detail="Configured operator cookies file is not valid UTF-8 text.",
        )

    current_ts = now_ts if now_ts is not None else int(time.time())
    cookie_count = 0
    expired_count = 0
    malformed_lines = 0

    for raw_line in content.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if line.startswith("#HttpOnly_"):
            raw_line = raw_line.lstrip()[len("#HttpOnly_") :]
        elif line.startswith("#"):
            continue
        fields = raw_line.split("\t")
        if len(fields) != 7 or not fields[0].strip() or not fields[5].strip():
            malformed_lines += 1
            continue
        try:
            expiry = int(fields[4])
        except ValueError:
            malformed_lines += 1
            continue

        cookie_count += 1
        if 0 < expiry < current_ts:
            expired_count += 1

    if cookie_count == 0 or malformed_lines > 0:
        return CookiesHealthStatus(
            configured=True,
            exists=True,
            is_valid=False,
            cookie_count=cookie_count,
            expired_count=expired_count,
            status="invalid_format",
            detail="Cookies file is empty or contains non-Netscape entries.",
        )

    if expired_count == cookie_count:
        return CookiesHealthStatus(
            configured=True,
            exists=True,
            is_valid=False,
            cookie_count=cookie_count,
            expired_count=expired_count,
            status="expired",
            detail="All operator cookies are expired.",
        )

    status = "degraded" if expired_count > 0 else "healthy"
    detail = (
        f"{cookie_count - expired_count}/{cookie_count} active cookies."
        if expired_count > 0
        else f"{cookie_count} active cookies."
    )
    return CookiesHealthStatus(
        configured=True,
        exists=True,
        is_valid=True,
        cookie_count=cookie_count,
        expired_count=expired_count,
        status=status,
        detail=detail,
    )


def inspect_operator_cookies(
    cookies_path: Path | str | None,
    *,
    require_valid_netscape: bool = False,
    service_name: str | None = None,
) -> tuple[Path | None, CookiesHealthStatus]:
    """Validate optional operator cookies, emit deduplicated warnings, and return (path, health)."""
    cleaned = _normalize_cookies_path(cookies_path)
    health = validate_netscape_cookies_file(cleaned)
    if cleaned is None:
        return None, health

    issue_key = (str(cleaned), health.status)
    extra: dict[str, object] = {"service": service_name} if service_name else {}
    if not health.exists or health.status == "unreadable":
        hint = (
            "Continuing without cookies; set OPERATOR_COOKIES_PATH= empty to disable, "
            "or place a readable Netscape cookies.txt file at this path."
        )
        if issue_key not in _WARNED_COOKIE_ISSUES:
            _WARNED_COOKIE_ISSUES.add(issue_key)
            logger.warning(
                "operator_cookies_unavailable",
                path=str(cleaned),
                status=health.status,
                detail=health.detail,
                hint=hint,
                **extra,
            )
        else:
            logger.debug(
                "operator_cookies_unavailable",
                path=str(cleaned),
                status=health.status,
                detail=health.detail,
                **extra,
            )
        return None, health

    if not health.is_valid:
        hint = (
            "Export fresh Netscape-format cookies to OPERATOR_COOKIES_PATH, "
            "or set OPERATOR_COOKIES_PATH= empty to disable."
        )
        if issue_key not in _WARNED_COOKIE_ISSUES:
            _WARNED_COOKIE_ISSUES.add(issue_key)
            logger.warning(
                "operator_cookies_health_warning",
                path=str(cleaned),
                status=health.status,
                detail=health.detail,
                hint=hint,
                **extra,
            )
        else:
            logger.debug(
                "operator_cookies_health_warning",
                path=str(cleaned),
                status=health.status,
                detail=health.detail,
                **extra,
            )
        if require_valid_netscape:
            return None, health

    return cleaned, health


def resolve_operator_cookies_path(
    cookies_path: Path | str | None,
    *,
    require_valid_netscape: bool = False,
) -> Path | None:
    """Normalize/strip cookies path, warn if missing/unreadable, and return usable Path."""
    resolved, _health = inspect_operator_cookies(
        cookies_path,
        require_valid_netscape=require_valid_netscape,
    )
    return resolved


def log_cookies_startup_status(
    cookies_path: Path | str | None,
    *,
    service_name: str = "worker",
) -> CookiesHealthStatus:
    """Emit a clean one-time diagnostic summarizing OPERATOR_COOKIES_PATH health at startup."""
    _resolved, health = inspect_operator_cookies(
        cookies_path,
        require_valid_netscape=False,
        service_name=service_name,
    )
    if health.status == "not_configured":
        issue_key = ("__startup__", "not_configured")
        if issue_key not in _WARNED_COOKIE_ISSUES:
            _WARNED_COOKIE_ISSUES.add(issue_key)
            logger.info(
                "operator_cookies_not_configured",
                service=service_name,
                hint=(
                    "OPERATOR_COOKIES_PATH is unset; public extraction works without cookies, "
                    "while YouTube datacenter bot checks may require Netscape cookies.txt "
                    "or OPERATOR_PO_TOKEN."
                ),
            )
    elif health.status in {"healthy", "degraded"}:
        issue_key = ("__startup__", health.status)
        if issue_key not in _WARNED_COOKIE_ISSUES:
            _WARNED_COOKIE_ISSUES.add(issue_key)
            logger.info(
                "operator_cookies_configured",
                service=service_name,
                status=health.status,
                cookie_count=health.cookie_count,
                expired_count=health.expired_count,
                detail=health.detail,
            )
    return health
