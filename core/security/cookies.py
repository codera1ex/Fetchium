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
        content = cookies_path.read_text(encoding="utf-8")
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

    current_ts = now_ts if now_ts is not None else int(time.time())
    cookie_count = 0
    expired_count = 0
    malformed_lines = 0

    for raw_line in content.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        fields = raw_line.split("\t")
        if len(fields) != 7:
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


def resolve_operator_cookies_path(
    cookies_path: Path | str | None,
    *,
    require_valid_netscape: bool = False,
) -> Path | None:
    """Normalize/strip cookies path, warn if missing/unreadable, and return usable Path."""
    if cookies_path is None:
        return None
    raw = str(cookies_path).strip()
    if len(raw) >= 2 and raw[0] == raw[-1] and raw[0] in {"'", '"'}:
        raw = raw[1:-1].strip()
    if not raw:
        return None

    cleaned = Path(raw).expanduser() if raw.startswith("~") else Path(raw)
    health = validate_netscape_cookies_file(cleaned)
    issue_key = (str(cleaned), health.status)
    if not health.exists or health.status == "unreadable":
        hint = (
            "Continuing without cookies; set OPERATOR_COOKIES_PATH= empty to disable, "
            "or place a Netscape cookies.txt file at this path."
        )
        if issue_key not in _WARNED_COOKIE_ISSUES:
            _WARNED_COOKIE_ISSUES.add(issue_key)
            logger.warning(
                "operator_cookies_unavailable",
                path=str(cleaned),
                status=health.status,
                detail=health.detail,
                hint=hint,
            )
        else:
            logger.debug(
                "operator_cookies_unavailable",
                path=str(cleaned),
                status=health.status,
                detail=health.detail,
            )
        return None

    if not health.is_valid:
        if issue_key not in _WARNED_COOKIE_ISSUES:
            _WARNED_COOKIE_ISSUES.add(issue_key)
            logger.warning(
                "operator_cookies_health_warning",
                path=str(cleaned),
                status=health.status,
                detail=health.detail,
            )
        if require_valid_netscape:
            return None

    return cleaned


def log_cookies_startup_status(
    cookies_path: Path | str | None,
    *,
    service_name: str = "worker",
) -> CookiesHealthStatus:
    """Emit a clean one-time diagnostic summarizing OPERATOR_COOKIES_PATH health at startup."""
    resolved = resolve_operator_cookies_path(cookies_path, require_valid_netscape=False)
    health = validate_netscape_cookies_file(resolved if resolved is not None else None)
    if cookies_path is not None and str(cookies_path).strip():
        raw = str(cookies_path).strip().strip("'\"")
        if raw:
            health = validate_netscape_cookies_file(
                Path(raw).expanduser() if raw.startswith("~") else Path(raw)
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
    return health
