"""URL, credential, and payload redaction for safe logging and database storage."""

import re
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

_SENSITIVE_QUERY_KEYS = frozenset(
    {
        "token",
        "access_token",
        "refresh_token",
        "id_token",
        "sig",
        "signature",
        "key",
        "api_key",
        "apikey",
        "auth",
        "password",
        "passwd",
        "secret",
        "cookie",
        "cookies",
        "expires",
        "session",
        "session_id",
        "x-amz-signature",
        "x-amz-credential",
        "x-amz-security-token",
    }
)

_SENSITIVE_KEY_PATTERN = re.compile(
    r"(token|access_token|refresh_token|sig|signature|key|api_key|auth|"
    r"password|passwd|secret|cookie|cookies|expires|session|x-amz-[a-z-]+)=([^&\s]+)",
    re.IGNORECASE,
)

_EMBEDDED_CREDS_PATTERN = re.compile(
    r"(https?://)([^/@\s]+):([^/@\s]+)@",
    re.IGNORECASE,
)


def _is_sensitive_key(key: str) -> bool:
    lowered = key.strip().lower()
    return lowered in _SENSITIVE_QUERY_KEYS or lowered.startswith("x-amz-")


def redact_url(url: str) -> str:
    """Strip embedded credentials and redact sensitive query parameters in a URL."""
    try:
        parts = urlsplit(url.strip())
    except ValueError:
        return redact_sensitive_text(url)

    # Strip username/password from netloc while preserving host and port.
    netloc = parts.netloc
    if "@" in netloc:
        _, host_part = netloc.rsplit("@", 1)
        netloc = host_part

    if parts.query:
        redacted_params: list[tuple[str, str]] = []
        for k, v in parse_qsl(parts.query, keep_blank_values=True):
            redacted_params.append((k, "[REDACTED]" if _is_sensitive_key(k) else v))
        query = urlencode(redacted_params, doseq=True)
        # Keep literal [REDACTED] readable in logs instead of percent-encoded.
        query = query.replace("%5BREDACTED%5D", "[REDACTED]")
    else:
        query = ""

    return urlunsplit((parts.scheme, netloc, parts.path, query, parts.fragment))


def redact_sensitive_text(value: str) -> str:
    """Redact embedded URL credentials and sensitive key=value pairs from text."""
    masked = _EMBEDDED_CREDS_PATTERN.sub(r"\1[REDACTED]@", value)
    return _SENSITIVE_KEY_PATTERN.sub(r"\1=[REDACTED]", masked)
