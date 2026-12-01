"""Security primitives: SSRF protection, URL normalization, redaction, and operator cookies."""

from core.security.cookies import CookiesHealthStatus, validate_netscape_cookies_file
from core.security.redactor import redact_sensitive_text, redact_url
from core.security.ssrf import (
    SSRFError,
    ValidatedTarget,
    validate_ip_address,
    validate_redirect_hop,
    validate_url,
    verify_pinned_ip,
)
from core.security.url_normalizer import NormalizedURL, normalize_url

__all__ = [
    "CookiesHealthStatus",
    "NormalizedURL",
    "SSRFError",
    "ValidatedTarget",
    "normalize_url",
    "redact_sensitive_text",
    "redact_url",
    "validate_ip_address",
    "validate_netscape_cookies_file",
    "validate_redirect_hop",
    "validate_url",
    "verify_pinned_ip",
]
