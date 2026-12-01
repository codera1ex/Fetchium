"""Unit tests for URL and payload redaction (SEC-07)."""

from core.security.redactor import redact_sensitive_text, redact_url


def test_redact_url_strips_embedded_credentials_and_sensitive_query_params() -> None:
    raw = "https://alice:s3cr3t@cdn.example.com/media.mp4?token=tok123&expires=9999&v=abc&sig=xyz"
    redacted = redact_url(raw)
    assert "alice" not in redacted
    assert "s3cr3t" not in redacted
    assert "tok123" not in redacted
    assert "9999" not in redacted
    assert "xyz" not in redacted
    assert "token=[REDACTED]" in redacted
    assert "expires=[REDACTED]" in redacted
    assert "sig=[REDACTED]" in redacted
    assert "v=abc" in redacted


def test_redact_sensitive_text_masks_embedded_creds_and_keys() -> None:
    msg = "Failed fetching https://user:pass@example.com/a?auth=secret99&key=k123"
    redacted = redact_sensitive_text(msg)
    assert "user:pass" not in redacted
    assert "secret99" not in redacted
    assert "k123" not in redacted
    assert "auth=[REDACTED]" in redacted
    assert "key=[REDACTED]" in redacted


def test_redact_sensitive_text_masks_socks_proxy_credentials() -> None:
    msg = "ProxyError connecting to socks5://proxyuser:proxypass99@10.20.30.40:1080"
    redacted = redact_sensitive_text(msg)
    assert "proxyuser" not in redacted
    assert "proxypass99" not in redacted
    assert "socks5://[REDACTED]@10.20.30.40:1080" in redacted
