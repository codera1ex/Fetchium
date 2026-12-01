"""Unit tests for structured logging and secret redaction."""

import subprocess
import sys

import core.security as security_pkg
from core.logging import configure_logging, get_logger, redact_sensitive_text


def test_redact_sensitive_text_masks_tokens_and_keys() -> None:
    raw = "https://cdn.example.com/v.mp4?token=abc123&sig=xyz789&quality=1080p"
    redacted = redact_sensitive_text(raw)
    assert "abc123" not in redacted
    assert "xyz789" not in redacted
    assert "token=[REDACTED]" in redacted
    assert "sig=[REDACTED]" in redacted
    assert "quality=1080p" in redacted


def test_configure_logging_initializes_logger() -> None:
    configure_logging(log_level="INFO", log_format="json")
    logger = get_logger("tests.logging")
    assert logger is not None


def test_no_circular_import_between_logging_security_and_workers() -> None:
    assert hasattr(security_pkg, "validate_netscape_cookies_file")
    assert hasattr(security_pkg, "redact_sensitive_text")
    for stmt in (
        "import workers.cleanup_worker",
        "import core.delivery.router",
        "import core.logging, core.security",
        "import core.security, core.logging",
    ):
        proc = subprocess.run(
            [sys.executable, "-c", stmt],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"Import failed for {stmt!r}: {proc.stderr}"
