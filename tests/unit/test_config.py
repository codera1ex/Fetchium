"""Unit tests for Pydantic Settings validation."""

from pathlib import Path

import pytest
from pydantic import ValidationError

from core.config import Settings


def test_settings_parses_comma_separated_admin_ids(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BOT_TOKEN", "12345:test_token")
    monkeypatch.setenv("ADMIN_USER_IDS", "111, 222, 333")
    settings = Settings(_env_file=None)
    assert settings.admin_user_ids == [111, 222, 333]
    assert settings.bot_token.get_secret_value() == "12345:test_token"


def test_settings_empty_optional_paths_become_none(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BOT_TOKEN", "12345:test_token")
    monkeypatch.setenv("WEBHOOK_URL", "")
    monkeypatch.setenv("OPERATOR_COOKIES_PATH", "")
    monkeypatch.setenv("OPERATOR_YOUTUBE_PROXY_URL", "   ")
    settings = Settings(_env_file=None)
    assert settings.webhook_url is None
    assert settings.operator_cookies_path is None
    assert settings.operator_youtube_proxy_url is None


def test_settings_strips_youtube_proxy_url(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BOT_TOKEN", "12345:test_token")
    monkeypatch.setenv("OPERATOR_YOUTUBE_PROXY_URL", '  "socks5://user:pass@proxy.example:1080"  ')
    settings = Settings(_env_file=None)
    assert settings.operator_youtube_proxy_url == "socks5://user:pass@proxy.example:1080"


def test_settings_requires_bot_token(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BOT_TOKEN", raising=False)
    with pytest.raises(ValidationError):
        Settings(_env_file=None)


def test_settings_defaults_are_safe(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BOT_TOKEN", "12345:test_token")
    settings = Settings(_env_file=None)
    assert settings.allow_non_standard_ports is False
    assert settings.max_file_size_bytes == 2_097_152_000
    assert settings.job_temp_root == Path("/var/lib/mediasaveo/jobs")
