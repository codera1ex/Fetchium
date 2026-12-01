"""Unit tests for operator-only cookies.txt loader and health check (SEC-06)."""

from pathlib import Path

import pytest

from core.security.cookies import (
    clear_cookies_warning_cache,
    inspect_operator_cookies,
    log_cookies_startup_status,
    validate_netscape_cookies_file,
)


def test_cookies_not_configured() -> None:
    status = validate_netscape_cookies_file(None)
    assert status.configured is False
    assert status.is_valid is True
    assert status.status == "not_configured"


def test_cookies_missing_file(tmp_path: Path) -> None:
    status = validate_netscape_cookies_file(tmp_path / "missing_cookies.txt")
    assert status.configured is True
    assert status.exists is False
    assert status.is_valid is False
    assert status.status == "missing"


def test_cookies_valid_netscape_file(tmp_path: Path) -> None:
    cookies_file = tmp_path / "cookies.txt"
    cookies_file.write_text(
        "# Netscape HTTP Cookie File\n"
        ".example.com\tTRUE\t/\tTRUE\t2000000000\tPREF\tabc123\n"
        ".example.com\tTRUE\t/\tFALSE\t0\tSESSION\tsess\n",
        encoding="utf-8",
    )
    status = validate_netscape_cookies_file(cookies_file, now_ts=1700000000)
    assert status.is_valid is True
    assert status.cookie_count == 2
    assert status.expired_count == 0
    assert status.status == "healthy"


def test_cookies_expired_or_malformed(tmp_path: Path) -> None:
    expired_file = tmp_path / "expired.txt"
    expired_file.write_text(
        ".example.com\tTRUE\t/\tTRUE\t1000000000\tPREF\tabc\n",
        encoding="utf-8",
    )
    expired_status = validate_netscape_cookies_file(expired_file, now_ts=1700000000)
    assert expired_status.is_valid is False
    assert expired_status.status == "expired"

    bad_file = tmp_path / "bad.txt"
    bad_file.write_text("not_a_netscape_cookie_line\n", encoding="utf-8")
    bad_status = validate_netscape_cookies_file(bad_file)
    assert bad_status.is_valid is False
    assert bad_status.status == "invalid_format"


def test_cookies_httponly_binary_directory_and_unreadable_diagnostics(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clear_cookies_warning_cache()

    # #HttpOnly_ prefixed Netscape entries should validate as active cookies without leaking values
    httponly_file = tmp_path / "httponly_cookies.txt"
    httponly_file.write_text(
        "\ufeff# Netscape HTTP Cookie File\n"
        "#HttpOnly_.youtube.com\tTRUE\t/\tTRUE\t2000000000\tSID\tSUPER_SECRET_SID_VALUE\n",
        encoding="utf-8",
    )
    http_status = validate_netscape_cookies_file(httponly_file, now_ts=1700000000)
    assert http_status.is_valid is True
    assert http_status.status == "healthy"
    assert http_status.cookie_count == 1
    assert "SUPER_SECRET_SID_VALUE" not in http_status.detail

    # Binary/non-UTF-8 file must report invalid_format cleanly without crashing or leaking bytes
    binary_file = tmp_path / "binary_cookies.txt"
    binary_file.write_bytes(b"\xff\xfe\x00\x80SECRET_BINARY_TOKEN")
    binary_status = validate_netscape_cookies_file(binary_file)
    assert binary_status.is_valid is False
    assert binary_status.status == "invalid_format"
    assert "SECRET_BINARY_TOKEN" not in binary_status.detail

    # Directory path must report unreadable without crashing
    dir_path = tmp_path / "cookies_dir"
    dir_path.mkdir()
    dir_status = validate_netscape_cookies_file(dir_path)
    assert dir_status.is_valid is False
    assert dir_status.status == "unreadable"

    # Unreadable file (OSError) must report unreadable cleanly
    unreadable_file = tmp_path / "unreadable.txt"
    unreadable_file.write_text("placeholder", encoding="utf-8")
    orig_read_text = Path.read_text

    def _raise_oserror(self: Path, *args: object, **kwargs: object) -> str:
        if self == unreadable_file:
            raise PermissionError("permission denied")
        return orig_read_text(self, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(Path, "read_text", _raise_oserror)
    unreadable_status = validate_netscape_cookies_file(unreadable_file)
    assert unreadable_status.is_valid is False
    assert unreadable_status.status == "unreadable"

    warn_calls: list[tuple[str, dict[str, object]]] = []
    info_calls: list[tuple[str, dict[str, object]]] = []
    monkeypatch.setattr(
        "core.security.cookies.logger.warning",
        lambda event, **kw: warn_calls.append((event, kw)),
    )
    monkeypatch.setattr(
        "core.security.cookies.logger.info",
        lambda event, **kw: info_calls.append((event, kw)),
    )

    expired_file = tmp_path / "expired_cookies.txt"
    expired_file.write_text(
        ".youtube.com\tTRUE\t/\tTRUE\t1000000000\tSID\tEXPIRED_SECRET_COOKIE\n",
        encoding="utf-8",
    )
    resolved_expired, exp_health = inspect_operator_cookies(
        expired_file, require_valid_netscape=True
    )
    assert resolved_expired is None
    assert exp_health.status == "expired"
    assert any(event == "operator_cookies_health_warning" for event, _ in warn_calls)
    assert all("EXPIRED_SECRET_COOKIE" not in str(fields) for _, fields in warn_calls)

    startup_healthy = log_cookies_startup_status(httponly_file, service_name="processing_worker")
    assert startup_healthy.status == "healthy"
    assert any(event == "operator_cookies_configured" for event, _ in info_calls)
    assert all("SUPER_SECRET_SID_VALUE" not in str(fields) for _, fields in info_calls)
    clear_cookies_warning_cache()
