"""Unit tests for operator-only cookies.txt loader and health check (SEC-06)."""

from pathlib import Path

from core.security.cookies import validate_netscape_cookies_file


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
