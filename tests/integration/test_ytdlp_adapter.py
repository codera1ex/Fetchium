"""Integration tests for controlled YtDlpAdapter with mocked yt-dlp."""

from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
import yt_dlp  # type: ignore[import-untyped]

from core.contracts.media import DiscoveryCountKind, MediaFormat, OutputKind, ProcessingRequest
from core.errors.taxonomy import ErrorCode, MediaSaveoError
from core.providers.ytdlp_adapter import (
    YtDlpAdapter,
    _classify_ytdlp_error,
    is_cloudflare_or_bot_403_error,
    resolve_impersonate_target,
)


@pytest.mark.asyncio
async def test_ytdlp_single_video_discovery_and_cookies_injection(tmp_path: Path) -> None:
    cookies = tmp_path / "cookies.txt"
    cookies.write_text(
        ".example.com\tTRUE\t/\tTRUE\t2000000000\tPREF\tabc123\n",
        encoding="utf-8",
    )
    adapter = YtDlpAdapter(operator_cookies_path=cookies)
    captured_opts: dict[str, Any] = {}

    def fake_extract(self_adapter: YtDlpAdapter, url: str, opts: dict[str, Any]) -> dict[str, Any]:
        _ = (self_adapter, url)
        captured_opts.update(opts)
        return {
            "id": "vid123",
            "title": "Demo Video",
            "duration": 90,
            "webpage_url": "https://example.com/watch?v=vid123",
            "formats": [
                {
                    "format_id": "22",
                    "ext": "mp4",
                    "height": 720,
                    "vcodec": "avc1",
                    "acodec": "mp4a",
                    "filesize": 12_000_000,
                }
            ],
        }

    with (
        patch("core.providers.ytdlp_adapter.validate_url", return_value=None),
        patch.object(YtDlpAdapter, "_extract_info_sync", fake_extract),
    ):
        result = await adapter.discover("https://example.com/watch?v=vid123&si=tracker")

    assert result.count_kind == DiscoveryCountKind.SINGLE
    assert len(result.items) == 1
    assert result.items[0].title == "Demo Video"
    assert captured_opts.get("cookiefile") == str(cookies)
    assert captured_opts.get("exec_cmd") is None


@pytest.mark.asyncio
async def test_ytdlp_playlist_guardrail_truncates_items() -> None:
    adapter = YtDlpAdapter()

    def fake_extract(self_adapter: YtDlpAdapter, url: str, opts: dict[str, Any]) -> dict[str, Any]:
        _ = (self_adapter, url, opts)
        return {
            "playlist_count": 50,
            "entries": [{"id": f"id_{i}", "title": f"Item {i}"} for i in range(10)],
        }

    with (
        patch("core.providers.ytdlp_adapter.validate_url", return_value=None),
        patch.object(YtDlpAdapter, "_extract_info_sync", fake_extract),
    ):
        result = await adapter.discover("https://example.com/playlist?list=PL1", max_items=5)

    assert result.count_kind == DiscoveryCountKind.MULTIPLE
    assert len(result.items) == 5
    assert result.total_available_count == 50
    assert result.was_truncated is True


@pytest.mark.asyncio
async def test_ytdlp_maps_drm_and_private_errors_to_access_restricted() -> None:
    adapter = YtDlpAdapter()

    def fake_extract(self_adapter: YtDlpAdapter, url: str, opts: dict[str, Any]) -> dict[str, Any]:
        _ = (self_adapter, url, opts)
        raise yt_dlp.utils.DownloadError("ERROR: This video is DRM protected (Widevine)")

    with (
        patch("core.providers.ytdlp_adapter.validate_url", return_value=None),
        patch.object(YtDlpAdapter, "_extract_info_sync", fake_extract),
        pytest.raises(MediaSaveoError) as exc_info,
    ):
        await adapter.discover("https://example.com/protected")

    assert exc_info.value.code == ErrorCode.ACCESS_RESTRICTED
    assert "DRM-protected" in exc_info.value.user_message


@pytest.mark.asyncio
async def test_ytdlp_cloudflare_403_not_drm_and_handles_impersonate_fallback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cf_err = yt_dlp.utils.DownloadError(
        "ERROR: [generic] Got HTTP Error 403 caused by Cloudflare anti-bot challenge; "
        'please try again with --extractor-args "generic:impersonate"'
    )
    assert is_cloudflare_or_bot_403_error(cf_err) is True

    classified_cf = _classify_ytdlp_error(cf_err)
    assert classified_cf.code == ErrorCode.SOURCE_UNAVAILABLE
    assert "drm" not in classified_cf.user_message.lower()
    assert "cloudflare" in classified_cf.user_message.lower()

    # Plain HTTP 403 without DRM keywords must NOT show "DRM-protected"
    plain_403 = _classify_ytdlp_error(
        yt_dlp.utils.DownloadError("ERROR: HTTP Error 403: Forbidden")
    )
    assert plain_403.code == ErrorCode.ACCESS_RESTRICTED
    assert "drm" not in plain_403.user_message.lower()

    # Missing curl_cffi degrades cleanly to None without crashing
    monkeypatch.setattr("core.providers.ytdlp_adapter.importlib.util.find_spec", lambda _name: None)
    assert resolve_impersonate_target() is None

    monkeypatch.setattr("core.providers.ytdlp_adapter.validate_url", AsyncMock(return_value=None))
    adapter = YtDlpAdapter()

    # 1. Missing curl_cffi: discover tries webpage_fallback then raises SOURCE_UNAVAILABLE
    monkeypatch.setattr(
        "core.providers.ytdlp_adapter.discover_webpage_fallback",
        AsyncMock(return_value=None),
    )
    monkeypatch.setattr(
        YtDlpAdapter,
        "_extract_info_sync",
        lambda _self, _url, _opts: (_ for _ in ()).throw(cf_err),
    )
    with pytest.raises(MediaSaveoError) as disc_exc:
        await adapter.discover("https://www.xnxx.com/video-test/sample")
    assert disc_exc.value.code == ErrorCode.SOURCE_UNAVAILABLE
    assert "drm" not in disc_exc.value.user_message.lower()

    # 2. When curl_cffi/impersonate target is available, download retries once with impersonate
    monkeypatch.setattr(
        "core.providers.ytdlp_adapter.resolve_impersonate_target",
        lambda preferred="chrome": f"target:{preferred}",
    )
    attempts: list[dict[str, Any]] = []

    def fake_download(_self: YtDlpAdapter, _url: str, opts: dict[str, Any]) -> Path:
        attempts.append(dict(opts))
        if len(attempts) == 1:
            raise cf_err
        out = tmp_path / "recovered_cf.mp4"
        out.write_bytes(b"mp4bytes")
        return out

    monkeypatch.setattr(YtDlpAdapter, "_download_sync", fake_download)
    req = ProcessingRequest(
        job_id="job-cf-imp",
        provider_id="ytdlp",
        source_url="https://www.xnxx.com/video-test/sample",
        selected_format=MediaFormat(
            format_id="best",
            format_signature="mp4_720p",
            label="MP4",
            ext="mp4",
            output_kind=OutputKind.VIDEO_MP4,
        ),
    )
    res = await adapter.download(req, tmp_path)
    assert res.exists()
    assert len(attempts) == 2
    assert attempts[1]["impersonate"] == "target:chrome"
    assert attempts[1]["extractor_args"]["generic"]["impersonate"] == ["target:chrome"]
    assert "User-Agent" not in (attempts[1].get("http_headers") or {})

    # 3. If impersonate retry still gets plain 403, Cloudflare maps to SOURCE_UNAVAILABLE
    def fake_download_still_403(_self: YtDlpAdapter, _url: str, opts: dict[str, Any]) -> Path:
        if "impersonate" in opts:
            raise yt_dlp.utils.DownloadError(
                "ERROR: [generic] Unable to download webpage: HTTP Error 403: Forbidden"
            )
        raise cf_err

    monkeypatch.setattr(YtDlpAdapter, "_download_sync", fake_download_still_403)
    with pytest.raises(MediaSaveoError) as cf_after_imp_exc:
        await adapter.download(req, tmp_path)
    assert cf_after_imp_exc.value.code == ErrorCode.SOURCE_UNAVAILABLE
    assert "drm" not in cf_after_imp_exc.value.user_message.lower()

    # 4. KnownDRMIE ([DRM] extractor) explicitly maps to ACCESS_RESTRICTED
    known_drm = _classify_ytdlp_error(
        yt_dlp.utils.DownloadError(
            "ERROR: [DRM] The requested site is known to use DRM protection. "
            "It will NOT be supported."
        )
    )
    assert known_drm.code == ErrorCode.ACCESS_RESTRICTED
    assert "DRM-protected" in known_drm.user_message
