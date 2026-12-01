"""Integration tests for controlled YtDlpAdapter with mocked yt-dlp."""

from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
import yt_dlp  # type: ignore[import-untyped]

from core.contracts.media import DiscoveryCountKind
from core.errors.taxonomy import ErrorCode, MediaSaveoError
from core.providers.ytdlp_adapter import YtDlpAdapter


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
