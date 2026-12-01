"""Unit tests for format deduplication, ranking, and auto-fallback (SMART-06)."""

from core.contracts.media import OutputKind
from core.providers.format_normalizer import (
    is_storyboard_format,
    is_storyboard_only_formats,
    normalize_ytdlp_formats,
    select_fallback_format,
)


def test_normalize_ytdlp_formats_deduplicates_and_prefers_h264_mp4() -> None:
    raw = [
        {
            "format_id": "248",
            "ext": "webm",
            "height": 1080,
            "vcodec": "vp9",
            "acodec": "none",
            "tbr": 2000,
        },
        {
            "format_id": "137",
            "ext": "mp4",
            "height": 1080,
            "vcodec": "avc1.640028",
            "acodec": "none",
            "tbr": 2200,
        },
        {
            "format_id": "22",
            "ext": "mp4",
            "height": 720,
            "vcodec": "avc1.64001F",
            "acodec": "mp4a.40.2",
            "filesize": 15_000_000,
        },
        {
            "format_id": "140",
            "ext": "m4a",
            "vcodec": "none",
            "acodec": "mp4a.40.2",
            "abr": 128,
            "filesize": 3_000_000,
        },
    ]

    formats = normalize_ytdlp_formats(raw, duration_seconds=60)
    sigs = [f.format_signature for f in formats]

    assert "mp4_1080p" in sigs
    assert "mp4_720p" in sigs
    assert "mp3_audio" in sigs
    assert "m4a_audio" in sigs
    assert "voice_opus" in sigs

    f1080 = next(f for f in formats if f.format_signature == "mp4_1080p")
    assert f1080.needs_merge is True
    assert "137+" in f1080.format_id

    f720 = next(f for f in formats if f.format_signature == "mp4_720p")
    assert f720.needs_merge is False
    assert f720.output_kind == OutputKind.VIDEO_MP4


def test_select_fallback_format_picks_next_compatible_progressive_video() -> None:
    raw = [
        {
            "format_id": "137",
            "ext": "mp4",
            "height": 1080,
            "vcodec": "avc1",
            "acodec": "none",
            "tbr": 2000,
        },
        {
            "format_id": "22",
            "ext": "mp4",
            "height": 720,
            "vcodec": "avc1",
            "acodec": "mp4a",
            "tbr": 1000,
        },
        {
            "format_id": "18",
            "ext": "mp4",
            "height": 360,
            "vcodec": "avc1",
            "acodec": "mp4a",
            "tbr": 400,
        },
    ]
    formats = normalize_ytdlp_formats(raw, duration_seconds=60)
    f1080 = next(f for f in formats if f.format_signature == "mp4_1080p")
    fallback = select_fallback_format(f1080, formats)
    assert fallback is not None
    assert fallback.format_signature == "mp4_720p"


def test_normalize_prefers_direct_https_progressive_mp4_over_pinterest_hls() -> None:
    raw = [
        {
            "format_id": "V_HLSV3_720",
            "ext": "mp4",
            "height": 720,
            "vcodec": "h264",
            "acodec": "aac",
            "protocol": "m3u8_native",
            "url": "https://v1.pinimg.com/videos/iht/hls/720p/video.m3u8",
            "tbr": 2500,
        },
        {
            "format_id": "V_720P",
            "ext": "mp4",
            "height": 720,
            "vcodec": "h264",
            "acodec": "aac",
            "protocol": "https",
            "url": "https://v1.pinimg.com/videos/mc/720p/video.mp4",
            "tbr": 1800,
        },
    ]

    formats = normalize_ytdlp_formats(raw, duration_seconds=30)
    f720 = next(f for f in formats if f.format_signature == "mp4_720p")
    assert f720.format_id == "V_720P"
    assert f720.needs_merge is False


def test_normalize_rejects_storyboard_only_mhtml_formats_without_fake_audio() -> None:
    storyboards = [
        {
            "format_id": f"sb{idx}",
            "format_note": "storyboard",
            "ext": "mhtml",
            "protocol": "mhtml",
            "vcodec": "none",
            "acodec": "none",
            "width": 160,
            "height": 90,
        }
        for idx in range(4)
    ]
    assert all(is_storyboard_format(fmt) for fmt in storyboards)
    assert is_storyboard_only_formats(storyboards) is True
    assert normalize_ytdlp_formats(storyboards, duration_seconds=180) == []

    mixed = [
        *storyboards,
        {
            "format_id": "18",
            "ext": "mp4",
            "height": 360,
            "vcodec": "avc1",
            "acodec": "mp4a",
            "protocol": "https",
        },
    ]
    assert is_storyboard_only_formats(mixed) is False
    normalized = normalize_ytdlp_formats(mixed, duration_seconds=180)
    assert any(f.format_signature == "mp4_360p" for f in normalized)
    assert not any("sb" in f.format_id for f in normalized)
