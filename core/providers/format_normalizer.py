"""Format deduplication, human-friendly labeling, and auto-fallback (SMART-06)."""

from collections.abc import Sequence
from typing import Any

from core.contracts.media import MediaFormat, OutputKind

_STANDARD_HEIGHTS = (2160, 1440, 1080, 720, 480, 360, 240)


def is_storyboard_format(fmt: dict[str, Any]) -> bool:
    """Return True when a yt-dlp format entry is an mhtml/storyboard image track."""
    ext = str(fmt.get("ext") or "").strip().lower()
    protocol = str(fmt.get("protocol") or "").strip().lower()
    fmt_id = str(fmt.get("format_id") or "").strip().lower()
    note = str(fmt.get("format_note") or "").strip().lower()
    vcodec = str(fmt.get("vcodec") or "none").strip().lower()
    acodec = str(fmt.get("acodec") or "none").strip().lower()
    if ext == "mhtml" or protocol == "mhtml" or note == "storyboard":
        return True
    return fmt_id.startswith("sb") and vcodec == "none" and acodec == "none"


def is_storyboard_only_formats(raw_formats: Sequence[dict[str, Any]]) -> bool:
    """Return True when raw_formats is non-empty and contains only storyboard/mhtml tracks."""
    valid = [
        fmt
        for fmt in raw_formats
        if isinstance(fmt, dict) and str(fmt.get("format_id") or "").strip()
    ]
    return bool(valid) and all(is_storyboard_format(fmt) for fmt in valid)


def _human_size(num_bytes: int | None) -> str:
    if num_bytes is None or num_bytes <= 0:
        return "~?"
    mb = num_bytes / (1024 * 1024)
    if mb >= 1024:
        return f"~{mb / 1024:.1f} GB"
    if mb >= 1:
        return f"~{mb:.0f} MB"
    return f"~{max(1, num_bytes // 1024)} KB"


def _estimate_bytes(fmt: dict[str, Any], duration_seconds: int | None) -> int | None:
    size = fmt.get("filesize") or fmt.get("filesize_approx")
    if isinstance(size, (int, float)) and size > 0:
        return int(size)
    tbr = fmt.get("tbr")
    if isinstance(tbr, (int, float)) and tbr > 0 and duration_seconds and duration_seconds > 0:
        # kbps -> bytes/sec = tbr * 1000 / 8 = tbr * 125
        return int(tbr * 125 * duration_seconds)
    return None


def _is_hls_format(fmt: dict[str, Any]) -> bool:
    protocol = str(fmt.get("protocol") or "").lower()
    fmt_id = str(fmt.get("format_id") or "").lower()
    url = str(fmt.get("url") or "").lower()
    return "m3u8" in protocol or "hls" in protocol or "hls" in fmt_id or ".m3u8" in url


def _is_direct_http_format(fmt: dict[str, Any]) -> bool:
    protocol = str(fmt.get("protocol") or "").lower()
    return protocol in {"http", "https"} and not _is_hls_format(fmt)


def _video_score(fmt: dict[str, Any]) -> tuple[int, int, int, int, int, float]:
    """Rank formats preferring direct HTTP/HTTPS progressive MP4 over HLS/m3u8."""
    ext = str(fmt.get("ext") or "").lower()
    vcodec = str(fmt.get("vcodec") or "").lower()
    acodec = str(fmt.get("acodec") or "").lower()

    is_non_hls = 0 if _is_hls_format(fmt) else 1
    is_direct_http = 1 if _is_direct_http_format(fmt) else 0
    is_mp4 = 1 if ext == "mp4" else 0
    is_h264 = 1 if ("avc" in vcodec or "h264" in vcodec) else 0
    has_audio = 1 if acodec not in ("", "none") else 0
    tbr = float(fmt.get("tbr") or 0.0)
    return (is_non_hls, is_direct_http, is_mp4, is_h264, has_audio, tbr)


def normalize_ytdlp_formats(
    raw_formats: list[dict[str, Any]],
    *,
    duration_seconds: int | None = None,
    max_file_size_bytes: int = 2_097_152_000,
) -> list[MediaFormat]:
    """Deduplicate raw yt-dlp formats into clean Telegram-friendly presets."""
    best_by_height: dict[int, dict[str, Any]] = {}
    best_audio: dict[str, Any] | None = None

    for fmt in raw_formats:
        fmt_id = str(fmt.get("format_id") or "").strip()
        if not fmt_id or is_storyboard_format(fmt):
            continue

        vcodec = str(fmt.get("vcodec") or "none").lower()
        acodec = str(fmt.get("acodec") or "none").lower()
        height = fmt.get("height")

        if vcodec != "none" and isinstance(height, int) and height > 0:
            height_val = height
            bucket = min(_STANDARD_HEIGHTS, key=lambda h: abs(h - height_val))
            if abs(bucket - height_val) > 120:
                bucket = height_val
            existing = best_by_height.get(bucket)
            if existing is None or _video_score(fmt) > _video_score(existing):
                best_by_height[bucket] = fmt
        elif (
            vcodec == "none"
            and acodec != "none"
            and (
                best_audio is None
                or float(fmt.get("abr") or fmt.get("tbr") or 0)
                > float(best_audio.get("abr") or best_audio.get("tbr") or 0)
            )
        ):
            best_audio = fmt

    normalized: list[MediaFormat] = []
    for height in sorted(best_by_height.keys(), reverse=True):
        fmt = best_by_height[height]
        acodec = str(fmt.get("acodec") or "none").lower()
        needs_merge = acodec == "none"
        est_size = _estimate_bytes(fmt, duration_seconds)
        if est_size is not None and est_size > max_file_size_bytes:
            continue

        fmt_id = str(fmt["format_id"])
        # If video-only, pair with best m4a/audio or keep video-only + resilient height fallback.
        selected_id = (
            f"{fmt_id}+bestaudio[ext=m4a]/{fmt_id}+bestaudio/{fmt_id}/best[height<={height}]/best"
            if needs_merge
            else fmt_id
        )
        raw_direct = fmt.get("url")
        direct_url = (
            str(raw_direct).strip()
            if not needs_merge
            and _is_direct_http_format(fmt)
            and isinstance(raw_direct, str)
            and raw_direct.strip().lower().startswith(("http://", "https://"))
            else None
        )
        normalized.append(
            MediaFormat(
                format_id=selected_id,
                format_signature=f"mp4_{height}p",
                label=f"{height}p MP4 ({_human_size(est_size)})",
                ext="mp4",
                output_kind=OutputKind.VIDEO_MP4,
                height=height,
                width=fmt.get("width") if isinstance(fmt.get("width"), int) else None,
                fps=float(fmt["fps"]) if isinstance(fmt.get("fps"), (int, float)) else None,
                vcodec=str(fmt.get("vcodec") or "") or None,
                acodec=None if needs_merge else str(fmt.get("acodec") or "") or None,
                tbr_kbps=float(fmt["tbr"]) if isinstance(fmt.get("tbr"), (int, float)) else None,
                filesize_bytes=est_size,
                is_audio_only=False,
                needs_merge=needs_merge,
                direct_url=direct_url,
            )
        )

    if best_by_height == {} and best_audio is None and is_storyboard_only_formats(raw_formats):
        return []

    audio_size = _estimate_bytes(best_audio, duration_seconds) if best_audio else None
    audio_fmt_id = str(best_audio["format_id"]) if best_audio else "bestaudio/best"
    normalized.extend(
        [
            MediaFormat(
                format_id=audio_fmt_id,
                format_signature="mp3_audio",
                label=f"MP3 Audio ({_human_size(audio_size)})",
                ext="mp3",
                output_kind=OutputKind.AUDIO_MP3,
                acodec="mp3",
                filesize_bytes=audio_size,
                is_audio_only=True,
                needs_merge=False,
            ),
            MediaFormat(
                format_id=audio_fmt_id,
                format_signature="m4a_audio",
                label=f"M4A Audio ({_human_size(audio_size)})",
                ext="m4a",
                output_kind=OutputKind.AUDIO_M4A,
                acodec="aac",
                filesize_bytes=audio_size,
                is_audio_only=True,
                needs_merge=False,
            ),
            MediaFormat(
                format_id=audio_fmt_id,
                format_signature="voice_opus",
                label="Voice Note (Opus)",
                ext="ogg",
                output_kind=OutputKind.VOICE_OPUS,
                acodec="opus",
                filesize_bytes=audio_size,
                is_audio_only=True,
                needs_merge=False,
            ),
        ]
    )
    return normalized


def select_group_auto_format(
    formats: list[MediaFormat],
    *,
    prefer_audio: bool = False,
    target_height: int = 720,
) -> MediaFormat | None:
    """Auto-select best <=720p video format (or audio/image fallback) for group chats."""
    if not formats:
        return None

    if prefer_audio:
        return next(
            (f for f in formats if f.format_signature == "mp3_audio"),
            next((f for f in formats if f.is_audio_only), formats[0]),
        )

    video_formats = [
        f for f in formats if not f.is_audio_only and f.output_kind == OutputKind.VIDEO_MP4
    ]
    if video_formats:
        within_target = [
            f for f in video_formats if f.height is not None and f.height <= target_height
        ]
        if within_target:
            within_target.sort(key=lambda f: (f.height or 0, not f.needs_merge), reverse=True)
            return within_target[0]
        known_heights = [f for f in video_formats if f.height is not None]
        if known_heights:
            known_heights.sort(key=lambda f: (f.height or 0, f.needs_merge))
            return known_heights[0]
        return video_formats[0]

    return formats[0]


def select_fallback_format(
    requested: MediaFormat,
    available: list[MediaFormat],
) -> MediaFormat | None:
    """Choose the next best compatible fallback format if the primary format fails (SMART-06)."""
    candidates = [
        fmt
        for fmt in available
        if fmt.format_signature != requested.format_signature
        and fmt.is_audio_only == requested.is_audio_only
    ]
    if not candidates:
        return None

    if not requested.is_audio_only:
        req_height = requested.height or 10_000
        lower = [fmt for fmt in candidates if (fmt.height or 0) <= req_height]
        pool = lower if lower else candidates
        # Prefer progressive (needs_merge=False) first, then highest resolution.
        pool.sort(key=lambda f: (not f.needs_merge, f.height or 0), reverse=True)
        return pool[0]

    return candidates[0]
