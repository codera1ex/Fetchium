"""FFmpeg/ffprobe media processor with fast-path remuxing, audio toolkit, and clip trimming."""

import asyncio
import contextlib
import json
import mimetypes
import shutil
import struct
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from core.contracts.media import (
    ClipRange,
    OutputKind,
    ProcessedOutput,
    ProcessingRequest,
)
from core.errors.taxonomy import ErrorCode, MediaSaveoError
from core.processing.workspace import JobWorkspace, sanitize_filename

SubprocessRunner = Callable[[list[str], int], Awaitable[tuple[int, bytes, bytes]]]


@dataclass(frozen=True, slots=True)
class MediaProbeResult:
    """Normalized stream metadata extracted from ffprobe."""

    duration_seconds: int | None
    width: int | None
    height: int | None
    video_codec: str | None
    audio_codec: str | None
    format_name: str | None


async def default_subprocess_runner(
    cmd: list[str], timeout_seconds: int
) -> tuple[int, bytes, bytes]:
    """Execute a subprocess safely without shell interpolation and enforce a hard timeout."""
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=timeout_seconds)
    except asyncio.CancelledError:
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        with contextlib.suppress(Exception):
            await proc.wait()
        raise
    except TimeoutError as exc:
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        with contextlib.suppress(Exception):
            await proc.wait()
        raise MediaSaveoError(
            ErrorCode.JOB_TIMEOUT,
            f"Subprocess timed out after {timeout_seconds}s: {cmd[0]}",
        ) from exc

    return proc.returncode or 0, stdout, stderr


def _validate_stream_probe(
    probe: MediaProbeResult,
    *,
    output_kind: OutputKind,
    is_output: bool,
) -> None:
    """Ensure video/audio stream presence, non-zero dimensions, and positive duration."""
    err_code = ErrorCode.PROCESSING_FAILED if is_output else ErrorCode.FORMAT_UNAVAILABLE
    if output_kind == OutputKind.VIDEO_MP4:
        if not probe.video_codec:
            raise MediaSaveoError(
                err_code,
                "Media contains no valid video stream (audio-only or corrupted).",
            )
        if (probe.width is not None and probe.width <= 0) or (
            probe.height is not None and probe.height <= 0
        ):
            raise MediaSaveoError(
                err_code,
                "Media contains zero-dimension video frames.",
            )
        if probe.duration_seconds is not None and probe.duration_seconds <= 0:
            raise MediaSaveoError(
                err_code,
                "Media has zero duration.",
            )
        return

    if (
        output_kind in {OutputKind.AUDIO_MP3, OutputKind.AUDIO_M4A, OutputKind.VOICE_OPUS}
        and not probe.audio_codec
    ):
        raise MediaSaveoError(err_code, "Media contains no valid audio stream.")


def is_telegram_native_mp4(probe: MediaProbeResult) -> bool:
    """Return True if input streams can be fast-remuxed into Telegram MP4 without re-encoding."""
    vcodec = (probe.video_codec or "").lower()
    acodec = (probe.audio_codec or "").lower()
    fmt = (probe.format_name or "").lower()

    v_ok = vcodec in {"h264", "avc1"}
    a_ok = acodec in {"", "aac", "mp3"}
    container_ok = any(token in fmt for token in ("mp4", "mov", "m4a", "matroska", "mpegts"))
    return v_ok and a_ok and container_ok


_IMAGE_MIME_BY_MAGIC: dict[str, str] = {
    "jpeg": "image/jpeg",
    "png": "image/png",
    "webp": "image/webp",
    "gif": "image/gif",
    "bmp": "image/bmp",
    "tiff": "image/tiff",
    "avif": "image/avif",
    "heic": "image/heic",
    "ico": "image/x-icon",
}

_IMAGE_EXT_BY_MAGIC: dict[str, str] = {
    "jpeg": "jpg",
    "png": "png",
    "webp": "webp",
    "gif": "gif",
    "bmp": "bmp",
    "tiff": "tiff",
    "avif": "avif",
    "heic": "heic",
    "ico": "ico",
}

_TELEGRAM_NATIVE_IMAGE_KINDS = frozenset({"jpeg", "png"})
_TELEGRAM_MAX_PHOTO_BYTES = 10 * 1024 * 1024
_TELEGRAM_MAX_DIM_SUM = 10_000
_TELEGRAM_MAX_ASPECT_RATIO = 20.0

_HTML_OR_TEXT_PREFIXES = (
    b"<!doctype",
    b"<html",
    b"<head",
    b"<body",
    b"<script",
    b"<?xml",
    b"<svg",
    b"{",
    b"[",
)


def detect_image_magic(path: Path) -> str | None:
    """Detect actual image format from file magic bytes, returning None for HTML/corrupt data."""
    try:
        header = path.read_bytes()[:64]
    except OSError:
        return None

    stripped = header.lstrip().lower()
    if not stripped or any(stripped.startswith(prefix) for prefix in _HTML_OR_TEXT_PREFIXES):
        return None

    if len(header) >= 3 and header[:3] == b"\xff\xd8\xff":
        return "jpeg"
    if len(header) >= 8 and header[:8] == b"\x89PNG\r\n\x1a\n":
        return "png"
    if len(header) >= 6 and header[:6] in {b"GIF87a", b"GIF89a"}:
        return "gif"
    if len(header) >= 12 and header[:4] == b"RIFF" and header[8:12] == b"WEBP":
        return "webp"
    if len(header) >= 2 and header[:2] == b"BM":
        return "bmp"
    if len(header) >= 4 and header[:4] in {b"II*\x00", b"MM\x00*"}:
        return "tiff"
    if len(header) >= 4 and header[:4] == b"\x00\x00\x01\x00":
        return "ico"
    if len(header) >= 12 and header[4:8] == b"ftyp":
        brand = header[8:12].lower()
        if brand in {b"avif", b"avis"}:
            return "avif"
        if brand in {b"heic", b"heix", b"hevc", b"mif1", b"msf1"}:
            return "heic"
    return None


def _inspect_image_dimensions(path: Path) -> tuple[int | None, int | None]:
    """Read (width, height) from PNG, GIF, JPEG, or WebP headers without external deps."""
    try:
        header = path.read_bytes()[:65_536]
    except OSError:
        return None, None

    # PNG: signature + IHDR chunk (width at 16:20, height at 20:24 big-endian)
    if len(header) >= 24 and header[:8] == b"\x89PNG\r\n\x1a\n":
        w, h = struct.unpack(">II", header[16:24])
        return (w or None), (h or None)

    # GIF: GIF87a / GIF89a (width at 6:8, height at 8:10 little-endian)
    if len(header) >= 10 and header[:6] in {b"GIF87a", b"GIF89a"}:
        w, h = struct.unpack("<HH", header[6:10])
        return (w or None), (h or None)

    # WebP (RIFF....WEBP)
    if len(header) >= 30 and header[:4] == b"RIFF" and header[8:12] == b"WEBP":
        chunk = header[12:16]
        if chunk == b"VP8X" and len(header) >= 30:
            w = 1 + int.from_bytes(header[24:27], "little")
            h = 1 + int.from_bytes(header[27:30], "little")
            return w, h
        if chunk == b"VP8 " and len(header) >= 30:
            w, h = struct.unpack("<HH", header[26:30])
            return (w & 0x3FFF) or None, (h & 0x3FFF) or None
        if chunk == b"VP8L" and len(header) >= 25:
            bits = struct.unpack("<I", header[21:25])[0]
            return (bits & 0x3FFF) + 1, ((bits >> 14) & 0x3FFF) + 1

    # JPEG: scan SOF0/SOF2 markers
    if len(header) >= 4 and header[:2] == b"\xff\xd8":
        idx = 2
        while idx + 4 <= len(header):
            if header[idx] != 0xFF:
                break
            marker = header[idx + 1]
            idx += 2
            if marker in {0xD8, 0xD9, 0x01} or 0xD0 <= marker <= 0xD7:
                continue
            if idx + 2 > len(header):
                break
            seg_len = struct.unpack(">H", header[idx : idx + 2])[0]
            if marker in {0xC0, 0xC1, 0xC2} and idx + 7 <= len(header):
                h, w = struct.unpack(">HH", header[idx + 3 : idx + 7])
                return (w or None), (h or None)
            if seg_len < 2:
                break
            idx += seg_len

    return None, None


class FFmpegProcessor:
    """Handles ffprobe inspection, fast-path remuxing, audio extraction, and clip trimming."""

    def __init__(
        self,
        *,
        ffmpeg_bin: str = "ffmpeg",
        ffprobe_bin: str = "ffprobe",
        timeout_seconds: int = 600,
        runner: SubprocessRunner | None = None,
    ) -> None:
        self._ffmpeg_bin = ffmpeg_bin
        self._ffprobe_bin = ffprobe_bin
        self._timeout_seconds = timeout_seconds
        self._runner = runner or default_subprocess_runner

    async def probe(self, input_path: Path) -> MediaProbeResult:
        """Inspect media streams and container via ffprobe."""
        cmd = [
            self._ffprobe_bin,
            "-v",
            "error",
            "-print_format",
            "json",
            "-show_format",
            "-show_streams",
            str(input_path),
        ]
        returncode, stdout, stderr = await self._runner(cmd, 30)
        if returncode != 0:
            err = stderr.decode("utf-8", errors="replace").strip()
            raise MediaSaveoError(ErrorCode.PROCESSING_FAILED, f"ffprobe failed: {err}")

        try:
            payload: dict[str, Any] = json.loads(stdout.decode("utf-8"))
        except ValueError as exc:
            raise MediaSaveoError(
                ErrorCode.PROCESSING_FAILED, "Invalid ffprobe JSON output."
            ) from exc

        streams = payload.get("streams") or []
        fmt = payload.get("format") or {}

        video_stream = next((s for s in streams if s.get("codec_type") == "video"), None)
        audio_stream = next((s for s in streams if s.get("codec_type") == "audio"), None)

        duration_raw = fmt.get("duration") or (video_stream or {}).get("duration")
        duration: int | None = None
        if duration_raw is not None:
            with contextlib.suppress(ValueError, TypeError):
                duration = max(0, int(float(duration_raw)))

        width = (
            int(video_stream["width"])
            if video_stream and isinstance(video_stream.get("width"), int)
            else None
        )
        height = (
            int(video_stream["height"])
            if video_stream and isinstance(video_stream.get("height"), int)
            else None
        )

        return MediaProbeResult(
            duration_seconds=duration,
            width=width,
            height=height,
            video_codec=str(video_stream.get("codec_name")) if video_stream else None,
            audio_codec=str(audio_stream.get("codec_name")) if audio_stream else None,
            format_name=str(fmt.get("format_name")) if fmt.get("format_name") else None,
        )

    def build_ffmpeg_command(
        self,
        *,
        input_path: Path,
        output_path: Path,
        output_kind: OutputKind,
        probe: MediaProbeResult,
        title: str = "media",
        artist: str | None = None,
        thumbnail_path: Path | None = None,
        clip_range: ClipRange | None = None,
    ) -> tuple[list[str], bool]:
        """Build deterministic FFmpeg CLI args and return (command, was_fast_remuxed)."""
        cmd: list[str] = [self._ffmpeg_bin, "-y"]

        if clip_range is not None:
            cmd.extend(
                [
                    "-ss",
                    f"{clip_range.start_seconds:.3f}",
                    "-to",
                    f"{clip_range.end_seconds:.3f}",
                ]
            )

        cmd.extend(["-i", str(input_path)])

        has_thumb = (
            thumbnail_path is not None
            and thumbnail_path.exists()
            and output_kind in {OutputKind.AUDIO_MP3, OutputKind.AUDIO_M4A}
        )
        if has_thumb and thumbnail_path is not None:
            cmd.extend(["-i", str(thumbnail_path)])

        if output_kind == OutputKind.VIDEO_MP4:
            fast_remux = is_telegram_native_mp4(probe)
            if fast_remux:
                cmd.extend(["-c", "copy", "-movflags", "+faststart", str(output_path)])
                return cmd, True
            vcodec = (probe.video_codec or "").lower()
            if vcodec in {"h264", "avc1"}:
                cmd.extend(
                    [
                        "-threads",
                        "0",
                        "-c:v",
                        "copy",
                        "-c:a",
                        "aac",
                        "-b:a",
                        "128k",
                        "-movflags",
                        "+faststart",
                        str(output_path),
                    ]
                )
                return cmd, False
            cmd.extend(
                [
                    "-threads",
                    "0",
                    "-c:v",
                    "libx264",
                    "-preset",
                    "ultrafast",
                    "-crf",
                    "25",
                    "-c:a",
                    "aac",
                    "-b:a",
                    "128k",
                    "-movflags",
                    "+faststart",
                    str(output_path),
                ]
            )
            return cmd, False

        if output_kind == OutputKind.VOICE_OPUS:
            cmd.extend(
                [
                    "-vn",
                    "-threads",
                    "0",
                    "-c:a",
                    "libopus",
                    "-b:a",
                    "48k",
                    "-vbr",
                    "on",
                    str(output_path),
                ]
            )
            return cmd, False

        # Audio MP3 / M4A with ID3 metadata and optional cover art (SMART-03).
        acodec = (probe.audio_codec or "").lower()
        can_copy_audio = (
            clip_range is None
            and not has_thumb
            and (
                (output_kind == OutputKind.AUDIO_M4A and acodec in {"aac", "alac"})
                or (output_kind == OutputKind.AUDIO_MP3 and acodec == "mp3")
            )
        )
        if has_thumb:
            cmd.extend(["-map", "0:a:0", "-map", "1:0", "-disposition:v:0", "attached_pic"])
        else:
            cmd.extend(["-vn"])

        if can_copy_audio:
            cmd.extend(["-c:a", "copy"])
            if output_kind == OutputKind.AUDIO_MP3:
                cmd.extend(["-id3v2_version", "3"])
            else:
                cmd.extend(["-movflags", "+faststart"])
        elif output_kind == OutputKind.AUDIO_MP3:
            cmd.extend(["-threads", "0", "-c:a", "libmp3lame", "-q:a", "2", "-id3v2_version", "3"])
        else:
            cmd.extend(["-threads", "0", "-c:a", "aac", "-b:a", "192k", "-movflags", "+faststart"])

        cmd.extend(["-metadata", f"title={title}"])
        if artist:
            cmd.extend(["-metadata", f"artist={artist}"])
        cmd.append(str(output_path))
        return cmd, can_copy_audio

    async def process(
        self,
        request: ProcessingRequest,
        input_path: Path,
        workspace: JobWorkspace,
    ) -> ProcessedOutput:
        """Probe input, run FFmpeg processing (or passthrough images), and validate output."""
        if not input_path.exists() or input_path.stat().st_size == 0:
            raise MediaSaveoError(
                ErrorCode.PROCESSING_FAILED,
                "Input file is missing or empty for processing.",
            )

        if request.output_kind in {OutputKind.IMAGE, OutputKind.ALBUM}:
            return await self._passthrough_image_or_album(request, input_path, workspace)
        if request.output_kind == OutputKind.DOCUMENT:
            return self._passthrough_document(request, input_path, workspace)

        probe_in = await self.probe(input_path)
        _validate_stream_probe(probe_in, output_kind=request.output_kind, is_output=False)
        ext_map = {
            OutputKind.VIDEO_MP4: "mp4",
            OutputKind.AUDIO_MP3: "mp3",
            OutputKind.AUDIO_M4A: "m4a",
            OutputKind.VOICE_OPUS: "ogg",
            OutputKind.SUBTITLES: "srt",
        }
        out_ext = ext_map[request.output_kind]
        base_name = sanitize_filename(request.title, max_length=80)
        output_path = workspace.safe_path(f"{base_name}_out.{out_ext}")

        cmd, was_fast_remuxed = self.build_ffmpeg_command(
            input_path=input_path,
            output_path=output_path,
            output_kind=request.output_kind,
            probe=probe_in,
            title=request.title,
            artist=request.artist,
            thumbnail_path=request.thumbnail_path,
            clip_range=request.clip_range,
        )

        returncode, _stdout, stderr = await self._runner(cmd, self._timeout_seconds)
        if returncode != 0:
            err = stderr.decode("utf-8", errors="replace").strip()
            raise MediaSaveoError(ErrorCode.PROCESSING_FAILED, f"ffmpeg failed: {err}")

        if not output_path.exists() or output_path.stat().st_size == 0:
            raise MediaSaveoError(ErrorCode.PROCESSING_FAILED, "Processed output file is empty.")

        file_size = output_path.stat().st_size
        if file_size > request.max_file_size_bytes:
            raise MediaSaveoError(
                ErrorCode.FILE_TOO_LARGE,
                f"Processed output ({file_size} bytes) exceeds limit.",
            )

        # Avoid redundant second ffprobe when stream-copying without trimming.
        probe_out = (
            probe_in
            if (was_fast_remuxed and request.clip_range is None)
            else await self.probe(output_path)
        )
        _validate_stream_probe(probe_out, output_kind=request.output_kind, is_output=True)
        return ProcessedOutput(
            file_path=output_path,
            output_kind=request.output_kind,
            file_size_bytes=file_size,
            duration_seconds=probe_out.duration_seconds,
            width=probe_out.width,
            height=probe_out.height,
            mime_type=mimetypes.guess_type(output_path.name)[0],
            audio_codec=probe_out.audio_codec,
            was_fast_remuxed=was_fast_remuxed,
        )

    async def _convert_image_to_jpg(
        self,
        *,
        input_path: Path,
        output_path: Path,
        downscale: bool = False,
    ) -> Path:
        """Convert WebP/AVIF/unsupported or oversized image to standard JPG in workspace."""
        if self._runner is default_subprocess_runner:
            try:
                from PIL import Image  # type: ignore[import-not-found]

                def _pil_convert() -> None:
                    with Image.open(input_path) as img:
                        rgb = img.convert("RGB")
                        if downscale:
                            rgb.thumbnail((2560, 2560))
                        rgb.save(output_path, format="JPEG", quality=92)

                await asyncio.to_thread(_pil_convert)
                if output_path.exists() and output_path.stat().st_size > 0:
                    return output_path
            except Exception:
                pass

        cmd: list[str] = [self._ffmpeg_bin, "-y", "-i", str(input_path)]
        if downscale:
            cmd.extend(
                [
                    "-vf",
                    "scale='min(2560,iw)':'min(2560,ih)':force_original_aspect_ratio=decrease",
                ]
            )
        cmd.extend(["-frames:v", "1", "-q:v", "2", str(output_path)])
        returncode, _stdout, stderr = await self._runner(cmd, self._timeout_seconds)
        if returncode != 0 or not output_path.exists() or output_path.stat().st_size == 0:
            err = stderr.decode("utf-8", errors="replace").strip()
            raise MediaSaveoError(
                ErrorCode.PROCESSING_FAILED,
                f"Failed to normalize image to JPEG: {err or 'empty output'}",
            )
        return output_path

    async def _passthrough_image_or_album(
        self,
        request: ProcessingRequest,
        input_path: Path,
        workspace: JobWorkspace,
    ) -> ProcessedOutput:
        """Validate magic bytes and normalize/passthrough images cleanly without key errors."""
        file_size = input_path.stat().st_size
        if file_size == 0:
            raise MediaSaveoError(ErrorCode.PROCESSING_FAILED, "Downloaded image file is empty.")
        if file_size > request.max_file_size_bytes:
            raise MediaSaveoError(
                ErrorCode.FILE_TOO_LARGE,
                f"Downloaded image ({file_size} bytes) exceeds limit.",
            )

        magic = detect_image_magic(input_path)
        if magic is None:
            raise MediaSaveoError(
                ErrorCode.PROCESSING_FAILED,
                "Downloaded content is not a valid image file.",
            )

        width, height = _inspect_image_dimensions(input_path)
        oversized_dims = False
        if width is not None and height is not None and width > 0 and height > 0:
            ratio = max(width / height, height / width)
            if (width + height) > _TELEGRAM_MAX_DIM_SUM or ratio > _TELEGRAM_MAX_ASPECT_RATIO:
                oversized_dims = True

        needs_jpg_conversion = (
            magic not in _TELEGRAM_NATIVE_IMAGE_KINDS
            or oversized_dims
            or file_size > _TELEGRAM_MAX_PHOTO_BYTES
        )

        in_resolved = input_path.resolve()
        ws_resolved = workspace.path.resolve()
        try:
            in_ws = in_resolved.is_relative_to(ws_resolved)
        except ValueError:
            in_ws = False

        base_name = sanitize_filename(request.title, max_length=80)
        if needs_jpg_conversion and request.output_kind == OutputKind.IMAGE:
            jpg_path = workspace.safe_path(f"{base_name}_out.jpg")
            output_path = await self._convert_image_to_jpg(
                input_path=input_path,
                output_path=jpg_path,
                downscale=oversized_dims,
            )
            file_size = output_path.stat().st_size
            mime_type = "image/jpeg"
            width, height = _inspect_image_dimensions(output_path)
        else:
            expected_ext = _IMAGE_EXT_BY_MAGIC.get(magic, "jpg")
            if in_ws and input_path.suffix.lstrip(".").lower() == expected_ext:
                output_path = input_path
            else:
                output_path = workspace.safe_path(f"{base_name}_out.{expected_ext}")
                shutil.copy2(input_path, output_path)
            mime_type = _IMAGE_MIME_BY_MAGIC.get(magic, "image/jpeg")

        extra_paths: list[Path] = []
        if request.output_kind == OutputKind.ALBUM:
            extra_paths = sorted(
                p for p in workspace.path.rglob("*") if p.is_file() and p.resolve() != in_resolved
            )

        return ProcessedOutput(
            file_path=output_path,
            extra_file_paths=extra_paths,
            output_kind=request.output_kind,
            file_size_bytes=file_size,
            width=width,
            height=height,
            mime_type=mime_type,
            was_fast_remuxed=True,
        )

    def _passthrough_document(
        self,
        request: ProcessingRequest,
        input_path: Path,
        workspace: JobWorkspace,
    ) -> ProcessedOutput:
        """Pass through generic non-AV documents cleanly within workspace size bounds."""
        file_size = input_path.stat().st_size
        if file_size == 0:
            raise MediaSaveoError(ErrorCode.PROCESSING_FAILED, "Downloaded file is empty.")
        if file_size > request.max_file_size_bytes:
            raise MediaSaveoError(
                ErrorCode.FILE_TOO_LARGE,
                f"Downloaded file ({file_size} bytes) exceeds limit.",
            )

        in_resolved = input_path.resolve()
        ws_resolved = workspace.path.resolve()
        try:
            in_ws = in_resolved.is_relative_to(ws_resolved)
        except ValueError:
            in_ws = False

        if in_ws:
            output_path = input_path
        else:
            ext = input_path.suffix or (
                f".{request.selected_format.ext}" if request.selected_format.ext else ""
            )
            base_name = sanitize_filename(request.title, max_length=80)
            output_path = workspace.safe_path(f"{base_name}{ext}")
            shutil.copy2(input_path, output_path)

        return ProcessedOutput(
            file_path=output_path,
            output_kind=OutputKind.DOCUMENT,
            file_size_bytes=file_size,
            mime_type=mimetypes.guess_type(output_path.name)[0],
            was_fast_remuxed=True,
        )
