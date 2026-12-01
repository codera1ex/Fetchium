"""Integration tests for JobWorkspace cleanup and FFmpegProcessor commands."""

import json
import struct
from pathlib import Path

import pytest

from core.contracts.media import ClipRange, MediaFormat, OutputKind, ProcessingRequest
from core.errors.taxonomy import ErrorCode, MediaSaveoError
from core.processing.ffmpeg_processor import FFmpegProcessor, MediaProbeResult
from core.processing.workspace import JobWorkspace, sanitize_filename


def test_sanitize_filename_defeats_traversal() -> None:
    assert sanitize_filename("../../etc/passwd") == "passwd"
    assert sanitize_filename("..\\..\\secret\\file name?.mp4") == "file_name_.mp4"


@pytest.mark.asyncio
async def test_job_workspace_cleans_up_on_success_and_failure(tmp_path: Path) -> None:
    ws_path_ok: Path
    async with JobWorkspace(tmp_path, "job-ok-1") as ws:
        ws_path_ok = ws.path
        target = ws.safe_path("video.mp4")
        target.write_bytes(b"data")
        assert ws_path_ok.exists()
    assert not ws_path_ok.exists()

    ws_path_err: Path | None = None
    with pytest.raises(RuntimeError):
        async with JobWorkspace(tmp_path, "job-err-2") as ws:
            ws_path_err = ws.path
            ws.safe_path("partial.mp4").write_bytes(b"partial")
            raise RuntimeError("boom")
    assert ws_path_err is not None and not ws_path_err.exists()


@pytest.mark.asyncio
async def test_ffmpeg_fast_path_remux_and_audio_commands(tmp_path: Path) -> None:
    recorded_cmds: list[list[str]] = []

    async def fake_runner(cmd: list[str], timeout: int) -> tuple[int, bytes, bytes]:
        _ = timeout
        recorded_cmds.append(cmd)
        if cmd[0] == "ffprobe":
            payload = {
                "format": {"duration": "45.2", "format_name": "mov,mp4,m4a"},
                "streams": [
                    {"codec_type": "video", "codec_name": "h264", "width": 1280, "height": 720},
                    {"codec_type": "audio", "codec_name": "aac"},
                ],
            }
            return 0, json.dumps(payload).encode("utf-8"), b""
        # Simulate ffmpeg writing output file at final arg.
        Path(cmd[-1]).write_bytes(b"fake-media-bytes")
        return 0, b"", b""

    processor = FFmpegProcessor(runner=fake_runner)
    fmt = MediaFormat(
        format_id="22",
        format_signature="mp4_720p",
        label="720p MP4",
        ext="mp4",
        output_kind=OutputKind.VIDEO_MP4,
    )

    async with JobWorkspace(tmp_path, "job-remux") as ws:
        in_file = ws.safe_path("input.mp4")
        in_file.write_bytes(b"raw")
        req = ProcessingRequest(
            job_id="job-remux",
            provider_id="ytdlp",
            source_url="https://example.com/v",
            selected_format=fmt,
            output_kind=OutputKind.VIDEO_MP4,
            title="Test Video",
        )
        out = await processor.process(req, in_file, ws)
        assert out.was_fast_remuxed is True
        assert out.width == 1280
        assert out.height == 720
        assert out.duration_seconds == 45

    ffmpeg_cmd = next(c for c in recorded_cmds if c[0] == "ffmpeg")
    assert "-c" in ffmpeg_cmd and "copy" in ffmpeg_cmd
    assert "+faststart" in ffmpeg_cmd


def test_build_ffmpeg_command_audio_id3_voice_and_clip_trim(tmp_path: Path) -> None:
    processor = FFmpegProcessor()
    probe = MediaProbeResult(
        duration_seconds=120,
        width=1920,
        height=1080,
        video_codec="h264",
        audio_codec="aac",
        format_name="mp4",
    )
    thumb = tmp_path / "cover.jpg"
    thumb.write_bytes(b"jpg")

    mp3_cmd, fast_mp3 = processor.build_ffmpeg_command(
        input_path=tmp_path / "in.mp4",
        output_path=tmp_path / "out.mp3",
        output_kind=OutputKind.AUDIO_MP3,
        probe=probe,
        title="Track",
        artist="Artist",
        thumbnail_path=thumb,
        clip_range=ClipRange(start_seconds=5.0, end_seconds=20.0),
    )
    assert fast_mp3 is False
    assert "-ss" in mp3_cmd and "5.000" in mp3_cmd
    assert "-to" in mp3_cmd and "20.000" in mp3_cmd
    assert "-id3v2_version" in mp3_cmd
    assert "attached_pic" in mp3_cmd

    voice_cmd, fast_voice = processor.build_ffmpeg_command(
        input_path=tmp_path / "in.mp4",
        output_path=tmp_path / "voice.ogg",
        output_kind=OutputKind.VOICE_OPUS,
        probe=probe,
    )
    assert fast_voice is False
    assert "libopus" in voice_cmd


@pytest.mark.asyncio
async def test_ffmpeg_missing_input_raises_processing_failed(tmp_path: Path) -> None:
    processor = FFmpegProcessor()
    fmt = MediaFormat(
        format_id="22",
        format_signature="mp4_720p",
        label="720p MP4",
        ext="mp4",
    )
    async with JobWorkspace(tmp_path, "job-missing") as ws:
        req = ProcessingRequest(
            job_id="job-missing",
            provider_id="ytdlp",
            source_url="https://example.com/v",
            selected_format=fmt,
        )
        with pytest.raises(MediaSaveoError) as exc_info:
            await processor.process(req, ws.safe_path("nonexistent.mp4"), ws)
        assert exc_info.value.code == ErrorCode.PROCESSING_FAILED


@pytest.mark.asyncio
async def test_ffmpeg_image_passthrough_without_keyerror(tmp_path: Path) -> None:
    async def fail_runner(_cmd: list[str], _timeout: int) -> tuple[int, bytes, bytes]:
        raise AssertionError("Subprocess should not run for single-image passthrough")

    processor = FFmpegProcessor(runner=fail_runner)
    png_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00\x00\x00\rIHDR" + struct.pack(">II", 640, 480) + b"end"
    fmt = MediaFormat(
        format_id="direct_image",
        format_signature="image_best",
        label="Photo (PNG)",
        ext="png",
        output_kind=OutputKind.IMAGE,
    )
    async with JobWorkspace(tmp_path, "job-img") as ws:
        in_img = ws.safe_path("direct_media.png")
        in_img.write_bytes(png_bytes)
        req = ProcessingRequest(
            job_id="job-img",
            provider_id="direct_media",
            source_url="https://example.com/pic.png",
            selected_format=fmt,
            output_kind=OutputKind.IMAGE,
            title="Pic",
        )
        out = await processor.process(req, in_img, ws)
        assert out.output_kind == OutputKind.IMAGE
        assert out.file_path == in_img
        assert out.file_size_bytes == len(png_bytes)
        assert out.mime_type == "image/png"
        assert out.width == 640
        assert out.height == 480
        assert out.was_fast_remuxed is True


@pytest.mark.asyncio
async def test_ffmpeg_webp_image_normalizes_to_jpg_and_rejects_html(tmp_path: Path) -> None:
    cmds: list[list[str]] = []

    async def fake_runner(cmd: list[str], _timeout: int) -> tuple[int, bytes, bytes]:
        cmds.append(cmd)
        # Write valid JPEG magic header to the target .jpg path
        Path(cmd[-1]).write_bytes(b"\xff\xd8\xff\xe0" + b"0" * 32)
        return 0, b"", b""

    processor = FFmpegProcessor(runner=fake_runner)
    fmt = MediaFormat(
        format_id="direct_image",
        format_signature="image_best",
        label="Photo (WEBP)",
        ext="webp",
        output_kind=OutputKind.IMAGE,
    )
    async with JobWorkspace(tmp_path, "job-webp") as ws:
        # 1. WebP magic bytes -> converted to .jpg via ffmpeg -frames:v 1
        in_webp = ws.safe_path("pic.webp")
        in_webp.write_bytes(b"RIFF\x20\x00\x00\x00WEBPVP8 " + b"\x00" * 20)
        req = ProcessingRequest(
            job_id="job-webp",
            provider_id="direct_media",
            source_url="https://example.com/pic.webp",
            selected_format=fmt,
            output_kind=OutputKind.IMAGE,
            title="WebP Pic",
        )
        out = await processor.process(req, in_webp, ws)
        assert out.file_path.suffix == ".jpg"
        assert out.mime_type == "image/jpeg"
        assert cmds and "-frames:v" in cmds[0] and "1" in cmds[0]

        # 2. HTML spoofed with .jpg extension -> rejected with PROCESSING_FAILED
        bad_html = ws.safe_path("fake.jpg")
        bad_html.write_bytes(b"<!DOCTYPE html><html><body>Access denied</body></html>")
        with pytest.raises(MediaSaveoError) as exc_info:
            await processor.process(req, bad_html, ws)
        assert exc_info.value.code == ErrorCode.PROCESSING_FAILED


def test_build_ffmpeg_command_video_mp4_prefers_copy_and_ultrafast_fallback(
    tmp_path: Path,
) -> None:
    processor = FFmpegProcessor()
    in_path = tmp_path / "input.mkv"
    out_path = tmp_path / "output.mp4"

    # 1. Native MP4 streams -> full stream copy
    native_probe = MediaProbeResult(
        duration_seconds=30,
        width=1920,
        height=1080,
        video_codec="h264",
        audio_codec="aac",
        format_name="mov,mp4,m4a",
    )
    cmd_native, fast_native = processor.build_ffmpeg_command(
        input_path=in_path,
        output_path=out_path,
        output_kind=OutputKind.VIDEO_MP4,
        probe=native_probe,
    )
    assert fast_native is True
    assert "-c" in cmd_native and "copy" in cmd_native
    assert "+faststart" in cmd_native

    # 2. H264/AVC1 video with Opus audio -> copy video stream, transcode audio only
    h264_opus_probe = MediaProbeResult(
        duration_seconds=30,
        width=1920,
        height=1080,
        video_codec="avc1",
        audio_codec="opus",
        format_name="mp4",
    )
    cmd_vcopy, fast_vcopy = processor.build_ffmpeg_command(
        input_path=in_path,
        output_path=out_path,
        output_kind=OutputKind.VIDEO_MP4,
        probe=h264_opus_probe,
    )
    assert fast_vcopy is False
    assert "-c:v" in cmd_vcopy and cmd_vcopy[cmd_vcopy.index("-c:v") + 1] == "copy"
    assert "-c:a" in cmd_vcopy and cmd_vcopy[cmd_vcopy.index("-c:a") + 1] == "aac"
    assert "-b:a" in cmd_vcopy and cmd_vcopy[cmd_vcopy.index("-b:a") + 1] == "128k"
    assert "+faststart" in cmd_vcopy
    assert "libx264" not in cmd_vcopy

    # 3. Non-H264 codec (e.g. VP9) -> libx264 ultrafast crf 25 fallback
    vp9_probe = MediaProbeResult(
        duration_seconds=30,
        width=1280,
        height=720,
        video_codec="vp9",
        audio_codec="opus",
        format_name="webm",
    )
    cmd_reencode, fast_reencode = processor.build_ffmpeg_command(
        input_path=in_path,
        output_path=out_path,
        output_kind=OutputKind.VIDEO_MP4,
        probe=vp9_probe,
    )
    assert fast_reencode is False
    assert cmd_reencode[cmd_reencode.index("-c:v") + 1] == "libx264"
    assert cmd_reencode[cmd_reencode.index("-preset") + 1] == "ultrafast"
    assert cmd_reencode[cmd_reencode.index("-crf") + 1] == "25"
    assert cmd_reencode[cmd_reencode.index("-c:a") + 1] == "aac"
    assert cmd_reencode[cmd_reencode.index("-b:a") + 1] == "128k"
    assert "+faststart" in cmd_reencode
