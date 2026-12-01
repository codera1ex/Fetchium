"""Unit tests verifying FFmpeg fast-path, yt-dlp speed/fallback, MTProto routing, and throttling."""

import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
import yt_dlp  # type: ignore[import-untyped]
from aiogram.exceptions import TelegramRetryAfter
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup

from bot.ui.progress import ProgressStage, ThrottledProgressUpdater
from core.contracts.media import MediaFormat, OutputKind, ProcessedOutput, ProcessingRequest
from core.delivery.mtproto_client import (
    BotTokenMTProtoUploader,
    is_mtproto_configured,
    validate_mtproto_credentials,
)
from core.delivery.router import HybridDeliveryRouter
from core.errors.taxonomy import ErrorCode, MediaSaveoError
from core.processing.ffmpeg_processor import FFmpegProcessor
from core.processing.workspace import JobWorkspace
from core.providers.ytdlp_adapter import (
    DEFAULT_720P_FORMAT_SELECTOR,
    YtDlpAdapter,
    resolve_external_downloader,
)


@pytest.mark.asyncio
async def test_ffmpeg_fast_path_skips_redundant_second_ffprobe(tmp_path: Path) -> None:
    ffprobe_calls = 0
    ffmpeg_cmds: list[list[str]] = []

    async def fake_runner(cmd: list[str], _timeout: int) -> tuple[int, bytes, bytes]:
        nonlocal ffprobe_calls
        if cmd[0] == "ffprobe":
            ffprobe_calls += 1
            payload = {
                "format": {"duration": "60.0", "format_name": "matroska,webm"},
                "streams": [
                    {"codec_type": "video", "codec_name": "h264", "width": 1920, "height": 1080},
                    {"codec_type": "audio", "codec_name": "aac"},
                ],
            }
            return 0, json.dumps(payload).encode("utf-8"), b""
        ffmpeg_cmds.append(cmd)
        Path(cmd[-1]).write_bytes(b"remuxed-mp4")
        return 0, b"", b""

    processor = FFmpegProcessor(runner=fake_runner)
    fmt = MediaFormat(
        format_id="137+140",
        format_signature="mp4_1080p",
        label="1080p MP4",
        ext="mp4",
        output_kind=OutputKind.VIDEO_MP4,
    )

    async with JobWorkspace(tmp_path, "job-fast") as ws:
        in_file = ws.safe_path("input.mkv")
        in_file.write_bytes(b"raw")
        req = ProcessingRequest(
            job_id="job-fast",
            provider_id="ytdlp",
            source_url="https://example.com/v",
            selected_format=fmt,
            output_kind=OutputKind.VIDEO_MP4,
            title="Fast Video",
        )
        out = await processor.process(req, in_file, ws)

    assert out.was_fast_remuxed is True
    assert ffprobe_calls == 1  # Redundant second ffprobe skipped!
    assert out.width == 1920
    assert out.height == 1080
    assert "-c" in ffmpeg_cmds[0] and "copy" in ffmpeg_cmds[0]
    assert "+faststart" in ffmpeg_cmds[0]


def test_ytdlp_adapter_configures_concurrent_fragment_downloads() -> None:
    adapter = YtDlpAdapter(concurrent_fragments=4)
    opts = adapter._base_ydl_opts()
    assert opts["concurrent_fragment_downloads"] == 4
    assert opts["http_chunk_size"] == 10 * 1024 * 1024
    assert opts["buffersize"] == 65_536
    assert opts["exec_cmd"] is None


def test_ytdlp_retry_sleep_callbacks_accept_keyword_n() -> None:
    adapter = YtDlpAdapter()
    sleep_funcs = adapter._base_ydl_opts()["retry_sleep_functions"]
    assert {"http", "fragment", "extractor", "file_access"}.issubset(sleep_funcs.keys())
    for cb in sleep_funcs.values():
        assert callable(cb)
        for n in (0, 1, 2):
            delay = cb(n=n)
            assert isinstance(delay, float)
            assert 0.0 < delay <= 5.0


def test_ytdlp_external_downloader_resolution(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "core.providers.ytdlp_adapter.shutil.which",
        lambda name: "/usr/bin/aria2c" if name == "aria2c" else None,
    )
    assert resolve_external_downloader("auto") == "aria2c"
    assert resolve_external_downloader("aria2c") == "aria2c"
    assert resolve_external_downloader("none") is None
    assert resolve_external_downloader(None) is None

    monkeypatch.setattr("core.providers.ytdlp_adapter.shutil.which", lambda _name: None)
    assert resolve_external_downloader("auto") is None


@pytest.mark.asyncio
async def test_ytdlp_range_and_connection_error_automatic_fallback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("core.providers.ytdlp_adapter.validate_url", AsyncMock(return_value=None))
    monkeypatch.setattr(
        "core.providers.ytdlp_adapter.shutil.which",
        lambda name: "/usr/bin/aria2c" if name == "aria2c" else None,
    )

    attempts: list[dict[str, object]] = []

    def fake_download_sync(self: YtDlpAdapter, url: str, opts: dict[str, object]) -> Path:
        _ = (self, url)
        attempts.append(dict(opts))
        if len(attempts) == 1:
            (tmp_path / "broken.mp4.part").write_bytes(b"partial")
            raise yt_dlp.utils.DownloadError(
                "Conflicting range / ConnectionResetError(10054) while reading chunk"
            )
        out = tmp_path / "vid.mp4"
        out.write_bytes(b"complete-video")
        return out

    monkeypatch.setattr(YtDlpAdapter, "_download_sync", fake_download_sync)

    adapter = YtDlpAdapter(concurrent_fragments=6, external_downloader="auto")
    fmt = MediaFormat(
        format_id="22",
        format_signature="mp4_720p",
        label="720p MP4",
        ext="mp4",
        output_kind=OutputKind.VIDEO_MP4,
    )
    req = ProcessingRequest(
        job_id="job-fallback",
        provider_id="ytdlp",
        source_url="https://example.com/watch?v=1",
        selected_format=fmt,
    )
    result = await adapter.download(req, tmp_path)

    assert result.exists()
    assert len(attempts) == 2
    assert attempts[0]["external_downloader"] == "aria2c"
    assert attempts[0]["concurrent_fragment_downloads"] == 6
    assert "http_chunk_size" in attempts[0]

    assert "external_downloader" not in attempts[1]
    assert "http_chunk_size" not in attempts[1]
    assert attempts[1]["concurrent_fragment_downloads"] == 1
    assert attempts[1]["nopart"] is True
    assert attempts[1]["format"] == f"22/{DEFAULT_720P_FORMAT_SELECTOR}"
    assert not (tmp_path / "broken.mp4.part").exists()


@pytest.mark.asyncio
async def test_ytdlp_empty_file_triggers_fallback_and_hls_ffmpeg_recovery(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("core.providers.ytdlp_adapter.validate_url", AsyncMock(return_value=None))
    monkeypatch.setattr("core.providers.ytdlp_adapter.shutil.which", lambda _name: None)

    attempts: list[dict[str, object]] = []

    def fake_download_empty_then_hls(
        _self: YtDlpAdapter,
        _url: str,
        opts: dict[str, object],
    ) -> Path:
        attempts.append(dict(opts))
        if len(attempts) == 1:
            (tmp_path / "clip.mp4.frag1").write_bytes(b"")
            raise yt_dlp.utils.DownloadError("ERROR: The downloaded file is empty")
        if len(attempts) == 2:
            raise yt_dlp.utils.DownloadError("ERROR: Conflicting range on HLS fragment 3")
        out = tmp_path / "recovered.mp4"
        out.write_bytes(b"hls-ffmpeg-bytes")
        return out

    monkeypatch.setattr(YtDlpAdapter, "_download_sync", fake_download_empty_then_hls)

    adapter = YtDlpAdapter(concurrent_fragments=6)
    req = ProcessingRequest(
        job_id="job-empty-hls",
        provider_id="ytdlp",
        source_url="https://example.com/hls",
        selected_format=MediaFormat(
            format_id="hls-720",
            format_signature="mp4_720p",
            label="720p MP4",
            ext="mp4",
            output_kind=OutputKind.VIDEO_MP4,
        ),
    )
    res = await adapter.download(req, tmp_path)

    assert res.exists()
    assert len(attempts) == 3
    assert not (tmp_path / "clip.mp4.frag1").exists()
    assert "http_chunk_size" not in attempts[1]
    assert attempts[1]["nopart"] is True
    assert attempts[2]["hls_prefer_native"] is False
    assert attempts[2]["external_downloader"] == {"m3u8": "ffmpeg"}


@pytest.mark.asyncio
async def test_ffmpeg_m4a_and_mp3_stream_copy_fast_path(tmp_path: Path) -> None:
    recorded_cmds: list[list[str]] = []

    async def fake_runner(cmd: list[str], _timeout: int) -> tuple[int, bytes, bytes]:
        recorded_cmds.append(cmd)
        if cmd[0] == "ffprobe":
            is_aac = "in.mp4" in cmd[-1]
            codec = "aac" if is_aac else "mp3"
            payload = {
                "format": {"duration": "30.0", "format_name": "mp4" if is_aac else "mp3"},
                "streams": [{"codec_type": "audio", "codec_name": codec}],
            }
            return 0, json.dumps(payload).encode("utf-8"), b""
        Path(cmd[-1]).write_bytes(b"audio-copy")
        return 0, b"", b""

    processor = FFmpegProcessor(runner=fake_runner)
    async with JobWorkspace(tmp_path, "job-acopy") as ws:
        in_aac = ws.safe_path("in.mp4")
        in_aac.write_bytes(b"raw")
        m4a_req = ProcessingRequest(
            job_id="job-acopy",
            provider_id="ytdlp",
            source_url="https://example.com/a",
            selected_format=MediaFormat(
                format_id="140",
                format_signature="m4a_audio",
                label="M4A",
                ext="m4a",
                output_kind=OutputKind.AUDIO_M4A,
                is_audio_only=True,
            ),
            output_kind=OutputKind.AUDIO_M4A,
            title="Track",
        )
        m4a_out = await processor.process(m4a_req, in_aac, ws)
        assert m4a_out.was_fast_remuxed is True
        assert m4a_out.audio_codec == "aac"

    ffmpeg_cmd = next(c for c in recorded_cmds if c[0] == "ffmpeg")
    assert "-c:a" in ffmpeg_cmd and ffmpeg_cmd[ffmpeg_cmd.index("-c:a") + 1] == "copy"


@pytest.mark.asyncio
async def test_mtproto_uploader_records_message_ids_and_routes_autodelete(tmp_path: Path) -> None:
    fake_client = MagicMock()
    fake_client.upload_file = AsyncMock(return_value="uploaded_handle")
    fake_client.send_file = AsyncMock(
        return_value=SimpleNamespace(id=7771, document=SimpleNamespace(id=999888))
    )

    uploader = BotTokenMTProtoUploader(
        api_id=12345,
        api_hash="hash",
        bot_token="123:abc",
    )
    uploader._client = fake_client

    big_file = tmp_path / "large.mp4"
    big_file.write_bytes(b"x" * 128)
    out = ProcessedOutput(
        file_path=big_file,
        output_kind=OutputKind.VIDEO_MP4,
        file_size_bytes=80 * 1024 * 1024,
        duration_seconds=90,
        width=1920,
        height=1080,
    )
    router = HybridDeliveryRouter(
        transport=MagicMock(),
        mtproto=uploader,
        bot_api_max_bytes=50 * 1024 * 1024,
        max_file_size_bytes=2_000 * 1024 * 1024,
    )
    res = await router.deliver_file(
        chat_id=55,
        url_hash="h" * 64,
        format_signature="mp4_1080p",
        output=out,
        caption="Large Clip",
    )

    assert res.via == "mtproto"
    assert res.delivered_message_ids == (7771,)
    assert fake_client.upload_file.call_args.kwargs["part_size_kb"] == 512
    assert fake_client.send_file.call_args.kwargs["file"] == "uploaded_handle"


@pytest.mark.asyncio
async def test_progress_updater_throttles_edits_and_skips_noop_edits() -> None:
    now = 100.0
    bot = MagicMock()
    bot.edit_message_text = AsyncMock()
    kb = InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="Cancel", callback_data="cb:1:c")]]
    )
    updater = ThrottledProgressUpdater(
        bot,
        chat_id=10,
        message_id=20,
        min_interval_seconds=3.0,
        clock=lambda: now,
        wait_on_retry_after=False,
    )

    # Initial edit runs
    assert (
        await updater.update_rendered(
            stage=ProgressStage.DOWNLOADING,
            text="board-1",
            reply_markup=kb,
        )
        is True
    )
    # Within 3s on same stage -> throttled
    now = 101.0
    assert (
        await updater.update_rendered(
            stage=ProgressStage.DOWNLOADING,
            text="board-2",
            reply_markup=kb,
        )
        is False
    )
    # After 3s, identical text + markup -> no-op skipped!
    now = 104.0
    assert (
        await updater.update_rendered(
            stage=ProgressStage.DOWNLOADING,
            text="board-1",
            reply_markup=kb,
        )
        is False
    )
    # Flood wait sets non-blocking cooldown without calling asyncio.sleep
    bot.edit_message_text.side_effect = TelegramRetryAfter(
        method=MagicMock(),
        message="Flood",
        retry_after=10,
    )
    assert (
        await updater.update_rendered(
            stage=ProgressStage.UPLOADING,
            text="board-3",
            reply_markup=kb,
        )
        is False
    )
    assert bot.edit_message_text.await_count == 2
    now = 105.0
    # Still in 10.5s flood cooldown -> skipped even if stage changed
    assert (
        await updater.update_rendered(
            stage=ProgressStage.REMUXING,
            text="board-4",
            reply_markup=kb,
        )
        is False
    )
    assert bot.edit_message_text.await_count == 2


@pytest.mark.asyncio
async def test_mtproto_credential_validation_and_api_id_invalid_error_mapping(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from telethon.errors import ApiIdInvalidError  # type: ignore[import-untyped]

    # Placeholder .env.example credentials are rejected safely
    assert (
        is_mtproto_configured(
            api_id=12345678,
            api_hash="0123456789abcdef0123456789abcdef",
            bot_token="123456:valid_bot_token",
        )
        is False
    )
    assert (
        validate_mtproto_credentials(
            api_id=12345678,
            api_hash="0123456789abcdef0123456789abcdef",
            bot_token="123456:valid_bot_token",
        )
        is not None
    )
    # Invalid api_hash format is rejected
    assert (
        is_mtproto_configured(
            api_id=29876543,
            api_hash="not-a-valid-32-hex-hash",
            bot_token="123456:valid_bot_token",
        )
        is False
    )
    # Real-format credentials validate cleanly
    assert (
        is_mtproto_configured(
            api_id=29876543,
            api_hash="a1b2c3d4e5f60718293a4b5c6d7e8f90",
            bot_token="123456:valid_bot_token",
        )
        is True
    )

    # Placeholder credentials fail cleanly at start() without invoking TelegramClient
    placeholder_uploader = BotTokenMTProtoUploader(
        api_id=12345678,
        api_hash="0123456789abcdef0123456789abcdef",
        bot_token="123456:valid_bot_token",
    )
    with pytest.raises(MediaSaveoError) as placeholder_exc:
        await placeholder_uploader.start()
    assert placeholder_exc.value.code == ErrorCode.PROCESSING_FAILED

    # ApiIdInvalidError during Telethon start() maps to MediaSaveoError instead of crashing
    fake_client = MagicMock()
    fake_client.start = AsyncMock(side_effect=ApiIdInvalidError(request=None))
    fake_client.disconnect = AsyncMock()
    monkeypatch.setattr(
        "core.delivery.mtproto_client.TelegramClient",
        MagicMock(return_value=fake_client),
    )
    bad_uploader = BotTokenMTProtoUploader(
        api_id=29876543,
        api_hash="a1b2c3d4e5f60718293a4b5c6d7e8f90",
        bot_token="123456:valid_bot_token",
    )
    with pytest.raises(MediaSaveoError) as exc_info:
        await bad_uploader.start()
    assert exc_info.value.code == ErrorCode.PROCESSING_FAILED
    assert "ApiIdInvalidError" in exc_info.value.detail
    fake_client.disconnect.assert_awaited_once()
