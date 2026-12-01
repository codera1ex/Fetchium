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
    _format_po_token_args,
    _YtdlpCallLogger,
    analyze_ytdlp_diagnostics,
    clear_ytdlp_js_diagnostic_cache,
    inspect_ytdlp_js_capabilities,
    is_cloudflare_or_bot_403_error,
    is_youtube_bot_check_error,
    log_ytdlp_js_startup_status,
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


@pytest.mark.asyncio
async def test_ytdlp_youtube_bot_check_client_fallback_and_guidance(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("core.providers.ytdlp_adapter.validate_url", AsyncMock(return_value=None))
    monkeypatch.setattr("core.providers.ytdlp_adapter.shutil.which", lambda _name: None)

    unicode_bot_err = yt_dlp.utils.DownloadError(
        "ERROR: [youtube] dQw4w9WgXcQ: Sign in to confirm you\u2019re not a bot. "
        "Use --cookies-from-browser or --cookies for the authentication."
    )
    ascii_bot_err = yt_dlp.utils.DownloadError(
        "ERROR: [youtube] dQw4w9WgXcQ: Sign in to confirm you're not a bot."
    )
    assert is_youtube_bot_check_error(unicode_bot_err) is True
    assert is_youtube_bot_check_error(ascii_bot_err) is True
    assert is_youtube_bot_check_error(yt_dlp.utils.DownloadError("HTTP Error 404")) is False

    err_no_cookies = _classify_ytdlp_error(unicode_bot_err, cookies_configured=False)
    assert err_no_cookies.code == ErrorCode.ACCESS_RESTRICTED
    assert "drm" not in err_no_cookies.user_message.lower()
    assert "datacenter/server bot verification" in err_no_cookies.user_message.lower()
    assert "OPERATOR_COOKIES_PATH" in err_no_cookies.user_message
    assert "OPERATOR_PO_TOKEN" in err_no_cookies.user_message
    assert "--cookies-from-browser" not in err_no_cookies.user_message
    assert "use --cookies" not in err_no_cookies.user_message.lower()

    err_with_cookies = _classify_ytdlp_error(unicode_bot_err, cookies_configured=True)
    assert err_with_cookies.code == ErrorCode.ACCESS_RESTRICTED
    assert "drm" not in err_with_cookies.user_message.lower()
    assert "OPERATOR_COOKIES_PATH" in err_with_cookies.user_message
    assert "OPERATOR_PO_TOKEN" in err_with_cookies.user_message
    assert "--cookies-from-browser" not in err_with_cookies.user_message

    err_invalid_cookies = _classify_ytdlp_error(
        unicode_bot_err,
        cookies_configured=False,
        cookies_status="expired",
    )
    assert err_invalid_cookies.code == ErrorCode.ACCESS_RESTRICTED
    assert "expired" in err_invalid_cookies.user_message.lower()
    assert "OPERATOR_COOKIES_PATH" in err_invalid_cookies.user_message
    assert "--cookies-from-browser" not in err_invalid_cookies.user_message

    adapter = YtDlpAdapter(operator_po_token="secret_po_token_value")
    base_opts = adapter._base_ydl_opts()
    assert base_opts["extractor_args"]["youtube"]["po_token"] == ["web.gvs+secret_po_token_value"]

    warn_logs: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(
        "core.providers.ytdlp_adapter.logger.warning",
        lambda event, **kw: warn_logs.append((event, kw)),
    )

    discover_attempts: list[dict[str, Any]] = []

    def fake_extract(_self: YtDlpAdapter, _url: str, opts: dict[str, Any]) -> dict[str, Any]:
        discover_attempts.append(dict(opts))
        if len(discover_attempts) == 1:
            raise unicode_bot_err
        return {
            "id": "dQw4w9WgXcQ",
            "title": "Sample Video",
            "webpage_url": "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
            "formats": [
                {
                    "format_id": "18",
                    "ext": "mp4",
                    "vcodec": "avc1",
                    "acodec": "mp4a",
                    "height": 360,
                }
            ],
        }

    monkeypatch.setattr(YtDlpAdapter, "_extract_info_sync", fake_extract)
    result = await adapter.discover("https://www.youtube.com/watch?v=dQw4w9WgXcQ")
    assert result.items[0].title == "Sample Video"
    assert len(discover_attempts) == 2
    assert discover_attempts[1]["extractor_args"]["youtube"]["player_client"] == [
        "android_vr",
        "tv",
    ]
    assert any(event == "ytdlp_youtube_bot_check" for event, _ in warn_logs)
    assert all("secret_po_token_value" not in str(fields) for _, fields in warn_logs)

    download_attempts: list[dict[str, Any]] = []

    def fake_download(_self: YtDlpAdapter, _url: str, opts: dict[str, Any]) -> Path:
        download_attempts.append(dict(opts))
        if len(download_attempts) == 1:
            raise unicode_bot_err
        out = tmp_path / "yt_recovered.mp4"
        out.write_bytes(b"mp4-ok")
        return out

    monkeypatch.setattr(YtDlpAdapter, "_download_sync", fake_download)
    req = ProcessingRequest(
        job_id="job-yt-fallback",
        provider_id="ytdlp",
        source_url="https://www.youtube.com/watch?v=dQw4w9WgXcQ",
        selected_format=MediaFormat(
            format_id="best",
            format_signature="mp4_720p",
            label="720p MP4",
            ext="mp4",
            output_kind=OutputKind.VIDEO_MP4,
        ),
    )
    downloaded = await adapter.download(req, tmp_path)
    assert downloaded.exists()
    assert len(download_attempts) == 2
    assert download_attempts[1]["extractor_args"]["youtube"]["player_client"] == [
        "android_vr",
        "tv",
    ]

    # When fallback also raises bot-check, adapter raises ACCESS_RESTRICTED with guidance
    def fake_download_always_bot(_self: YtDlpAdapter, _url: str, _opts: dict[str, Any]) -> Path:
        raise unicode_bot_err

    monkeypatch.setattr(YtDlpAdapter, "_download_sync", fake_download_always_bot)
    with pytest.raises(MediaSaveoError) as yt_err:
        await adapter.download(req, tmp_path)
    assert yt_err.value.code == ErrorCode.ACCESS_RESTRICTED
    assert "drm" not in yt_err.value.user_message.lower()
    assert "--cookies-from-browser" not in yt_err.value.user_message
    assert "OPERATOR_COOKIES_PATH" in yt_err.value.user_message

    # Expired cookies file is omitted cleanly and surfaced in cookies_status diagnostics
    from core.security.cookies import clear_cookies_warning_cache

    clear_cookies_warning_cache()
    expired_cookies = tmp_path / "expired_yt.txt"
    expired_cookies.write_text(
        ".youtube.com\tTRUE\t/\tTRUE\t1000000000\tSID\tSECRET_EXPIRED_VAL\n",
        encoding="utf-8",
    )
    warn_logs.clear()
    adapter_expired = YtDlpAdapter(operator_cookies_path=expired_cookies)
    expired_opts = adapter_expired._base_ydl_opts()
    assert "cookiefile" not in expired_opts
    with pytest.raises(MediaSaveoError) as exp_yt_err:
        await adapter_expired.download(req, tmp_path)
    assert exp_yt_err.value.code == ErrorCode.ACCESS_RESTRICTED
    assert "expired" in exp_yt_err.value.user_message.lower()
    assert "--cookies-from-browser" not in exp_yt_err.value.user_message
    bot_events = [fields for event, fields in warn_logs if event == "ytdlp_youtube_bot_check"]
    assert bot_events
    assert bot_events[0]["cookies_configured"] is False
    assert bot_events[0]["cookies_status"] == "expired"
    assert all("SECRET_EXPIRED_VAL" not in str(fields) for _, fields in warn_logs)
    clear_cookies_warning_cache()


def test_ytdlp_js_runtime_and_ejs_capabilities_diagnostics(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clear_ytdlp_js_diagnostic_cache()
    warn_logs: list[tuple[str, dict[str, Any]]] = []
    info_logs: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(
        "core.providers.ytdlp_adapter.logger.warning",
        lambda event, **kw: warn_logs.append((event, kw)),
    )
    monkeypatch.setattr(
        "core.providers.ytdlp_adapter.logger.info",
        lambda event, **kw: info_logs.append((event, kw)),
    )

    # 1. No JS runtime & no yt_dlp_ejs -> startup warning, no js_runtimes/remote_components
    monkeypatch.setattr("core.providers.ytdlp_adapter.shutil.which", lambda _name: None)
    monkeypatch.setattr("core.providers.ytdlp_adapter.importlib.util.find_spec", lambda _name: None)
    caps_none = log_ytdlp_js_startup_status(service_name="test_svc")
    assert caps_none.js_runtimes == ()
    assert caps_none.has_ejs_package is False
    assert any(event == "ytdlp_js_solver_unavailable" for event, _ in warn_logs)

    adapter = YtDlpAdapter()
    opts_none = adapter._base_ydl_opts()
    assert "js_runtimes" not in opts_none
    assert "remote_components" not in opts_none

    # 2. Node installed without yt_dlp_ejs -> sets js_runtimes={"node": {}} & remote ejs:github
    monkeypatch.setattr(
        "core.providers.ytdlp_adapter.shutil.which",
        lambda name: "/usr/bin/node" if name == "node" else None,
    )
    caps_node = log_ytdlp_js_startup_status(service_name="test_svc")
    assert caps_node.js_runtimes == ("node",)
    assert caps_node.remote_components == ("ejs:github",)
    assert any(event == "ytdlp_ejs_package_missing" for event, _ in warn_logs)
    opts_node = adapter._base_ydl_opts()
    assert opts_node["js_runtimes"] == {"node": {}}
    assert opts_node["remote_components"] == ["ejs:github"]

    # 3. Both deno + yt_dlp_ejs present -> ready info log, no remote_components needed
    monkeypatch.setattr(
        "core.providers.ytdlp_adapter.shutil.which",
        lambda name: "/usr/bin/deno" if name in {"deno", "node"} else None,
    )
    monkeypatch.setattr(
        "core.providers.ytdlp_adapter.importlib.util.find_spec",
        lambda name: object() if name == "yt_dlp_ejs" else None,
    )
    caps_ready = inspect_ytdlp_js_capabilities()
    assert caps_ready.js_runtimes == ("deno", "node")
    assert caps_ready.has_ejs_package is True
    assert caps_ready.remote_components == ()
    log_ytdlp_js_startup_status(service_name="test_svc")
    assert any(event == "ytdlp_js_solver_ready" for event, _ in info_logs)
    opts_ready = adapter._base_ydl_opts()
    assert opts_ready["js_runtimes"] == {"deno": {}, "node": {}}
    assert "remote_components" not in opts_ready

    # 4. Call logger scrubs URL query secrets cleanly
    call_logger = _YtdlpCallLogger()
    call_logger.warning("n challenge solving failed for https://example.com/watch?n=secret&pot=tok")
    assert "secret" not in call_logger.warnings[0]
    assert "tok" not in call_logger.warnings[0]
    clear_ytdlp_js_diagnostic_cache()


@pytest.mark.asyncio
async def test_ytdlp_youtube_n_challenge_sabr_and_storyboard_only_diagnostics(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("core.providers.ytdlp_adapter.validate_url", AsyncMock(return_value=None))
    monkeypatch.setattr("core.providers.ytdlp_adapter.shutil.which", lambda _name: None)
    monkeypatch.setattr("core.providers.ytdlp_adapter.importlib.util.find_spec", lambda _name: None)

    n_warn = (
        "[youtube] kba70yIngds: n challenge solving failed: Some formats may be missing. "
        "Ensure you have a supported JavaScript runtime and challenge solver script "
        "distribution installed."
    )
    sabr_warn = (
        "[youtube] Some web_embedded client https formats have been skipped as they are "
        "missing a URL. YouTube may have enabled the SABR-only streaming experiment for "
        "your account."
    )
    images_warn = "Only images are available for download. Use --list-formats to see them"
    diag = analyze_ytdlp_diagnostics([n_warn, sabr_warn, images_warn])
    assert diag.n_challenge_failed is True
    assert diag.sabr_only is True
    assert diag.images_only is True

    warn_logs: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(
        "core.providers.ytdlp_adapter.logger.warning",
        lambda event, **kw: warn_logs.append((event, kw)),
    )

    storyboard_info: dict[str, Any] = {
        "id": "kba70yIngds",
        "title": "Sample Track",
        "webpage_url": "https://www.youtube.com/watch?v=kba70yIngds",
        "formats": [
            {
                "format_id": f"sb{idx}",
                "ext": "mhtml",
                "protocol": "mhtml",
                "vcodec": "none",
                "acodec": "none",
            }
            for idx in range(4)
        ],
    }

    # 1. Discovery with storyboard-only + n-challenge logs diagnostics & retries fallback client
    discover_attempts: list[dict[str, Any]] = []

    def fake_extract_still_sb(
        _self: YtDlpAdapter, _url: str, opts: dict[str, Any]
    ) -> dict[str, Any]:
        discover_attempts.append(dict(opts))
        opts["logger"].warning(n_warn)
        opts["logger"].warning(sabr_warn)
        opts["logger"].warning(images_warn)
        return storyboard_info

    monkeypatch.setattr(YtDlpAdapter, "_extract_info_sync", fake_extract_still_sb)
    adapter = YtDlpAdapter()
    with pytest.raises(MediaSaveoError) as disc_err:
        await adapter.discover("https://www.youtube.com/watch?v=kba70yIngds")
    assert disc_err.value.code == ErrorCode.FORMAT_UNAVAILABLE
    assert len(discover_attempts) == 2
    assert "javascript challenge" in disc_err.value.user_message.lower()
    assert "--list-formats" not in disc_err.value.user_message
    diag_events = [
        fields for event, fields in warn_logs if event == "ytdlp_youtube_extraction_diagnostics"
    ]
    assert diag_events
    assert diag_events[0]["n_challenge_failed"] is True
    assert diag_events[0]["sabr_only"] is True
    assert diag_events[0]["images_only"] is True
    assert diag_events[0]["storyboard_only"] is True

    # 2. Discovery recovers when fallback client returns playable video stream
    discover_attempts.clear()

    def fake_extract_recovers(
        _self: YtDlpAdapter, _url: str, opts: dict[str, Any]
    ) -> dict[str, Any]:
        discover_attempts.append(dict(opts))
        if len(discover_attempts) == 1:
            opts["logger"].warning(sabr_warn)
            return storyboard_info
        return {
            "id": "kba70yIngds",
            "title": "Sample Track",
            "webpage_url": "https://www.youtube.com/watch?v=kba70yIngds",
            "formats": [
                {
                    "format_id": "18",
                    "ext": "mp4",
                    "vcodec": "avc1",
                    "acodec": "mp4a",
                    "height": 360,
                    "protocol": "https",
                }
            ],
        }

    monkeypatch.setattr(YtDlpAdapter, "_extract_info_sync", fake_extract_recovers)
    recovered_disc = await adapter.discover("https://www.youtube.com/watch?v=kba70yIngds")
    assert len(discover_attempts) == 2
    assert any(f.format_signature == "mp4_360p" for f in recovered_disc.items[0].formats)

    # 3. Download emitting SABR / Only images warnings maps cleanly to FORMAT_UNAVAILABLE
    warn_logs.clear()

    def fake_download_sabr_fail(_self: YtDlpAdapter, _url: str, opts: dict[str, Any]) -> Path:
        opts["logger"].warning(sabr_warn)
        opts["logger"].warning(images_warn)
        raise yt_dlp.utils.DownloadError(
            "ERROR: Requested format is not available. "
            "Use --list-formats for a list of available formats"
        )

    monkeypatch.setattr(YtDlpAdapter, "_download_sync", fake_download_sabr_fail)
    req = ProcessingRequest(
        job_id="job-yt-sabr",
        provider_id="ytdlp",
        source_url="https://www.youtube.com/watch?v=kba70yIngds",
        selected_format=MediaFormat(
            format_id="bestvideo[height<=720][ext=mp4]+bestaudio[ext=m4a]/best",
            format_signature="mp4_720p",
            label="720p MP4",
            ext="mp4",
            output_kind=OutputKind.VIDEO_MP4,
        ),
    )
    with pytest.raises(MediaSaveoError) as dl_err:
        await adapter.download(req, tmp_path)
    assert dl_err.value.code == ErrorCode.FORMAT_UNAVAILABLE
    assert "storyboard" in dl_err.value.user_message.lower()
    assert "--list-formats" not in dl_err.value.user_message
    assert any(event == "ytdlp_youtube_extraction_diagnostics" for event, _ in warn_logs)


@pytest.mark.asyncio
async def test_ytdlp_po_token_wiring_and_rotated_cookies_bot_check(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("core.providers.ytdlp_adapter.validate_url", AsyncMock(return_value=None))
    monkeypatch.setattr("core.providers.ytdlp_adapter.shutil.which", lambda _name: None)

    # 1. PO Token parsing & unset safety
    assert _format_po_token_args(None) == []
    assert _format_po_token_args("   ") == []
    assert _format_po_token_args("rawPoTok123") == ["web.gvs+rawPoTok123"]
    assert _format_po_token_args('"MWEB.GVS+tokA, tv+tokB"') == [
        "mweb.gvs+tokA",
        "tv.gvs+tokB",
    ]
    assert "extractor_args" not in YtDlpAdapter(operator_po_token=None)._base_ydl_opts()
    assert "extractor_args" not in YtDlpAdapter(operator_po_token="  ")._base_ydl_opts()

    # Logger scrubs invalid po_token values so secrets never hit logs
    call_logger = _YtdlpCallLogger()
    call_logger.warning(
        'Invalid po_token configuration format. Expected "CLIENT.CONTEXT+PO_TOKEN", '
        'got "SECRET_PO_TOKEN_999"'
    )
    assert "SECRET_PO_TOKEN_999" not in call_logger.warnings[0]
    assert "<redacted>" in call_logger.warnings[0]

    # 2. Rotated cookies + bot-check classification, non-leaking diagnostics, and cookie drop retry
    cookies = tmp_path / "rotated_cookies.txt"
    cookies.write_text(
        ".youtube.com\tTRUE\t/\tTRUE\t2000000000\tSID\tSECRET_SID_COOKIE\n",
        encoding="utf-8",
    )
    warn_logs: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(
        "core.providers.ytdlp_adapter.logger.warning",
        lambda event, **kw: warn_logs.append((event, kw)),
    )

    rotated_warn = (
        "[youtube] The provided YouTube account cookies are no longer valid. "
        "They have likely been rotated in the browser as a security measure."
    )
    bot_err = yt_dlp.utils.DownloadError(
        "ERROR: [youtube] kba70yIngds: Sign in to confirm you\u2019re not a bot."
    )

    attempts: list[dict[str, Any]] = []

    def fake_extract_rotated(
        _self: YtDlpAdapter, _url: str, opts: dict[str, Any]
    ) -> dict[str, Any]:
        attempts.append(dict(opts))
        opts["logger"].warning(rotated_warn)
        raise bot_err

    monkeypatch.setattr(YtDlpAdapter, "_extract_info_sync", fake_extract_rotated)
    adapter = YtDlpAdapter(
        operator_cookies_path=cookies,
        operator_po_token="web.gvs+SECRET_PO_TOK_VAL,mweb.gvs+SECRET_PO_MWEB",
    )
    base_opts = adapter._base_ydl_opts()
    assert base_opts["extractor_args"]["youtube"]["po_token"] == [
        "web.gvs+SECRET_PO_TOK_VAL",
        "mweb.gvs+SECRET_PO_MWEB",
    ]

    with pytest.raises(MediaSaveoError) as exc_info:
        await adapter.discover("https://www.youtube.com/watch?v=kba70yIngds")
    assert exc_info.value.code == ErrorCode.ACCESS_RESTRICTED
    assert "rotated" in exc_info.value.user_message.lower()
    assert "OPERATOR_COOKIES_PATH" in exc_info.value.user_message
    assert "OPERATOR_PO_TOKEN" in exc_info.value.user_message
    assert "--cookies-from-browser" not in exc_info.value.user_message
    assert len(attempts) == 2
    assert "cookiefile" in attempts[0]
    assert "cookiefile" not in attempts[1]
    assert attempts[1]["extractor_args"]["youtube"]["player_client"] == ["android_vr", "tv"]
    assert attempts[1]["extractor_args"]["youtube"]["po_token"] == [
        "web.gvs+SECRET_PO_TOK_VAL",
        "mweb.gvs+SECRET_PO_MWEB",
    ]

    diag_events = [
        fields for event, fields in warn_logs if event == "ytdlp_youtube_extraction_diagnostics"
    ]
    bot_events = [fields for event, fields in warn_logs if event == "ytdlp_youtube_bot_check"]
    assert diag_events and diag_events[0]["cookies_rotated"] is True
    assert bot_events and bot_events[0]["cookies_rotated"] is True
    assert bot_events[0]["has_po_token"] is True
    assert all("SECRET_PO_TOK_VAL" not in str(fields) for _, fields in warn_logs)
    assert all("SECRET_SID_COOKIE" not in str(fields) for _, fields in warn_logs)


@pytest.mark.asyncio
async def test_ytdlp_youtube_proxy_injection_isolation_and_fallback_preservation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("core.providers.ytdlp_adapter.validate_url", AsyncMock(return_value=None))
    monkeypatch.setattr("core.providers.ytdlp_adapter.shutil.which", lambda _name: None)

    proxy_url = "socks5://proxy_u:PROXY_SECRET_PW@proxy.example.net:1080"
    adapter = YtDlpAdapter(operator_youtube_proxy_url=f'  "{proxy_url}"  ')

    # Blank proxy setting produces no proxy option anywhere
    blank_adapter = YtDlpAdapter(operator_youtube_proxy_url="   ")
    assert "proxy" not in blank_adapter._base_ydl_opts(
        target_url="https://www.youtube.com/watch?v=kba70yIngds"
    )

    # Logger scrubs embedded proxy credentials so proxy secrets never hit logs
    call_logger = _YtdlpCallLogger()
    call_logger.warning(f"Unable to connect via proxy {proxy_url}")
    assert "PROXY_SECRET_PW" not in call_logger.warnings[0]
    assert "proxy_u" not in call_logger.warnings[0]

    warn_logs: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(
        "core.providers.ytdlp_adapter.logger.warning",
        lambda event, **kw: warn_logs.append((event, kw)),
    )

    # 1. Discovery: YouTube injects proxy (and preserves it on fallback retry),
    # whereas non-YouTube URLs leave proxy unset.
    discover_calls: list[tuple[str, dict[str, Any]]] = []

    def fake_extract(_self: YtDlpAdapter, url: str, opts: dict[str, Any]) -> dict[str, Any]:
        discover_calls.append((url, dict(opts)))
        if "youtube.com" in url and len([c for c in discover_calls if "youtube.com" in c[0]]) == 1:
            raise yt_dlp.utils.DownloadError(
                "ERROR: [youtube] kba70yIngds: Sign in to confirm you\u2019re not a bot."
            )
        return {
            "id": "vid1",
            "title": "Sample",
            "webpage_url": url,
            "formats": [
                {
                    "format_id": "18",
                    "ext": "mp4",
                    "vcodec": "avc1",
                    "acodec": "mp4a",
                    "height": 360,
                    "protocol": "https",
                }
            ],
        }

    monkeypatch.setattr(YtDlpAdapter, "_extract_info_sync", fake_extract)

    await adapter.discover("https://www.youtube.com/watch?v=kba70yIngds")
    await adapter.discover("https://www.instagram.com/reel/XYZ/")
    yt_discover_opts = [opts for u, opts in discover_calls if "youtube.com" in u]
    ig_discover_opts = [opts for u, opts in discover_calls if "instagram.com" in u]
    assert len(yt_discover_opts) == 2
    assert yt_discover_opts[0]["proxy"] == proxy_url
    assert yt_discover_opts[1]["proxy"] == proxy_url
    assert yt_discover_opts[1]["extractor_args"]["youtube"]["player_client"] == ["android_vr", "tv"]
    assert len(ig_discover_opts) == 1
    assert "proxy" not in ig_discover_opts[0]
    bot_events = [fields for event, fields in warn_logs if event == "ytdlp_youtube_bot_check"]
    assert bot_events and bot_events[0]["has_youtube_proxy"] is True
    assert all("PROXY_SECRET_PW" not in str(fields) for _, fields in warn_logs)

    # 2. Download: YouTube injects proxy (and skips aria2c + direct unproxied stream),
    # preserves proxy on client fallback retry, and excludes proxy for non-YouTube URLs.
    download_calls: list[tuple[str, dict[str, Any]]] = []

    def fake_download(_self: YtDlpAdapter, url: str, opts: dict[str, Any]) -> Path:
        download_calls.append((url, dict(opts)))
        if "youtu.be" in url and len([c for c in download_calls if "youtu.be" in c[0]]) == 1:
            raise yt_dlp.utils.DownloadError(
                "ERROR: [youtube] kba70yIngds: Sign in to confirm you're not a bot."
            )
        out = tmp_path / f"dl_{len(download_calls)}.mp4"
        out.write_bytes(b"mp4bytes")
        return out

    monkeypatch.setattr(YtDlpAdapter, "_download_sync", fake_download)
    direct_stream_mock = AsyncMock(
        side_effect=lambda req, _ws, **_kw: (
            tmp_path / "should_not_use_unproxied.mp4" if req.selected_format.direct_url else None
        )
    )
    monkeypatch.setattr(YtDlpAdapter, "_try_download_direct_stream", direct_stream_mock)

    yt_req = ProcessingRequest(
        job_id="job-yt-proxy",
        provider_id="ytdlp",
        source_url="https://youtu.be/kba70yIngds",
        selected_format=MediaFormat(
            format_id="18",
            format_signature="mp4_360p",
            label="360p MP4",
            ext="mp4",
            output_kind=OutputKind.VIDEO_MP4,
            direct_url="https://rr1.googlevideo.com/videoplayback?ip=1.2.3.4",
        ),
    )
    yt_out = await adapter.download(yt_req, tmp_path)
    assert yt_out.exists()
    direct_stream_mock.assert_not_awaited()

    non_yt_req = ProcessingRequest(
        job_id="job-non-yt-direct",
        provider_id="ytdlp",
        source_url="https://www.xnxx.com/video-123/test",
        selected_format=MediaFormat(
            format_id="best",
            format_signature="mp4_720p",
            label="720p MP4",
            ext="mp4",
            output_kind=OutputKind.VIDEO_MP4,
        ),
    )
    await adapter.download(non_yt_req, tmp_path)

    yt_dl_opts = [opts for u, opts in download_calls if "youtu.be" in u]
    xn_dl_opts = [opts for u, opts in download_calls if "xnxx.com" in u]
    assert len(yt_dl_opts) == 2
    assert yt_dl_opts[0]["proxy"] == proxy_url
    assert yt_dl_opts[1]["proxy"] == proxy_url
    assert "external_downloader" not in yt_dl_opts[0]
    assert len(xn_dl_opts) == 1
    assert "proxy" not in xn_dl_opts[0]
