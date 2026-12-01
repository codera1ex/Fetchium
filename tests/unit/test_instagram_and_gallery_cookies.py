"""Unit tests for gallery-dl cookie forwarding and Instagram /p/ & /reel/ embed fallback."""

import json
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
import yt_dlp  # type: ignore[import-untyped]

from core.config import Settings
from core.contracts.media import DiscoveryCountKind, OutputKind
from core.errors.taxonomy import ErrorCode, MediaSaveoError
from core.providers.gallery_adapter import GalleryDlAdapter
from core.providers.registry import ProviderRegistry
from core.providers.webpage_fallback import (
    build_instagram_embed_urls,
    discover_webpage_fallback,
    extract_instagram_embed_media,
    extract_instagram_shortcode,
)
from core.providers.ytdlp_adapter import YtDlpAdapter


@pytest.mark.asyncio
async def test_gallery_dl_forwards_stripped_cookies_and_warns_when_missing(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake_validate(url: str, **_kwargs: object) -> None:
        _ = url

    monkeypatch.setattr("core.providers.gallery_adapter.validate_url", fake_validate)

    cookies_file = tmp_path / "cookies.txt"
    cookies_file.write_text(
        ".instagram.com\tTRUE\t/\tTRUE\t1999999999\tsessionid\tabc123\n",
        encoding="utf-8",
    )

    # Whitespace/quoted OPERATOR_COOKIES_PATH gets stripped by Settings validator
    monkeypatch.setenv("BOT_TOKEN", "123456:ABCDEF")
    monkeypatch.setenv("OPERATOR_COOKIES_PATH", f'  "{cookies_file}"  ')
    settings = Settings()  # type: ignore[call-arg]
    assert settings.operator_cookies_path == cookies_file

    captured_cmds: list[list[str]] = []

    async def fake_runner(cmd: list[str], _timeout: int) -> tuple[int, bytes, bytes]:
        captured_cmds.append(cmd)
        return (
            0,
            json.dumps([[3, "https://cdn.example.com/photo1.jpg", {"title": "IG Photo"}]]).encode(
                "utf-8"
            ),
            b"",
        )

    adapter = GalleryDlAdapter(
        operator_cookies_path=Path(f"  {cookies_file}  "),
        runner=fake_runner,
    )
    res = await adapter.discover("https://www.instagram.com/p/Cxyz123/")
    assert res.count_kind == DiscoveryCountKind.SINGLE
    assert "--cookies" in captured_cmds[0]
    cookie_arg_idx = captured_cmds[0].index("--cookies") + 1
    assert captured_cmds[0][cookie_arg_idx] == str(cookies_file)

    # Missing cookies path logs a warning and omits --cookies
    missing_path = tmp_path / "does_not_exist.txt"
    warn_calls: list[tuple[str, dict[str, object]]] = []

    monkeypatch.setattr(
        "core.security.cookies.logger.warning",
        lambda event, **kw: warn_calls.append((event, kw)),
    )
    captured_cmds.clear()
    adapter_missing = GalleryDlAdapter(operator_cookies_path=missing_path, runner=fake_runner)
    await adapter_missing.discover("https://www.instagram.com/p/Cxyz123/")
    assert "--cookies" not in captured_cmds[0]
    assert any(event == "operator_cookies_unavailable" for event, _ in warn_calls)


def test_instagram_shortcode_and_embed_html_parsing() -> None:
    assert extract_instagram_shortcode("https://www.instagram.com/p/DR5xYz123/?igsh=abc") == (
        "DR5xYz123"
    )
    assert extract_instagram_shortcode("https://instagram.com/someuser/reel/AbCd999/") == "AbCd999"
    assert build_instagram_embed_urls("https://www.instagram.com/p/DR5xYz123/") == (
        "https://www.instagram.com/p/DR5xYz123/embed/captioned/",
        "https://www.instagram.com/p/DR5xYz123/embed/",
    )

    s1 = "https://scontent.cdninstagram.com/v/t51.29350-15/slide1.jpg?stp=1"
    s2 = "https://scontent.cdninstagram.com/v/t51.29350-15/slide2.jpg?stp=3"
    s1_esc = s1.replace("/", "\\/") + "\\u0026b=2"
    s2_esc = s2.replace("/", "\\/")
    av = "https://scontent.cdninstagram.com/v/t51.2885-19/avatar.jpg"
    embed_html = f"""
    <html>
      <div class="Caption">Sunset views</div>
      <img class="ProfilePic" src="{av}" alt="user profile picture" />
      <img class="EmbeddedMediaImage" src="{s1}&amp;b=2" />
      <script>
        window.__additionalDataLoaded('/p/DR5xYz123/', {{
          "edge_sidecar_to_children": {{
            "edges": [
              {{"node": {{"display_url": "{s1_esc}"}}}},
              {{"node": {{"display_url": "{s2_esc}"}}}}
            ]
          }}
        }});
      </script>
    </html>
    """
    extracted = extract_instagram_embed_media(
        embed_html,
        base_url="https://www.instagram.com/p/DR5xYz123/embed/captioned/",
    )
    assert extracted is not None
    assert "Sunset views" in extracted.title
    assert len(extracted.image_urls) == 2
    assert "avatar.jpg" not in " ".join(extracted.image_urls)
    assert extracted.image_urls[0].endswith("slide1.jpg?stp=1&b=2")
    assert extracted.image_urls[1].endswith("slide2.jpg?stp=3")


@pytest.mark.asyncio
async def test_instagram_p_fallback_after_ytdlp_no_video_formats_and_gallery_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake_validate(url: str, **_kwargs: object) -> object:
        return MagicMock(url=url, scheme="https", hostname="www.instagram.com", port=443)

    monkeypatch.setattr("core.providers.ytdlp_adapter.validate_url", fake_validate)
    monkeypatch.setattr("core.providers.gallery_adapter.validate_url", fake_validate)
    monkeypatch.setattr("core.providers.webpage_fallback.validate_url", fake_validate)
    monkeypatch.setattr("core.providers.webpage_fallback.verify_pinned_ip", AsyncMock())

    # 1. yt-dlp raises "No video formats found!" on Instagram /p/ photo post
    ytdlp = YtDlpAdapter()
    monkeypatch.setattr(
        ytdlp,
        "_extract_info_sync",
        MagicMock(
            side_effect=yt_dlp.utils.DownloadError(
                "ERROR: [Instagram] DR5xYz123: No video formats found!"
            )
        ),
    )

    # 2. gallery-dl fails without cookies (401 login required)
    async def failing_gallery_runner(cmd: list[str], _timeout: int) -> tuple[int, bytes, bytes]:
        _ = cmd
        return 1, b"", b"[instagram][error] HttpError: 401 Unauthorized"

    # 3. /embed/captioned/ returns empty 404, /embed/ serves the public photo HTML!
    requested_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        requested_urls.append(url_str)
        if url_str.endswith("/embed/captioned/"):
            return httpx.Response(404, text="not found", headers={"content-type": "text/html"})
        if url_str.endswith("/embed/"):
            assert "Referer" in request.headers
            assert "instagram.com" in request.headers["Referer"]
            return httpx.Response(
                200,
                text=(
                    '<html><img class="EmbeddedMediaImage" '
                    'src="https://scontent.cdninstagram.com/v/t51.29350-15/public_photo.jpg" />'
                    "</html>"
                ),
                headers={"content-type": "text/html"},
            )
        return httpx.Response(
            200,
            text="<html><title>Instagram Login</title></html>",
            headers={"content-type": "text/html"},
        )

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        # Patch resolve_redirects_safely usage in gallery_adapter fallback path too
        orig_discover = discover_webpage_fallback

        async def _discover_with_mock_client(target_url: str, **kwargs: object) -> object:
            kwargs["http_client"] = client
            return await orig_discover(target_url, **kwargs)  # type: ignore[arg-type]

        monkeypatch.setattr(
            "core.providers.gallery_adapter.discover_webpage_fallback",
            _discover_with_mock_client,
        )
        monkeypatch.setattr(
            "core.providers.registry.discover_webpage_fallback",
            _discover_with_mock_client,
        )

        gallery = GalleryDlAdapter(runner=failing_gallery_runner)
        registry = ProviderRegistry([ytdlp, gallery], http_client=client)

        result = await registry.discover_with_fallback("https://www.instagram.com/p/DR5xYz123/")
        assert result.count_kind == DiscoveryCountKind.SINGLE
        assert result.items[0].source_url == (
            "https://scontent.cdninstagram.com/v/t51.29350-15/public_photo.jpg"
        )
        assert result.items[0].formats[0].output_kind == OutputKind.IMAGE
        assert any(u.endswith("/embed/captioned/") for u in requested_urls)
        assert any(u.endswith("/embed/") for u in requested_urls)

    # Confirm invalid ytdlp error maps cleanly to FORMAT_UNAVAILABLE
    with pytest.raises(MediaSaveoError) as ytdlp_exc:
        await ytdlp.discover("https://www.instagram.com/p/DR5xYz123/")
    assert ytdlp_exc.value.code == ErrorCode.FORMAT_UNAVAILABLE
