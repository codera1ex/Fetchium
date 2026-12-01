"""Integration tests for GalleryDlAdapter and registry fallback."""

import json
from pathlib import Path

import pytest

from core.contracts.media import DiscoveryCountKind, OutputKind
from core.errors.taxonomy import ErrorCode, MediaSaveoError
from core.providers.gallery_adapter import GalleryDlAdapter
from core.providers.registry import ProviderRegistry


@pytest.mark.asyncio
async def test_gallery_adapter_carousel_discovery_and_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake_validate(url: str, **_kwargs: object) -> None:
        _ = url

    monkeypatch.setattr("core.providers.gallery_adapter.validate_url", fake_validate)

    # 25 images returned by gallery-dl; cap is 20
    dump_payload = [
        [3, f"https://cdn.example.com/img_{i}.jpg", {"title": "IG Carousel"}] for i in range(25)
    ]

    async def fake_runner(cmd: list[str], _timeout: int) -> tuple[int, bytes, bytes]:
        _ = cmd
        return 0, json.dumps(dump_payload).encode("utf-8"), b""

    adapter = GalleryDlAdapter(max_images_per_post=20, runner=fake_runner)
    res = await adapter.discover("https://www.instagram.com/p/Cxyz123/?igsh=abc")

    assert res.count_kind == DiscoveryCountKind.SINGLE
    assert res.was_truncated is True
    assert res.total_available_count == 25
    assert res.items[0].formats[0].output_kind == OutputKind.ALBUM
    assert res.items[0].formats[0].format_signature == "album_20"


@pytest.mark.asyncio
async def test_gallery_adapter_maps_private_post_to_access_restricted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake_validate(url: str, **_kwargs: object) -> None:
        _ = url

    monkeypatch.setattr("core.providers.gallery_adapter.validate_url", fake_validate)

    async def fake_runner(cmd: list[str], _timeout: int) -> tuple[int, bytes, bytes]:
        _ = cmd
        return 1, b"", b"[instagram][error] Account is private; login required"

    adapter = GalleryDlAdapter(runner=fake_runner)
    with pytest.raises(MediaSaveoError) as exc_info:
        await adapter.discover("https://www.instagram.com/p/Private123/")
    assert exc_info.value.code == ErrorCode.ACCESS_RESTRICTED


@pytest.mark.asyncio
async def test_gallery_adapter_blocks_ssrf_and_supports_registry_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter = GalleryDlAdapter()
    with pytest.raises(MediaSaveoError) as exc_info:
        await adapter.discover("http://127.0.0.1/gallery")
    assert exc_info.value.code == ErrorCode.UNSAFE_DESTINATION

    # Registry fallback from failing ytdlp to gallery_dl
    class _EmptyYtDlp:
        provider_id = "ytdlp"

        def can_handle(self, url: str) -> bool:
            _ = url
            return True

        async def discover(self, url: str, *, max_items: int = 25) -> None:
            _ = (url, max_items)
            raise MediaSaveoError(ErrorCode.SOURCE_UNSUPPORTED, "No video found")

    async def fake_validate(url: str, **_kwargs: object) -> None:
        _ = url

    monkeypatch.setattr("core.providers.gallery_adapter.validate_url", fake_validate)

    async def fake_runner(cmd: list[str], _timeout: int) -> tuple[int, bytes, bytes]:
        _ = cmd
        return (
            0,
            json.dumps([[3, "https://cdn.example.com/photo.jpg", {"title": "Pic"}]]).encode(
                "utf-8"
            ),
            b"",
        )

    gallery = GalleryDlAdapter(runner=fake_runner)
    registry = ProviderRegistry([_EmptyYtDlp(), gallery])  # type: ignore[list-item]
    res = await registry.discover_with_fallback("https://x.com/user/status/123")
    assert res.provider_id == "gallery_dl"
    assert res.items[0].formats[0].output_kind == OutputKind.IMAGE
    assert Path("x.jpg").suffix == ".jpg"
