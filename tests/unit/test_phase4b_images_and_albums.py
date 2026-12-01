"""Unit tests for direct images, send_photo (>10MB fallback), and 10-item album chunking."""

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from aiogram.exceptions import TelegramBadRequest

from bot.services.delivery_transport import AiogramDeliveryTransport
from core.cache.media_cache import TwoTierMediaCache
from core.contracts.media import DiscoveryCountKind, OutputKind, ProcessedOutput
from core.delivery.router import HybridDeliveryRouter
from core.providers.direct_media_adapter import DirectMediaAdapter
from core.security.ssrf import ValidatedTarget


@pytest.mark.asyncio
async def test_direct_media_discovers_image_by_mime_type(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake_validate(url: str, **_kwargs: object) -> ValidatedTarget:
        return ValidatedTarget(
            url=url,
            scheme="https",
            hostname="cdn.example.com",
            port=443,
            resolved_ips=("93.184.216.34",),
            pinned_ip="93.184.216.34",
        )

    async def fake_pin(target: ValidatedTarget, **_kwargs: object) -> str:
        return target.pinned_ip

    monkeypatch.setattr("core.providers.direct_media_adapter.validate_url", fake_validate)
    monkeypatch.setattr("core.providers.direct_media_adapter.verify_pinned_ip", fake_pin)

    transport = httpx.MockTransport(
        lambda req: httpx.Response(
            200,
            headers={"content-type": "image/webp", "content-length": "524288"},
        )
    )
    async with httpx.AsyncClient(transport=transport) as client:
        adapter = DirectMediaAdapter(http_client=client)
        res = await adapter.discover("https://cdn.example.com/render?id=42")

    assert res.count_kind == DiscoveryCountKind.SINGLE
    assert res.items[0].formats[0].output_kind == OutputKind.IMAGE
    assert res.items[0].formats[0].ext == "webp"


@pytest.mark.asyncio
async def test_router_send_photo_caches_and_falls_back_to_document_over_10mb(
    tmp_path: Path,
) -> None:
    class _MemRedis:
        def __init__(self) -> None:
            self.d: dict[str, str] = {}

        async def get(self, k: str) -> str | None:
            return self.d.get(k)

        async def set(self, k: str, v: str, ex: int | None = None) -> bool:
            _ = ex
            self.d[k] = v
            return True

        async def delete(self, k: str) -> int:
            return 1 if self.d.pop(k, None) else 0

    cache = TwoTierMediaCache(redis_client=_MemRedis(), repo=None)  # type: ignore[arg-type]
    bot = MagicMock()
    bot.send_photo = AsyncMock(
        return_value=SimpleNamespace(
            photo=[SimpleNamespace(file_id="photo_fid_1", file_unique_id="photo_uniq_1")]
        )
    )
    bot.send_document = AsyncMock(
        return_value=SimpleNamespace(
            document=SimpleNamespace(file_id="doc_fid_2", file_unique_id="doc_uniq_2")
        )
    )

    router = HybridDeliveryRouter(transport=AiogramDeliveryTransport(bot), cache=cache)
    img = tmp_path / "pic.jpg"
    img.write_bytes(b"jpegbytes")

    # 1. <= 10 MB -> send_photo + zero-retention (not persisted to cache by default)
    small_img = ProcessedOutput(
        file_path=img,
        output_kind=OutputKind.IMAGE,
        file_size_bytes=2 * 1024 * 1024,
    )
    res1 = await router.deliver_file(
        chat_id=1,
        url_hash="img_hash",
        format_signature="image_best",
        output=small_img,
    )
    assert res1.telegram_file_id == "photo_fid_1"
    bot.send_photo.assert_awaited_once()
    assert await cache.get(url_hash="img_hash", format_signature="image_best") is None

    # 2. > 10 MB -> send_document fallback
    big_img = ProcessedOutput(
        file_path=img,
        output_kind=OutputKind.IMAGE,
        file_size_bytes=12 * 1024 * 1024,
    )
    res2 = await router.deliver_file(
        chat_id=1,
        url_hash="big_img_hash",
        format_signature="image_best",
        output=big_img,
    )
    assert res2.telegram_file_id == "doc_fid_2"
    bot.send_document.assert_awaited_once()


@pytest.mark.asyncio
async def test_router_chunks_album_into_batches_of_10(tmp_path: Path) -> None:
    bot = MagicMock()
    bot.send_media_group = AsyncMock()
    router = HybridDeliveryRouter(transport=AiogramDeliveryTransport(bot))

    paths: list[Path] = []
    for i in range(14):
        p = tmp_path / f"img_{i}.jpg"
        p.write_bytes(b"img")
        paths.append(p)

    album_out = ProcessedOutput(
        file_path=paths[0],
        extra_file_paths=paths[1:],
        output_kind=OutputKind.ALBUM,
        file_size_bytes=500_000,
    )
    await router.deliver_file(
        chat_id=77,
        url_hash="album_hash",
        format_signature="album_14",
        output=album_out,
        caption="Album Caption",
    )

    assert bot.send_media_group.await_count == 2
    batch1 = bot.send_media_group.call_args_list[0].kwargs["media"]
    batch2 = bot.send_media_group.call_args_list[1].kwargs["media"]
    assert len(batch1) == 10
    assert len(batch2) == 4
    assert batch1[0].caption == "Album Caption"
    assert batch2[0].caption is None


@pytest.mark.asyncio
async def test_router_send_photo_image_process_failed_falls_back_to_document(
    tmp_path: Path,
) -> None:
    bot = MagicMock()
    bot.send_photo = AsyncMock(
        side_effect=TelegramBadRequest(
            method=MagicMock(),
            message="Bad Request: IMAGE_PROCESS_FAILED",
        )
    )
    bot.send_document = AsyncMock(
        return_value=SimpleNamespace(
            message_id=4321,
            document=SimpleNamespace(file_id="doc_fallback_fid", file_unique_id="doc_u"),
        )
    )
    router = HybridDeliveryRouter(transport=AiogramDeliveryTransport(bot))

    img = tmp_path / "weird.jpg"
    img.write_bytes(b"\xff\xd8\xff\xe0imgbytes")
    out = ProcessedOutput(
        file_path=img,
        output_kind=OutputKind.IMAGE,
        file_size_bytes=len(b"\xff\xd8\xff\xe0imgbytes"),
    )
    res = await router.deliver_file(
        chat_id=88,
        url_hash="weird_hash",
        format_signature="image_best",
        output=out,
        caption="Fallback Caption",
    )

    assert res.telegram_file_id == "doc_fallback_fid"
    assert res.delivered_message_ids == (4321,)
    bot.send_photo.assert_awaited_once()
    bot.send_document.assert_awaited_once()
    assert bot.send_document.call_args.kwargs["caption"] == "Fallback Caption"
