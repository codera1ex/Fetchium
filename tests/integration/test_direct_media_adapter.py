"""Integration tests for DirectMediaAdapter SSRF and size guardrails."""

import httpx
import pytest

from core.contracts.media import DiscoveryCountKind
from core.errors.taxonomy import ErrorCode, MediaSaveoError
from core.providers.direct_media_adapter import DirectMediaAdapter
from core.security.ssrf import ValidatedTarget


@pytest.mark.asyncio
async def test_direct_media_blocks_ssrf_destination() -> None:
    adapter = DirectMediaAdapter()
    with pytest.raises(MediaSaveoError) as exc_info:
        await adapter.discover("http://127.0.0.1/secret.mp4")
    assert exc_info.value.code == ErrorCode.UNSAFE_DESTINATION


@pytest.mark.asyncio
async def test_direct_media_rejects_oversized_content_length(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake_validate_url(url: str, **_kwargs: object) -> ValidatedTarget:
        return ValidatedTarget(
            url=url,
            scheme="https",
            hostname="cdn.example.com",
            port=443,
            resolved_ips=("93.184.216.34",),
            pinned_ip="93.184.216.34",
        )

    async def fake_verify_pinned(target: ValidatedTarget, **_kwargs: object) -> str:
        return target.pinned_ip

    monkeypatch.setattr("core.providers.direct_media_adapter.validate_url", fake_validate_url)
    monkeypatch.setattr("core.providers.direct_media_adapter.verify_pinned_ip", fake_verify_pinned)

    transport = httpx.MockTransport(
        lambda request: httpx.Response(200, headers={"content-length": str(3_000_000_000)})
    )
    async with httpx.AsyncClient(transport=transport) as client:
        adapter = DirectMediaAdapter(http_client=client)
        with pytest.raises(MediaSaveoError) as exc_info:
            await adapter.discover("https://cdn.example.com/huge.mp4")
    assert exc_info.value.code == ErrorCode.FILE_TOO_LARGE


@pytest.mark.asyncio
async def test_direct_media_discovers_valid_mp4(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fake_validate_url(url: str, **_kwargs: object) -> ValidatedTarget:
        return ValidatedTarget(
            url=url,
            scheme="https",
            hostname="cdn.example.com",
            port=443,
            resolved_ips=("93.184.216.34",),
            pinned_ip="93.184.216.34",
        )

    async def fake_verify_pinned(target: ValidatedTarget, **_kwargs: object) -> str:
        return target.pinned_ip

    monkeypatch.setattr("core.providers.direct_media_adapter.validate_url", fake_validate_url)
    monkeypatch.setattr("core.providers.direct_media_adapter.verify_pinned_ip", fake_verify_pinned)

    transport = httpx.MockTransport(
        lambda request: httpx.Response(200, headers={"content-length": "10485760"})
    )
    async with httpx.AsyncClient(transport=transport) as client:
        adapter = DirectMediaAdapter(http_client=client)
        res = await adapter.discover("https://cdn.example.com/clip.mp4?utm_source=test")

    assert res.count_kind == DiscoveryCountKind.SINGLE
    assert res.items[0].formats[0].filesize_bytes == 10_485_760
