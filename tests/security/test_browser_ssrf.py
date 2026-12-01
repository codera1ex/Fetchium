"""Security tests for Playwright SSRF route interception (SEC-04)."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from core.providers.browser_ssrf import handle_ssrf_route


class _FakeRoute:
    def __init__(self, url: str, resource_type: str = "document") -> None:
        self._request = SimpleNamespace(url=url, resource_type=resource_type)
        self.abort = AsyncMock()
        self.continue_ = AsyncMock()

    @property
    def request(self) -> SimpleNamespace:
        return self._request


@pytest.mark.parametrize(
    "blocked_url",
    [
        "http://127.0.0.1/secret",
        "http://localhost:8080/admin",
        "http://169.254.169.254/latest/meta-data/",
        "http://[fd00:ec2::254]/metadata",
        "http://10.0.0.5/internal.mp4",
        "file:///etc/passwd",
    ],
)
@pytest.mark.asyncio
async def test_browser_ssrf_route_aborts_unsafe_targets(blocked_url: str) -> None:
    route = _FakeRoute(blocked_url, resource_type="xhr")
    await handle_ssrf_route(route)
    route.abort.assert_awaited_once()
    route.continue_.assert_not_awaited()


@pytest.mark.asyncio
async def test_browser_ssrf_route_blocks_heavy_non_media_resources() -> None:
    for rtype in ("image", "font", "stylesheet"):
        route = _FakeRoute("https://example.com/asset", resource_type=rtype)
        await handle_ssrf_route(route)
        route.abort.assert_awaited_once_with("blockedbyclient")
        route.continue_.assert_not_awaited()


@pytest.mark.asyncio
async def test_browser_ssrf_route_allows_public_media_request(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake_validate(url: str, **_kwargs: object) -> None:
        _ = url

    monkeypatch.setattr("core.providers.browser_ssrf.validate_url", fake_validate)
    route = _FakeRoute("https://cdn.example.com/stream.m3u8", resource_type="media")
    await handle_ssrf_route(route)
    route.continue_.assert_awaited_once()
    route.abort.assert_not_awaited()
