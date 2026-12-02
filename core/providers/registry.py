"""Provider adapter router/registry."""

import contextlib

import httpx

from core.contracts.media import DiscoveryCountKind, DiscoveryResult
from core.errors.taxonomy import ErrorCode, MediaSaveoError
from core.providers.base import BaseProviderAdapter
from core.providers.terabox_provider import is_terabox_url
from core.providers.webpage_fallback import (
    discover_webpage_fallback,
    is_instagram_url,
    is_pinterest_url,
)


class ProviderRegistry:
    """Routes incoming URLs to the highest-priority matching provider adapter."""

    def __init__(
        self,
        adapters: list[BaseProviderAdapter],
        *,
        allow_non_standard_ports: bool = False,
        max_redirect_hops: int = 5,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._adapters = adapters
        self._allow_non_standard_ports = allow_non_standard_ports
        self._max_redirect_hops = max_redirect_hops
        self._http_client = http_client

    def resolve(self, url: str) -> BaseProviderAdapter:
        """Return the first adapter capable of handling url."""
        for adapter in self._adapters:
            if adapter.can_handle(url):
                return adapter
        raise MediaSaveoError(
            ErrorCode.SOURCE_UNSUPPORTED,
            "No provider adapter matched the submitted URL.",
        )

    async def discover_with_fallback(
        self,
        url: str,
        *,
        max_items: int = 25,
    ) -> DiscoveryResult:
        """Try matching adapters in order, then redirect/HTML og:image fallback."""
        last_error: MediaSaveoError | None = None
        for adapter in self._adapters:
            if not adapter.can_handle(url):
                continue
            try:
                result = await adapter.discover(url, max_items=max_items)
                if result.count_kind != DiscoveryCountKind.ZERO:
                    return result
            except MediaSaveoError as exc:
                if adapter.provider_id == "terabox" or is_terabox_url(url):
                    raise
                if exc.code in {ErrorCode.INVALID_URL, ErrorCode.UNSAFE_DESTINATION}:
                    raise
                if exc.code == ErrorCode.ACCESS_RESTRICTED and not (
                    is_pinterest_url(url) or is_instagram_url(url)
                ):
                    raise
                last_error = exc
            except OSError as exc:
                last_error = MediaSaveoError(ErrorCode.SOURCE_UNAVAILABLE, str(exc))

        if last_error is None or last_error.code in {
            ErrorCode.SOURCE_UNSUPPORTED,
            ErrorCode.SOURCE_UNAVAILABLE,
            ErrorCode.FORMAT_UNAVAILABLE,
            ErrorCode.NO_MEDIA_FOUND,
            ErrorCode.ACCESS_RESTRICTED,
        }:
            with contextlib.suppress(MediaSaveoError):
                fallback = await discover_webpage_fallback(
                    url,
                    max_redirect_hops=self._max_redirect_hops,
                    allow_non_standard_ports=self._allow_non_standard_ports,
                    http_client=self._http_client,
                )
                if fallback is not None and fallback.count_kind != DiscoveryCountKind.ZERO:
                    return fallback

        if last_error is not None:
            raise last_error
        raise MediaSaveoError(ErrorCode.NO_MEDIA_FOUND, "No downloadable media found.")

    def get_by_id(self, provider_id: str) -> BaseProviderAdapter:
        """Return an adapter by its provider_id."""
        for adapter in self._adapters:
            if adapter.provider_id == provider_id:
                return adapter
        raise MediaSaveoError(
            ErrorCode.SOURCE_UNSUPPORTED,
            f"Unknown provider_id: {provider_id}",
        )
