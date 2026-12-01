"""SSRF-hardened Playwright request interception for isolated browser discovery (SEC-04)."""

from typing import Protocol

from core.security.ssrf import SSRFError, validate_url

_BLOCKED_RESOURCE_TYPES = frozenset({"image", "font", "stylesheet", "texttrack", "eventsource"})


class RouteRequestLike(Protocol):
    """Minimal Playwright Request protocol for decoupled testing."""

    @property
    def url(self) -> str: ...

    @property
    def resource_type(self) -> str: ...


class RouteLike(Protocol):
    """Minimal Playwright Route protocol for decoupled testing."""

    @property
    def request(self) -> RouteRequestLike: ...

    async def abort(self, error_code: str = "failed") -> None: ...

    async def continue_(self) -> None: ...


async def handle_ssrf_route(
    route: RouteLike,
    *,
    allow_non_standard_ports: bool = False,
) -> None:
    """Validate every browser navigation/subresource request against SSRF rules.

    Also aborts heavy non-media resource types (images, fonts, stylesheets)
    to keep isolated Chromium rendering fast and memory-lean.
    """
    req = route.request
    url = req.url

    if req.resource_type in _BLOCKED_RESOURCE_TYPES:
        await route.abort("blockedbyclient")
        return

    try:
        await validate_url(
            url,
            allow_non_standard_ports=allow_non_standard_ports,
        )
    except SSRFError:
        await route.abort("accessdenied")
        return

    await route.continue_()
