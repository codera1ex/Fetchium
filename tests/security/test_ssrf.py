"""Security tests for SSRF protection, IPv6 mapping, redirect hops, and DNS rebinding."""

import pytest

from core.security.ssrf import (
    SSRFError,
    validate_ip_address,
    validate_redirect_hop,
    validate_url,
    verify_pinned_ip,
)


@pytest.mark.parametrize(
    "bad_scheme_url",
    [
        "file:///etc/passwd",
        "ftp://example.com/file.mp4",
        "gopher://127.0.0.1:6379/_INFO",
        "javascript:alert(1)",
        "data:text/html,<script>alert(1)</script>",
    ],
)
@pytest.mark.asyncio
async def test_rejects_non_http_schemes(bad_scheme_url: str) -> None:
    with pytest.raises(SSRFError) as exc_info:
        await validate_url(bad_scheme_url)
    assert exc_info.value.reason_code == "INVALID_SCHEME"


@pytest.mark.parametrize(
    "blocked_ip",
    [
        "127.0.0.1",
        "0.0.0.0",
        "10.0.0.1",
        "172.16.0.10",
        "192.168.1.1",
        "100.64.0.1",  # CGNAT
        "169.254.169.254",  # Cloud metadata
        "::1",
        "::ffff:127.0.0.1",  # IPv4-mapped IPv6 loopback
        "::ffff:169.254.169.254",  # IPv4-mapped IPv6 metadata
        "fe80::1",
        "fc00::1",
        "fd00:ec2::254",
    ],
)
def test_blocks_internal_and_metadata_ips(blocked_ip: str) -> None:
    with pytest.raises(SSRFError) as exc_info:
        validate_ip_address(blocked_ip)
    assert exc_info.value.reason_code == "BLOCKED_IP"


@pytest.mark.asyncio
async def test_blocks_internal_hostnames_and_non_standard_ports() -> None:
    for url in (
        "http://localhost/video.mp4",
        "http://metadata.google.internal/computeMetadata/v1/",
        "http://redis.local/status",
    ):
        with pytest.raises(SSRFError) as exc_info:
            await validate_url(url)
        assert exc_info.value.reason_code == "INVALID_HOST"

    with pytest.raises(SSRFError) as port_exc:
        await validate_url("https://93.184.216.34:8443/video.mp4")
    assert port_exc.value.reason_code == "BLOCKED_PORT"


@pytest.mark.asyncio
async def test_allows_public_url_and_pins_resolved_ip() -> None:
    async def fake_resolver(_host: str, _port: int) -> list[str]:
        return ["93.184.216.34"]

    target = await validate_url("https://example.com/watch?v=123", resolver=fake_resolver)
    assert target.scheme == "https"
    assert target.hostname == "example.com"
    assert target.port == 443
    assert target.pinned_ip == "93.184.216.34"


@pytest.mark.asyncio
async def test_blocks_dns_resolution_containing_any_private_ip() -> None:
    async def mixed_resolver(_host: str, _port: int) -> list[str]:
        return ["93.184.216.34", "127.0.0.1"]

    with pytest.raises(SSRFError) as exc_info:
        await validate_url("https://dual.example.com/video", resolver=mixed_resolver)
    assert exc_info.value.reason_code == "BLOCKED_IP"


@pytest.mark.asyncio
async def test_redirect_validation_blocks_unsafe_location_and_max_hops() -> None:
    async def fake_resolver(_host: str, _port: int) -> list[str]:
        return ["93.184.216.34"]

    with pytest.raises(SSRFError) as exc_info:
        await validate_redirect_hop(
            "http://169.254.169.254/latest/meta-data/",
            "https://example.com/start",
            hop_count=1,
            resolver=fake_resolver,
        )
    assert exc_info.value.reason_code in {"BLOCKED_IP", "INVALID_HOST"}

    with pytest.raises(SSRFError) as private_exc:
        await validate_redirect_hop(
            "http://10.0.0.1/admin",
            "https://example.com/start",
            hop_count=1,
            resolver=fake_resolver,
        )
    assert private_exc.value.reason_code == "BLOCKED_IP"

    with pytest.raises(SSRFError) as hop_exc:
        await validate_redirect_hop(
            "https://example.com/next",
            "https://example.com/start",
            hop_count=6,
            max_hops=5,
            resolver=fake_resolver,
        )
    assert hop_exc.value.reason_code == "TOO_MANY_REDIRECTS"


@pytest.mark.asyncio
async def test_verify_pinned_ip_detects_dns_rebinding() -> None:
    call_count = 0

    async def rebinding_resolver(_host: str, _port: int) -> list[str]:
        nonlocal call_count
        call_count += 1
        return ["93.184.216.34"] if call_count == 1 else ["127.0.0.1"]

    target = await validate_url("https://rebind.example.com/v", resolver=rebinding_resolver)
    with pytest.raises(SSRFError) as exc_info:
        await verify_pinned_ip(target, resolver=rebinding_resolver)
    assert exc_info.value.reason_code == "BLOCKED_IP"

    # Also detect shift to a different public IP that invalidates the pin.
    async def shifted_resolver(_host: str, _port: int) -> list[str]:
        return ["1.1.1.1"]

    with pytest.raises(SSRFError) as rebind_exc:
        await verify_pinned_ip(target, resolver=shifted_resolver)
    assert rebind_exc.value.reason_code == "DNS_REBINDING_DETECTED"
