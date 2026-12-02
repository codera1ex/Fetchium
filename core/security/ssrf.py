"""SSRF guard: scheme allowlist, IP/CIDR blocklist, DNS pinning, and redirect validation."""

import asyncio
import ipaddress
import socket
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from urllib.parse import urljoin, urlsplit

IPAddress = ipaddress.IPv4Address | ipaddress.IPv6Address
DNSResolver = Callable[[str, int], Awaitable[list[str]]]

_ALLOWED_SCHEMES = frozenset({"http", "https"})
_STANDARD_PORTS = frozenset({80, 443})

_BLOCKED_HOSTNAMES = frozenset(
    {
        "localhost",
        "localhost.localdomain",
        "ip6-localhost",
        "ip6-loopback",
        "metadata.google.internal",
        "metadata.goog",
        "169.254.169.254",
    }
)

_BLOCKED_SUFFIXES = (".localhost", ".local", ".internal", ".localdomain")

_BLOCKED_NETWORKS: tuple[ipaddress.IPv4Network | ipaddress.IPv6Network, ...] = (
    ipaddress.ip_network("0.0.0.0/8"),
    ipaddress.ip_network("10.0.0.0/8"),
    ipaddress.ip_network("100.64.0.0/10"),  # CGNAT (RFC 6598)
    ipaddress.ip_network("127.0.0.0/8"),
    ipaddress.ip_network("169.254.0.0/16"),  # Link-local & AWS/GCP/Azure metadata
    ipaddress.ip_network("172.16.0.0/12"),
    ipaddress.ip_network("192.0.0.0/24"),
    ipaddress.ip_network("192.0.2.0/24"),
    ipaddress.ip_network("192.168.0.0/16"),
    ipaddress.ip_network("198.18.0.0/15"),
    ipaddress.ip_network("198.51.100.0/24"),
    ipaddress.ip_network("203.0.113.0/24"),
    ipaddress.ip_network("224.0.0.0/4"),
    ipaddress.ip_network("240.0.0.0/4"),
    ipaddress.ip_network("::/128"),
    ipaddress.ip_network("::1/128"),
    ipaddress.ip_network("fc00::/7"),
    ipaddress.ip_network("fe80::/10"),
    ipaddress.ip_network("ff00::/8"),
    ipaddress.ip_network("fd00:ec2::254/128"),  # AWS IPv6 metadata
)


class SSRFError(ValueError):
    """Raised when a URL or resolved target violates SSRF security policy."""

    def __init__(self, reason_code: str, message: str) -> None:
        super().__init__(message)
        self.reason_code = reason_code


@dataclass(frozen=True, slots=True)
class ValidatedTarget:
    """Result of SSRF validation with DNS-pinned IP address."""

    url: str
    scheme: str
    hostname: str
    port: int
    resolved_ips: tuple[str, ...]
    pinned_ip: str


def validate_ip_address(raw_ip: str) -> IPAddress:
    """Validate that an IP address is globally routable and not on any blocklist."""
    cleaned = raw_ip.strip().strip("[]")
    # Strip IPv6 zone ID if present (e.g., fe80::1%eth0)
    if "%" in cleaned:
        cleaned = cleaned.split("%", 1)[0]

    try:
        ip_obj: IPAddress = ipaddress.ip_address(cleaned)
    except ValueError as exc:
        raise SSRFError("BLOCKED_IP", f"Invalid IP address: {raw_ip}") from exc

    # Unwrap IPv4-mapped IPv6 addresses (e.g., ::ffff:127.0.0.1) to prevent bypasses.
    if isinstance(ip_obj, ipaddress.IPv6Address) and ip_obj.ipv4_mapped is not None:
        ip_obj = ip_obj.ipv4_mapped

    if (
        ip_obj.is_private
        or ip_obj.is_loopback
        or ip_obj.is_link_local
        or ip_obj.is_multicast
        or ip_obj.is_reserved
        or ip_obj.is_unspecified
        or not ip_obj.is_global
    ):
        raise SSRFError("BLOCKED_IP", f"Access to non-public IP {ip_obj} is blocked.")

    for network in _BLOCKED_NETWORKS:
        if ip_obj.version == network.version and ip_obj in network:
            raise SSRFError("BLOCKED_IP", f"IP {ip_obj} falls within blocked range {network}.")

    return ip_obj


async def default_dns_resolver(hostname: str, port: int) -> list[str]:
    """Resolve hostname to a deduplicated list of IP strings using the system resolver."""
    loop = asyncio.get_running_loop()
    try:
        infos = await loop.getaddrinfo(
            hostname,
            port,
            family=socket.AF_UNSPEC,
            type=socket.SOCK_STREAM,
        )
    except OSError as exc:
        raise SSRFError("DNS_RESOLUTION_FAILED", f"Could not resolve host: {hostname}") from exc

    ips: list[str] = []
    for info in infos:
        sockaddr = info[4]
        if sockaddr:
            ip_str = str(sockaddr[0])
            if ip_str not in ips:
                ips.append(ip_str)
    if not ips:
        raise SSRFError("DNS_RESOLUTION_FAILED", f"No addresses returned for host: {hostname}")
    return ips


SyncDNSResolver = Callable[[str, int], list[str]]


def _default_sync_dns_resolver(hostname: str, port: int) -> list[str]:
    try:
        infos = socket.getaddrinfo(
            hostname,
            port,
            family=socket.AF_UNSPEC,
            type=socket.SOCK_STREAM,
        )
    except OSError as exc:
        raise SSRFError(
            "DNS_RESOLUTION_FAILED", f"Could not resolve hostname: {hostname}."
        ) from exc
    return list(dict.fromkeys(str(item[4][0]) for item in infos if item[4]))


def _validate_url_syntax_and_host(
    url: str,
    *,
    allow_non_standard_ports: bool = False,
) -> tuple[str, str, str, int, tuple[str, ...] | None]:
    candidate = url.strip()
    if not candidate:
        raise SSRFError("INVALID_URL", "URL cannot be empty.")

    try:
        parts = urlsplit(candidate)
    except ValueError as exc:
        raise SSRFError("INVALID_URL", "Malformed URL syntax.") from exc

    scheme = parts.scheme.lower()
    if scheme not in _ALLOWED_SCHEMES:
        raise SSRFError("INVALID_SCHEME", f"Unsupported URL scheme: {scheme or 'none'}.")

    hostname = (parts.hostname or "").strip().rstrip(".").lower()
    if not hostname:
        raise SSRFError("INVALID_HOST", "URL is missing a valid hostname.")

    if hostname in _BLOCKED_HOSTNAMES or any(hostname.endswith(sfx) for sfx in _BLOCKED_SUFFIXES):
        raise SSRFError("INVALID_HOST", f"Blocked internal hostname: {hostname}.")

    try:
        port = parts.port
    except ValueError as exc:
        raise SSRFError("BLOCKED_PORT", "Invalid port in URL.") from exc

    resolved_port = port if port is not None else (443 if scheme == "https" else 80)
    if not allow_non_standard_ports and resolved_port not in _STANDARD_PORTS:
        raise SSRFError("BLOCKED_PORT", f"Non-standard port {resolved_port} is blocked.")

    try:
        ip_literal = validate_ip_address(hostname)
        return candidate, scheme, hostname, resolved_port, (str(ip_literal),)
    except SSRFError as literal_exc:
        try:
            ipaddress.ip_address(hostname.strip("[]"))
        except ValueError:
            return candidate, scheme, hostname, resolved_port, None
        raise literal_exc


def validate_url_sync(
    url: str,
    *,
    allow_non_standard_ports: bool = False,
    skip_dns: bool = False,
    resolver: SyncDNSResolver | None = None,
) -> ValidatedTarget:
    """Synchronous SSRF check for blocking calls inside worker threads (e.g. yt-dlp)."""
    candidate, scheme, hostname, resolved_port, ips = _validate_url_syntax_and_host(
        url,
        allow_non_standard_ports=allow_non_standard_ports,
    )
    if ips is None:
        if skip_dns:
            ips = ()
        else:
            active_resolver = resolver or _default_sync_dns_resolver
            raw_ips = active_resolver(hostname, resolved_port)
            validated_ips = [str(validate_ip_address(raw_ip)) for raw_ip in raw_ips]
            if not validated_ips:
                raise SSRFError("DNS_RESOLUTION_FAILED", "No valid public IPs resolved.") from None
            ips = tuple(dict.fromkeys(validated_ips))

    return ValidatedTarget(
        url=candidate,
        scheme=scheme,
        hostname=hostname,
        port=resolved_port,
        resolved_ips=ips,
        pinned_ip=ips[0] if ips else "",
    )


async def validate_url(
    url: str,
    *,
    allow_non_standard_ports: bool = False,
    resolver: DNSResolver | None = None,
) -> ValidatedTarget:
    """Validate URL scheme, host, port, and all resolved IP addresses against SSRF."""
    candidate, scheme, hostname, resolved_port, ips = _validate_url_syntax_and_host(
        url,
        allow_non_standard_ports=allow_non_standard_ports,
    )

    if ips is None:
        active_resolver = resolver or default_dns_resolver
        raw_ips = await active_resolver(hostname, resolved_port)
        validated_ips = [str(validate_ip_address(raw_ip)) for raw_ip in raw_ips]
        if not validated_ips:
            raise SSRFError("DNS_RESOLUTION_FAILED", "No valid public IPs resolved.") from None
        ips = tuple(dict.fromkeys(validated_ips))

    return ValidatedTarget(
        url=candidate,
        scheme=scheme,
        hostname=hostname,
        port=resolved_port,
        resolved_ips=ips,
        pinned_ip=ips[0],
    )


async def validate_redirect_hop(
    location: str,
    current_url: str,
    *,
    hop_count: int,
    max_hops: int = 5,
    allow_non_standard_ports: bool = False,
    resolver: DNSResolver | None = None,
) -> ValidatedTarget:
    """Validate a single HTTP redirect Location hop against SSRF rules."""
    if hop_count > max_hops:
        raise SSRFError("TOO_MANY_REDIRECTS", f"Exceeded maximum redirect hops ({max_hops}).")

    next_url = urljoin(current_url, location.strip())
    return await validate_url(
        next_url,
        allow_non_standard_ports=allow_non_standard_ports,
        resolver=resolver,
    )


async def verify_pinned_ip(
    target: ValidatedTarget,
    *,
    resolver: DNSResolver | None = None,
) -> str:
    """Re-verify DNS resolution to detect DNS rebinding before opening a socket."""
    try:
        ipaddress.ip_address(target.hostname.strip("[]"))
        validate_ip_address(target.pinned_ip)
        return target.pinned_ip
    except ValueError:
        pass

    active_resolver = resolver or default_dns_resolver
    raw_ips = await active_resolver(target.hostname, target.port)
    validated_ips = {str(validate_ip_address(raw_ip)) for raw_ip in raw_ips}
    if target.pinned_ip not in validated_ips:
        raise SSRFError(
            "DNS_REBINDING_DETECTED",
            f"Pinned IP {target.pinned_ip} is no longer in resolved set for {target.hostname}.",
        )
    return target.pinned_ip
