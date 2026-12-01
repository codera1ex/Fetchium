"""Pure-Python RFC 1035 UDP DNS fallback (8.8.8.8 / 1.1.1.1) when local OS DNS refuses."""

import socket
import struct
from typing import Any

_ORIGINAL_GETADDRINFO = socket.getaddrinfo
_INSTALLED = False
_FALLBACK_DNS_SERVERS = ("8.8.8.8", "1.1.1.1")


def _encode_dns_query(hostname: str, tx_id: int = 0x1234) -> bytes:
    header = struct.pack("!HHHHHH", tx_id, 0x0100, 1, 0, 0, 0)
    labels = b"".join(
        bytes([len(part)]) + part.encode("ascii")
        for part in hostname.rstrip(".").split(".")
        if part
    )
    return header + labels + b"\x00" + struct.pack("!HH", 1, 1)


def _skip_dns_name(packet: bytes, offset: int) -> int:
    while offset < len(packet):
        length = packet[offset]
        if length == 0:
            return offset + 1
        if (length & 0xC0) == 0xC0:
            return offset + 2
        offset += 1 + length
    return offset


def _parse_a_records(packet: bytes) -> list[str]:
    if len(packet) < 12:
        return []
    qdcount, ancount = struct.unpack("!HH", packet[4:8])
    offset = 12
    for _ in range(qdcount):
        offset = _skip_dns_name(packet, offset) + 4

    ips: list[str] = []
    for _ in range(ancount):
        offset = _skip_dns_name(packet, offset)
        if offset + 10 > len(packet):
            break
        rtype, _rclass, _ttl, rdlength = struct.unpack("!HHIH", packet[offset : offset + 10])
        offset += 10
        if rtype == 1 and rdlength == 4 and offset + 4 <= len(packet):
            ips.append(socket.inet_ntoa(packet[offset : offset + 4]))
        offset += rdlength
    return ips


def _resolve_via_public_dns(hostname: str, timeout: float = 3.0) -> list[str]:
    query = _encode_dns_query(hostname)
    for server in _FALLBACK_DNS_SERVERS:
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                sock.settimeout(timeout)
                sock.sendto(query, (server, 53))
                resp, _ = sock.recvfrom(2048)
            ips = _parse_a_records(resp)
            if ips:
                return ips
        except OSError:
            continue
    return []


def _getaddrinfo_with_fallback(
    host: Any,
    port: Any,
    family: int = 0,
    type: int = 0,
    proto: int = 0,
    flags: int = 0,
) -> list[Any]:
    try:
        return _ORIGINAL_GETADDRINFO(host, port, family, type, proto, flags)
    except socket.gaierror:
        if not isinstance(host, str) or not host or host in {"localhost", "127.0.0.1", "::1"}:
            raise
        if family not in (0, socket.AF_UNSPEC, socket.AF_INET):
            raise
        ips = _resolve_via_public_dns(host)
        if not ips:
            raise
        resolved_port = int(port) if isinstance(port, (int, str)) and str(port).isdigit() else 0
        sock_type = type or socket.SOCK_STREAM
        sock_proto = proto or socket.IPPROTO_TCP
        return [(socket.AF_INET, sock_type, sock_proto, "", (ip, resolved_port)) for ip in ips]


def install_dns_fallback() -> None:
    """Install public DNS fallback for socket.getaddrinfo when OS DNS refuses."""
    global _INSTALLED
    if not _INSTALLED:
        socket.getaddrinfo = _getaddrinfo_with_fallback
        _INSTALLED = True
