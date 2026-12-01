"""URL canonicalization, tracker parameter stripping, and deterministic cache hashing."""

import hashlib
from dataclasses import dataclass
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

_EXACT_TRACKER_PARAMS = frozenset(
    {
        "fbclid",
        "gclid",
        "dclid",
        "msclkid",
        "yclid",
        "igsh",
        "igshid",
        "si",
        "mc_cid",
        "mc_eid",
        "_hsenc",
        "_hsmi",
        "vero_id",
        "ref",
        "ref_src",
        "ref_url",
        "spm",
        "scid",
        "share_id",
        "s",
    }
)

_TRACKER_PREFIXES = ("utm_", "ga_", "pk_")


@dataclass(frozen=True, slots=True)
class NormalizedURL:
    """Canonicalized URL and its SHA-256 deduplication hash."""

    normalized_url: str
    url_hash: str
    host: str
    preserved_query_keys: tuple[str, ...]


def _is_tracker_param(key: str, value: str) -> bool:
    lowered = key.strip().lower()
    if lowered in _EXACT_TRACKER_PARAMS:
        return True
    if any(lowered.startswith(prefix) for prefix in _TRACKER_PREFIXES):
        return True
    return lowered == "feature" and value.strip().lower() == "share"


def normalize_url(raw_url: str) -> NormalizedURL:
    """Normalize scheme/host, strip trackers, preserve media IDs, and hash URL."""
    candidate = raw_url.strip()
    parts = urlsplit(candidate)

    scheme = parts.scheme.lower()
    if scheme not in {"http", "https"}:
        raise ValueError(f"Cannot normalize unsupported scheme: {scheme or 'none'}")

    hostname = (parts.hostname or "").strip().rstrip(".").lower()
    if not hostname:
        raise ValueError("URL is missing a hostname.")

    port = parts.port
    # Strip default ports for canonical cache keys.
    if (scheme == "http" and port == 80) or (scheme == "https" and port == 443):
        port = None

    host_formatted = f"[{hostname}]" if ":" in hostname else hostname
    netloc = f"{host_formatted}:{port}" if port is not None else host_formatted

    path = parts.path or "/"
    if path != "/" and path.endswith("/"):
        path = path.rstrip("/")

    kept_params: list[tuple[str, str]] = []
    for k, v in parse_qsl(parts.query, keep_blank_values=True):
        if not _is_tracker_param(k, v):
            kept_params.append((k, v))

    kept_params.sort(key=lambda item: (item[0], item[1]))
    query = urlencode(kept_params, doseq=True)

    # Drop fragments (#...) as they are client-side only and shouldn't split cache keys.
    canonical = urlunsplit((scheme, netloc, path, query, ""))
    url_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    return NormalizedURL(
        normalized_url=canonical,
        url_hash=url_hash,
        host=hostname,
        preserved_query_keys=tuple(k for k, _ in kept_params),
    )
