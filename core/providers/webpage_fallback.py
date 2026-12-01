"""SSRF-hardened redirect expansion and HTML og:video / og:image media fallback."""

import contextlib
import html as html_lib
import re
from collections.abc import Awaitable
from dataclasses import dataclass
from html.parser import HTMLParser
from typing import Any, cast
from urllib.parse import parse_qs, urljoin, urlsplit

import httpx

from core.contracts.media import (
    DiscoveryCountKind,
    DiscoveryResult,
    MediaFormat,
    MediaItem,
    OutputKind,
)
from core.errors.taxonomy import ErrorCode, MediaSaveoError
from core.security.ssrf import (
    SSRFError,
    ValidatedTarget,
    validate_redirect_hop,
    validate_url,
    verify_pinned_ip,
)
from core.security.url_normalizer import normalize_url

DEFAULT_BROWSER_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

DEFAULT_BROWSER_HEADERS: dict[str, str] = {
    "User-Agent": DEFAULT_BROWSER_USER_AGENT,
    "Accept": (
        "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8"
    ),
    "Accept-Language": "en-US,en;q=0.9",
}

_MAX_HTML_BYTES = 2 * 1024 * 1024  # 2 MB cap for HTML metadata parsing
_SHARED_HTTP_CLIENT: httpx.AsyncClient | None = None
_REDIRECT_CACHE_REDIS: Any | None = None


def set_redirect_cache_redis(redis_client: Any | None) -> None:
    """Register an async Redis client for shared short-link redirect caching."""
    global _REDIRECT_CACHE_REDIS
    _REDIRECT_CACHE_REDIS = redis_client


def get_redirect_cache_redis() -> Any | None:
    """Return the registered async Redis client for short-link redirect caching, if set."""
    return _REDIRECT_CACHE_REDIS


def get_shared_http_client() -> httpx.AsyncClient:
    """Return a shared pooled AsyncClient with tight connect/read timeouts."""
    global _SHARED_HTTP_CLIENT
    if _SHARED_HTTP_CLIENT is None or _SHARED_HTTP_CLIENT.is_closed:
        _SHARED_HTTP_CLIENT = httpx.AsyncClient(
            timeout=httpx.Timeout(connect=3.0, read=5.0, write=5.0, pool=3.0),
            limits=httpx.Limits(max_connections=100, max_keepalive_connections=30),
        )
    return _SHARED_HTTP_CLIENT


async def close_shared_http_client() -> None:
    """Close the module-level pooled AsyncClient on shutdown."""
    global _SHARED_HTTP_CLIENT
    if _SHARED_HTTP_CLIENT is not None and not _SHARED_HTTP_CLIENT.is_closed:
        await _SHARED_HTTP_CLIENT.aclose()
    _SHARED_HTTP_CLIENT = None


_IMAGE_MIME_TO_EXT: dict[str, str] = {
    "image/jpeg": "jpg",
    "image/jpg": "jpg",
    "image/png": "png",
    "image/webp": "webp",
    "image/gif": "gif",
}

_VIDEO_MIME_TO_EXT: dict[str, str] = {
    "video/mp4": "mp4",
    "video/webm": "webm",
    "video/quicktime": "mov",
}

_PINIMG_VIDEO_RE = re.compile(
    r"https?:\\/\\/[^\"'\s<>]+?\.mp4(?:\?[^\"'\s<>]*)?|https?://[^\"'\s<>]+?\.mp4(?:\?[^\"'\s<>]*)?",
    re.IGNORECASE,
)

_INSTAGRAM_PATH_RE = re.compile(
    r"^/(?:[^/]+/)?(?:p|reel|reels|tv)/([A-Za-z0-9_-]{4,64})(?:/|$)",
    re.IGNORECASE,
)
_IG_VIDEO_JSON_RE = re.compile(r'"video_url"\s*:\s*"(https?://[^"\\]+)"')
_IG_DISPLAY_JSON_RE = re.compile(r'"(?:display_url|display_src)"\s*:\s*"(https?://[^"\\]+)"')
_IG_SKIP_ASSET_MARKERS = (
    "t51.2885-19",
    "s150x150",
    "s100x100",
    "p50x50",
    "profile_pic",
    "static.cdninstagram.com",
    "/rsrc.php/",
    "favicon",
    "sprite",
    "blank.gif",
)


def is_pinterest_url(url: str) -> bool:
    """Return True when url points to Pinterest or a pin.it short link."""
    host = (urlsplit(url).hostname or "").lower().rstrip(".")
    return (
        host == "pin.it"
        or host.endswith(".pin.it")
        or host == "pinterest.com"
        or (".pinterest." in host or host.startswith("pinterest."))
    )


def is_pin_shortlink(url: str) -> bool:
    """Return True for pin.it short URLs that benefit from hop expansion."""
    host = (urlsplit(url).hostname or "").lower().rstrip(".")
    return host == "pin.it" or host.endswith(".pin.it")


def is_instagram_url(url: str) -> bool:
    """Return True when url points to instagram.com or any subdomain."""
    host = (urlsplit(url).hostname or "").lower().rstrip(".")
    return host == "instagram.com" or host.endswith(".instagram.com")


def is_youtube_url(url: str) -> bool:
    """Return True when url points to YouTube (youtube.com, youtu.be, youtube-nocookie.com)."""
    host = (urlsplit(url).hostname or "").lower().rstrip(".")
    return any(
        host == domain or host.endswith(f".{domain}")
        for domain in ("youtube.com", "youtu.be", "youtube-nocookie.com")
    )


def extract_instagram_shortcode(url: str) -> str | None:
    """Extract the Instagram shortcode from /p/, /reel/, /reels/, or /tv/ URLs."""
    if not is_instagram_url(url):
        return None
    match = _INSTAGRAM_PATH_RE.match(urlsplit(url).path or "")
    return match.group(1) if match else None


def build_instagram_embed_urls(url: str) -> tuple[str, ...]:
    """Return Instagram embed endpoints for public post/reel fallback extraction."""
    shortcode = extract_instagram_shortcode(url)
    if not shortcode:
        return ()
    return (
        f"https://www.instagram.com/p/{shortcode}/embed/captioned/",
        f"https://www.instagram.com/p/{shortcode}/embed/",
    )


def extract_google_imgres_url(url: str) -> str | None:
    """Extract direct imgurl from google.*/imgres URLs cleanly without HTML download."""
    parsed = urlsplit(url)
    host = (parsed.hostname or "").lower().rstrip(".")
    is_google = host == "google.com" or host.startswith("google.") or ".google." in host
    if not is_google or parsed.path.rstrip("/") != "/imgres":
        return None
    params = parse_qs(parsed.query)
    for raw in params.get("imgurl", ()):
        candidate = raw.strip()
        if candidate.lower().startswith(("http://", "https://")):
            return candidate
    return None


def _guess_image_ext(url: str) -> str:
    path_lower = urlsplit(url).path.lower()
    if path_lower.endswith(".png"):
        return "png"
    if path_lower.endswith(".webp"):
        return "webp"
    if path_lower.endswith(".gif"):
        return "gif"
    return "jpg"


def build_request_headers(url: str) -> dict[str, str]:
    """Return realistic browser headers, adding Referer for Pinterest and Instagram URLs."""
    headers = dict(DEFAULT_BROWSER_HEADERS)
    if is_pinterest_url(url):
        headers["Referer"] = "https://www.pinterest.com/"
    elif is_instagram_url(url):
        headers["Referer"] = "https://www.instagram.com/"
        headers["Sec-Fetch-Dest"] = "document"
        headers["Sec-Fetch-Mode"] = "navigate"
    return headers


@dataclass(frozen=True, slots=True)
class ResolvedWebResource:
    """Result of resolving redirects safely and optionally reading bounded HTML."""

    final_url: str
    status_code: int
    content_type: str
    content_length: int | None
    html: str | None


@dataclass(frozen=True, slots=True)
class ExtractedWebMedia:
    """Media metadata extracted from HTML meta tags or embedded Pinterest/Instagram markup."""

    title: str
    video_url: str | None = None
    image_url: str | None = None
    image_urls: tuple[str, ...] = ()


class _MetaTagParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.meta: dict[str, list[str]] = {}
        self.video_srcs: list[str] = []
        self.link_images: list[str] = []
        self.img_tags: list[tuple[str, str, str]] = []
        self._in_title = False
        self.title_parts: list[str] = []
        self._caption_depth = 0
        self.caption_parts: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        lower = tag.lower()
        attr_map = {k.lower(): (v or "").strip() for k, v in attrs}
        if lower == "title":
            self._in_title = True
        elif lower == "meta":
            key = (attr_map.get("property") or attr_map.get("name") or "").lower()
            content = attr_map.get("content") or attr_map.get("value") or ""
            if key and content:
                self.meta.setdefault(key, []).append(content)
        elif lower == "link":
            rel = attr_map.get("rel", "").lower()
            href = attr_map.get("href", "")
            if "image_src" in rel and href:
                self.link_images.append(href)
        elif lower in {"video", "source"}:
            src = attr_map.get("src", "")
            if src:
                self.video_srcs.append(src)
        elif lower == "img":
            src = attr_map.get("src") or attr_map.get("data-src") or ""
            if src:
                self.img_tags.append((src, attr_map.get("class", ""), attr_map.get("alt", "")))
        elif lower == "div":
            cls = attr_map.get("class", "")
            if self._caption_depth > 0 or "Caption" in cls:
                self._caption_depth += 1

    def handle_endtag(self, tag: str) -> None:
        lower = tag.lower()
        if lower == "title":
            self._in_title = False
        elif lower == "div" and self._caption_depth > 0:
            self._caption_depth -= 1

    def handle_data(self, data: str) -> None:
        if self._in_title:
            self.title_parts.append(data)
        if self._caption_depth > 0:
            cleaned = data.strip()
            if cleaned:
                self.caption_parts.append(cleaned)


def extract_webpage_media_metadata(html: str, *, base_url: str) -> ExtractedWebMedia:
    """Parse og:video / og:image / twitter:image and Pinterest MP4 embeds from HTML."""
    parser = _MetaTagParser()
    with contextlib.suppress(Exception):
        parser.feed(html)

    def _pick_first_url(*keys: str) -> str | None:
        for key in keys:
            for candidate in parser.meta.get(key, []):
                cleaned = candidate.replace("\\/", "/").strip()
                if not cleaned:
                    continue
                resolved = urljoin(base_url, cleaned)
                if resolved.lower().startswith(("http://", "https://")):
                    return resolved
        return None

    title = (
        next(
            (v for k in ("og:title", "twitter:title") for v in parser.meta.get(k, []) if v.strip()),
            "",
        )
        or "".join(parser.title_parts).strip()
        or "Shared Media"
    )[:512]

    video_url = _pick_first_url(
        "og:video:secure_url",
        "og:video:url",
        "og:video",
        "twitter:player:stream",
    )
    if video_url is None:
        for raw_src in parser.video_srcs:
            resolved = urljoin(base_url, raw_src)
            if resolved.lower().startswith(("http://", "https://")):
                video_url = resolved
                break

    if video_url is None and is_pinterest_url(base_url):
        for match in _PINIMG_VIDEO_RE.findall(html):
            candidate = match.replace("\\/", "/")
            if "pinimg.com" in candidate.lower() or candidate.lower().endswith(".mp4"):
                video_url = candidate
                break

    image_url = _pick_first_url(
        "og:image:secure_url",
        "og:image:url",
        "og:image",
        "twitter:image:src",
        "twitter:image",
    )
    if image_url is None and parser.link_images:
        resolved_link = urljoin(base_url, parser.link_images[0])
        if resolved_link.lower().startswith(("http://", "https://")):
            image_url = resolved_link

    return ExtractedWebMedia(
        title=title,
        video_url=video_url,
        image_url=image_url,
        image_urls=(image_url,) if image_url else (),
    )


def _is_instagram_media_asset(url: str, *, alt: str = "") -> bool:
    if not url.lower().startswith(("http://", "https://")):
        return False
    lowered = url.lower()
    if "profile picture" in alt.lower():
        return False
    return not any(marker in lowered for marker in _IG_SKIP_ASSET_MARKERS)


def _unescape_ig_json_url(raw_url: str, *, base_url: str) -> str:
    cleaned = (
        html_lib.unescape(raw_url)
        .replace("\\/", "/")
        .replace("\\u0026", "&")
        .replace("\\u002F", "/")
        .strip()
    )
    return urljoin(base_url, cleaned)


def extract_instagram_embed_media(html_text: str, *, base_url: str) -> ExtractedWebMedia | None:
    """Extract photo/carousel/video media from Instagram post or embed HTML."""
    meta_media = extract_webpage_media_metadata(html_text, base_url=base_url)

    parser = _MetaTagParser()
    with contextlib.suppress(Exception):
        parser.feed(html_text)

    normalized_html = (
        html_lib.unescape(html_text)
        .replace("\\/", "/")
        .replace("\\u0026", "&")
        .replace("\\u002F", "/")
    )

    video_url = meta_media.video_url
    if video_url is None:
        for match in _IG_VIDEO_JSON_RE.findall(normalized_html):
            candidate = _unescape_ig_json_url(match, base_url=base_url)
            if candidate.lower().startswith(("http://", "https://")):
                video_url = candidate
                break

    image_urls: list[str] = []
    seen: set[str] = set()

    def _add_image(raw_url: str, *, alt: str = "") -> None:
        candidate = _unescape_ig_json_url(raw_url, base_url=base_url)
        if candidate in seen or not _is_instagram_media_asset(candidate, alt=alt):
            return
        seen.add(candidate)
        image_urls.append(candidate)

    # 1. EmbeddedMediaImage tags in /embed/captioned/ and /embed/
    for src, cls, alt in parser.img_tags:
        if "EmbeddedMediaImage" in cls or "embeddedmediaimage" in cls.lower():
            _add_image(src, alt=alt)

    # 2. Inline JSON display_url / display_src (carousels and photo posts)
    for match in _IG_DISPLAY_JSON_RE.findall(normalized_html):
        _add_image(match)

    # 3. Remaining Instagram CDN <img> tags (excluding avatars/sprites)
    for src, _cls, alt in parser.img_tags:
        lower_src = src.lower()
        if "cdninstagram.com" in lower_src or "fbcdn.net" in lower_src:
            _add_image(src, alt=alt)

    # 4. Meta image tags fallback
    if not image_urls and meta_media.image_url and _is_instagram_media_asset(meta_media.image_url):
        _add_image(meta_media.image_url)

    if video_url is None and not image_urls:
        return None

    caption_text = " ".join(parser.caption_parts).strip()
    title = (
        caption_text
        or (meta_media.title if meta_media.title != "Shared Media" else "")
        or "Instagram Post"
    )[:512]

    return ExtractedWebMedia(
        title=title,
        video_url=video_url,
        image_url=image_urls[0] if image_urls else meta_media.image_url,
        image_urls=tuple(image_urls),
    )


async def resolve_redirects_safely(
    url: str,
    *,
    max_redirect_hops: int = 5,
    allow_non_standard_ports: bool = False,
    http_client: httpx.AsyncClient | None = None,
    read_html: bool = True,
) -> ResolvedWebResource:
    """Resolve HTTP redirects hop-by-hop with SSRF validation and bounded HTML read."""
    try:
        target: ValidatedTarget = await validate_url(
            url,
            allow_non_standard_ports=allow_non_standard_ports,
        )
    except SSRFError as exc:
        code = (
            ErrorCode.INVALID_URL
            if exc.reason_code in {"INVALID_URL", "INVALID_SCHEME"}
            else ErrorCode.UNSAFE_DESTINATION
        )
        raise MediaSaveoError(code, str(exc)) from exc
    except ValueError as exc:
        raise MediaSaveoError(ErrorCode.INVALID_URL, str(exc)) from exc

    async def _walk(client: httpx.AsyncClient) -> ResolvedWebResource:
        nonlocal target
        current_url = target.url
        for hop in range(1, max_redirect_hops + 2):
            if read_html and extract_google_imgres_url(current_url) is not None:
                return ResolvedWebResource(
                    final_url=current_url,
                    status_code=200,
                    content_type="text/html",
                    content_length=None,
                    html=None,
                )
            await verify_pinned_ip(target)
            headers = build_request_headers(current_url)
            methods_to_try = ("HEAD", "GET") if not read_html else ("GET",)
            redirected = False
            for idx_m, method in enumerate(methods_to_try):
                async with client.stream(
                    method, current_url, headers=headers, follow_redirects=False
                ) as response:
                    if (
                        not read_html
                        and idx_m == 0
                        and response.status_code in {403, 405, 501}
                        and not response.is_redirect
                    ):
                        continue
                    if response.is_redirect and "location" in response.headers:
                        try:
                            target = await validate_redirect_hop(
                                response.headers["location"],
                                current_url,
                                hop_count=hop,
                                max_hops=max_redirect_hops,
                                allow_non_standard_ports=allow_non_standard_ports,
                            )
                        except SSRFError as exc:
                            raise MediaSaveoError(ErrorCode.UNSAFE_DESTINATION, str(exc)) from exc
                        current_url = target.url
                        redirected = True
                        break

                    ctype = response.headers.get("content-type", "").split(";")[0].strip().lower()
                    clen_raw = response.headers.get("content-length")
                    clen = int(clen_raw) if clen_raw and clen_raw.isdigit() else None
                    html_text: str | None = None
                    if (
                        read_html
                        and response.status_code < 400
                        and ("html" in ctype or ctype in {"", "application/xhtml+xml"})
                    ):
                        chunks: list[bytes] = []
                        total_read = 0
                        async for chunk in response.aiter_bytes(chunk_size=32_768):
                            chunks.append(chunk)
                            total_read += len(chunk)
                            if total_read >= _MAX_HTML_BYTES:
                                break
                        html_text = b"".join(chunks).decode("utf-8", errors="replace")

                    return ResolvedWebResource(
                        final_url=current_url,
                        status_code=response.status_code,
                        content_type=ctype,
                        content_length=clen,
                        html=html_text,
                    )
            if redirected:
                continue

        raise MediaSaveoError(ErrorCode.UNSAFE_DESTINATION, "Exceeded maximum redirect hops.")

    try:
        client = http_client if http_client is not None else get_shared_http_client()
        return await _walk(client)
    except MediaSaveoError:
        raise
    except httpx.HTTPError as exc:
        raise MediaSaveoError(ErrorCode.SOURCE_UNAVAILABLE, str(exc)) from exc


async def expand_short_url_with_cache(
    url: str,
    *,
    max_redirect_hops: int = 5,
    allow_non_standard_ports: bool = False,
    http_client: httpx.AsyncClient | None = None,
    redis_client: Any | None = None,
    cache_ttl_seconds: int = 3600,
) -> tuple[str, bool]:
    """Expand short URLs with SSRF validation + Redis redirect caching; returns (url, cache_hit)."""
    active_redis = redis_client if redis_client is not None else _REDIRECT_CACHE_REDIS
    cache_key: str | None = None
    with contextlib.suppress(ValueError):
        cache_key = f"cache:redirect:{normalize_url(url).url_hash}"

    if active_redis is not None and cache_key is not None and hasattr(active_redis, "get"):
        with contextlib.suppress(Exception):
            cached = await cast(Awaitable[Any], active_redis.get(cache_key))
            if isinstance(cached, bytes):
                cached = cached.decode("utf-8", errors="ignore")
            if isinstance(cached, str) and cached.startswith(("http://", "https://")):
                await validate_url(
                    cached,
                    allow_non_standard_ports=allow_non_standard_ports,
                )
                return cached, True

    try:
        resolved = await resolve_redirects_safely(
            url,
            max_redirect_hops=max_redirect_hops,
            allow_non_standard_ports=allow_non_standard_ports,
            http_client=http_client,
            read_html=False,
        )
        final_url = resolved.final_url
    except MediaSaveoError as exc:
        if exc.code in {ErrorCode.INVALID_URL, ErrorCode.UNSAFE_DESTINATION}:
            raise
        return url, False

    if (
        active_redis is not None
        and cache_key is not None
        and cache_ttl_seconds > 0
        and final_url != url
        and hasattr(active_redis, "set")
    ):
        with contextlib.suppress(Exception):
            await cast(
                Awaitable[Any],
                active_redis.set(cache_key, final_url, ex=cache_ttl_seconds),
            )
    return final_url, False


async def expand_short_url_safely(
    url: str,
    *,
    max_redirect_hops: int = 5,
    allow_non_standard_ports: bool = False,
    http_client: httpx.AsyncClient | None = None,
    redis_client: Any | None = None,
    cache_ttl_seconds: int = 3600,
) -> str:
    """Expand short URLs (e.g. pin.it) within SSRF bounds, returning original URL on failure."""
    resolved_url, _cache_hit = await expand_short_url_with_cache(
        url,
        max_redirect_hops=max_redirect_hops,
        allow_non_standard_ports=allow_non_standard_ports,
        http_client=http_client,
        redis_client=redis_client,
        cache_ttl_seconds=cache_ttl_seconds,
    )
    return resolved_url


async def _build_google_imgres_discovery(
    imgres_url: str,
    *,
    allow_non_standard_ports: bool = False,
) -> DiscoveryResult | None:
    imgurl = extract_google_imgres_url(imgres_url)
    if imgurl is None:
        return None
    try:
        await validate_url(
            imgurl,
            allow_non_standard_ports=allow_non_standard_ports,
        )
    except (SSRFError, ValueError):
        return None
    norm = normalize_url(imgres_url)
    return _build_direct_discovery(
        normalized_url=norm.normalized_url,
        url_hash=norm.url_hash,
        media_url=imgurl,
        title=_path_name_or_default(imgurl, "Google Image"),
        output_kind=OutputKind.IMAGE,
        ext=_guess_image_ext(imgurl),
    )


async def _build_discovery_from_extracted(
    extracted: ExtractedWebMedia,
    *,
    normalized_url: str,
    url_hash: str,
    allow_non_standard_ports: bool = False,
) -> DiscoveryResult | None:
    if extracted.video_url and len(extracted.image_urls) <= 1:
        try:
            await validate_url(
                extracted.video_url,
                allow_non_standard_ports=allow_non_standard_ports,
            )
        except (SSRFError, ValueError):
            return None
        return _build_direct_discovery(
            normalized_url=normalized_url,
            url_hash=url_hash,
            media_url=extracted.video_url,
            title=extracted.title,
            output_kind=OutputKind.VIDEO_MP4,
            ext="mp4",
            thumbnail_url=extracted.image_url,
        )

    raw_images = extracted.image_urls or ((extracted.image_url,) if extracted.image_url else ())
    valid_images: list[str] = []
    for candidate in raw_images[:20]:
        try:
            await validate_url(
                candidate,
                allow_non_standard_ports=allow_non_standard_ports,
            )
        except (SSRFError, ValueError):
            continue
        valid_images.append(candidate)

    if not valid_images:
        return None

    if len(valid_images) == 1:
        single_url = valid_images[0]
        return _build_direct_discovery(
            normalized_url=normalized_url,
            url_hash=url_hash,
            media_url=single_url,
            title=extracted.title,
            output_kind=OutputKind.IMAGE,
            ext=_guess_image_ext(single_url),
            thumbnail_url=single_url,
        )

    items: list[MediaItem] = []
    total_slides = len(valid_images)
    for idx, slide_url in enumerate(valid_images):
        ext = _guess_image_ext(slide_url)
        fmt = MediaFormat(
            format_id="direct_image",
            format_signature="image_best",
            label=f"Photo ({ext.upper()})",
            ext=ext,
            output_kind=OutputKind.IMAGE,
            is_audio_only=False,
            needs_merge=False,
        )
        slide_title = f"{extracted.title[:480]} ({idx + 1}/{total_slides})"
        items.append(
            MediaItem(
                item_index=idx,
                title=slide_title,
                source_url=slide_url,
                webpage_url=normalized_url,
                thumbnail_url=slide_url,
                formats=[fmt],
            )
        )
    return DiscoveryResult(
        provider_id="direct_media",
        normalized_url=normalized_url,
        url_hash=url_hash,
        count_kind=DiscoveryCountKind.MULTIPLE,
        items=items,
        total_available_count=total_slides,
    )


async def _discover_instagram_embeds(
    source_url: str,
    *,
    normalized_url: str,
    url_hash: str,
    max_redirect_hops: int,
    allow_non_standard_ports: bool,
    http_client: httpx.AsyncClient | None,
) -> tuple[DiscoveryResult | None, MediaSaveoError | None]:
    last_restricted: MediaSaveoError | None = None
    for embed_url in build_instagram_embed_urls(source_url):
        try:
            resolved = await resolve_redirects_safely(
                embed_url,
                max_redirect_hops=max_redirect_hops,
                allow_non_standard_ports=allow_non_standard_ports,
                http_client=http_client,
                read_html=True,
            )
        except MediaSaveoError as exc:
            if exc.code == ErrorCode.ACCESS_RESTRICTED:
                last_restricted = exc
            continue

        if resolved.status_code >= 400:
            if resolved.status_code in {401, 403}:
                last_restricted = MediaSaveoError(
                    ErrorCode.ACCESS_RESTRICTED,
                    f"Instagram embed returned HTTP {resolved.status_code}.",
                )
            continue

        if not resolved.html:
            continue

        extracted = extract_instagram_embed_media(resolved.html, base_url=resolved.final_url)
        if extracted is None:
            continue

        result = await _build_discovery_from_extracted(
            extracted,
            normalized_url=normalized_url,
            url_hash=url_hash,
            allow_non_standard_ports=allow_non_standard_ports,
        )
        if result is not None:
            return result, None

    return None, last_restricted


async def discover_webpage_fallback(
    url: str,
    *,
    max_redirect_hops: int = 5,
    allow_non_standard_ports: bool = False,
    http_client: httpx.AsyncClient | None = None,
) -> DiscoveryResult | None:
    """Resolve redirects safely and extract direct media, Google imgres, or og/embed media."""
    if extract_google_imgres_url(url) is not None:
        try:
            await validate_url(url, allow_non_standard_ports=allow_non_standard_ports)
        except SSRFError as exc:
            code = (
                ErrorCode.INVALID_URL
                if exc.reason_code in {"INVALID_URL", "INVALID_SCHEME"}
                else ErrorCode.UNSAFE_DESTINATION
            )
            raise MediaSaveoError(code, str(exc)) from exc
        except ValueError as exc:
            raise MediaSaveoError(ErrorCode.INVALID_URL, str(exc)) from exc
        return await _build_google_imgres_discovery(
            url,
            allow_non_standard_ports=allow_non_standard_ports,
        )

    instagram_source = is_instagram_url(url)
    initial_embed_restricted: MediaSaveoError | None = None
    if instagram_source and extract_instagram_shortcode(url) is not None:
        try:
            await validate_url(url, allow_non_standard_ports=allow_non_standard_ports)
        except SSRFError as exc:
            code = (
                ErrorCode.INVALID_URL
                if exc.reason_code in {"INVALID_URL", "INVALID_SCHEME"}
                else ErrorCode.UNSAFE_DESTINATION
            )
            raise MediaSaveoError(code, str(exc)) from exc
        except ValueError as exc:
            raise MediaSaveoError(ErrorCode.INVALID_URL, str(exc)) from exc

        orig_norm = normalize_url(url)
        embed_res, initial_embed_restricted = await _discover_instagram_embeds(
            url,
            normalized_url=orig_norm.normalized_url,
            url_hash=orig_norm.url_hash,
            max_redirect_hops=max_redirect_hops,
            allow_non_standard_ports=allow_non_standard_ports,
            http_client=http_client,
        )
        if embed_res is not None:
            return embed_res

    resolved: ResolvedWebResource | None = None
    direct_restricted: MediaSaveoError | None = None
    try:
        resolved = await resolve_redirects_safely(
            url,
            max_redirect_hops=max_redirect_hops,
            allow_non_standard_ports=allow_non_standard_ports,
            http_client=http_client,
            read_html=True,
        )
    except MediaSaveoError as exc:
        if exc.code in {ErrorCode.INVALID_URL, ErrorCode.UNSAFE_DESTINATION}:
            raise
        if not instagram_source:
            raise
        if exc.code == ErrorCode.ACCESS_RESTRICTED:
            direct_restricted = exc

    if resolved is not None and extract_google_imgres_url(resolved.final_url) is not None:
        return await _build_google_imgres_discovery(
            resolved.final_url,
            allow_non_standard_ports=allow_non_standard_ports,
        )

    target_for_norm = resolved.final_url if resolved is not None else url
    norm = normalize_url(target_for_norm)

    if resolved is not None and resolved.status_code >= 400:
        if resolved.status_code in {401, 403}:
            direct_restricted = MediaSaveoError(
                ErrorCode.ACCESS_RESTRICTED,
                f"Upstream returned HTTP {resolved.status_code}.",
            )
        if not (instagram_source or is_instagram_url(resolved.final_url)):
            if direct_restricted is not None:
                raise direct_restricted
            return None
        resolved = None

    if resolved is not None:
        # 1. Resolved endpoint itself is already an image or video binary
        if resolved.content_type in _IMAGE_MIME_TO_EXT:
            ext = _IMAGE_MIME_TO_EXT[resolved.content_type]
            return _build_direct_discovery(
                normalized_url=norm.normalized_url,
                url_hash=norm.url_hash,
                media_url=resolved.final_url,
                title=_path_name_or_default(resolved.final_url, "Shared Image"),
                output_kind=OutputKind.IMAGE,
                ext=ext,
                filesize_bytes=resolved.content_length,
            )

        if resolved.content_type in _VIDEO_MIME_TO_EXT:
            ext = _VIDEO_MIME_TO_EXT[resolved.content_type]
            return _build_direct_discovery(
                normalized_url=norm.normalized_url,
                url_hash=norm.url_hash,
                media_url=resolved.final_url,
                title=_path_name_or_default(resolved.final_url, "Shared Video"),
                output_kind=OutputKind.VIDEO_MP4,
                ext=ext,
                filesize_bytes=resolved.content_length,
            )

        # 2. Extract HTML media (Instagram-specific or generic og:video / og:image)
        if resolved.html:
            extracted = (
                extract_instagram_embed_media(resolved.html, base_url=resolved.final_url)
                if is_instagram_url(resolved.final_url)
                else extract_webpage_media_metadata(resolved.html, base_url=resolved.final_url)
            )
            if extracted is not None:
                built = await _build_discovery_from_extracted(
                    extracted,
                    normalized_url=norm.normalized_url,
                    url_hash=norm.url_hash,
                    allow_non_standard_ports=allow_non_standard_ports,
                )
                if built is not None:
                    return built

    if (
        resolved is not None
        and is_instagram_url(resolved.final_url)
        and extract_instagram_shortcode(resolved.final_url) is not None
        and extract_instagram_shortcode(url) != extract_instagram_shortcode(resolved.final_url)
    ):
        embed_res, embed_restricted = await _discover_instagram_embeds(
            resolved.final_url,
            normalized_url=norm.normalized_url,
            url_hash=norm.url_hash,
            max_redirect_hops=max_redirect_hops,
            allow_non_standard_ports=allow_non_standard_ports,
            http_client=http_client,
        )
        if embed_res is not None:
            return embed_res
        if embed_restricted is not None:
            raise embed_restricted

    if initial_embed_restricted is not None:
        raise initial_embed_restricted
    if direct_restricted is not None:
        raise direct_restricted
    return None


def _path_name_or_default(url: str, default: str) -> str:
    segment = urlsplit(url).path.rstrip("/").split("/")[-1]
    return segment[:512] if segment else default


def _build_direct_discovery(
    *,
    normalized_url: str,
    url_hash: str,
    media_url: str,
    title: str,
    output_kind: OutputKind,
    ext: str,
    filesize_bytes: int | None = None,
    thumbnail_url: str | None = None,
) -> DiscoveryResult:
    if output_kind == OutputKind.VIDEO_MP4:
        fmt = MediaFormat(
            format_id="direct",
            format_signature="mp4_720p",
            label="MP4 Video",
            ext=ext,
            output_kind=OutputKind.VIDEO_MP4,
            filesize_bytes=filesize_bytes,
            is_audio_only=False,
            needs_merge=False,
        )
    else:
        fmt = MediaFormat(
            format_id="direct_image",
            format_signature="image_best",
            label=f"Photo ({ext.upper()})",
            ext=ext,
            output_kind=OutputKind.IMAGE,
            filesize_bytes=filesize_bytes,
            is_audio_only=False,
            needs_merge=False,
        )

    item = MediaItem(
        item_index=0,
        title=title,
        source_url=media_url,
        webpage_url=normalized_url,
        thumbnail_url=thumbnail_url or (media_url if output_kind == OutputKind.IMAGE else None),
        formats=[fmt],
    )
    return DiscoveryResult(
        provider_id="direct_media",
        normalized_url=normalized_url,
        url_hash=url_hash,
        count_kind=DiscoveryCountKind.SINGLE,
        items=[item],
        total_available_count=1,
    )
