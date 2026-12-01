"""Hybrid Telegram delivery router (Cache -> Bot API <=50MB -> Bot-Token MTProto 2GB).

Strictly decoupled from aiogram via the DeliveryTransport protocol.
"""

from dataclasses import dataclass
from typing import Any, Protocol
from urllib.parse import urlparse

from core.cache.media_cache import CachedMediaEntry, TwoTierMediaCache
from core.contracts.media import ProcessedOutput
from core.delivery.mtproto_client import BotTokenMTProtoUploader, MTProtoProgressCallback
from core.errors.taxonomy import ErrorCode, MediaSaveoError
from core.logging import get_logger

logger = get_logger("core.delivery.router")

_CACHE_BYPASS_DOMAINS = (
    "instagram.com",
    "instagr.am",
    "youtube.com",
    "youtu.be",
    "youtube-nocookie.com",
    "pinterest.com",
    "pin.it",
)


def is_cache_bypass_url(url: str | None) -> bool:
    """Return True for volatile-CDN platforms where media_cache must be bypassed."""
    if not url or not isinstance(url, str):
        return False
    cleaned = url.strip()
    if not cleaned:
        return False
    parsed = urlparse(cleaned if "://" in cleaned else f"https://{cleaned}")
    host = (parsed.hostname or "").lower().rstrip(".")
    if not host:
        return False
    return any(host == domain or host.endswith(f".{domain}") for domain in _CACHE_BYPASS_DOMAINS)


class StaleFileIdError(Exception):
    """Raised by DeliveryTransport when Telegram rejects a cached file_id."""


class DeliveryTransport(Protocol):
    """Abstract Telegram Bot API delivery transport implemented in bot/."""

    async def send_by_file_id(
        self,
        *,
        chat_id: int,
        file_id: str,
        media_type: str,
        caption: str | None = None,
        reply_markup: Any | None = None,
    ) -> None:
        """Send cached media by Telegram file_id, raising StaleFileIdError if rejected."""

    async def send_output_bot_api(
        self,
        *,
        chat_id: int,
        output: ProcessedOutput,
        caption: str | None = None,
        reply_markup: Any | None = None,
    ) -> tuple[str | None, str | None]:
        """Upload output via Bot API and return (file_id, file_unique_id)."""


@dataclass(frozen=True, slots=True)
class DeliveryResult:
    """Outcome of delivering processed or cached media to Telegram."""

    via: str  # "cache" | "bot_api" | "mtproto"
    telegram_file_id: str | None
    telegram_file_unique_id: str | None
    delivered_message_ids: tuple[int, ...] = ()


class HybridDeliveryRouter:
    """Routes media delivery across 2-tier cache, Bot API (<50MB), and Bot-Token MTProto."""

    def __init__(
        self,
        *,
        transport: DeliveryTransport,
        cache: TwoTierMediaCache | None = None,
        mtproto: BotTokenMTProtoUploader | None = None,
        bot_api_max_bytes: int = 51_380_224,
        max_file_size_bytes: int = 2_097_152_000,
        enable_cache_persistence: bool = False,
    ) -> None:
        self._transport = transport
        self._cache = cache if enable_cache_persistence else None
        self._enable_cache_persistence = enable_cache_persistence
        self._mtproto = mtproto
        self._bot_api_max_bytes = bot_api_max_bytes
        self._max_file_size_bytes = max_file_size_bytes

    async def try_deliver_cached(
        self,
        *,
        chat_id: int,
        url_hash: str,
        format_signature: str,
        caption: str | None = None,
        reply_markup: Any | None = None,
        source_url: str | None = None,
    ) -> DeliveryResult | None:
        """Attempt cache delivery unless persistence is off or domain bypass applies."""
        if (
            not self._enable_cache_persistence
            or self._cache is None
            or is_cache_bypass_url(source_url)
        ):
            return None

        cached = await self._cache.get(url_hash=url_hash, format_signature=format_signature)
        if cached is None:
            return None

        try:
            await self._transport.send_by_file_id(
                chat_id=chat_id,
                file_id=cached.telegram_file_id,
                media_type=cached.media_type,
                caption=caption,
                reply_markup=reply_markup,
            )
            pop_ids = getattr(self._transport, "pop_last_message_ids", None)
            msg_ids = tuple(pop_ids()) if callable(pop_ids) else ()
            return DeliveryResult(
                via="cache",
                telegram_file_id=cached.telegram_file_id,
                telegram_file_unique_id=cached.telegram_file_unique_id,
                delivered_message_ids=msg_ids,
            )
        except StaleFileIdError as exc:
            logger.warning(
                "invalidating_stale_cache_file_id",
                url_hash=url_hash,
                format_signature=format_signature,
                error=str(exc),
            )
            await self._cache.invalidate(url_hash=url_hash, format_signature=format_signature)
            return None

    async def deliver_file(
        self,
        *,
        chat_id: int,
        url_hash: str,
        format_signature: str,
        output: ProcessedOutput,
        caption: str | None = None,
        mtproto_progress_cb: MTProtoProgressCallback | None = None,
        reply_markup: Any | None = None,
        source_url: str | None = None,
    ) -> DeliveryResult:
        """Deliver a processed file via Bot API (<50MB) or Bot-Token MTProto (50MB-2GB)."""
        paths_to_check = [output.file_path, *output.extra_file_paths]
        if output.file_size_bytes <= 0 or any(
            not p.exists() or p.stat().st_size == 0 for p in paths_to_check
        ):
            raise MediaSaveoError(
                ErrorCode.PROCESSING_FAILED,
                "Processed media output file is missing or empty.",
            )
        if output.file_size_bytes > self._max_file_size_bytes:
            raise MediaSaveoError(
                ErrorCode.FILE_TOO_LARGE,
                f"File size {output.file_size_bytes} exceeds 2 GB limit.",
            )

        if output.file_size_bytes <= self._bot_api_max_bytes:
            file_id, unique_id = await self._transport.send_output_bot_api(
                chat_id=chat_id,
                output=output,
                caption=caption,
                reply_markup=reply_markup,
            )
            pop_ids = getattr(self._transport, "pop_last_message_ids", None)
            msg_ids = tuple(pop_ids()) if callable(pop_ids) else ()
            if (
                self._enable_cache_persistence
                and self._cache is not None
                and not is_cache_bypass_url(source_url)
                and file_id
                and unique_id
            ):
                await self._cache.put(
                    url_hash=url_hash,
                    format_signature=format_signature,
                    entry=CachedMediaEntry(
                        telegram_file_id=file_id,
                        telegram_file_unique_id=unique_id,
                        media_type=output.output_kind.value,
                        file_size_bytes=output.file_size_bytes,
                        duration_seconds=output.duration_seconds,
                    ),
                )
            return DeliveryResult(
                via="bot_api",
                telegram_file_id=file_id,
                telegram_file_unique_id=unique_id,
                delivered_message_ids=msg_ids,
            )

        if self._mtproto is None:
            raise MediaSaveoError(
                ErrorCode.FILE_TOO_LARGE,
                "File exceeds 50 MB Bot API limit and Bot-Token MTProto is not configured.",
            )

        file_id, unique_id = await self._mtproto.upload_media(
            chat_id=chat_id,
            output=output,
            caption=caption,
            progress_cb=mtproto_progress_cb,
        )
        pop_mt_ids = getattr(self._mtproto, "pop_last_message_ids", None)
        mt_msg_ids = tuple(pop_mt_ids()) if callable(pop_mt_ids) else ()
        return DeliveryResult(
            via="mtproto",
            telegram_file_id=file_id,
            telegram_file_unique_id=unique_id,
            delivered_message_ids=mt_msg_ids,
        )
