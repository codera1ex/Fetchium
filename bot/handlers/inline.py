"""Telegram Inline Mode handler (@Bot <url or query>) (TG-07, SMART-04)."""

import hashlib
from html import escape

from aiogram import Router
from aiogram.types import (
    ChosenInlineResult,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    InlineQuery,
    InlineQueryResultArticle,
    InlineQueryResultCachedAudio,
    InlineQueryResultCachedPhoto,
    InlineQueryResultCachedVideo,
    InlineQueryResultUnion,
    InputTextMessageContent,
)

from bot.handlers.urls import extract_http_url
from core.cache.media_cache import TwoTierMediaCache
from core.contracts.media import OutputKind
from core.logging import get_logger
from core.providers.compatibility_registry import CompatibilityRegistry
from core.security.url_normalizer import normalize_url

router = Router(name="inline")
logger = get_logger("bot.inline")


def _inline_id(seed: str) -> str:
    return hashlib.sha256(seed.encode("utf-8")).hexdigest()[:32]


@router.inline_query()
async def handle_inline_query(
    inline_query: InlineQuery,
    media_cache: TwoTierMediaCache | None = None,
    compat_registry: CompatibilityRegistry | None = None,
    bot_username: str | None = None,
) -> None:
    """Serve instant cached media results or a safe deep-link extraction prompt."""
    query_text = inline_query.query.strip()
    url = extract_http_url(query_text)

    if url is None:
        await inline_query.answer(
            results=[
                InlineQueryResultArticle(
                    id="inline_help",
                    title="Paste a public media link",
                    description="Example: @Bot https://example.com/video",
                    input_message_content=InputTextMessageContent(
                        message_text=(
                            "<b>Media Saveo Inline</b>\n"
                            "<blockquote>Paste a public HTTP/HTTPS link after the bot username "
                            "to fetch or share cached media.</blockquote>"
                        )
                    ),
                )
            ],
            cache_time=10,
            is_personal=True,
        )
        return

    try:
        norm = normalize_url(url)
    except ValueError:
        await inline_query.answer(
            results=[
                InlineQueryResultArticle(
                    id="inline_invalid",
                    title="Unsupported URL",
                    description="Only public HTTP/HTTPS links are supported.",
                    input_message_content=InputTextMessageContent(
                        message_text=(
                            "<b>Unsupported URL</b>\n"
                            "<blockquote>Only public HTTP/HTTPS links are supported.</blockquote>"
                        )
                    ),
                )
            ],
            cache_time=5,
            is_personal=True,
        )
        return

    results: list[InlineQueryResultUnion] = []
    if media_cache is not None:
        for sig in ("mp4_1080p", "mp4_720p", "mp4_480p", "mp3_audio", "image_best"):
            cached = await media_cache.get(url_hash=norm.url_hash, format_signature=sig)
            if cached is None:
                continue
            rid = _inline_id(f"{norm.url_hash}:{sig}")
            if cached.media_type == OutputKind.VIDEO_MP4.value:
                results.append(
                    InlineQueryResultCachedVideo(
                        id=rid,
                        video_file_id=cached.telegram_file_id,
                        title=f"Cached Video ({sig})",
                    )
                )
            elif cached.media_type in {OutputKind.AUDIO_MP3.value, OutputKind.AUDIO_M4A.value}:
                results.append(
                    InlineQueryResultCachedAudio(
                        id=rid,
                        audio_file_id=cached.telegram_file_id,
                    )
                )
            elif cached.media_type == OutputKind.IMAGE.value:
                results.append(
                    InlineQueryResultCachedPhoto(
                        id=rid,
                        photo_file_id=cached.telegram_file_id,
                        title="Cached Photo",
                    )
                )

    if not results:
        matched = compat_registry.match_url(norm.normalized_url) if compat_registry else None
        provider_label = matched.display_name if matched else "Supported Source"
        safe_host = escape(norm.host)
        deep_link = f"https://t.me/{bot_username}?start=extract" if bot_username else None
        markup = (
            InlineKeyboardMarkup(
                inline_keyboard=[[InlineKeyboardButton(text="Open Bot to Extract", url=deep_link)]]
            )
            if deep_link
            else None
        )
        results.append(
            InlineQueryResultArticle(
                id=_inline_id(f"extract:{norm.url_hash}"),
                title=f"Extract from {provider_label}",
                description=f"Not cached yet ({norm.host}). Tap to open bot.",
                input_message_content=InputTextMessageContent(
                    message_text=(
                        f"<b>Ready to extract</b>\n"
                        f"<blockquote>Source: <code>{safe_host}</code>\n"
                        "Open the bot chat to select quality and deliver "
                        "(up to 2 GB).</blockquote>"
                    )
                ),
                reply_markup=markup,
            )
        )

    await inline_query.answer(results=results[:10], cache_time=15, is_personal=False)


@router.chosen_inline_result()
async def handle_chosen_inline_result(chosen: ChosenInlineResult) -> None:
    """Log inline result selection telemetry (zero secrets logged)."""
    logger.info(
        "chosen_inline_result",
        result_id=chosen.result_id,
        user_id=chosen.from_user.id,
    )
