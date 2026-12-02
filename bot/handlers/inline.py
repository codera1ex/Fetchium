"""Telegram Inline Mode handler (@Bot <url>) for existing users (TG-07, SMART-04)."""

import contextlib
import hashlib
import inspect
from html import escape

from aiogram import Bot, F, Router
from aiogram.exceptions import TelegramBadRequest, TelegramNetworkError, TelegramRetryAfter
from aiogram.types import (
    CallbackQuery,
    ChosenInlineResult,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    InlineQuery,
    InlineQueryResultArticle,
    InlineQueryResultCachedAudio,
    InlineQueryResultCachedDocument,
    InlineQueryResultCachedPhoto,
    InlineQueryResultCachedVideo,
    InlineQueryResultsButton,
    InlineQueryResultUnion,
    InputTextMessageContent,
)
from redis.asyncio import Redis

from bot.handlers.urls import extract_http_url
from bot.services.bot_identity import resolve_bot_username
from bot.services.job_facade import BotJobService
from core.cache.media_cache import TwoTierMediaCache
from core.config import Settings
from core.contracts.media import OutputKind
from core.errors.taxonomy import MediaSaveoError
from core.logging import get_logger
from core.providers.compatibility_registry import CompatibilityRegistry
from core.security.ssrf import SSRFError, validate_url_sync
from core.security.url_normalizer import normalize_url
from database.repositories.user_repo import UserRepository

router = Router(name="inline")
logger = get_logger("bot.inline")

_INLINE_CACHE_FORMATS = (
    "auto_720p_50mb",
    "best_hd",
    "mp4_1080p",
    "mp4_720p",
    "mp4_480p",
    "mp3_audio",
    "m4a_audio",
    "image_best",
    "document",
)
_INLINE_REQ_KEY_PREFIX = "inline:req:"


def _inline_id(seed: str) -> str:
    return hashlib.sha256(seed.encode("utf-8")).hexdigest()[:32]


def build_inline_fallback_markup(bot_username: str | None) -> InlineKeyboardMarkup | None:
    """Return an 'Open in @Bot' deep-link button when inline delivery cannot complete in-chat."""
    if not bot_username:
        return None
    clean_name = bot_username.strip().lstrip("@")
    if not clean_name:
        return None
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text=f"Open in @{clean_name}",
                    url=f"https://t.me/{clean_name}?start=inline",
                )
            ]
        ]
    )


async def _edit_inline_fallback(
    bot: Bot | None,
    *,
    inline_message_id: str,
    bot_username: str | None,
    text: str,
) -> None:
    if bot is None:
        return
    markup = build_inline_fallback_markup(bot_username)
    with contextlib.suppress(TelegramBadRequest, TelegramNetworkError, TelegramRetryAfter):
        await bot.edit_message_text(
            inline_message_id=inline_message_id,
            text=text,
            reply_markup=markup,
        )


@router.callback_query(F.data == "inline:wait")
async def handle_inline_wait_callback(callback: CallbackQuery) -> None:
    """Acknowledge taps on the temporary inline placeholder button."""
    with contextlib.suppress(TelegramBadRequest, TelegramNetworkError):
        await callback.answer("Still fetching your media, please wait...", show_alert=False)


@router.inline_query()
async def handle_inline_query(
    inline_query: InlineQuery,
    media_cache: TwoTierMediaCache | None = None,
    compat_registry: CompatibilityRegistry | None = None,
    bot_username: str | None = None,
    user_repo: UserRepository | None = None,
    redis_client: Redis | None = None,
    settings: Settings | None = None,
) -> None:
    """Serve existing users cached media or an inline background download trigger."""
    resolved_username = bot_username or await resolve_bot_username(
        getattr(inline_query, "bot", None)
    )
    from_user = getattr(inline_query, "from_user", None)
    if user_repo is not None and from_user is not None:
        user = await user_repo.get_user(from_user.id)
        if user is None:
            btn_label = (
                f"Start @{resolved_username} first"
                if resolved_username
                else "Start @MediaSaveoBot first"
            )
            await inline_query.answer(
                results=[],
                cache_time=1,
                is_personal=True,
                button=InlineQueryResultsButton(
                    text=btn_label,
                    start_parameter="inline_auth",
                ),
            )
            return
        if bool(getattr(user, "is_banned", False)):
            await inline_query.answer(results=[], cache_time=5, is_personal=True)
            return

    query_text = inline_query.query.strip()
    url = extract_http_url(query_text)

    if url is None:
        await inline_query.answer(
            results=[
                InlineQueryResultArticle(
                    id="inline_help",
                    title="Paste a public media link",
                    description="Example: @MediaSaveoBot https://example.com/video",
                    input_message_content=InputTextMessageContent(
                        message_text=(
                            "<b>Media Saveo Inline</b>\n"
                            "<blockquote>Paste a public HTTP/HTTPS link after the bot username "
                            "to fetch or share media directly in this chat.</blockquote>"
                        )
                    ),
                )
            ],
            cache_time=10,
            is_personal=True,
        )
        return

    try:
        allow_ports = settings.allow_non_standard_ports if settings is not None else False
        validate_url_sync(url, allow_non_standard_ports=allow_ports, skip_dns=True)
        norm = normalize_url(url)
    except (ValueError, SSRFError):
        await inline_query.answer(
            results=[
                InlineQueryResultArticle(
                    id="inline_invalid",
                    title="Unsupported URL",
                    description="Only safe public HTTP/HTTPS links are supported.",
                    input_message_content=InputTextMessageContent(
                        message_text=(
                            "<b>Unsupported URL</b>\n"
                            "<blockquote>Only safe public HTTP/HTTPS links are supported."
                            "</blockquote>"
                        )
                    ),
                )
            ],
            cache_time=5,
            is_personal=True,
        )
        return

    results: list[InlineQueryResultUnion] = []
    seen_file_ids: set[str] = set()
    if media_cache is not None:
        for sig in _INLINE_CACHE_FORMATS:
            cached = await media_cache.get(url_hash=norm.url_hash, format_signature=sig)
            if cached is None:
                continue
            dedup_key = cached.telegram_file_unique_id or cached.telegram_file_id
            if dedup_key in seen_file_ids:
                continue
            seen_file_ids.add(dedup_key)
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
            elif cached.media_type == OutputKind.DOCUMENT.value:
                results.append(
                    InlineQueryResultCachedDocument(
                        id=rid,
                        document_file_id=cached.telegram_file_id,
                        title="Cached Document",
                    )
                )

    if not results:
        matched = compat_registry.match_url(norm.normalized_url) if compat_registry else None
        if matched is not None and matched.status == "disabled":
            await inline_query.answer(
                results=[
                    InlineQueryResultArticle(
                        id=_inline_id(f"disabled:{norm.url_hash}"),
                        title="Source Temporarily Unavailable",
                        description=f"{matched.display_name} is currently paused.",
                        input_message_content=InputTextMessageContent(
                            message_text=(
                                f"<b>{escape(matched.display_name)}</b> is temporarily unavailable."
                            )
                        ),
                    )
                ],
                cache_time=5,
                is_personal=True,
            )
            return

        rid = _inline_id(f"dl:{norm.url_hash}")
        if redis_client is not None and callable(getattr(redis_client, "set", None)):
            with contextlib.suppress(Exception):
                await redis_client.set(
                    f"{_INLINE_REQ_KEY_PREFIX}{rid}", norm.normalized_url, ex=900
                )

        title = f"Download Media ({matched.display_name})" if matched else "Download Media"
        results.append(
            InlineQueryResultArticle(
                id=rid,
                title=title,
                description="Tap to download & send in this chat",
                input_message_content=InputTextMessageContent(
                    message_text="⏳ Please wait, fetching your media..."
                ),
                reply_markup=InlineKeyboardMarkup(
                    inline_keyboard=[
                        [InlineKeyboardButton(text="⏳ Fetching...", callback_data="inline:wait")]
                    ]
                ),
            )
        )

    await inline_query.answer(results=results[:10], cache_time=15, is_personal=True)


@router.chosen_inline_result()
async def handle_chosen_inline_result(
    chosen: ChosenInlineResult,
    job_service: BotJobService | None = None,
    user_repo: UserRepository | None = None,
    redis_client: Redis | None = None,
    settings: Settings | None = None,
    bot_username: str | None = None,
) -> None:
    """Enqueue background download for an uncached inline result and edit it on completion."""
    logger.info(
        "chosen_inline_result",
        result_id=chosen.result_id,
        user_id=chosen.from_user.id,
        has_inline_message_id=bool(chosen.inline_message_id),
    )
    if not chosen.inline_message_id:
        return

    bot_ref: Bot | None = getattr(chosen, "bot", None)
    resolved_username = bot_username or await resolve_bot_username(bot_ref)

    url = extract_http_url(chosen.query.strip() if chosen.query else None)
    if url is None and redis_client is not None:
        with contextlib.suppress(Exception):
            raw = await redis_client.get(f"{_INLINE_REQ_KEY_PREFIX}{chosen.result_id}")
            if raw:
                url = raw.decode("utf-8") if isinstance(raw, bytes) else str(raw)
    if url is None:
        return

    if user_repo is not None:
        user = await user_repo.get_user(chosen.from_user.id)
        if user is None or bool(getattr(user, "is_banned", False)):
            await _edit_inline_fallback(
                bot_ref,
                inline_message_id=chosen.inline_message_id,
                bot_username=resolved_username,
                text="⚠️ Please start the bot first to download media.",
            )
            return

    dump_chat_id = settings.inline_dump_chat_id if settings is not None else None
    enqueue_inline = getattr(job_service, "enqueue_inline_download", None)
    if dump_chat_id is None or not callable(enqueue_inline):
        await _edit_inline_fallback(
            bot_ref,
            inline_message_id=chosen.inline_message_id,
            bot_username=resolved_username,
            text=(
                "📦 <b>Ready in Bot DM</b>\n"
                "<blockquote>Tap below to download this media directly in chat.</blockquote>"
            ),
        )
        return

    try:
        res = enqueue_inline(
            user_id=chosen.from_user.id,
            dump_chat_id=dump_chat_id,
            inline_message_id=chosen.inline_message_id,
            url=url,
        )
        if inspect.isawaitable(res):
            await res
    except MediaSaveoError as exc:
        await _edit_inline_fallback(
            bot_ref,
            inline_message_id=chosen.inline_message_id,
            bot_username=resolved_username,
            text=(
                "⚠️ <b>Download Unavailable</b>\n"
                f"<blockquote>{escape(exc.user_message)}</blockquote>"
            ),
        )
    except Exception:
        logger.exception("chosen_inline_enqueue_failed", user_id=chosen.from_user.id)
        await _edit_inline_fallback(
            bot_ref,
            inline_message_id=chosen.inline_message_id,
            bot_username=resolved_username,
            text=(
                "⚠️ <b>Could not fetch inline</b>\n"
                "<blockquote>Tap below to download this link directly in DM.</blockquote>"
            ),
        )
