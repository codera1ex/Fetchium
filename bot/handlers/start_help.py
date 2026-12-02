"""/start, /help, group @mention welcome, menu navigation, and Force-Join handlers."""

import asyncio
import contextlib
import re
from collections.abc import Awaitable, Callable, Coroutine
from datetime import UTC, datetime
from html import escape
from pathlib import Path
from typing import Any

from aiogram import Bot, F, Router
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from aiogram.filters import (
    IS_MEMBER,
    IS_NOT_MEMBER,
    BaseFilter,
    ChatMemberUpdatedFilter,
    Command,
    CommandObject,
    CommandStart,
)
from aiogram.types import (
    CallbackQuery,
    ChatMemberUpdated,
    FSInputFile,
    InlineKeyboardMarkup,
    Message,
)
from redis.asyncio import Redis

from bot.handlers.referrals import router as referrals_router
from bot.handlers.urls import extract_http_url
from bot.keyboards.common import (
    build_help_keyboard,
    build_limits_keyboard,
    build_platforms_keyboard,
    build_start_keyboard,
)
from bot.services.bot_identity import resolve_bot_username
from bot.services.force_join import ForceJoinService
from bot.services.telegram_retry import send_with_flood_guard
from bot.ui.messages import (
    build_help_message,
    build_platforms_message,
    build_start_message,
)
from bot.ui.stickers import send_optional_sticker
from core.config import Settings
from core.logging import get_logger
from core.metrics import record_daily_activity
from database.repositories.group_repo import GroupRepository
from database.repositories.referral_repo import (
    ReferralOutcome,
    ReferralRepository,
    parse_referral_referrer_id,
)
from database.repositories.user_repo import UserRepository

router = Router(name="start_help")
logger = get_logger("bot.handlers.start_help")

_GROUP_CHAT_TYPES = frozenset({"group", "supergroup"})
_WELCOME_BANNER_PATH = Path(__file__).resolve().parent.parent / "assets" / "welcome_banner.jpg"
_WELCOME_BANNER_TTL_SECONDS = 30 * 86_400
_WELCOME_BANNER_FILE_ID_CACHE: dict[str, str] = {}
_BG_START_TASKS: set[asyncio.Task[Any]] = set()


def _spawn_start_bg(coro: Coroutine[Any, Any, Any], *, label: str) -> None:
    """Run non-blocking /start notifications in the background with safe error logging."""
    task: asyncio.Task[Any] = asyncio.create_task(coro)
    _BG_START_TASKS.add(task)

    def _on_done(done_task: asyncio.Task[Any]) -> None:
        _BG_START_TASKS.discard(done_task)
        if done_task.cancelled():
            return
        exc = done_task.exception()
        if exc is not None:
            logger.warning("start_background_task_failed", task=label, error=str(exc))

    task.add_done_callback(_on_done)


def _banner_cache_key(banner_path: Path, bot: Bot | None) -> str:
    try:
        st = banner_path.stat()
        version = f"{st.st_mtime_ns}:{st.st_size}"
    except OSError:
        version = "missing"
    raw_bot_id = getattr(bot, "id", None) if bot is not None else None
    bot_scope = str(raw_bot_id) if isinstance(raw_bot_id, int) else "default"
    return f"ui:welcome_banner_file_id:{bot_scope}:{version}"


async def _get_cached_banner_file_id(cache_key: str, redis_client: Redis | None) -> str | None:
    mem_val = _WELCOME_BANNER_FILE_ID_CACHE.get(cache_key)
    if mem_val:
        return mem_val
    if redis_client is None:
        return None
    with contextlib.suppress(Exception):
        raw = await redis_client.get(cache_key)
        if raw is not None:
            fid = raw.decode("utf-8") if isinstance(raw, bytes) else str(raw)
            fid = fid.strip()
            if fid:
                _WELCOME_BANNER_FILE_ID_CACHE[cache_key] = fid
                return fid
    return None


async def _store_cached_banner_file_id(
    cache_key: str,
    file_id: str,
    redis_client: Redis | None,
) -> None:
    _WELCOME_BANNER_FILE_ID_CACHE[cache_key] = file_id
    if redis_client is None:
        return
    with contextlib.suppress(Exception):
        if hasattr(redis_client, "setex"):
            await redis_client.setex(cache_key, _WELCOME_BANNER_TTL_SECONDS, file_id)
        else:
            await redis_client.set(cache_key, file_id, ex=_WELCOME_BANNER_TTL_SECONDS)


async def _invalidate_cached_banner_file_id(cache_key: str, redis_client: Redis | None) -> None:
    _WELCOME_BANNER_FILE_ID_CACHE.pop(cache_key, None)
    if redis_client is None:
        return
    with contextlib.suppress(Exception):
        await redis_client.delete(cache_key)


def _extract_photo_file_id(sent_msg: object) -> str | None:
    photos = getattr(sent_msg, "photo", None)
    if not isinstance(photos, (list, tuple)) or not photos:
        return None
    fid = getattr(photos[-1], "file_id", None)
    if isinstance(fid, str) and fid.strip():
        return fid.strip()
    return None


_LIMITS_MESSAGE = (
    "⚙️ <b>Service Limits &amp; Delivery</b>\n\n"
    "<blockquote>"
    "• <b>Bot API Fast Path:</b> up to <code>50 MB</code>\n"
    "• <b>MTProto Direct Upload:</b> <code>50 MB - 2 GB</code>\n"
    "• <b>TeraBox Retention:</b> <code>1 hour</code> in chat\n"
    "• <b>Formats:</b> MP4, MP3, M4A, Voice, Photos &amp; Files"
    "</blockquote>"
)


def get_welcome_banner_path() -> Path:
    """Return the path to the bundled Media Saveo welcome banner image."""
    return _WELCOME_BANNER_PATH


def _resolve_admin_alert_target(settings: Settings | None) -> int | None:
    if settings is None:
        return None
    if settings.admin_alert_chat_id is not None:
        return settings.admin_alert_chat_id
    if settings.admin_user_ids:
        return settings.admin_user_ids[0]
    return None


_resolve_bot_username = resolve_bot_username


def _message_mentions_bot(message: Message, bot_username: str) -> bool:
    """Return True if a group message explicitly mentions @bot_username."""
    clean_username = bot_username.strip().lstrip("@")
    if not clean_username:
        return False
    target = f"@{clean_username.lower()}"

    text = message.text or message.caption or ""
    entities = (message.entities if message.text else message.caption_entities) or ()
    for ent in entities:
        if getattr(ent, "type", None) == "mention":
            start = int(getattr(ent, "offset", 0))
            length = int(getattr(ent, "length", 0))
            if text[start : start + length].lower() == target:
                return True

    pattern = re.compile(rf"(?<!\w)@{re.escape(clean_username)}(?!\w)", re.IGNORECASE)
    return pattern.search(text) is not None


class GroupBotMentionFilter(BaseFilter):
    """Match non-command group/supergroup messages that mention the bot without a URL."""

    async def __call__(self, message: Message) -> bool:
        chat_type = str(getattr(message.chat, "type", "")).lower()
        if chat_type not in _GROUP_CHAT_TYPES:
            return False
        text = (message.text or message.caption or "").strip()
        if not text or text.startswith("/"):
            return False
        if extract_http_url(text) is not None:
            return False
        bot_username = await _resolve_bot_username(message.bot)
        if not bot_username:
            return False
        return _message_mentions_bot(message, bot_username)


def _is_photo_permission_error(exc: TelegramBadRequest) -> bool:
    msg = str(exc).lower()
    return any(
        tok in msg
        for tok in (
            "not enough rights",
            "chat_send_photos",
            "send photos",
            "need administrator",
        )
    )


async def _send_welcome_card(
    *,
    chat_id: int,
    caption: str,
    reply_markup: InlineKeyboardMarkup,
    fallback_caption: str | None = None,
    fallback_reply_markup: InlineKeyboardMarkup | None = None,
    message: Message | None = None,
    bot: Bot | None = None,
    redis_client: Redis | None = None,
) -> None:
    """Send the welcome banner image with HTML caption, caching Telegram file_id cleanly."""
    if message is None and bot is None:
        return

    plain_caption = fallback_caption if fallback_caption is not None else caption
    plain_markup = fallback_reply_markup if fallback_reply_markup is not None else reply_markup
    has_rich_fallback = (plain_caption != caption) or (plain_markup != reply_markup)

    def _photo_call(
        target_photo: FSInputFile | str,
        target_caption: str,
        target_markup: InlineKeyboardMarkup,
    ) -> Callable[[], Awaitable[Any]]:
        async def _send() -> Any:
            if message is not None:
                return await message.answer_photo(
                    photo=target_photo,
                    caption=target_caption,
                    reply_markup=target_markup,
                )
            assert bot is not None
            return await bot.send_photo(
                chat_id=chat_id,
                photo=target_photo,
                caption=target_caption,
                reply_markup=target_markup,
            )

        return _send

    def _text_call(
        target_text: str,
        target_markup: InlineKeyboardMarkup,
    ) -> Callable[[], Awaitable[Any]]:
        async def _send() -> Any:
            if message is not None:
                return await message.answer(text=target_text, reply_markup=target_markup)
            assert bot is not None
            return await bot.send_message(
                chat_id=chat_id,
                text=target_text,
                reply_markup=target_markup,
            )

        return _send

    banner_path = get_welcome_banner_path()
    if banner_path.is_file():
        attempts: list[tuple[str, InlineKeyboardMarkup]] = [(caption, reply_markup)]
        if has_rich_fallback:
            attempts.append((plain_caption, plain_markup))

        resolved_bot = bot or getattr(message, "bot", None)
        cache_key = _banner_cache_key(banner_path, resolved_bot)
        cached_file_id = await _get_cached_banner_file_id(cache_key, redis_client)

        if cached_file_id:
            for cur_caption, cur_markup in attempts:
                try:
                    await send_with_flood_guard(
                        _photo_call(cached_file_id, cur_caption, cur_markup),
                        scope="start_welcome",
                        chat_id=chat_id,
                        max_wait_seconds=5.0,
                        retry_once=True,
                        suppress_errors=(),
                    )
                    return
                except TelegramForbiddenError:
                    return
                except TelegramBadRequest as exc:
                    if _is_photo_permission_error(exc):
                        break
                    # Invalidate stale/rejected file_id and fall through to disk FSInputFile upload.
                    await _invalidate_cached_banner_file_id(cache_key, redis_client)
                    cached_file_id = None
                    break

        if not cached_file_id:
            for cur_caption, cur_markup in attempts:
                try:
                    sent_msg = await send_with_flood_guard(
                        _photo_call(FSInputFile(banner_path), cur_caption, cur_markup),
                        scope="start_welcome",
                        chat_id=chat_id,
                        max_wait_seconds=5.0,
                        retry_once=True,
                        suppress_errors=(),
                    )
                    uploaded_fid = _extract_photo_file_id(sent_msg)
                    if uploaded_fid is not None:
                        await _store_cached_banner_file_id(cache_key, uploaded_fid, redis_client)
                    return
                except TelegramForbiddenError:
                    return
                except TelegramBadRequest as exc:
                    if _is_photo_permission_error(exc):
                        break
                    continue

    text_attempts: list[tuple[str, InlineKeyboardMarkup]] = [(caption, reply_markup)]
    if has_rich_fallback:
        text_attempts.append((plain_caption, plain_markup))

    for idx, (cur_text, cur_markup) in enumerate(text_attempts):
        try:
            await send_with_flood_guard(
                _text_call(cur_text, cur_markup),
                scope="start_welcome",
                chat_id=chat_id,
                max_wait_seconds=5.0,
                retry_once=True,
                suppress_errors=() if idx == 0 and has_rich_fallback else (TelegramBadRequest,),
            )
            return
        except TelegramBadRequest:
            continue


async def _track_welcome_interaction(
    *,
    user_id: int | None,
    username: str | None,
    first_name: str | None = None,
    chat_id: int,
    chat_type: str,
    chat_title: str | None,
    chat_username: str | None,
    user_repo: UserRepository | None,
    group_repo: GroupRepository | None,
    referral_repo: ReferralRepository | None = None,
    referrer_id: int | None = None,
    redis_client: Redis | None,
) -> ReferralOutcome | None:
    is_group = chat_type in _GROUP_CHAT_TYPES
    outcome: ReferralOutcome | None = None
    if user_id is not None:
        if referral_repo is not None:
            with contextlib.suppress(Exception):
                outcome = await referral_repo.register_start_and_apply_referral(
                    referred_user_id=user_id,
                    username=username,
                    first_name=first_name,
                    referrer_id=referrer_id,
                )
        elif user_repo is not None:
            with contextlib.suppress(Exception):
                await user_repo.upsert_user(user_id, username=username)
    if is_group and group_repo is not None:
        with contextlib.suppress(Exception):
            await group_repo.upsert_group(
                chat_id,
                title=chat_title,
                chat_type=chat_type,
                username=chat_username,
                is_active=True,
                increment_interaction=True,
            )
    await record_daily_activity(
        redis_client,
        user_id=user_id,
        chat_id=chat_id,
        is_group=is_group,
    )
    return outcome


def _format_person_label(
    name: str | None,
    username: str | None,
    user_id: int,
) -> str:
    clean_name = escape(name.strip()) if name and name.strip() else None
    clean_user = escape(username.strip().lstrip("@")) if username and username.strip() else None
    if clean_name and clean_user:
        return f"{clean_name} (@{clean_user})"
    if clean_name:
        return clean_name
    if clean_user:
        return f"@{clean_user}"
    return f"User {user_id}"


async def _notify_referrer_credit(
    *,
    bot: Bot | None,
    outcome: ReferralOutcome | None,
) -> None:
    if bot is None or outcome is None or not outcome.credited or outcome.referrer_id is None:
        return
    referrer_id = outcome.referrer_id
    referred_who = (
        _format_person_label(
            outcome.referred_name,
            outcome.referred_username,
            outcome.referred_user_id,
        )
        if outcome.referred_user_id is not None
        else None
    )
    referred_line = (
        f"• <b>New User:</b> {referred_who} (ID: <code>{outcome.referred_user_id}</code>)\n"
        if referred_who is not None and outcome.referred_user_id is not None
        else ""
    )
    notify_text = (
        "🎉 <b>New Referral Credited!</b>\n\n"
        "<blockquote>"
        f"{referred_line}"
        f"• <b>Reward Added:</b> <code>+{outcome.stars_awarded} Stars</code>\n"
        f"• <b>Total Referrals:</b> <b>{outcome.new_referrer_count or 0}</b>\n"
        f"• <b>Star Balance:</b> <b>{outcome.new_referrer_balance or 0} Stars</b> "
        f"(<b>{outcome.new_referrer_balance or 0} ⭐</b>)"
        "</blockquote>\n\n"
        "Use <code>/refer</code> to check your balance or claim Stars."
    )
    await send_with_flood_guard(
        lambda: bot.send_message(chat_id=referrer_id, text=notify_text),
        scope="referral_notify",
        chat_id=referrer_id,
        max_wait_seconds=2.0,
        retry_once=False,
        suppress_errors=(TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter),
    )


async def _dispatch_welcome_response(
    *,
    chat_id: int,
    greeting_name: str | None,
    is_group: bool,
    referral_confirmation: str | None = None,
    message: Message | None = None,
    bot: Bot | None = None,
    redis_client: Redis | None = None,
) -> None:
    bot_username = await _resolve_bot_username(bot)
    rich_caption = build_start_message(
        greeting_name,
        use_custom_emojis=True,
        referral_confirmation=referral_confirmation,
    )
    plain_caption = build_start_message(
        greeting_name,
        use_custom_emojis=False,
        referral_confirmation=referral_confirmation,
    )
    rich_kb = build_start_keyboard(
        bot_username=bot_username,
        include_add_to_group=not is_group,
        use_custom_emojis=True,
    )
    plain_kb = build_start_keyboard(
        bot_username=bot_username,
        include_add_to_group=not is_group,
        use_custom_emojis=False,
    )
    await _send_welcome_card(
        chat_id=chat_id,
        caption=rich_caption,
        reply_markup=rich_kb,
        fallback_caption=plain_caption,
        fallback_reply_markup=plain_kb,
        message=message,
        bot=bot,
        redis_client=redis_client,
    )


def _build_referral_confirmation(outcome: ReferralOutcome | None) -> str | None:
    if outcome is None or not outcome.credited or outcome.referrer_id is None:
        return None
    referrer_label = _format_person_label(
        outcome.referrer_name,
        outcome.referrer_username,
        outcome.referrer_id,
    )
    return (
        f"🎉 You were referred by <b>{referrer_label}</b> (ID: <code>{outcome.referrer_id}</code>)."
    )


@router.message(CommandStart())
async def handle_start(
    message: Message,
    command: CommandObject | None = None,
    settings: Settings | None = None,
    user_repo: UserRepository | None = None,
    group_repo: GroupRepository | None = None,
    referral_repo: ReferralRepository | None = None,
    force_join_service: ForceJoinService | None = None,
    redis_client: Redis | None = None,
) -> None:
    """Handle /start in DMs or groups, apply new-user referrals, and send welcome card."""
    user = message.from_user
    first_name = user.first_name if user else None
    username = user.username if user else None
    chat_type = str(getattr(message.chat, "type", "")).lower()
    is_group = chat_type in _GROUP_CHAT_TYPES

    raw_ref = (command.args if command is not None else None) or getattr(message, "text", None)
    referrer_id = parse_referral_referrer_id(raw_ref)
    if referrer_id is None and user is not None and force_join_service is not None:
        referrer_id = await force_join_service.pop_pending_referrer(user.id)

    outcome = await _track_welcome_interaction(
        user_id=user.id if user is not None else None,
        username=username,
        first_name=first_name,
        chat_id=message.chat.id,
        chat_type=chat_type,
        chat_title=getattr(message.chat, "title", None),
        chat_username=getattr(message.chat, "username", None),
        user_repo=user_repo,
        group_repo=group_repo,
        referral_repo=referral_repo,
        referrer_id=referrer_id,
        redis_client=redis_client,
    )
    if getattr(message, "bot", None) is not None and outcome is not None and outcome.credited:
        _spawn_start_bg(
            _notify_referrer_credit(bot=getattr(message, "bot", None), outcome=outcome),
            label="referral_notify",
        )

    alert_chat_id = _resolve_admin_alert_target(settings)
    if user is not None and alert_chat_id is not None and message.bot is not None:
        bot_ref = message.bot
        # Never expose tokens or secrets; only public user summary + UTC timestamp.
        handle_str = f" (@{escape(username)})" if username else ""
        display_name = escape(first_name or "User")
        ts = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S UTC")
        alert_text = (
            f"👋 <b>User Started Bot:</b> {display_name}{handle_str}\n"
            f"🆔 User ID: <code>{user.id}</code>\n"
            f"🕒 Time: <code>{ts}</code>"
        )
        _spawn_start_bg(
            send_with_flood_guard(
                lambda: bot_ref.send_message(chat_id=alert_chat_id, text=alert_text),
                scope="admin_alert",
                chat_id=alert_chat_id,
                max_wait_seconds=3.0,
                retry_once=False,
            ),
            label="admin_start_alert",
        )

    if not is_group:
        welcome_sticker = settings.sticker_welcome_id if settings else None
        await send_optional_sticker(
            message.bot, chat_id=message.chat.id, sticker_id=welcome_sticker
        )

    referral_confirmation = _build_referral_confirmation(outcome)

    greeting_name = first_name or getattr(message.chat, "title", None)
    await _dispatch_welcome_response(
        chat_id=message.chat.id,
        greeting_name=greeting_name,
        is_group=is_group,
        referral_confirmation=referral_confirmation,
        message=message,
        bot=message.bot,
        redis_client=redis_client,
    )
    # Yield one event-loop tick so zero-latency mock notifications settle without blocking slow I/O.
    await asyncio.sleep(0)


@router.message(GroupBotMentionFilter())
async def handle_group_mention(
    message: Message,
    user_repo: UserRepository | None = None,
    group_repo: GroupRepository | None = None,
    redis_client: Redis | None = None,
) -> None:
    """Activate and send the /start welcome card when @BotUsername is mentioned in a group."""
    chat_type = str(getattr(message.chat, "type", "")).lower()
    if chat_type not in _GROUP_CHAT_TYPES:
        return
    user = message.from_user
    await _track_welcome_interaction(
        user_id=user.id if user is not None else None,
        username=user.username if user is not None else None,
        chat_id=message.chat.id,
        chat_type=chat_type,
        chat_title=getattr(message.chat, "title", None),
        chat_username=getattr(message.chat, "username", None),
        user_repo=user_repo,
        group_repo=group_repo,
        redis_client=redis_client,
    )
    greeting_name = (user.first_name if user else None) or getattr(message.chat, "title", None)
    await _dispatch_welcome_response(
        chat_id=message.chat.id,
        greeting_name=greeting_name,
        is_group=True,
        message=message,
        bot=message.bot,
        redis_client=redis_client,
    )


@router.my_chat_member(ChatMemberUpdatedFilter(member_status_changed=IS_NOT_MEMBER >> IS_MEMBER))
async def handle_bot_added_to_group(
    event: ChatMemberUpdated,
    group_repo: GroupRepository | None = None,
    redis_client: Redis | None = None,
) -> None:
    """Send the Media Saveo welcome banner and record group membership when added."""
    chat_type = str(getattr(event.chat, "type", "")).lower()
    if chat_type not in _GROUP_CHAT_TYPES:
        return

    if group_repo is not None:
        with contextlib.suppress(Exception):
            await group_repo.upsert_group(
                event.chat.id,
                title=getattr(event.chat, "title", None),
                chat_type=chat_type,
                username=getattr(event.chat, "username", None),
                is_active=True,
            )
    await record_daily_activity(redis_client, chat_id=event.chat.id, is_group=True)

    bot = event.bot
    if bot is None:
        return

    target_name = getattr(event.chat, "title", None) or (
        event.from_user.first_name if event.from_user else None
    )
    await _dispatch_welcome_response(
        chat_id=event.chat.id,
        greeting_name=target_name,
        is_group=True,
        bot=bot,
        redis_client=redis_client,
    )


@router.my_chat_member(ChatMemberUpdatedFilter(member_status_changed=IS_MEMBER >> IS_NOT_MEMBER))
async def handle_bot_removed_from_group(
    event: ChatMemberUpdated,
    group_repo: GroupRepository | None = None,
) -> None:
    """Mark a group inactive when the bot leaves or is removed."""
    chat_type = str(getattr(event.chat, "type", "")).lower()
    if chat_type not in _GROUP_CHAT_TYPES:
        return
    if group_repo is not None:
        with contextlib.suppress(Exception):
            await group_repo.mark_group_removed(event.chat.id)


@router.message(Command("help"))
async def handle_help(message: Message) -> None:
    """Handle /help command with usage instructions."""
    try:
        await message.answer(
            text=build_help_message(),
            reply_markup=build_help_keyboard(use_custom_emojis=True),
        )
    except TelegramBadRequest:
        await message.answer(
            text=build_help_message(),
            reply_markup=build_help_keyboard(use_custom_emojis=False),
        )


@router.callback_query(F.data == "fj:verify")
async def handle_force_join_verify(
    callback: CallbackQuery,
    force_join_service: ForceJoinService | None = None,
    user_repo: UserRepository | None = None,
    group_repo: GroupRepository | None = None,
    referral_repo: ReferralRepository | None = None,
    redis_client: Redis | None = None,
) -> None:
    """Clear membership cache and immediately re-check Force-Join status."""
    if force_join_service is None or not force_join_service.is_enabled:
        await callback.answer("Verified!")
        return

    bot = callback.bot
    if bot is None:
        await callback.answer("Unable to verify right now.", show_alert=True)
        return

    user_id = callback.from_user.id
    await force_join_service.invalidate(user_id)
    is_member = await force_join_service.check_membership(bot, user_id, bypass_cache=True)

    if not is_member:
        await callback.answer(
            "You haven't joined the channel yet. Please join first.",
            show_alert=True,
        )
        return

    pending_referrer_id = await force_join_service.pop_pending_referrer(user_id)
    chat = (
        getattr(callback.message, "chat", None) if isinstance(callback.message, Message) else None
    )
    outcome = await _track_welcome_interaction(
        user_id=user_id,
        username=getattr(callback.from_user, "username", None),
        first_name=getattr(callback.from_user, "first_name", None),
        chat_id=getattr(chat, "id", user_id) if chat is not None else user_id,
        chat_type=(
            str(getattr(chat, "type", "private")).lower() if chat is not None else "private"
        ),
        chat_title=getattr(chat, "title", None) if chat is not None else None,
        chat_username=getattr(chat, "username", None) if chat is not None else None,
        user_repo=user_repo,
        group_repo=group_repo,
        referral_repo=referral_repo,
        referrer_id=pending_referrer_id,
        redis_client=redis_client,
    )
    await _notify_referrer_credit(bot=bot, outcome=outcome)
    referral_confirmation = _build_referral_confirmation(outcome)

    if isinstance(callback.message, Message):
        first_name = callback.from_user.first_name
        with contextlib.suppress(TelegramBadRequest, TelegramRetryAfter):
            await callback.message.edit_text(
                text=build_start_message(
                    first_name,
                    use_custom_emojis=False,
                    referral_confirmation=referral_confirmation,
                ),
                reply_markup=build_start_keyboard(use_custom_emojis=False),
            )
    with contextlib.suppress(TelegramBadRequest, TelegramRetryAfter):
        await callback.answer("Verified! Welcome.")


@router.callback_query(F.data.in_({"menu:start", "menu:help", "menu:limits", "menu:platforms"}))
async def handle_menu_callback(callback: CallbackQuery) -> None:
    """Handle symmetrical navigation callbacks between start, help, limits, and platforms."""
    if not isinstance(callback.message, Message):
        await callback.answer("Menu is no longer available.", show_alert=False)
        return

    action = callback.data
    bot_username = await _resolve_bot_username(callback.bot)
    chat_obj = getattr(callback.message, "chat", None)
    chat_type = str(getattr(chat_obj, "type", "")).lower()
    is_group = chat_type in _GROUP_CHAT_TYPES

    def _view(use_custom: bool) -> tuple[str, InlineKeyboardMarkup]:
        if action == "menu:help":
            return build_help_message(), build_help_keyboard(use_custom_emojis=use_custom)
        if action == "menu:limits":
            return _LIMITS_MESSAGE, build_limits_keyboard(use_custom_emojis=use_custom)
        if action == "menu:platforms":
            return (
                build_platforms_message(use_custom_emojis=use_custom),
                build_platforms_keyboard(use_custom_emojis=use_custom),
            )
        first_name = callback.from_user.first_name if callback.from_user else None
        return (
            build_start_message(first_name, use_custom_emojis=use_custom),
            build_start_keyboard(
                bot_username=bot_username,
                include_add_to_group=not is_group,
                use_custom_emojis=use_custom,
            ),
        )

    is_photo = bool(getattr(callback.message, "photo", None))
    for use_custom in (True, False):
        text, markup = _view(use_custom)
        try:
            if is_photo:
                await callback.message.edit_caption(caption=text, reply_markup=markup)
            else:
                await callback.message.edit_text(text=text, reply_markup=markup)
            break
        except TelegramBadRequest as exc:
            if "message is not modified" in str(exc).lower() or not use_custom:
                break
            continue
    await callback.answer()


router.include_router(referrals_router)
