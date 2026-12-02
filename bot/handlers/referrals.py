"""Referral program (/refer), Top Referrers leaderboard, and Star reward claim UI."""

import contextlib
import inspect

from aiogram import Bot, F, Router
from aiogram.exceptions import TelegramBadRequest
from aiogram.filters import Command
from aiogram.types import CallbackQuery, InlineKeyboardMarkup, Message

from bot.keyboards.common import (
    build_claim_keyboard,
    build_leaderboard_keyboard,
    build_refer_keyboard,
)
from bot.services.bot_identity import resolve_bot_username
from bot.ui.messages import build_claim_card, build_leaderboard_card, build_refer_card
from core.config import Settings
from database.repositories.referral_repo import (
    MIN_STAR_WITHDRAWAL,
    REFERRAL_REWARD_STARS,
    ReferralRepository,
    ReferralUserSummary,
)

router = Router(name="referrals")

_ADMIN_USERNAME_CACHE: dict[int, str] = {}


async def _resolve_admin_contact(
    *,
    bot: Bot | None,
    settings: Settings | None,
) -> tuple[str | None, str | None]:
    """Return (dm_url, display_label) for the primary bot admin without leaking private details."""
    if settings is None:
        return None, None
    contact_uname = getattr(settings, "admin_contact_username", None)
    if isinstance(contact_uname, str) and contact_uname.strip():
        clean = contact_uname.strip().lstrip("@")
        return f"https://t.me/{clean}", f"@{clean}"

    admin_ids = getattr(settings, "admin_user_ids", None) or []
    if not admin_ids:
        return None, None
    primary_id = int(admin_ids[0])
    if primary_id in _ADMIN_USERNAME_CACHE:
        cached = _ADMIN_USERNAME_CACHE[primary_id]
        return f"https://t.me/{cached}", f"@{cached}"

    if bot is not None:
        get_chat_fn = getattr(bot, "get_chat", None)
        if callable(get_chat_fn):
            with contextlib.suppress(Exception):
                chat_res = get_chat_fn(primary_id)
                chat_obj = await chat_res if inspect.isawaitable(chat_res) else chat_res
                uname = getattr(chat_obj, "username", None)
                if isinstance(uname, str) and uname.strip():
                    clean = uname.strip().lstrip("@")
                    _ADMIN_USERNAME_CACHE[primary_id] = clean
                    return f"https://t.me/{clean}", f"@{clean}"

    return f"tg://user?id={primary_id}", f"Admin #{primary_id}"


async def _safe_render_edit(
    target_message: Message,
    *,
    rich_pair: tuple[str, InlineKeyboardMarkup],
    plain_pair: tuple[str, InlineKeyboardMarkup],
) -> None:
    """Edit photo caption or text message safely with custom-emoji fallback."""
    is_photo = bool(getattr(target_message, "photo", None))
    for idx, (text_val, markup_val) in enumerate((rich_pair, plain_pair)):
        try:
            if is_photo:
                await target_message.edit_caption(caption=text_val, reply_markup=markup_val)
            else:
                await target_message.edit_text(text=text_val, reply_markup=markup_val)
            return
        except TelegramBadRequest as exc:
            if "message is not modified" in str(exc).lower() or idx == 1:
                return


async def _get_summary_safe(
    referral_repo: ReferralRepository | None,
    user_id: int,
) -> ReferralUserSummary:
    if referral_repo is None:
        return ReferralUserSummary(user_id=user_id, star_balance=0, referral_count=0)
    with contextlib.suppress(Exception):
        return await referral_repo.get_user_summary(user_id)
    return ReferralUserSummary(user_id=user_id, star_balance=0, referral_count=0)


async def build_refer_view_pairs(
    *,
    user_id: int,
    bot: Bot | None,
    referral_repo: ReferralRepository | None,
) -> tuple[tuple[str, InlineKeyboardMarkup], tuple[str, InlineKeyboardMarkup], ReferralUserSummary]:
    """Construct rich + plain (text, keyboard) pairs for the /refer dashboard."""
    bot_username = await resolve_bot_username(bot)
    referral_link = f"https://t.me/{bot_username}?start=ref_{user_id}" if bot_username else None
    summary = await _get_summary_safe(referral_repo, user_id)

    def _pair(use_custom: bool) -> tuple[str, InlineKeyboardMarkup]:
        text = build_refer_card(
            user_id=user_id,
            referral_link=referral_link,
            star_balance=summary.star_balance,
            referral_count=summary.referral_count,
            rank=summary.rank,
            reward_stars=REFERRAL_REWARD_STARS,
            min_claim=MIN_STAR_WITHDRAWAL,
            use_custom_emojis=use_custom,
        )
        kb = build_refer_keyboard(
            referral_link=referral_link,
            star_balance=summary.star_balance,
            min_claim=MIN_STAR_WITHDRAWAL,
            use_custom_emojis=use_custom,
        )
        return text, kb

    return _pair(True), _pair(False), summary


@router.message(Command("refer"))
async def handle_refer_command(
    message: Message,
    referral_repo: ReferralRepository | None = None,
) -> None:
    """Handle /refer command with referral link, Star balance, share, claim, and leaderboard."""
    user = message.from_user
    if user is None:
        return
    rich_pair, plain_pair, _ = await build_refer_view_pairs(
        user_id=user.id,
        bot=getattr(message, "bot", None),
        referral_repo=referral_repo,
    )
    for idx, (text_val, markup_val) in enumerate((rich_pair, plain_pair)):
        try:
            await message.answer(text=text_val, reply_markup=markup_val)
            return
        except TelegramBadRequest:
            if idx == 1:
                raise


@router.callback_query(F.data.in_({"menu:refer", "ref:home", "ref:top", "ref:claim"}))
async def handle_refer_callback(
    callback: CallbackQuery,
    referral_repo: ReferralRepository | None = None,
    settings: Settings | None = None,
) -> None:
    """Handle referral dashboard, leaderboard, and Stars claim callbacks."""
    if not isinstance(callback.message, Message):
        await callback.answer("Menu is no longer available.", show_alert=False)
        return

    action = callback.data or "ref:home"
    user_id = callback.from_user.id
    bot = getattr(callback, "bot", None)

    if action == "ref:top":
        summary = await _get_summary_safe(referral_repo, user_id)
        entries = (
            await referral_repo.list_top_referrers(limit=10) if referral_repo is not None else []
        )
        rich_pair = (
            build_leaderboard_card(entries, user_summary=summary, use_custom_emojis=True),
            build_leaderboard_keyboard(use_custom_emojis=True),
        )
        plain_pair = (
            build_leaderboard_card(entries, user_summary=summary, use_custom_emojis=False),
            build_leaderboard_keyboard(use_custom_emojis=False),
        )
        await _safe_render_edit(callback.message, rich_pair=rich_pair, plain_pair=plain_pair)
        await callback.answer()
        return

    if action == "ref:claim":
        summary = await _get_summary_safe(referral_repo, user_id)
        if summary.star_balance < MIN_STAR_WITHDRAWAL:
            needed = MIN_STAR_WITHDRAWAL - summary.star_balance
            await callback.answer(
                f"You need {needed} more Stars to reach the "
                f"{MIN_STAR_WITHDRAWAL} Stars minimum claim! "
                f"(Balance: {summary.star_balance} ⭐)",
                show_alert=True,
            )
            return

        admin_dm_url, admin_label = await _resolve_admin_contact(bot=bot, settings=settings)
        claim_text = build_claim_card(
            user_id=user_id,
            star_balance=summary.star_balance,
            min_claim=MIN_STAR_WITHDRAWAL,
            admin_label=admin_label,
        )
        rich_kb = build_claim_keyboard(admin_dm_url=admin_dm_url, use_custom_emojis=True)
        plain_kb = build_claim_keyboard(admin_dm_url=admin_dm_url, use_custom_emojis=False)
        await _safe_render_edit(
            callback.message,
            rich_pair=(claim_text, rich_kb),
            plain_pair=(claim_text, plain_kb),
        )
        await callback.answer("Eligible to claim!")
        return

    # menu:refer or ref:home
    rich_pair, plain_pair, _ = await build_refer_view_pairs(
        user_id=user_id,
        bot=bot,
        referral_repo=referral_repo,
    )
    await _safe_render_edit(callback.message, rich_pair=rich_pair, plain_pair=plain_pair)
    await callback.answer()
