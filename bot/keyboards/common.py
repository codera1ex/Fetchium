"""Symmetrical inline keyboards for /start, /help, limits, and Force-Join screens."""

from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup


def build_start_keyboard() -> InlineKeyboardMarkup:
    """Return a symmetrical inline keyboard for the /start screen."""
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="Help & Guide", callback_data="menu:help"),
                InlineKeyboardButton(text="Limits & Info", callback_data="menu:limits"),
            ]
        ]
    )


def build_help_keyboard() -> InlineKeyboardMarkup:
    """Return a symmetrical navigation keyboard for the /help screen."""
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="<< Back", callback_data="menu:start"),
                InlineKeyboardButton(text="Limits & Info", callback_data="menu:limits"),
            ]
        ]
    )


def build_limits_keyboard() -> InlineKeyboardMarkup:
    """Return a symmetrical navigation keyboard for the limits view."""
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="<< Back", callback_data="menu:start"),
                InlineKeyboardButton(text="Help & Guide", callback_data="menu:help"),
            ]
        ]
    )


def build_force_join_keyboard(channel_url: str | None) -> InlineKeyboardMarkup:
    """Return the Force-Join inline keyboard with Join Channel and I Joined buttons."""
    rows: list[list[InlineKeyboardButton]] = []
    if channel_url:
        rows.append([InlineKeyboardButton(text="📢 Join Channel", url=channel_url)])
    rows.append([InlineKeyboardButton(text="✅ I Joined", callback_data="fj:verify")])
    return InlineKeyboardMarkup(inline_keyboard=rows)
