"""Symmetrical inline keyboards for /start, /help, /refer, limits, platforms, and Force-Join."""

from urllib.parse import quote

from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup


def _styled_button(
    *,
    text: str,
    callback_data: str | None = None,
    url: str | None = None,
    emoji_id: str | None = None,
    style: str | None = None,
    use_custom_emojis: bool = True,
) -> InlineKeyboardButton:
    """Build an InlineKeyboardButton with optional premium emoji/style and safe fallback."""
    return InlineKeyboardButton(
        text=text,
        callback_data=callback_data,
        url=url,
        icon_custom_emoji_id=emoji_id if use_custom_emojis and emoji_id else None,
        style=style if use_custom_emojis and style else None,
    )


def build_start_keyboard(
    *,
    bot_username: str | None = None,
    include_add_to_group: bool = False,
    use_custom_emojis: bool = True,
) -> InlineKeyboardMarkup:
    """Return a clean, symmetrical inline keyboard for the /start welcome card."""
    rows: list[list[InlineKeyboardButton]] = [
        [
            _styled_button(
                text="✨ Quick Guide",
                callback_data="menu:help",
                emoji_id="5271604874419647061",
                style="primary",
                use_custom_emojis=use_custom_emojis,
            ),
            _styled_button(
                text="⚙️ Limits & Speed",
                callback_data="menu:limits",
                emoji_id="5447410659077661506",
                use_custom_emojis=use_custom_emojis,
            ),
        ],
        [
            _styled_button(
                text="🌐 Supported Sites",
                callback_data="menu:platforms",
                emoji_id="5368324170671202286",
                use_custom_emojis=use_custom_emojis,
            ),
            _styled_button(
                text="⭐ Refer & Earn",
                callback_data="menu:refer",
                use_custom_emojis=use_custom_emojis,
            ),
        ],
    ]
    if include_add_to_group and bot_username:
        clean_user = bot_username.lstrip("@").strip()
        if clean_user:
            rows.append(
                [
                    _styled_button(
                        text="👥 Add to Group",
                        url=f"https://t.me/{clean_user}?startgroup=true",
                        use_custom_emojis=use_custom_emojis,
                    )
                ]
            )
    return InlineKeyboardMarkup(inline_keyboard=rows)


def build_help_keyboard(*, use_custom_emojis: bool = True) -> InlineKeyboardMarkup:
    """Return a symmetrical navigation keyboard for the /help screen."""
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                _styled_button(
                    text="<< Back",
                    callback_data="menu:start",
                    use_custom_emojis=use_custom_emojis,
                ),
                _styled_button(
                    text="⚙️ Limits & Speed",
                    callback_data="menu:limits",
                    style="primary",
                    use_custom_emojis=use_custom_emojis,
                ),
            ]
        ]
    )


def build_limits_keyboard(*, use_custom_emojis: bool = True) -> InlineKeyboardMarkup:
    """Return a symmetrical navigation keyboard for the limits view."""
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                _styled_button(
                    text="<< Back",
                    callback_data="menu:start",
                    use_custom_emojis=use_custom_emojis,
                ),
                _styled_button(
                    text="🌐 Supported Sites",
                    callback_data="menu:platforms",
                    style="primary",
                    use_custom_emojis=use_custom_emojis,
                ),
            ]
        ]
    )


def build_platforms_keyboard(*, use_custom_emojis: bool = True) -> InlineKeyboardMarkup:
    """Return a symmetrical navigation keyboard for the supported sources view."""
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                _styled_button(
                    text="<< Back",
                    callback_data="menu:start",
                    use_custom_emojis=use_custom_emojis,
                ),
                _styled_button(
                    text="✨ Quick Guide",
                    callback_data="menu:help",
                    style="primary",
                    use_custom_emojis=use_custom_emojis,
                ),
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


def build_refer_keyboard(
    *,
    referral_link: str | None,
    star_balance: int,
    min_claim: int = 15,
    use_custom_emojis: bool = True,
) -> InlineKeyboardMarkup:
    """Return a clean inline keyboard for the /refer dashboard."""
    row_top: list[InlineKeyboardButton] = []
    if referral_link:
        share_text = "Download videos, audio & TeraBox files fast (up to 2 GB) right in Telegram!"
        tg_share = (
            f"https://t.me/share/url?url={quote(referral_link, safe='')}"
            f"&text={quote(share_text, safe='')}"
        )
        row_top.append(
            _styled_button(
                text="📤 Share Link",
                url=tg_share,
                style="primary",
                use_custom_emojis=use_custom_emojis,
            )
        )
    row_top.append(
        _styled_button(
            text="🏆 Top Referrers",
            callback_data="ref:top",
            use_custom_emojis=use_custom_emojis,
        )
    )

    claim_style = "success" if star_balance >= min_claim else None
    rows: list[list[InlineKeyboardButton]] = [
        row_top,
        [
            _styled_button(
                text="🎁 Claim Reward",
                callback_data="ref:claim",
                style=claim_style,
                use_custom_emojis=use_custom_emojis,
            ),
            _styled_button(
                text="<< Back",
                callback_data="menu:start",
                use_custom_emojis=use_custom_emojis,
            ),
        ],
    ]
    return InlineKeyboardMarkup(inline_keyboard=rows)


def build_leaderboard_keyboard(*, use_custom_emojis: bool = True) -> InlineKeyboardMarkup:
    """Return navigation keyboard for the Top Referrers leaderboard."""
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                _styled_button(
                    text="<< My Referrals",
                    callback_data="ref:home",
                    use_custom_emojis=use_custom_emojis,
                ),
                _styled_button(
                    text="🏠 Start",
                    callback_data="menu:start",
                    use_custom_emojis=use_custom_emojis,
                ),
            ]
        ]
    )


def build_claim_keyboard(
    *,
    admin_dm_url: str | None,
    use_custom_emojis: bool = True,
) -> InlineKeyboardMarkup:
    """Return claim instructions keyboard linking to the admin DM."""
    rows: list[list[InlineKeyboardButton]] = []
    if admin_dm_url:
        rows.append(
            [
                _styled_button(
                    text="💬 Message Admin to Claim",
                    url=admin_dm_url,
                    style="primary",
                    use_custom_emojis=use_custom_emojis,
                )
            ]
        )
    rows.append(
        [
            _styled_button(
                text="<< Back",
                callback_data="ref:home",
                use_custom_emojis=use_custom_emojis,
            )
        ]
    )
    return InlineKeyboardMarkup(inline_keyboard=rows)
