"""Telegram UI message templates (HTML formatted, compact, dark-mode friendly)."""

from html import escape

from bot.services.job_facade import JobStatusSnapshot
from core.contracts.media import DiscoveryResult, MediaItem
from database.repositories.referral_repo import (
    MIN_STAR_WITHDRAWAL,
    REFERRAL_REWARD_STARS,
    LeaderboardEntry,
    ReferralUserSummary,
)


def format_duration(seconds: int | None) -> str:
    """Format seconds into MM:SS or HH:MM:SS."""
    if seconds is None or seconds < 0:
        return "--:--"
    mins, secs = divmod(seconds, 60)
    hours, mins = divmod(mins, 60)
    if hours > 0:
        return f"{hours}:{mins:02d}:{secs:02d}"
    return f"{mins:02d}:{secs:02d}"


def _tg_emoji(emoji_id: str, fallback: str, *, enabled: bool = True) -> str:
    """Render a Telegram custom emoji tag with a clean Unicode fallback."""
    if not enabled or not emoji_id:
        return fallback
    return f'<tg-emoji emoji-id="{escape(emoji_id)}">{fallback}</tg-emoji>'


def build_start_message(
    first_name: str | None,
    *,
    use_custom_emojis: bool = True,
    referral_confirmation: str | None = None,
) -> str:
    """Return a clean, minimal /start welcome caption in Telegram HTML (no command clutter)."""
    safe_name = escape(first_name) if first_name else "there"
    spark = _tg_emoji("5368324170671202286", "✨", enabled=use_custom_emojis)
    link_icon = _tg_emoji("5271604874419647061", "🔗", enabled=use_custom_emojis)
    text = (
        f"{spark} <b>Media Saveo Bot</b>\n"
        f"Welcome, <b>{safe_name}</b>.\n\n"
        f"<blockquote>{link_icon} Send or paste any public media or file link to start "
        "downloading right away — up to <code>2 GB</code> in chat or groups.</blockquote>"
    )
    if referral_confirmation:
        text += f"\n\n{referral_confirmation}"
    return text


def build_platforms_message(*, use_custom_emojis: bool = True) -> str:
    """Return a clean summary of supported sources for the start keyboard menu."""
    globe = _tg_emoji("5447410659077661506", "🌐", enabled=use_custom_emojis)
    return (
        f"{globe} <b>Supported Sources</b>\n\n"
        "<blockquote>"
        "• <b>Video &amp; Reels:</b> YouTube, Instagram, TikTok, X, Reddit, Vimeo\n"
        "• <b>Images &amp; Carousels:</b> Instagram, Pinterest &amp; web galleries\n"
        "• <b>Cloud Files:</b> TeraBox (<code>1 hour</code> chat retention)\n"
        "• <b>Direct Media:</b> Direct video, audio &amp; document links"
        "</blockquote>\n\n"
        "Just drop a link anywhere in chat to begin."
    )


def build_help_message() -> str:
    """Return the /help usage guide formatted in clean Telegram HTML."""
    return (
        "📘 <b>Media Saveo — Help &amp; Usage</b>\n\n"
        "<b>How it works</b>\n"
        "1. Send any public webpage or direct media URL.\n"
        "2. Pick the item (if multiple) and desired quality or audio format.\n"
        "3. Track live progress in a single message until delivery.\n\n"
        "<blockquote>"
        "<b>Boundaries</b>\n"
        "• Only public or authorized links are supported.\n"
        "• DRM-protected, paywalled, or private login content is blocked.\n"
        "• Maximum delivery size: <code>2 GB</code>."
        "</blockquote>"
    )


def build_channel_locked_card(channel_url: str | None) -> str:
    """Return the Force-Join access-locked HTML card."""
    hint = (
        "Tap <b>Join Channel</b> below, then press <b>✅ I Joined</b> to unlock."
        if channel_url
        else "Join our updates channel, then press <b>✅ I Joined</b> to unlock."
    )
    return (
        "🔒 <b>Channel Membership Required</b>\n\n"
        "<blockquote>"
        "To keep Media Saveo fast and free, please join our channel before using the bot.\n"
        f"{hint}"
        "</blockquote>"
    )


def build_single_item_card(item: MediaItem, provider_id: str) -> str:
    """Render a compact dark-mode friendly preview card for a single media item."""
    safe_title = escape(item.title)
    duration_str = format_duration(item.duration_seconds)
    safe_source = escape(item.uploader or provider_id)
    return (
        f"🎬 <b>{safe_title}</b>\n\n"
        "<blockquote>"
        f"• <b>Duration:</b> <code>{duration_str}</code>\n"
        f"• <b>Source:</b> <code>{safe_source}</code>"
        "</blockquote>\n\n"
        "Choose a format below:"
    )


def build_multi_item_page_card(
    discovery: DiscoveryResult,
    *,
    page: int,
    page_size: int = 5,
) -> str:
    """Render a paginated list of discovered videos without auto-picking."""
    total_items = len(discovery.items)
    total_pages = max(1, (total_items + page_size - 1) // page_size)
    safe_page = max(0, min(page, total_pages - 1))
    start = safe_page * page_size
    end = min(start + page_size, total_items)

    lines: list[str] = [
        f"🎞 <b>Found {total_items} media items</b>",
    ]
    if discovery.was_truncated:
        lines.append(
            f"<i>Showing first {total_items} of {discovery.total_available_count} items.</i>"
        )
    lines.append("")
    lines.append("<blockquote>")
    for idx in range(start, end):
        item = discovery.items[idx]
        safe_title = escape(item.title[:64])
        dur = format_duration(item.duration_seconds)
        lines.append(f"<b>{idx + 1}.</b> {safe_title} (<code>{dur}</code>)")
    lines.append("</blockquote>")
    lines.append(f"\nPage <code>{safe_page + 1}/{total_pages}</code> — Tap a number to select:")
    return "\n".join(lines)


def build_error_card(user_message: str) -> str:
    """Render a clean, user-safe HTML error card."""
    return f"⚠️ <b>Unable to process request</b>\n\n<blockquote>{escape(user_message)}</blockquote>"


def build_status_card(jobs: list[JobStatusSnapshot]) -> str:
    """Render active job overview for /status."""
    if not jobs:
        return "📊 <b>Active Jobs</b>\n\n<blockquote>No active jobs right now.</blockquote>"

    lines = [f"📊 <b>Active Jobs ({len(jobs)})</b>", "", "<blockquote>"]
    for job in jobs:
        safe_title = escape(job.title[:50])
        pct = f" ({job.progress_pct}%)" if job.progress_pct is not None else ""
        lines.append(f"• <b>{safe_title}</b> — <code>{escape(job.stage)}{pct}</code>")
    lines.append("</blockquote>")
    return "\n".join(lines)


def build_refer_card(
    *,
    user_id: int,
    referral_link: str | None,
    star_balance: int,
    referral_count: int,
    rank: int | None = None,
    reward_stars: int = REFERRAL_REWARD_STARS,
    min_claim: int = MIN_STAR_WITHDRAWAL,
    use_custom_emojis: bool = True,
) -> str:
    """Render a concise, dark-mode friendly /refer dashboard card."""
    star = _tg_emoji("5368324170671202286", "⭐", enabled=use_custom_emojis)
    remaining = max(0, min_claim - star_balance)
    claim_status = (
        f"✅ Ready to Claim (<b>{star_balance} Stars</b> available)"
        if remaining == 0
        else (
            f"Need <b>{remaining}</b> more Stars to reach the "
            f"<code>{min_claim} Stars</code> minimum claim."
        )
    )
    rank_part = f" · Rank: <b>#{rank}</b>" if rank is not None else ""
    link_block = (
        f"<code>{escape(referral_link)}</code>"
        if referral_link
        else f"<code>ref_{user_id}</code> (bot username unavailable)"
    )
    return (
        f"{star} <b>Refer &amp; Earn Telegram Stars</b>\n\n"
        f"• <b>Your Invite Link:</b>\n{link_block}\n\n"
        "<blockquote>"
        f"• <b>Reward:</b> <code>+{reward_stars} Stars</code> per new user\n"
        f"• <b>Min Claim:</b> <code>{min_claim} Stars</code> (no max limit)\n"
        f"• <b>Referrals:</b> <b>{referral_count}</b>{rank_part}\n"
        f"• <b>Balance:</b> <b>{star_balance} Stars</b> (<b>{star_balance} ⭐</b>)"
        "</blockquote>\n\n"
        f"{claim_status}"
    )


def build_leaderboard_card(
    entries: list[LeaderboardEntry],
    *,
    user_summary: ReferralUserSummary | None = None,
    use_custom_emojis: bool = True,
) -> str:
    """Render the Top Referrers leaderboard card."""
    trophy = _tg_emoji("5271604874419647061", "🏆", enabled=use_custom_emojis)
    lines = [f"{trophy} <b>Top Referrers Leaderboard</b>", ""]
    if not entries:
        lines.append(
            "<blockquote>No referrals recorded yet. Be the first on the board with "
            "<code>/refer</code>!</blockquote>"
        )
    else:
        medals = {1: "🥇", 2: "🥈", 3: "🥉"}
        lines.append("<blockquote>")
        for item in entries[:10]:
            prefix = medals.get(item.rank, f"<b>{item.rank}.</b>")
            if item.username:
                name_label = f"@{escape(item.username)}"
            elif item.first_name:
                name_label = escape(item.first_name[:32])
            else:
                name_label = f"User <code>{item.user_id}</code>"
            lines.append(
                f"{prefix} {name_label} — <b>{item.referral_count}</b> refs "
                f"(<code>{item.star_balance} ⭐</code>)"
            )
        lines.append("</blockquote>")

    if user_summary is not None:
        rank_txt = f"#{user_summary.rank}" if user_summary.rank else "Unranked"
        lines.append(
            f"\n👤 <b>You:</b> <code>{rank_txt}</code> · "
            f"<b>{user_summary.referral_count}</b> refs · <b>{user_summary.star_balance} ⭐</b>"
        )
    return "\n".join(lines)


def build_claim_card(
    *,
    user_id: int,
    star_balance: int,
    min_claim: int = MIN_STAR_WITHDRAWAL,
    admin_label: str | None = None,
) -> str:
    """Render payout claim instructions when user balance meets minimum threshold."""
    contact_hint = (
        f"Message <b>{escape(admin_label)}</b>" if admin_label else "Message the bot administrator"
    )
    return (
        "🎁 <b>Claim Telegram Stars</b>\n\n"
        "<blockquote>"
        f"• <b>User ID:</b> <code>{user_id}</code>\n"
        f"• <b>Available Balance:</b> <b>{star_balance} Stars</b> "
        f"(min claim <code>{min_claim} Stars</code>)\n"
        f"• {contact_hint} using the button below and share your User ID "
        "to receive your Telegram Stars gift."
        "</blockquote>"
    )
