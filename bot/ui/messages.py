"""Telegram UI message templates (HTML formatted, compact, dark-mode friendly)."""

from html import escape

from bot.services.job_facade import JobStatusSnapshot
from core.contracts.media import DiscoveryResult, MediaItem


def format_duration(seconds: int | None) -> str:
    """Format seconds into MM:SS or HH:MM:SS."""
    if seconds is None or seconds < 0:
        return "--:--"
    mins, secs = divmod(seconds, 60)
    hours, mins = divmod(mins, 60)
    if hours > 0:
        return f"{hours}:{mins:02d}:{secs:02d}"
    return f"{mins:02d}:{secs:02d}"


def build_start_message(first_name: str | None) -> str:
    """Return the /start welcome card formatted in crisp Telegram HTML."""
    safe_name = escape(first_name) if first_name else "there"
    return (
        f"✨ <b>Media Saveo Bot</b>\n"
        f"Welcome, <b>{safe_name}</b>.\n\n"
        "<blockquote>"
        "Paste any public video, audio, or photo link to inspect formats "
        "and receive it directly in Telegram (up to <code>2 GB</code>)."
        "</blockquote>\n\n"
        "<b>Commands</b>\n"
        "• <code>/dl &lt;url&gt;</code> — Download video or album\n"
        "• <code>/audio &lt;url&gt;</code> — Quick MP3 extraction\n"
        "• <code>/status</code> · <code>/cancel</code> · <code>/help</code>"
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
