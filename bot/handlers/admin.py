"""Owner-only Telegram Admin Control Center (ADM-01..05, telemetry, RBAC hardening)."""

import asyncio
import contextlib
import inspect
import secrets
import tempfile
from datetime import UTC, datetime
from html import escape
from pathlib import Path
from typing import Any

from aiogram import Bot, F, Router
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from aiogram.filters import Command
from aiogram.types import (
    CallbackQuery,
    FSInputFile,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)
from redis.asyncio import Redis

from bot.middlewares.auth_admin import AdminOnlyFilter, is_admin_user
from bot.middlewares.maintenance import is_bot_paused, set_bot_paused
from bot.services.groups_export import build_groups_excel_workbook
from bot.services.system_telemetry import (
    ProxyHealthSnapshot,
    SystemTelemetrySnapshot,
    collect_system_telemetry,
)
from bot.services.telegram_retry import send_with_flood_guard
from core.config import Settings
from core.logging import get_logger
from core.providers.compatibility_registry import CompatibilityRegistry, ProviderStatus
from core.queue.circuit_breaker import ProviderCircuitBreaker
from core.queue.job_queue import sync_provider_disabled_state
from core.security.cookies import validate_netscape_cookies_file
from core.security.redactor import redact_sensitive_text
from database.backup import (
    DatabaseBackupError,
    create_postgres_backup,
    resolve_backup_chat_id,
    send_backup_document,
)
from database.repositories.admin_repo import AdminRepository
from database.repositories.referral_repo import (
    MIN_STAR_WITHDRAWAL,
    ReferralRepository,
    StarDeductionError,
)
from database.repositories.user_repo import UserRepository

logger = get_logger("bot.admin")

router = Router(name="admin")
privileged_router = Router(name="admin_privileged")
privileged_router.message.filter(AdminOnlyFilter())
privileged_router.callback_query.filter(AdminOnlyFilter())

unauthorized_router = Router(name="admin_unauthorized")

_ADMIN_COMMAND_NAMES = (
    "admin",
    "stats",
    "broadcast",
    "jobs",
    "limits",
    "pause",
    "resume",
    "provider_status",
    "disable_provider",
    "enable_provider",
    "cookies_status",
    "deductstars",
    "referrals",
    "backupdb",
)

# In-memory fallback for pending broadcast drafts when Redis is unavailable (e.g., unit tests).
_PENDING_BROADCASTS: dict[str, tuple[int, str]] = {}


def _format_uptime(seconds: float | None) -> str:
    if seconds is None:
        return "n/a"
    total = max(0, int(seconds))
    days, rem = divmod(total, 86_400)
    hours, rem = divmod(rem, 3600)
    mins, secs = divmod(rem, 60)
    if days > 0:
        return f"{days}d {hours}h {mins}m"
    if hours > 0:
        return f"{hours}h {mins}m"
    if mins > 0:
        return f"{mins}m {secs}s"
    return f"{secs}s"


def _format_proxy_badge(snap: ProxyHealthSnapshot) -> str:
    if not snap.configured:
        return "<code>Direct</code>"
    if snap.healthy:
        ms_str = f" ({snap.latency_ms}ms)" if snap.latency_ms is not None else ""
        return f"✅ <code>{escape(snap.endpoint_label)}</code>{ms_str}"
    return f"🔴 <code>{escape(snap.endpoint_label)}</code> ({escape(snap.detail)})"


def _admin_menu_keyboard(paused: bool) -> InlineKeyboardMarkup:
    toggle_label = "▶️ Resume Intake" if paused else "⏸ Pause Intake"
    toggle_cb = "adm:resume" if paused else "adm:pause"
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="🔄 Refresh", callback_data="adm:stats"),
                InlineKeyboardButton(text=toggle_label, callback_data=toggle_cb),
            ],
            [
                InlineKeyboardButton(text="🩺 System Health", callback_data="adm:health"),
                InlineKeyboardButton(text="🏘 Groups & DAU", callback_data="adm:groups"),
            ],
            [
                InlineKeyboardButton(text="🌐 Providers", callback_data="adm:providers"),
                InlineKeyboardButton(text="🍪 Cookies Health", callback_data="adm:cookies"),
            ],
            [
                InlineKeyboardButton(text="⭐ Referrals & Stars", callback_data="adm:referrals"),
                InlineKeyboardButton(text="💾 Backup DB Now", callback_data="adm:backupdb"),
            ],
        ]
    )


def _groups_menu_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="📊 Export Groups (Excel)",
                    callback_data="adm:groups_export",
                )
            ],
            [
                InlineKeyboardButton(text="🔄 Refresh", callback_data="adm:groups"),
                InlineKeyboardButton(text="<< Control Center", callback_data="adm:stats"),
            ],
        ]
    )


async def _gather_merged_stats(
    admin_repo: AdminRepository | None,
    *,
    bot: Bot | None = None,
    redis_client: Redis | None = None,
    settings: Settings | None = None,
    bot_started_at: float | None = None,
) -> tuple[dict[str, int], SystemTelemetrySnapshot]:
    stats: dict[str, int] = (
        dict(await admin_repo.get_stats_24h())
        if admin_repo is not None
        else {
            "total_users": 0,
            "dau_24h": 0,
            "total_groups": 0,
            "daily_active_groups": 0,
            "group_downloads_total": 0,
            "group_interactions_total": 0,
            "total_jobs_24h": 0,
            "completed_jobs_24h": 0,
            "cache_hits_24h": 0,
            "failed_jobs_24h": 0,
            "active_jobs": 0,
            "cached_entries": 0,
        }
    )
    telemetry = await collect_system_telemetry(
        bot=bot,
        redis_client=redis_client,
        settings=settings,
        bot_started_at=bot_started_at,
    )
    daily = telemetry.daily_metrics
    stats["dau_24h"] = max(stats.get("dau_24h", 0), int(daily.get("dau") or 0))
    stats["daily_active_groups"] = max(
        stats.get("daily_active_groups", 0),
        int(daily.get("daily_active_groups") or 0),
    )
    daily_ok = int(daily.get("downloads_ok") or 0)
    daily_fail = int(daily.get("downloads_fail") or 0)
    stats["completed_jobs_24h"] = max(stats.get("completed_jobs_24h", 0), daily_ok)
    stats["failed_jobs_24h"] = max(stats.get("failed_jobs_24h", 0), daily_fail)
    stats["cache_hits_24h"] = max(stats.get("cache_hits_24h", 0), int(daily.get("cache_hits") or 0))
    stats["total_jobs_24h"] = max(
        stats.get("total_jobs_24h", 0),
        stats["completed_jobs_24h"] + stats["failed_jobs_24h"],
    )
    stats["group_downloads_today"] = int(daily.get("group_downloads") or 0)
    stats["group_downloads_total"] = max(
        stats.get("group_downloads_total", 0),
        stats["group_downloads_today"],
    )
    return stats, telemetry


async def _render_stats_card(
    admin_repo: AdminRepository | None,
    redis_client: Redis | None,
    compat_registry: CompatibilityRegistry | None,
    *,
    bot: Bot | None = None,
    settings: Settings | None = None,
    bot_started_at: float | None = None,
) -> str:
    paused = await is_bot_paused(redis_client)
    state_label = "PAUSED" if paused else "ACTIVE"
    stats, telemetry = await _gather_merged_stats(
        admin_repo,
        bot=bot,
        redis_client=redis_client,
        settings=settings,
        bot_started_at=bot_started_at,
    )
    reg_count = len(compat_registry.entries) if compat_registry is not None else 0

    done = stats.get("completed_jobs_24h", 0)
    failed = stats.get("failed_jobs_24h", 0)
    finished = done + failed
    success_rate = f"{(done / finished * 100.0):.1f}%" if finished > 0 else "n/a"

    ping_str = f"{telemetry.bot_ping_ms}ms" if telemetry.bot_ping_ms is not None else "n/a"
    redis_str = f"{telemetry.redis_ping_ms}ms" if telemetry.redis_ping_ms is not None else "n/a"
    speed_raw = telemetry.daily_metrics.get("recent_speed_mbps")
    speed_str = f"{speed_raw:.1f} Mbps" if isinstance(speed_raw, (int, float)) else "idle"

    if telemetry.disk is not None:
        disk_str = (
            f"{telemetry.disk.free_gb:.1f} GB free "
            f"({telemetry.disk.used_pct:.0f}% used · tmp {telemetry.disk.temp_used_mb:.1f} MB)"
        )
    else:
        disk_str = "n/a"

    lines = [
        f"🛡 <b>Media Saveo Control Center</b> · <code>{state_label}</code>",
        f"⏱ Uptime: <code>{_format_uptime(telemetry.uptime_seconds)}</code> · "
        f"Ping: <code>{ping_str}</code> · Redis: <code>{redis_str}</code>",
        "",
        "<b>Audience &amp; Groups</b>",
        "<blockquote>"
        f"• Users: <b>{stats.get('total_users', 0)}</b> · "
        f"DAU (24h): <b>{stats.get('dau_24h', 0)}</b>\n"
        f"• Groups: <b>{stats.get('total_groups', 0)}</b> · "
        f"Active (24h): <b>{stats.get('daily_active_groups', 0)}</b>\n"
        f"• Group Downloads: <b>{stats.get('group_downloads_total', 0)}</b> "
        f"(Today: <b>{stats.get('group_downloads_today', 0)}</b>)"
        "</blockquote>",
        "",
        "<b>Daily Downloads &amp; Pipeline</b>",
        "<blockquote>"
        f"• Jobs (24h): <b>{stats['total_jobs_24h']}</b> · "
        f"Done: <b>{done}</b> · Failed: <b>{failed}</b> (<code>{success_rate}</code>)\n"
        f"• Cache Hits: <b>{stats['cache_hits_24h']}</b> · "
        f"Active: <b>{stats['active_jobs']}</b> · "
        f"Registry: <b>{reg_count}</b>"
        "</blockquote>",
        "",
        "<b>Live System &amp; Proxies</b>",
        "<blockquote>"
        f"• Speed: <code>{speed_str}</code>\n"
        f"• Disk: <code>{escape(disk_str)}</code>\n"
        f"• YT Proxy: {_format_proxy_badge(telemetry.youtube_proxy)}\n"
        f"• TeraBox Proxy: {_format_proxy_badge(telemetry.terabox_proxy)}"
        "</blockquote>",
    ]
    if admin_repo is not None:
        maybe_errors = admin_repo.list_recent_errors(limit=3)
        recent_errors = await maybe_errors if inspect.isawaitable(maybe_errors) else []
        if recent_errors:
            err_codes = ", ".join(escape(e.error_code or "FAILED") for e in recent_errors)
            lines.append(f"\n⚠️ Recent errors: <code>{err_codes}</code>")
    return "\n".join(lines)


async def _render_health_card(
    *,
    bot: Bot | None,
    redis_client: Redis | None,
    settings: Settings | None,
    bot_started_at: float | None,
) -> str:
    telemetry = await collect_system_telemetry(
        bot=bot,
        redis_client=redis_client,
        settings=settings,
        bot_started_at=bot_started_at,
    )
    cookies_health = validate_netscape_cookies_file(
        settings.operator_cookies_path if settings else None
    )
    has_tb_cookie = bool(settings and settings.operator_terabox_cookie)
    has_po_token = bool(settings and settings.operator_po_token)
    ping_str = f"{telemetry.bot_ping_ms} ms" if telemetry.bot_ping_ms is not None else "n/a"
    redis_str = f"{telemetry.redis_ping_ms} ms" if telemetry.redis_ping_ms is not None else "n/a"
    speed_raw = telemetry.daily_metrics.get("recent_speed_mbps")
    speed_str = (
        f"{speed_raw:.2f} Mbps" if isinstance(speed_raw, (int, float)) else "No recent sample"
    )

    disk = telemetry.disk
    disk_lines = (
        f"• Disk Used: <code>{disk.used_gb:.2f} / {disk.total_gb:.2f} GB</code> "
        f"({disk.used_pct:.1f}%)\n"
        f"• Disk Free: <code>{disk.free_gb:.2f} GB</code>\n"
        f"• Temp Workspaces: <code>{disk.temp_used_mb:.2f} MB</code>"
        if disk is not None
        else "• Disk Telemetry: <code>unavailable</code>"
    )

    return (
        "🩺 <b>System &amp; Network Health</b>\n\n"
        "<blockquote>"
        f"• Bot API Ping: <code>{ping_str}</code>\n"
        f"• Redis Ping: <code>{redis_str}</code>\n"
        f"• Uptime: <code>{_format_uptime(telemetry.uptime_seconds)}</code>\n"
        f"• Recent Download Speed: <code>{speed_str}</code>\n"
        f"{disk_lines}"
        "</blockquote>\n\n"
        "<b>Proxies &amp; Credentials (Redacted)</b>\n"
        "<blockquote>"
        f"• YouTube Proxy: {_format_proxy_badge(telemetry.youtube_proxy)}\n"
        f"• TeraBox Proxy: {_format_proxy_badge(telemetry.terabox_proxy)}\n"
        f"• YT Cookies: <code>{escape(cookies_health.status.upper())}</code> · "
        f"PO Token: <b>{'Set' if has_po_token else 'No'}</b>\n"
        f"• TeraBox Cookie: <b>{'Configured' if has_tb_cookie else 'Unset'}</b>"
        "</blockquote>"
    )


async def _render_groups_card(
    admin_repo: AdminRepository | None,
    *,
    redis_client: Redis | None,
    settings: Settings | None,
    bot_started_at: float | None,
) -> str:
    stats, _ = await _gather_merged_stats(
        admin_repo,
        redis_client=redis_client,
        settings=settings,
        bot_started_at=bot_started_at,
    )
    lines = [
        "🏘 <b>Group &amp; Audience Analytics</b>\n",
        "<blockquote>"
        f"• Total Active Groups: <b>{stats.get('total_groups', 0)}</b>\n"
        f"• Daily Active Groups (24h): <b>{stats.get('daily_active_groups', 0)}</b>\n"
        f"• Group Interactions: <b>{stats.get('group_interactions_total', 0)}</b>\n"
        f"• Group Downloads (Total): <b>{stats.get('group_downloads_total', 0)}</b>\n"
        f"• Group Downloads (Today): <b>{stats.get('group_downloads_today', 0)}</b>\n"
        f"• Total Users: <b>{stats.get('total_users', 0)}</b> · "
        f"DAU (24h): <b>{stats.get('dau_24h', 0)}</b>"
        "</blockquote>",
    ]
    if admin_repo is not None:
        list_groups_fn = getattr(admin_repo, "list_top_groups", None)
        if callable(list_groups_fn):
            res = list_groups_fn(limit=4)
            top_groups = list(await res) if inspect.isawaitable(res) else []
            if top_groups:
                lines.append("\n<b>Top 4 Active Groups</b>\n<blockquote>")
                for grp in top_groups[:4]:
                    title = escape(
                        str(getattr(grp, "title", None) or getattr(grp, "telegram_chat_id", ""))
                    )
                    dls = int(getattr(grp, "total_downloads", 0) or 0)
                    hits = int(getattr(grp, "total_interactions", 0) or 0)
                    lines.append(
                        f"• <b>{title[:36]}</b> — <code>{dls}</code> dl / <code>{hits}</code> uses"
                    )
                lines.append("</blockquote>")
    return "\n".join(lines)


def _render_providers_card(
    compat_registry: CompatibilityRegistry | None,
    circuit_breaker: ProviderCircuitBreaker | None,
) -> str:
    reg_total = len(compat_registry.entries) if compat_registry is not None else 0
    snap = circuit_breaker.snapshot() if circuit_breaker is not None else {}
    lines = [f"🌐 <b>Provider Health</b> · <b>{reg_total}</b> registered"]
    if not snap:
        lines.append("✅ All providers <b>CLOSED</b> (0 tripped)")
    else:
        for pid, info in list(snap.items())[:10]:
            state = escape(str(info["state"]).upper())
            fails = info["failures"]
            lines.append(f"• <code>{escape(pid)}</code> · <b>{state}</b> (failures: {fails})")
    return "\n".join(lines)


async def _render_referrals_card(referral_repo: ReferralRepository | None) -> str:
    if referral_repo is None:
        return (
            "⭐ <b>Referrals &amp; Stars</b>\n"
            "<blockquote>Referral repository unavailable.</blockquote>"
        )
    overview = await referral_repo.get_referral_overview()
    top = await referral_repo.list_top_referrers(limit=5)
    recent_tx = await referral_repo.list_recent_transactions(limit=5)
    lines = [
        "⭐ <b>Referrals &amp; Star Payouts</b>\n",
        "<blockquote>"
        f"• Total Referrals: <b>{overview.get('total_referrals', 0)}</b>\n"
        f"• Stars Issued: <b>{overview.get('total_stars_issued', 0)} ⭐</b> · "
        f"Paid Out: <b>{overview.get('total_stars_redeemed', 0)} ⭐</b>\n"
        f"• Outstanding Balance: <b>{overview.get('outstanding_stars', 0)} ⭐</b>\n"
        f"• Claim Eligible (&gt;={MIN_STAR_WITHDRAWAL} ⭐): "
        f"<b>{overview.get('eligible_claimants', 0)}</b>"
        "</blockquote>",
    ]
    if top:
        lines.append("\n<b>Top Referrers</b>\n<blockquote>")
        for row in top:
            who = (
                f"@{escape(row.username)}"
                if row.username
                else escape(row.first_name or f"User {row.user_id}")
            )
            lines.append(
                f"• <b>#{row.rank}</b> {who} (<code>{row.user_id}</code>) — "
                f"<b>{row.referral_count}</b> refs · <code>{row.star_balance} ⭐</code>"
            )
        lines.append("</blockquote>")
    if recent_tx:
        lines.append("\n<b>Recent Star Ledger</b>\n<blockquote>")
        for tx in recent_tx:
            sign = "+" if tx.amount > 0 else ""
            lines.append(
                f"• <code>{tx.user_id}</code>: <b>{sign}{tx.amount} ⭐</b> "
                f"(<code>{escape(tx.tx_type)}</code>)"
            )
        lines.append("</blockquote>")
    lines.append(
        "\n🛠 Deduct payout: <code>/deductstars &lt;user_id&gt; &lt;amount&gt; [note]</code>"
    )
    return "\n".join(lines)


@privileged_router.message(Command("admin", "stats"))
async def handle_admin_stats(
    message: Message,
    admin_repo: AdminRepository | None = None,
    redis_client: Redis | None = None,
    compat_registry: CompatibilityRegistry | None = None,
    settings: Settings | None = None,
    bot_started_at: float | None = None,
    admin_user_ids: list[int] | None = None,
) -> None:
    """Display operator stats card and control buttons."""
    uid = message.from_user.id if message.from_user else None
    if admin_user_ids is not None and not is_admin_user(uid, admin_user_ids):
        logger.warning("unauthorized_admin_attempt", user_id=uid, command="/stats")
        return

    paused = await is_bot_paused(redis_client)
    card = await _render_stats_card(
        admin_repo,
        redis_client,
        compat_registry,
        bot=getattr(message, "bot", None),
        settings=settings,
        bot_started_at=bot_started_at,
    )
    if admin_repo is not None and message.from_user is not None:
        await admin_repo.record_audit_log(
            admin_user_id=message.from_user.id,
            command="/stats",
        )
    await message.answer(card, reply_markup=_admin_menu_keyboard(paused))


@privileged_router.message(Command("broadcast"))
async def handle_admin_broadcast(
    message: Message,
    user_repo: UserRepository | None = None,
    redis_client: Redis | None = None,
    admin_user_ids: list[int] | None = None,
) -> None:
    """Stage a safe admin broadcast requiring explicit confirmation before sending."""
    uid = message.from_user.id if message.from_user else None
    if admin_user_ids is not None and not is_admin_user(uid, admin_user_ids):
        logger.warning("unauthorized_admin_attempt", user_id=uid, command="/broadcast")
        return

    raw = (message.text or "").strip()
    parts = raw.split(maxsplit=1)
    if len(parts) < 2 or not parts[1].strip():
        await message.answer(
            "📣 <b>Broadcast</b>\n⚠️ Usage: <code>/broadcast &lt;message text&gt;</code>"
        )
        return

    body = parts[1].strip()
    admin_id = message.from_user.id if message.from_user else 0
    token = secrets.token_urlsafe(6)
    recipient_count = await user_repo.count_users() if user_repo is not None else 0

    if redis_client is not None:
        await redis_client.set(f"adm:bc:{token}", f"{admin_id}:{body}", ex=600)
    else:
        _PENDING_BROADCASTS[token] = (admin_id, body)

    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="✅ Confirm Broadcast",
                    callback_data=f"adm:bc_ok:{token}",
                ),
                InlineKeyboardButton(
                    text="❌ Cancel",
                    callback_data=f"adm:bc_no:{token}",
                ),
            ]
        ]
    )
    await message.answer(
        f"📣 <b>Confirm Broadcast</b> · <b>{recipient_count}</b> recipients\n"
        f"👤 Admin: <code>{admin_id}</code>\n"
        f"<blockquote>{escape(body[:500])}</blockquote>",
        reply_markup=kb,
    )


async def execute_throttled_broadcast(
    *,
    bot: Bot,
    user_ids: list[int],
    text: str,
    batch_delay_seconds: float = 0.05,
) -> tuple[int, int, int]:
    """Send broadcast text with rate-limit delay, returning (sent, blocked_skipped, failed)."""
    sent = 0
    blocked_skipped = 0
    failed = 0
    safe_payload = f"📢 <b>Announcement</b>\n\n{escape(text)}"

    for uid in user_ids:
        try:
            await bot.send_message(chat_id=uid, text=safe_payload)
            sent += 1
        except TelegramRetryAfter as exc:
            await asyncio.sleep(float(exc.retry_after) + 0.5)
            try:
                await bot.send_message(chat_id=uid, text=safe_payload)
                sent += 1
            except (TelegramForbiddenError, TelegramBadRequest):
                blocked_skipped += 1
            except Exception:
                failed += 1
        except (TelegramForbiddenError, TelegramBadRequest):
            blocked_skipped += 1
        except Exception:
            failed += 1

        if batch_delay_seconds > 0:
            await asyncio.sleep(batch_delay_seconds)

    return sent, blocked_skipped, failed


@privileged_router.message(Command("jobs"))
async def handle_admin_jobs(
    message: Message,
    admin_repo: AdminRepository | None = None,
) -> None:
    """List active jobs across all users."""
    if admin_repo is None:
        await message.answer("⚙️ <b>Active Jobs: 0</b>")
        return
    jobs = await admin_repo.list_active_jobs(limit=10)
    if not jobs:
        await message.answer("⚙️ <b>Active Jobs: 0</b>\nNo jobs currently running")
        return
    lines = [f"⚙️ <b>Active Jobs: {len(jobs)}</b>"]
    for job in jobs:
        lines.append(
            f"• <code>{str(job.id)[:8]}</code> · "
            f"user <code>{job.user_id}</code> · {escape(job.status)}"
        )
    await message.answer("\n".join(lines))


@privileged_router.message(Command("limits"))
async def handle_admin_limits(message: Message, settings: Settings | None = None) -> None:
    """Show configured concurrency and size limits."""
    if settings is None:
        await message.answer("🛡 <b>Limits</b>\nSettings unavailable")
        return
    await message.answer(
        "🛡 <b>Runtime Limits</b>\n"
        f"⚙️ Concurrent / user: <b>{settings.max_concurrent_jobs_per_user}</b>\n"
        f"⏱ Rate limit: <b>{settings.user_rate_limit_requests}</b> / "
        f"{settings.user_rate_limit_window_seconds}s\n"
        f"📦 Max file size: <code>{settings.max_file_size_bytes}</code> bytes"
    )


@privileged_router.message(Command("pause"))
async def handle_admin_pause(
    message: Message,
    redis_client: Redis | None = None,
    admin_repo: AdminRepository | None = None,
) -> None:
    """Pause new job intake."""
    await set_bot_paused(redis_client, True)
    uid = message.from_user.id if message.from_user else 0
    if admin_repo is not None and uid:
        await admin_repo.record_audit_log(admin_user_id=uid, command="/pause")
    await message.answer(f"⏸ <b>Intake Paused</b>\n🛑 <b>PAUSED</b> · Admin <code>{uid}</code>")


@privileged_router.message(Command("resume"))
async def handle_admin_resume(
    message: Message,
    redis_client: Redis | None = None,
    admin_repo: AdminRepository | None = None,
) -> None:
    """Resume new job intake."""
    await set_bot_paused(redis_client, False)
    uid = message.from_user.id if message.from_user else 0
    if admin_repo is not None and uid:
        await admin_repo.record_audit_log(admin_user_id=uid, command="/resume")
    await message.answer(f"▶️ <b>Intake Resumed</b>\n✅ <b>ACTIVE</b> · Admin <code>{uid}</code>")


@privileged_router.message(Command("provider_status"))
async def handle_provider_status(
    message: Message,
    circuit_breaker: ProviderCircuitBreaker | None = None,
    compat_registry: CompatibilityRegistry | None = None,
) -> None:
    """Inspect circuit-breaker states and registry size."""
    await message.answer(_render_providers_card(compat_registry, circuit_breaker))


@privileged_router.message(Command("disable_provider", "enable_provider"))
async def handle_toggle_provider(
    message: Message,
    compat_registry: CompatibilityRegistry | None = None,
    circuit_breaker: ProviderCircuitBreaker | None = None,
    admin_repo: AdminRepository | None = None,
    redis_client: Redis | None = None,
) -> None:
    """Enable or disable a provider_id in the registry and reset circuit breaker."""
    text = (message.text or "").strip()
    parts = text.split(maxsplit=1)
    is_disable = parts[0].lower().startswith("/disable_provider")
    if len(parts) < 2 or not parts[1].strip():
        await message.answer("⚠️ Usage: <code>/disable_provider &lt;provider_id&gt;</code>")
        return

    provider_id = parts[1].strip().lower()
    target_status: ProviderStatus = "disabled" if is_disable else "verified"
    updated = (
        compat_registry.set_status(provider_id, target_status)
        if compat_registry is not None
        else False
    )
    builtin_adapters = {"terabox", "ytdlp", "gallery_dl", "direct_media"}
    if not updated and provider_id not in builtin_adapters:
        await message.answer(f"⚠️ Provider <code>{escape(provider_id)}</code> not found")
        return

    await sync_provider_disabled_state(redis_client, provider_id, disabled=is_disable)
    if not is_disable and circuit_breaker is not None:
        circuit_breaker.reset(provider_id)

    uid = message.from_user.id if message.from_user else 0
    if admin_repo is not None:
        await admin_repo.set_provider_status(provider_id=provider_id, status=target_status)
        if uid:
            await admin_repo.record_audit_log(
                admin_user_id=uid,
                command=parts[0],
                payload={"provider_id": provider_id, "status": target_status},
            )

    badge = "🛑 <b>DISABLED</b>" if is_disable else "✅ <b>VERIFIED</b>"
    await message.answer(
        f"🌐 <b>Provider Updated:</b> <code>{escape(provider_id)}</code>\n"
        f"{badge} · Admin <code>{uid}</code>"
    )


@privileged_router.message(Command("cookies_status"))
async def handle_cookies_status(
    message: Message,
    settings: Settings | None = None,
    admin_repo: AdminRepository | None = None,
) -> None:
    """Report operator-managed cookies.txt health without exposing cookie values."""
    cookies_path = settings.operator_cookies_path if settings else None
    health = validate_netscape_cookies_file(cookies_path)
    uid = message.from_user.id if message.from_user else 0
    if admin_repo is not None and uid:
        await admin_repo.record_audit_log(admin_user_id=uid, command="/cookies_status")

    icon = "✅" if health.is_valid else "⚠️"
    await message.answer(
        f"🍪 <b>Operator Cookies:</b> {icon} <b>{escape(health.status.upper())}</b>\n"
        f"🧾 {escape(health.detail)}\n"
        f"🔒 Configured: <b>{'Yes' if health.configured else 'No'}</b>"
    )


@privileged_router.message(Command("referrals"))
async def handle_admin_referrals(
    message: Message,
    referral_repo: ReferralRepository | None = None,
    admin_repo: AdminRepository | None = None,
    admin_user_ids: list[int] | None = None,
) -> None:
    """Display aggregate referral metrics, eligible claimants, and top referrers."""
    uid = message.from_user.id if message.from_user else None
    if admin_user_ids is not None and not is_admin_user(uid, admin_user_ids):
        logger.warning("unauthorized_admin_attempt", user_id=uid, command="/referrals")
        return
    card = await _render_referrals_card(referral_repo)
    if admin_repo is not None and uid:
        await admin_repo.record_audit_log(admin_user_id=uid, command="/referrals")
    await message.answer(card)


async def _run_and_send_admin_backup(
    *,
    target_message: Message,
    bot: Bot | None,
    uid: int,
    command_label: str,
    settings: Settings | None,
    admin_repo: AdminRepository | None,
) -> None:
    """Create an async pg_dump backup, prune old dumps, and deliver .sql.gz via Telegram."""
    if settings is None:
        await target_message.answer("⚠️ Backup failed: application settings are unavailable.")
        return

    try:
        artifact = await create_postgres_backup(
            database_url=settings.database_url,
            backup_dir=settings.backup_dir,
        )
    except DatabaseBackupError as exc:
        logger.warning("admin_db_backup_failed", user_id=uid, detail=str(exc))
        await target_message.answer(
            "⚠️ <b>Database Backup Failed</b>\n"
            f"<blockquote>{escape(redact_sensitive_text(str(exc)))}</blockquote>"
        )
        return
    except Exception as exc:
        logger.exception("admin_db_backup_unexpected_error", user_id=uid)
        await target_message.answer(
            "⚠️ <b>Database Backup Failed</b>\n"
            f"<blockquote>{escape(redact_sensitive_text(str(exc)))}</blockquote>"
        )
        return

    if admin_repo is not None and uid:
        await admin_repo.record_audit_log(
            admin_user_id=uid,
            command=command_label,
            payload={
                "file": artifact.file_path.name,
                "size_bytes": artifact.size_bytes,
                "pruned_count": artifact.pruned_count,
            },
        )

    dest_chat_id = resolve_backup_chat_id(settings, requesting_chat_id=target_message.chat.id)
    sent_remotely = False
    if bot is not None and dest_chat_id is not None:
        await send_backup_document(
            bot=bot,
            chat_id=dest_chat_id,
            artifact=artifact,
            trigger_label="Manual Admin",
        )
        sent_remotely = dest_chat_id != target_message.chat.id
    elif dest_chat_id == target_message.chat.id:
        doc = FSInputFile(artifact.file_path, filename=artifact.file_path.name)
        await target_message.answer_document(
            document=doc,
            caption=(
                "💾 <b>PostgreSQL Database Backup</b> (<code>Manual Admin</code>)\n"
                f"• File: <code>{escape(artifact.file_path.name)}</code>"
            ),
        )

    if sent_remotely:
        await target_message.answer(
            "💾 <b>Database Backup Complete</b>\n"
            "<blockquote>"
            f"• <b>File:</b> <code>{escape(artifact.file_path.name)}</code>\n"
            f"• <b>Saved in:</b> <code>{escape(str(settings.backup_dir))}</code>\n"
            f"• <b>Sent to Chat:</b> <code>{dest_chat_id}</code>"
            "</blockquote>"
        )


@privileged_router.message(Command("backupdb"))
async def handle_admin_backup_db(
    message: Message,
    settings: Settings | None = None,
    admin_repo: AdminRepository | None = None,
    admin_user_ids: list[int] | None = None,
) -> None:
    """Create and send an on-demand compressed PostgreSQL backup to the admin or BACKUP_CHAT_ID."""
    uid = message.from_user.id if message.from_user else None
    if admin_user_ids is not None and not is_admin_user(uid, admin_user_ids):
        logger.warning("unauthorized_admin_attempt", user_id=uid, command="/backupdb")
        return
    wait_notice = await message.answer("⏳ <b>Creating PostgreSQL database backup...</b>")
    await _run_and_send_admin_backup(
        target_message=message,
        bot=getattr(message, "bot", None),
        uid=uid or 0,
        command_label="/backupdb",
        settings=settings,
        admin_repo=admin_repo,
    )
    if wait_notice is not None:
        with contextlib.suppress(TelegramBadRequest, TelegramRetryAfter, Exception):
            await wait_notice.delete()


@privileged_router.message(Command("deductstars"))
async def handle_admin_deduct_stars(
    message: Message,
    referral_repo: ReferralRepository | None = None,
    admin_repo: AdminRepository | None = None,
    admin_user_ids: list[int] | None = None,
) -> None:
    """Deduct a user's Star credit balance after sending a Telegram Stars payout."""
    uid = message.from_user.id if message.from_user else None
    if admin_user_ids is not None and not is_admin_user(uid, admin_user_ids):
        logger.warning("unauthorized_admin_attempt", user_id=uid, command="/deductstars")
        return
    if uid is None:
        return
    if referral_repo is None:
        await message.answer("⚠️ Referral ledger is not initialized.")
        return

    parts = (message.text or "").strip().split(maxsplit=3)
    if len(parts) < 3:
        await message.answer(
            "⭐ <b>Deduct Stars Payout</b>\n"
            "⚠️ Usage: <code>/deductstars &lt;user_id&gt; &lt;amount&gt; [note]</code>"
        )
        return

    try:
        target_user_id = int(parts[1])
        amount = int(parts[2])
    except ValueError:
        await message.answer(
            "⚠️ Both <code>user_id</code> and <code>amount</code> must be integers."
        )
        return
    if amount <= 0:
        await message.answer("⚠️ Deduction <code>amount</code> must be greater than zero.")
        return

    note = parts[3].strip() if len(parts) > 3 else None
    chat_id = getattr(getattr(message, "chat", None), "id", 0) or 0
    msg_id = getattr(message, "message_id", None)
    idem_suffix = str(msg_id) if msg_id is not None else secrets.token_hex(4)
    idempotency_key = f"adm_deduct:{uid}:{chat_id}:{idem_suffix}"

    try:
        res = await referral_repo.deduct_stars(
            user_id=target_user_id,
            amount=amount,
            admin_id=uid,
            idempotency_key=idempotency_key,
            note=note,
        )
    except StarDeductionError as exc:
        await message.answer(
            f"⚠️ <b>Cannot Deduct Stars</b> (<code>{escape(exc.code)}</code>)\n"
            f"<blockquote>{escape(exc.detail)}</blockquote>"
        )
        return

    if admin_repo is not None:
        await admin_repo.record_audit_log(
            admin_user_id=uid,
            command="/deductstars",
            payload={
                "target_user_id": target_user_id,
                "amount": amount,
                "balance_before": res.balance_before,
                "balance_after": res.balance_after,
                "applied": res.applied,
                "tx_id": str(res.transaction_id) if res.transaction_id else None,
            },
        )

    status_badge = "✅ <b>DEDUCTED</b>" if res.applied else "🔁 <b>ALREADY PROCESSED</b>"
    tx_ref = str(res.transaction_id)[:8] if res.transaction_id else "n/a"
    await message.answer(
        f"⭐ <b>Star Payout Recorded</b> · {status_badge}\n"
        "<blockquote>"
        f"• <b>User ID:</b> <code>{target_user_id}</code>\n"
        f"• <b>Deducted:</b> <code>-{res.amount} ⭐</code>\n"
        f"• <b>Balance:</b> <code>{res.balance_before} ⭐</code> → "
        f"<b>{res.balance_after} ⭐</b>\n"
        f"• <b>Ledger Tx:</b> <code>{tx_ref}</code>"
        "</blockquote>"
    )

    bot_ref = getattr(message, "bot", None)
    if res.applied and bot_ref is not None:
        user_notice = (
            "🎁 <b>Star Reward Payout Processed!</b>\n\n"
            "<blockquote>"
            f"• <b>Amount Deducted:</b> <code>-{res.amount} ⭐</code>\n"
            f"• <b>Remaining Balance:</b> <b>{res.balance_after} ⭐</b>"
            "</blockquote>"
        )
        await send_with_flood_guard(
            lambda: bot_ref.send_message(chat_id=target_user_id, text=user_notice),
            scope="payout_notify",
            chat_id=target_user_id,
            max_wait_seconds=2.0,
            retry_once=False,
            suppress_errors=(TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter),
        )


@privileged_router.callback_query(F.data.startswith("adm:"))
async def handle_admin_callback(
    callback: CallbackQuery,
    admin_repo: AdminRepository | None = None,
    user_repo: UserRepository | None = None,
    referral_repo: ReferralRepository | None = None,
    redis_client: Redis | None = None,
    compat_registry: CompatibilityRegistry | None = None,
    circuit_breaker: ProviderCircuitBreaker | None = None,
    settings: Settings | None = None,
    bot_started_at: float | None = None,
    admin_user_ids: list[int] | None = None,
) -> None:
    """Handle inline admin control card and broadcast confirmation actions."""
    uid = callback.from_user.id if callback.from_user else 0
    if admin_user_ids is not None and not is_admin_user(uid, admin_user_ids):
        logger.warning(
            "unauthorized_admin_attempt",
            user_id=uid,
            callback_data=callback.data,
        )
        await callback.answer("⛔ Admin access required.", show_alert=True)
        return

    if not isinstance(callback.message, Message):
        await callback.answer()
        return

    action = (callback.data or "").split(":", 1)[1]

    if action.startswith("bc_no:"):
        tok = action.split(":", 1)[1]
        if redis_client is not None:
            await redis_client.delete(f"adm:bc:{tok}")
        else:
            _PENDING_BROADCASTS.pop(tok, None)
        with contextlib.suppress(TelegramBadRequest):
            await callback.message.edit_text(
                f"📣 <b>Broadcast Cancelled</b>\n🛑 <b>CANCELLED</b> · Admin <code>{uid}</code>"
            )
        await callback.answer("Cancelled")
        return

    if action.startswith("bc_ok:"):
        tok = action.split(":", 1)[1]
        draft_owner: int | None = None
        draft_text: str | None = None
        if redis_client is not None:
            raw_draft = await redis_client.get(f"adm:bc:{tok}")
            if raw_draft and ":" in raw_draft:
                owner_str, draft_text = raw_draft.split(":", 1)
                draft_owner = int(owner_str)
            await redis_client.delete(f"adm:bc:{tok}")
        else:
            item = _PENDING_BROADCASTS.pop(tok, None)
            if item is not None:
                draft_owner, draft_text = item

        if draft_text is None or draft_owner != uid:
            await callback.answer("Broadcast draft expired or unauthorized.", show_alert=True)
            return

        bot = callback.bot
        if bot is None:
            await callback.answer("Bot unavailable.", show_alert=True)
            return

        user_ids = await user_repo.list_broadcast_user_ids() if user_repo is not None else []
        with contextlib.suppress(TelegramBadRequest):
            await callback.message.edit_text(
                f"📣 <b>Broadcasting...</b> · <b>{len(user_ids)}</b> recipients"
            )

        sent, blocked_skipped, failed = await execute_throttled_broadcast(
            bot=bot,
            user_ids=user_ids,
            text=draft_text,
        )
        if admin_repo is not None:
            await admin_repo.record_audit_log(
                admin_user_id=uid,
                command="/broadcast",
                payload={
                    "recipients": len(user_ids),
                    "sent": sent,
                    "blocked_skipped": blocked_skipped,
                    "failed": failed,
                },
            )
        with contextlib.suppress(TelegramBadRequest):
            await callback.message.edit_text(
                f"📣 <b>Broadcast Complete</b>\n"
                f"✅ Sent: <b>{sent}</b> · 🚫 Blocked/Skipped: <b>{blocked_skipped}</b> · "
                f"⚠️ Failed: <b>{failed}</b>\n"
                f"🧾 <b>LOGGED</b> · Admin <code>{uid}</code>"
            )
        await callback.answer("Broadcast finished")
        return

    paused = await is_bot_paused(redis_client)
    bot_ref: Any = getattr(callback, "bot", None)

    if action == "pause":
        await set_bot_paused(redis_client, True)
        paused = True
        if admin_repo is not None:
            await admin_repo.record_audit_log(admin_user_id=uid, command="cb:pause")
    elif action == "resume":
        await set_bot_paused(redis_client, False)
        paused = False
        if admin_repo is not None:
            await admin_repo.record_audit_log(admin_user_id=uid, command="cb:resume")
    elif action == "cookies":
        health = validate_netscape_cookies_file(
            settings.operator_cookies_path if settings else None
        )
        await callback.answer(f"Cookies: {health.status} ({health.detail})", show_alert=True)
        return
    elif action == "health":
        if admin_repo is not None:
            await admin_repo.record_audit_log(admin_user_id=uid, command="cb:health")
        card = await _render_health_card(
            bot=bot_ref,
            redis_client=redis_client,
            settings=settings,
            bot_started_at=bot_started_at,
        )
        with contextlib.suppress(TelegramBadRequest):
            await callback.message.edit_text(card, reply_markup=_admin_menu_keyboard(paused))
        await callback.answer()
        return
    elif action == "groups":
        if admin_repo is not None:
            await admin_repo.record_audit_log(admin_user_id=uid, command="cb:groups")
        card = await _render_groups_card(
            admin_repo,
            redis_client=redis_client,
            settings=settings,
            bot_started_at=bot_started_at,
        )
        with contextlib.suppress(TelegramBadRequest):
            await callback.message.edit_text(card, reply_markup=_groups_menu_keyboard())
        await callback.answer()
        return
    elif action == "groups_export":
        if admin_repo is None:
            await callback.answer("Group database repository is unavailable.", show_alert=True)
            return
        list_all_fn = getattr(admin_repo, "list_all_groups", None)
        all_groups = list(await list_all_fn()) if callable(list_all_fn) else []
        await admin_repo.record_audit_log(
            admin_user_id=uid,
            command="cb:groups_export",
            payload={"group_count": len(all_groups)},
        )
        await callback.answer("Generating Excel export...")
        stamp = datetime.now(UTC).strftime("%Y%m%d_%H%M%S")
        with tempfile.TemporaryDirectory(prefix="ms_groups_") as tmp_dir:
            export_path = Path(tmp_dir) / f"mediasaveo_groups_{stamp}.xlsx"
            try:
                build_groups_excel_workbook(all_groups, export_path)
                doc = FSInputFile(export_path, filename=export_path.name)
                await callback.message.answer_document(
                    document=doc,
                    caption=(
                        f"📊 <b>Telegram Groups Export</b>\n"
                        f"• Total Groups: <b>{len(all_groups)}</b>\n"
                        f"• Generated: <code>{stamp} UTC</code>"
                    ),
                )
            finally:
                export_path.unlink(missing_ok=True)
        return
    elif action == "providers":
        if admin_repo is not None:
            await admin_repo.record_audit_log(admin_user_id=uid, command="cb:providers")
        card = _render_providers_card(compat_registry, circuit_breaker)
        with contextlib.suppress(TelegramBadRequest):
            await callback.message.edit_text(card, reply_markup=_admin_menu_keyboard(paused))
        await callback.answer()
        return
    elif action == "referrals":
        if admin_repo is not None:
            await admin_repo.record_audit_log(admin_user_id=uid, command="cb:referrals")
        card = await _render_referrals_card(referral_repo)
        with contextlib.suppress(TelegramBadRequest):
            await callback.message.edit_text(card, reply_markup=_admin_menu_keyboard(paused))
        await callback.answer()
        return
    elif action == "backupdb":
        await callback.answer("Creating PostgreSQL backup...")
        await _run_and_send_admin_backup(
            target_message=callback.message,
            bot=bot_ref,
            uid=uid,
            command_label="cb:backupdb",
            settings=settings,
            admin_repo=admin_repo,
        )
        return

    card = await _render_stats_card(
        admin_repo,
        redis_client,
        compat_registry,
        bot=bot_ref,
        settings=settings,
        bot_started_at=bot_started_at,
    )
    card += f"\n✅ <b>UPDATED</b> · Admin <code>{uid}</code>"
    with contextlib.suppress(TelegramBadRequest):
        await callback.message.edit_text(card, reply_markup=_admin_menu_keyboard(paused))
    await callback.answer()


@unauthorized_router.message(Command(*_ADMIN_COMMAND_NAMES))
async def handle_unauthorized_admin_command(message: Message) -> None:
    """Silently ignore and log unauthorized admin command attempts."""
    uid = message.from_user.id if message.from_user else None
    cid = getattr(message.chat, "id", None)
    cmd = (message.text or "").split(maxsplit=1)[0]
    logger.warning(
        "unauthorized_admin_attempt",
        user_id=uid,
        chat_id=cid,
        command=cmd,
    )


@unauthorized_router.callback_query(F.data.startswith("adm:"))
async def handle_unauthorized_admin_callback(callback: CallbackQuery) -> None:
    """Reject and log unauthorized admin inline panel callbacks."""
    uid = callback.from_user.id if callback.from_user else None
    cid = callback.message.chat.id if isinstance(callback.message, Message) else None
    logger.warning(
        "unauthorized_admin_attempt",
        user_id=uid,
        chat_id=cid,
        callback_data=callback.data,
    )
    with contextlib.suppress(TelegramBadRequest):
        await callback.answer("⛔ Admin access required.", show_alert=True)


router.include_router(privileged_router)
router.include_router(unauthorized_router)
