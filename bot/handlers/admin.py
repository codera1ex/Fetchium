"""Owner-only Telegram Admin Control Center (ADM-01..ADM-05, tg-operator-cards)."""

import asyncio
import contextlib
import inspect
import secrets
from html import escape

from aiogram import Bot, F, Router
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from aiogram.filters import Command
from aiogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message
from redis.asyncio import Redis

from bot.middlewares.auth_admin import AdminOnlyFilter
from bot.middlewares.maintenance import is_bot_paused, set_bot_paused
from core.config import Settings
from core.providers.compatibility_registry import CompatibilityRegistry, ProviderStatus
from core.queue.circuit_breaker import ProviderCircuitBreaker
from core.security.cookies import validate_netscape_cookies_file
from database.repositories.admin_repo import AdminRepository
from database.repositories.user_repo import UserRepository

router = Router(name="admin")
router.message.filter(AdminOnlyFilter())
router.callback_query.filter(AdminOnlyFilter())

# In-memory fallback for pending broadcast drafts when Redis is unavailable (e.g., unit tests).
_PENDING_BROADCASTS: dict[str, tuple[int, str]] = {}


def _admin_menu_keyboard(paused: bool) -> InlineKeyboardMarkup:
    toggle_label = "Resume Intake" if paused else "Pause Intake"
    toggle_cb = "adm:resume" if paused else "adm:pause"
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="Refresh Stats", callback_data="adm:stats"),
                InlineKeyboardButton(text=toggle_label, callback_data=toggle_cb),
            ],
            [
                InlineKeyboardButton(text="Providers", callback_data="adm:providers"),
                InlineKeyboardButton(text="Cookies Health", callback_data="adm:cookies"),
            ],
        ]
    )


async def _render_stats_card(
    admin_repo: AdminRepository | None,
    redis_client: Redis | None,
    compat_registry: CompatibilityRegistry | None,
) -> str:
    paused = await is_bot_paused(redis_client)
    state_label = "PAUSED" if paused else "ACTIVE"
    stats = (
        await admin_repo.get_stats_24h()
        if admin_repo is not None
        else {
            "total_users": 0,
            "total_jobs_24h": 0,
            "completed_jobs_24h": 0,
            "cache_hits_24h": 0,
            "failed_jobs_24h": 0,
            "active_jobs": 0,
            "cached_entries": 0,
        }
    )
    reg_count = len(compat_registry.entries) if compat_registry is not None else 0
    lines = [
        f"📊 <b>Media Saveo Control Center</b> · <code>{state_label}</code>",
        f"👥 Users: <b>{stats.get('total_users', 0)}</b> · Registry: <b>{reg_count}</b>",
        f"🧾 Jobs (24h): <b>{stats['total_jobs_24h']}</b> · "
        f"Done: <b>{stats.get('completed_jobs_24h', 0)}</b> · "
        f"Failed: <b>{stats['failed_jobs_24h']}</b>",
        f"⚡ Cache hits (24h): <b>{stats['cache_hits_24h']}</b> · "
        f"Stored: <b>{stats['cached_entries']}</b>",
        f"⚙️ Active jobs: <b>{stats['active_jobs']}</b>",
    ]
    if admin_repo is not None:
        maybe_errors = admin_repo.list_recent_errors(limit=3)
        recent_errors = await maybe_errors if inspect.isawaitable(maybe_errors) else []
        if recent_errors:
            err_codes = ", ".join(escape(e.error_code or "FAILED") for e in recent_errors)
            lines.append(f"⚠️ Recent errors: <code>{err_codes}</code>")
    return "\n".join(lines)


@router.message(Command("admin", "stats"))
async def handle_admin_stats(
    message: Message,
    admin_repo: AdminRepository | None = None,
    redis_client: Redis | None = None,
    compat_registry: CompatibilityRegistry | None = None,
) -> None:
    """Display operator stats card and control buttons."""
    paused = await is_bot_paused(redis_client)
    card = await _render_stats_card(admin_repo, redis_client, compat_registry)
    if admin_repo is not None and message.from_user is not None:
        await admin_repo.record_audit_log(
            admin_user_id=message.from_user.id,
            command="/stats",
        )
    await message.answer(card, reply_markup=_admin_menu_keyboard(paused))


@router.message(Command("broadcast"))
async def handle_admin_broadcast(
    message: Message,
    user_repo: UserRepository | None = None,
    redis_client: Redis | None = None,
) -> None:
    """Stage a safe admin broadcast requiring explicit confirmation before sending."""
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


@router.message(Command("jobs"))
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


@router.message(Command("limits"))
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


@router.message(Command("pause"))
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


@router.message(Command("resume"))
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


@router.message(Command("provider_status"))
async def handle_provider_status(
    message: Message,
    circuit_breaker: ProviderCircuitBreaker | None = None,
    compat_registry: CompatibilityRegistry | None = None,
) -> None:
    """Inspect circuit-breaker states and registry size."""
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
    await message.answer("\n".join(lines))


@router.message(Command("disable_provider", "enable_provider"))
async def handle_toggle_provider(
    message: Message,
    compat_registry: CompatibilityRegistry | None = None,
    circuit_breaker: ProviderCircuitBreaker | None = None,
    admin_repo: AdminRepository | None = None,
) -> None:
    """Enable or disable a provider_id in the registry and reset circuit breaker."""
    text = (message.text or "").strip()
    parts = text.split(maxsplit=1)
    is_disable = parts[0].lower().startswith("/disable_provider")
    if len(parts) < 2 or not parts[1].strip():
        await message.answer("⚠️ Usage: <code>/disable_provider &lt;provider_id&gt;</code>")
        return

    provider_id = parts[1].strip()
    target_status: ProviderStatus = "disabled" if is_disable else "verified"
    updated = (
        compat_registry.set_status(provider_id, target_status)
        if compat_registry is not None
        else False
    )
    if not updated:
        await message.answer(f"⚠️ Provider <code>{escape(provider_id)}</code> not found")
        return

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


@router.message(Command("cookies_status"))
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


@router.callback_query(F.data.startswith("adm:"))
async def handle_admin_callback(
    callback: CallbackQuery,
    admin_repo: AdminRepository | None = None,
    user_repo: UserRepository | None = None,
    redis_client: Redis | None = None,
    compat_registry: CompatibilityRegistry | None = None,
    settings: Settings | None = None,
) -> None:
    """Handle inline admin control card and broadcast confirmation actions."""
    if not isinstance(callback.message, Message):
        await callback.answer()
        return

    action = (callback.data or "").split(":", 1)[1]
    uid = callback.from_user.id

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

    if action == "pause":
        await set_bot_paused(redis_client, True)
        if admin_repo is not None:
            await admin_repo.record_audit_log(admin_user_id=uid, command="cb:pause")
    elif action == "resume":
        await set_bot_paused(redis_client, False)
        if admin_repo is not None:
            await admin_repo.record_audit_log(admin_user_id=uid, command="cb:resume")
    elif action == "cookies":
        health = validate_netscape_cookies_file(
            settings.operator_cookies_path if settings else None
        )
        await callback.answer(f"Cookies: {health.status} ({health.detail})", show_alert=True)
        return

    paused = await is_bot_paused(redis_client)
    card = await _render_stats_card(admin_repo, redis_client, compat_registry)
    card += f"\n✅ <b>UPDATED</b> · Admin <code>{uid}</code>"
    with contextlib.suppress(TelegramBadRequest):
        await callback.message.edit_text(card, reply_markup=_admin_menu_keyboard(paused))
    await callback.answer()
