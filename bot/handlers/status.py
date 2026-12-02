"""User /status and /cancel command handlers."""

from aiogram import Router
from aiogram.filters import Command
from aiogram.types import Message

from bot.services.job_facade import BotJobService
from bot.ui.messages import build_status_card

router = Router(name="status")


@router.message(Command("status", "jobs"))
async def handle_status(
    message: Message,
    job_service: BotJobService | None = None,
) -> None:
    """Display active jobs for the current user."""
    if message.from_user is None:
        return
    if job_service is None:
        await message.answer(build_status_card([]))
        return

    jobs = await job_service.list_user_jobs(user_id=message.from_user.id)
    await message.answer(build_status_card(jobs))


@router.message(Command("cancel"))
async def handle_cancel(
    message: Message,
    job_service: BotJobService | None = None,
) -> None:
    """Cancel all active jobs for the current user."""
    if message.from_user is None:
        return
    if job_service is None:
        await message.answer("<b>Cancel</b>\n\n<blockquote>No active jobs to cancel.</blockquote>")
        return

    cancelled = await job_service.cancel_all_user_jobs(user_id=message.from_user.id)
    if cancelled == 0:
        await message.answer("<b>Cancel</b>\n\n<blockquote>No active jobs to cancel.</blockquote>")
    else:
        await message.answer(
            f"<b>Cancelled</b>\n\n<blockquote>Cancelled {cancelled} active job(s).</blockquote>"
        )
