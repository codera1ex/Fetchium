"""Live throttled single-message progress engine (SMART-05)."""

import asyncio
import time
from collections.abc import Callable
from enum import StrEnum
from html import escape

from aiogram import Bot
from aiogram.exceptions import TelegramBadRequest, TelegramNetworkError, TelegramRetryAfter
from aiogram.types import InlineKeyboardMarkup


class ProgressStage(StrEnum):
    """Canonical UI progress stages."""

    DISCOVERING = "Discovering"
    DOWNLOADING = "Downloading"
    REMUXING = "Remuxing"
    UPLOADING = "Uploading"


STATIC_PLEASE_WAIT_TEXT = "⏳ <b>Please wait...</b>"


def build_please_wait_message() -> str:
    """Return the static waiting status text shown while a media job runs."""
    return STATIC_PLEASE_WAIT_TEXT


def render_progress_bar(percent: float | None, width: int = 10) -> str:
    """Render a compact Unicode progress bar."""
    if percent is None:
        return ""
    clamped = max(0.0, min(100.0, percent))
    filled = round((clamped / 100.0) * width)
    bar = "█" * filled + "░" * (width - filled)
    return f"[{bar}] {clamped:.0f}%"


def format_progress_text(
    *,
    stage: ProgressStage,
    title: str | None = None,
    percent: float | None = None,
    detail: str | None = None,
) -> str:
    """Format a compact HTML progress card."""
    lines: list[str] = []
    if title:
        lines.append(f"<b>{escape(title[:80])}</b>")
    bar = render_progress_bar(percent)
    stage_line = f"<b>{escape(stage.value)}</b>"
    if bar:
        stage_line += f" <code>{bar}</code>"
    lines.append(stage_line)
    if detail:
        lines.append(f"<blockquote>{escape(detail)}</blockquote>")
    return "\n".join(lines)


class ThrottledProgressUpdater:
    """Edits a single Telegram status message in-place with flood-wait protection."""

    def __init__(
        self,
        bot: Bot,
        *,
        chat_id: int,
        message_id: int,
        min_interval_seconds: float = 3.0,
        clock: Callable[[], float] | None = None,
        wait_on_retry_after: bool = True,
    ) -> None:
        self._bot = bot
        self._chat_id = chat_id
        self._message_id = message_id
        self._min_interval = min_interval_seconds
        self._monotonic: Callable[[], float] = clock if clock is not None else time.monotonic
        self._wait_on_retry_after = wait_on_retry_after
        self._last_edit_at: float = 0.0
        self._cooldown_until: float = 0.0
        self._last_stage: ProgressStage | None = None
        self._last_text: str | None = None
        self._last_markup_key: str | None = None

    async def update_rendered(
        self,
        *,
        stage: ProgressStage,
        text: str,
        reply_markup: InlineKeyboardMarkup | None = None,
        force: bool = False,
    ) -> bool:
        """Edit the status message with pre-rendered HTML text while honoring throttles."""
        now = self._monotonic()
        if now < self._cooldown_until:
            return False
        stage_changed = stage != self._last_stage
        if not force and not stage_changed and (now - self._last_edit_at) < self._min_interval:
            return False

        markup_key = reply_markup.model_dump_json() if reply_markup is not None else ""
        if not force and text == self._last_text and markup_key == self._last_markup_key:
            return False

        try:
            await self._bot.edit_message_text(
                chat_id=self._chat_id,
                message_id=self._message_id,
                text=text,
                reply_markup=reply_markup,
            )
            self._last_edit_at = self._monotonic()
            self._last_stage = stage
            self._last_text = text
            self._last_markup_key = markup_key
            return True
        except TelegramRetryAfter as exc:
            delay = float(exc.retry_after) + 0.5
            if self._wait_on_retry_after:
                await asyncio.sleep(delay)
                self._last_edit_at = self._monotonic()
            else:
                self._cooldown_until = self._monotonic() + delay
                self._last_edit_at = self._monotonic()
            return False
        except TelegramBadRequest as exc:
            if "message is not modified" in str(exc).lower():
                self._last_text = text
                self._last_markup_key = markup_key
                return False
            return False
        except TelegramNetworkError:
            return False

    async def update(
        self,
        *,
        stage: ProgressStage,
        title: str | None = None,
        percent: float | None = None,
        detail: str | None = None,
        reply_markup: InlineKeyboardMarkup | None = None,
        force: bool = False,
    ) -> bool:
        """Update the status message if interval elapsed or stage changed.

        Returns True if an edit API call was executed, False if throttled/skipped.
        """
        text = format_progress_text(stage=stage, title=title, percent=percent, detail=detail)
        return await self.update_rendered(
            stage=stage,
            text=text,
            reply_markup=reply_markup,
            force=force,
        )
