---
name: telegram-bot-ui
description: Design clean, modern, responsive Telegram bot interfaces using aiogram 3. Use when building bot messages, start screens, inline keyboards, media previews, pagination, progress bars, or error cards.
---

# Telegram Bot UI & UX Standards

## Message Formatting
- Always use `parse_mode="HTML"` with clean `<b>`, `<code>`, and `<blockquote>` hierarchy.
- Keep messages compact, scannable, and dark-mode friendly. Avoid walls of text and excessive emojis.
- Never show raw tracebacks, `yt-dlp` stderr, file paths, or internal IDs to end users.

## Inline Keyboards & Callbacks
- Arrange buttons in symmetrical grids (max 2-3 buttons per row).
- Keep callback_data strictly under 64 bytes using short token IDs validated against Redis/DB.
- Always include clear navigation controls (`<< Prev`, `Page X/Y`, `Next >>`, `Cancel`, `Back`).
- Handle stale or double-clicked callbacks gracefully using `callback.answer(...)` alerts.

## Single-Message Live Progress
- Edit a single status message in place (`Discovering -> Downloading -> Processing -> Uploading`) instead of sending multiple chat messages.
- Throttle message edits to once every 2-3 seconds and catch `TelegramRetryAfter` / `TelegramBadRequest` ("message is not modified") safely.

## Strict Boundary
- Never import `yt-dlp`, `ffmpeg`, `playwright`, or raw DB queries inside `bot/handlers/` or `bot/keyboards/`.
