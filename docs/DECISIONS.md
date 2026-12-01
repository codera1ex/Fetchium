# Architecture & Engineering Decisions (`DECISIONS.md`)

This document records mandatory architectural decisions and clarifications made during the design and implementation of the **Telegram Universal Media Extractor Bot**.

---

## ADR-001: Strictly Bot-Token MTProto Authentication for 50 MB – 2 GB Uploads
- **Date:** 2026-11-30
- **Status:** Approved & Mandatory
- **Context:** Telegram's standard Bot API caps file uploads at 50 MB. To deliver media between 50 MB and 2 GB directly in chat, an MTProto client (`Telethon` or `Pyrogram`) is required.
- **Decision:** Strictly use **Bot-Token MTProto authentication** (`TELEGRAM_API_ID` + `TELEGRAM_API_HASH` + `TELEGRAM_BOT_TOKEN` via `client.start(bot_token=...)`), **NOT** a personal Telegram userbot account session.
- **Rationale:**
  1. **Zero Account-Ban Risk:** Eliminates the risk of personal Telegram account suspension or phone-number session invalidation.
  2. **Consistent `file_id` Caching:** Files uploaded via Bot-Token MTProto produce Bot-API-compatible `file_id`s, keeping `media_cache` deduplication seamless across both Bot API (`<= 50 MB`) and MTProto (`50 MB – 2 GB`) delivery paths.
  3. **Operational Simplicity:** No interactive SMS/2FA login flows or user session rotation required.

---

## ADR-002: Strictly Telegram-Only Product Surface
- **Date:** 2026-11-30
- **Status:** Approved
- **Decision:** All user and admin interactions live natively inside Telegram (`aiogram 3` handlers, inline keyboards, inline mode, and owner-only admin commands). No web frontend, Next.js UI, public REST API, or web admin dashboard will be built.

---

## ADR-003: Strict Layer Separation (`bot/` vs `core/` vs `workers/`)
- **Date:** 2026-11-30
- **Status:** Approved
- **Decision:** `bot/` handles only Telegram transport, FSM, keyboards, and throttled UI updates. Zero `yt-dlp`, `FFmpeg`, `Playwright`, or raw DB/extraction logic is permitted inside `bot/handlers/` or `bot/keyboards/`.
