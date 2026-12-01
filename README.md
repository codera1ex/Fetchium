# Media Saveo — Telegram Universal Media Extractor Bot

A production-grade, strictly Telegram-only universal media extractor built with **Python 3.12+**, **`aiogram 3`**, **`yt-dlp`**, **`gallery-dl`**, **`FFmpeg`**, isolated **`Playwright + Chromium`**, **Bot-Token MTProto (`Telethon`)** for up to **2 GB** direct delivery, **PostgreSQL 16**, and **Redis 7**.

## Key Capabilities
- **Video, Audio & Images:** Extracts videos, playlists (capped), direct media, and photo carousels/albums (`send_photo`, `>10 MB` `send_document` fallback, 10-item `send_media_group` chunking).
- **Hybrid Delivery up to 2 GB:** `< 50 MB` via Telegram Bot API; `50 MB – 2 GB` via **Bot-Token MTProto** (`ADR-001`, zero personal userbot sessions).
- **2-Tier `file_id` Cache:** Redis L1 + PostgreSQL L2 deduplication for `< 1s` repeat deliveries.
- **SSRF & Security Hardened:** Scheme allowlist, private/loopback/CGNAT/cloud-metadata IP blocklist, DNS-rebinding pinning, hop-by-hop redirect validation, Playwright `page.route()` SSRF filtering, and log/DB secret redaction.
- **1,750+ Provider Registry & Circuit Breaker:** Synced `yt-dlp` extractor manifest + `tier1` + `generic` rules with automatic failure circuit breaking.
- **Telegram Admin Control Center:** Owner-only `/admin`, `/stats`, `/jobs`, `/limits`, `/pause`, `/resume`, `/provider_status`, `/disable_provider`, `/enable_provider`, `/cookies_status` with immutable audit logs.

## Quick Start
- Operator setup & migrations: [docs/RUNBOOK.md](docs/RUNBOOK.md)
- Linux VPS `systemd` deployment: [deploy/systemd/README.md](deploy/systemd/README.md)
- Architecture decisions: [docs/DECISIONS.md](docs/DECISIONS.md)
- System master plan: [docs/TELEGRAM_BOT_MASTER_PLAN.md](docs/TELEGRAM_BOT_MASTER_PLAN.md)
