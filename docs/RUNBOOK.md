# Media Saveo Operator Runbook (`RUNBOOK.md`)

## 1. Prerequisites
- Python 3.12+ (tested on Python 3.15)
- Docker & Docker Compose (for PostgreSQL 16, Redis 7, and isolated workers)
- `ffmpeg` & `ffprobe` on `PATH` when running workers locally outside Docker

## 2. Environment Configuration
1. Copy `.env.example` to `.env`:
   ```bash
   cp .env.example .env
   ```
2. Set required secrets in `.env`:
   - `BOT_TOKEN`: Token from `@BotFather`
   - `TELEGRAM_API_ID` & `TELEGRAM_API_HASH`: From https://my.telegram.org (used strictly with **Bot-Token MTProto** auth for 50 MB – 2 GB uploads; never a personal userbot account)
   - `ADMIN_USER_IDS`: Comma-separated numeric Telegram user IDs (e.g., `123456789`)
   - `POSTGRES_PASSWORD` & `REDIS_PASSWORD`: Strong passwords matching `DATABASE_URL` and `REDIS_URL`
   - `OPERATOR_COOKIES_PATH` *(optional)*: Path to operator-managed Netscape `cookies.txt` for public platform rate-limit stability

## 3. Local Development Setup
```bash
python -m venv .venv
# Windows: .venv\Scripts\activate | Linux/macOS: source .venv/bin/activate
pip install -e ".[dev]"

# Start PostgreSQL 16 + Redis 7
docker compose -f deploy/docker/docker-compose.yml up -d postgres redis

# Apply database migrations
alembic upgrade head

# Run quality gates
ruff check .
ruff format --check .
mypy bot core workers database tests
pytest -v
```

## 4. Full Docker Compose Production Stack
```bash
docker compose -f deploy/docker/docker-compose.yml up -d --build
```
Services started:
- `postgres` & `redis` (with healthchecks)
- `bot` (`aiogram 3` UI, inline mode, admin center, progress listener)
- `worker-process` (`yt-dlp` / `gallery-dl` / `FFmpeg` + Bot-Token MTProto 2 GB uploader)
- `worker-browser` (isolated non-root Playwright + Chromium discovery, `mem_limit: 1536m`)
- `worker-cleanup` (reaps orphaned temp directories older than `JOB_TEMP_TTL_SECONDS`)

## 5. Refreshing the 1,000+ Provider Registry
```bash
python scripts/sync_ytdlp_registry.py
```

## 6. Telegram Smoke-Test Checklist
1. Send `/start` and `/help` -> verify clean HTML cards and symmetrical inline buttons.
2. Send a public video link -> verify `Discovering` -> format picker -> single-message throttled progress -> video delivery.
3. Re-send the same link -> verify `< 1s` `file_id` cache hit.
4. Send `/stats` and `/cookies_status` from an `ADMIN_USER_IDS` account -> verify operator card and non-admin rejection.
5. Test `/pause` -> send a URL -> verify maintenance card -> `/resume`.
