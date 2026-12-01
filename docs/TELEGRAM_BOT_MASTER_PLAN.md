# Telegram Universal Media Extractor Bot — Product & Engineering Master Plan

**Document Status:** Architecture & Engineering Blueprint (Pre-Implementation)  
**Target Stack:** Python 3.12+ · `aiogram 3` · `yt-dlp` · `FFmpeg` · `Playwright + Chromium` · `Telethon`/`Pyrogram` (MTProto) · PostgreSQL 16 (SQLAlchemy 2.0 Async + Alembic) · Redis 7 · Docker Compose  
**Product Boundary:** Strictly Telegram-Only (No Web Frontend, No Next.js, No Public REST API, No Developer Keys, No Web Admin Dashboard)

---

## 1. Executive Summary & Architectural Principles

### 1.1 Product Vision
Build a high-speed, ultra-reliable **Telegram Universal Media Extractor Bot** from scratch that accepts any public or authorized webpage URL or direct media link inside Telegram, validates it against strict SSRF and security policies, detects whether 0, 1, or multiple media items exist, lets the user choose the exact item and format/quality, processes it asynchronously in isolated workers, and delivers the final media (up to **2 GB**) directly in the Telegram chat.

### 1.2 Strict Product Scope
- **Telegram-Only Surface:** Every user interaction—link submission, multi-video selection, format/quality picking, live progress updates, cancellation, audio extraction, inline sharing, and admin operations—happens natively inside Telegram.
- **No External Web Surfaces:** Explicitly excluded are web frontends, Next.js apps, public REST APIs, third-party API keys, and web-based admin panels.
- **Zero End-User Credential Handling:** The bot never asks for, collects, or stores user passwords or user cookies. It only operates on public/authorized media, with an optional **operator-managed server-side `cookies.txt` / PO-Token** fallback configured via `.env` solely to maintain rate-limit stability on public platforms.

### 1.3 High-Level System Architecture

```mermaid
flowchart TD
    TG["Telegram Cloud (Bot API + MTProto)"]
    BOT["Bot Service (aiogram 3)<br/>Handlers, FSM, Inline Keyboards, Admin Cmds"]
    REDIS["Redis 7<br/>Job Queues, FSM State, Rate Limits,<br/>Throttling Locks, Hot file_id Cache"]
    PG["PostgreSQL 16<br/>Users, Jobs, Media Items, file_id Cache,<br/>1000+ Provider Registry, Audit Logs"]

    W_FAST["Fast Worker Pool<br/>yt-dlp + FFmpeg + SSRF Validator"]
    W_PLAY["Browser Worker Pool (Isolated)<br/>Playwright + Chromium + Network SSRF Filter"]
    W_MTPROTO["MTProto Uploader Service<br/>Telethon / Pyrogram (50 MB - 2 GB)"]
    W_CLEAN["Cleanup & Health Scheduler<br/>Orphan Temp Reaper + Registry Canary"]

    TG <-->|"Updates / Bot API (<=50MB)"| BOT
    BOT <-->|"FSM / Queues / Cache"| REDIS
    BOT <-->|"SQLAlchemy Async"| PG

    REDIS <-->|"Dequeue Discovery / Download"| W_FAST
    REDIS <-->|"Dequeue JS-Rendered Pages"| W_PLAY
    REDIS <-->|"Dequeue Large Uploads"| W_MTPROTO

    W_FAST <-->|"Shared Job Volume (/tmp/jobs)"| W_MTPROTO
    W_FAST -->|"Update State / Cache"| PG
    W_PLAY -->|"Discovered Media Items"| PG
    W_MTPROTO -->|"Upload 50MB-2GB & Capture file_id"| TG
    W_CLEAN -->|"Reap Expired Dirs & Health Check"| PG
```

### 1.4 Core Architectural Principles
1. **Strict Separation of Concerns:**
   - `bot/`: Telegram transport, `aiogram 3` routers, FSM states, inline keyboard builders, callback verification, and flood-safe message editing. **Zero** `yt-dlp`, `FFmpeg`, `Playwright`, or raw HTTP extraction logic allowed here.
   - `core/`: Pure domain & infrastructure services—SSRF-hardened URL validator, URL normalizer, provider registry, `yt-dlp` adapter, `FFmpeg` pipeline, format/metadata normalizer, and delivery router.
   - `workers/`: Independent async worker processes consuming Redis queues with strict CPU/RAM/disk/time isolation.
2. **Fail-Closed Security:** Every URL, redirect hop, DNS resolution, and Playwright sub-request passes through a centralized SSRF validator before any socket opens.
3. **Cache-First, Fast-Path Delivery:** Repeat requests for identical `(normalized_url, format_signature)` resolve in `< 1s` via Telegram `file_id` caching without touching disk or upstream servers.
4. **Deterministic Cleanup:** Every job gets an isolated directory `/var/lib/mediasaveo/jobs/<job_id>` cleaned up in `finally` blocks, backed by a periodic orphan reaper.
5. **Test-Backed Scale:** Supporting 1,000+ websites relies on a declarative, capability-tagged **Provider Compatibility Registry** rather than brittle `if/elif` domain hacks in handlers.

---

## 2. Complete User Journeys

### 2.1 Journey A: Single-Video Extraction (Cache Miss vs. Cache Hit)
1. **Submission:** User sends a link (e.g., `https://youtube.com/watch?v=...&si=tracker`).
2. **Validation & Normalization (<50 ms):**
   - Bot strips tracking params (`si`, `utm_*`, etc.), checks rate limits, and validates URL scheme/host via `core/security/url_validator.py`.
   - Bot replies immediately with a single status message: `🔍 Inspecting link...` (with `[❌ Cancel]` button).
3. **Discovery:**
   - Fast Worker resolves redirects safely, matches the domain against the Provider Registry, and fetches metadata.
   - **If 0 media found:** Edits status message to a clear, friendly explanation (e.g., *"No downloadable public video or audio found on this page."*).
   - **If 1 video found:** Bot edits the message with video thumbnail (or rich caption: Title, Duration, Source) and an inline keyboard of normalized format options:
     - `[🎬 1080p MP4 (~42 MB)]` `[🎬 720p MP4 (~24 MB)]`
     - `[🎬 480p MP4 (~12 MB)]` `[🎵 MP3 Audio (~4 MB)]`
     - `[🎙 Voice Note]` `[📝 Subtitles]` `[❌ Cancel]`
4. **Selection & Cache Check:**
   - User taps `[🎬 1080p MP4 (~42 MB)]`.
   - **Cache Hit Path (`SMART-01`):** Redis/PostgreSQL finds a valid `telegram_file_id` for `(normalized_url_hash, "mp4_1080p")`. Bot immediately calls `send_video(video=cached_file_id)` in **< 1 second**, deletes the progress message, and logs a cache-hit metric.
   - **Cache Miss Path:** Bot enqueues a processing job and updates the single message via the **Live Throttled Progress Engine (`SMART-05`)**:
     - `⬇️ Downloading... [████░░░░░░] 42% (18.1 / 42.0 MB)` + `[❌ Cancel]`
     - `⚙️ Remuxing with FFmpeg...`
     - `⬆️ Uploading to Telegram...`
5. **Delivery:** Bot delivers the video with `supports_streaming=True`, embedded thumbnail, width/height/duration metadata, and deletes the temporary status message. Temp files are purged immediately.

### 2.2 Journey B: Multi-Video Webpage Discovery & Paginated Selection
1. **Submission:** User sends a webpage URL containing multiple embedded videos (e.g., a news article, course page, or gallery with 14 videos).
2. **Tiered Discovery:**
   - Fast Worker checks static HTML/OpenGraph/JSON-LD/`yt-dlp` generic extractor.
   - If the page is JS-rendered or yields 0 static streams but matches heuristics for dynamic pages, the job seamlessly escalates to the **Isolated Playwright Worker** (`⏳ Rendering page to detect embedded media...`).
3. **Paginated Selection UI:**
   - Worker discovers 14 valid video items and stores them in `media_items` (and Redis short-lived selection state).
   - Bot displays **Page 1 of 3** (5 items per page):
     ```
     🎬 Found 14 videos on example.com:
     1. Keynote Opening (04:12)
     2. Product Demo — Live (02:45)
     3. Q&A Highlight (01:30)
     4. Architecture Deep Dive (12:05)
     5. Closing Remarks (03:18)
     ```
   - Inline keyboard: `[1]` `[2]` `[3]` `[4]` `[5]` / `[⬅️ Prev] [Page 1/3] [Next ➡️]` / `[❌ Cancel]`.
4. **Item -> Format Drilldown:**
   - User taps `[2]`. Bot transitions to the Format Selection keyboard for Item #2 (with `[⬅️ Back to list]`), then executes the standard download/remux/upload flow.

### 2.3 Journey C: Large File Delivery (50 MB – 2 GB) via MTProto Bridge
Telegram's standard Bot API restricts `sendVideo` / `sendDocument` uploads to **50 MB**. To deliver **50 MB – 2 GB** directly in chat without external download links:
1. **Size Routing:** After metadata inspection (or post-download size check), `core/delivery/router.py` sees `file_size > 49 MB` and `<= 2000 MB`.
2. **MTProto Upload Flow (Strictly Bot-Token Auth — see `DECISIONS.md` ADR-001):**
   - The `worker-mtproto` service runs a dedicated **Telethon** or **Pyrogram** client authenticated **strictly via Bot-Token MTProto** (`TELEGRAM_API_ID` + `TELEGRAM_API_HASH` + `TELEGRAM_BOT_TOKEN` via `client.start(bot_token=BOT_TOKEN)`), **never** a personal Telegram userbot session. This eliminates account-ban risk and guarantees Bot-API-compatible `file_id`s.
   - **Direct Upload & `file_id` Capture:** MTProto allows bot accounts to upload files up to **2,000 MB (2 GB)** directly to `user_chat_id` (or optionally via a private `MTPROTO_DUMP_CHAT_ID` channel). The resulting Bot-API-compatible `file_id` is stored in `media_cache` so future requests use instant Bot API `send_video(file_id)`.
   - **Progress Streaming:** MTProto `progress_callback(current, total)` pushes percentage updates to Redis, which the throttled Bot API progress updater reflects in chat (`⬆️ Uploading large file... [██████░░░░] 64% (412 / 640 MB)`).
3. **> 2 GB Guardrail:** If estimated or actual size exceeds `MAX_FILE_SIZE_BYTES` (2 GB), the bot rejects early before downloading and suggests choosing a lower resolution (e.g., `720p` or `480p`) or audio-only.

### 2.4 Journey D: Audio & Creator Toolkit
1. User taps `[🎵 MP3 Audio]`, `[🎵 M4A Audio]`, `[🎙 Voice Note]`, or sends `/audio <url>`.
2. Worker downloads best audio stream, extracts embedded cover art/thumbnail, and runs `FFmpeg`:
   - **MP3/M4A:** Transcodes/remuxes with `-id3v2_version 3`, embeds thumbnail as cover art, sets `title` and `artist` metadata, and delivers via `send_audio`.
   - **Voice Note:** Converts to `OGG/Opus` (`-c:a libopus -b:a 48k -vn`) and delivers via `send_voice` with accurate duration.
   - **Subtitles:** If `[📝 Subtitles]` is requested, extracts `.srt`/`.vtt` and delivers as a clean `.srt` document.

### 2.5 Journey E: Inline Mode (`@YourBot <query or link>`)
1. In any Telegram chat (DM, group, channel), user types `@YourBot https://...` or `@YourBot <search term in cached history>`.
2. `aiogram` `InlineQueryHandler` checks:
   - If input is a valid URL and exists in `media_cache` -> returns instant playable `InlineQueryResultCachedVideo` / `InlineQueryResultCachedAudio` results.
   - If input is a valid URL not yet cached -> returns a `"⚡ Tap to Extract & Send"` article result with a deep-link button `https://t.me/YourBot?start=extract_<token>` (or placeholder message with `inline_message_id` edited upon worker completion).

### 2.6 Journey F: Error States, Cancellation & Stale Callbacks
- **Cancellation (`/cancel` or `[❌ Cancel]` button):** Sets `job.status = CANCELLING` in PostgreSQL & Redis cancellation flag (`cancel:<job_id>`). Active `yt-dlp` / `FFmpeg` / `MTProto` subprocesses poll/receive `SIGTERM` -> `SIGKILL` within 2s, clean up temp dir, and edit message to `🚫 Cancelled.`
- **Stale Callbacks:** Every inline button encodes a short `callback_token` bound to `(user_id, job_id, state_version)` stored in Redis with a 30-minute TTL. Tapping an old button after expiry or state transition returns `⚠️ This menu has expired. Please send the link again.` via `answer_callback_query(show_alert=False)`.
- **DRM / Paywall / Private Content:** Detected via extractor error classification; bot replies clearly: `🔒 This media is DRM-protected or requires private login, which is not supported.`
- **Flood-Wait (`TelegramRetryAfter`):** Global middleware & progress updater catch `TelegramRetryAfter(retry_after)`, pause edits for `retry_after + 0.5s`, and never crash the worker.

---

## 3. Clean Repository Folder Structure

```text
mediasaveo/
├── pyproject.toml                  # Python 3.12+, dependencies, ruff, mypy, pytest config
├── alembic.ini                     # Alembic migration configuration
├── .env.example                    # Complete documented environment template
├── docker-compose.yml              # Local & VPS production-ready compose stack
├── docker-compose.dev.yml          # Dev overrides (hot reload, exposed ports)
├── Makefile                        # Common dev/test/lint/migration commands
│
├── bot/                            # [LAYER 1: TELEGRAM UI ONLY - NO EXTRACTION LOGIC]
│   ├── __init__.py
│   ├── main.py                     # Bot entrypoint, webhook/polling setup, lifecycle hooks
│   ├── dispatcher.py               # aiogram Dispatcher, Redis FSM storage, router registration
│   ├── middlewares/
│   │   ├── __init__.py
│   │   ├── auth_admin.py           # Owner/Admin gate + audit context
│   │   ├── rate_limit.py           # Redis sliding-window per-user rate limiter
│   │   ├── maintenance.py          # Global /pause check middleware
│   │   └── error_handler.py        # Global TelegramRetryAfter & exception boundary
│   ├── handlers/
│   │   ├── __init__.py
│   │   ├── start_help.py           # /start, /help, deep-link handlers
│   │   ├── url_intake.py           # URL detection, intake, /audio, /cancel
│   │   ├── callbacks.py            # Media item pagination, format selection, cancel callbacks
│   │   ├── inline_mode.py          # @Bot inline query handler
│   │   └── admin.py                # /admin, /stats, /jobs, /limits, /pause, /resume, etc.
│   ├── keyboards/
│   │   ├── __init__.py
│   │   ├── media_list.py           # Paginated multi-video inline keyboard builder
│   │   ├── format_picker.py        # Quality/audio/subtitle inline keyboard builder
│   │   └── admin_panel.py          # Admin inline controls
│   └── ui/
│       ├── __init__.py
│       ├── messages.py             # Clean MarkdownV2/HTML formatters & error templates
│       └── progress_updater.py     # Throttled single-message live progress consumer
│
├── core/                           # [LAYER 2: PURE DOMAIN & INFRASTRUCTURE SERVICES]
│   ├── __init__.py
│   ├── config.py                   # Pydantic Settings (validated env config)
│   ├── logging.py                  # Structlog JSON logging + secret/query-param redactor
│   ├── security/
│   │   ├── __init__.py
│   │   ├── url_validator.py        # SSRF guard, IP/CIDR blocklist, DNS pinning, redirect check
│   │   ├── url_normalizer.py       # Tracker stripping, canonicalization, URL hashing
│   │   ├── redactor.py             # Log & error message sensitive param scrubbing
│   │   └── cookies_manager.py      # Operator-only cookies.txt & PO-Token loader/health check
│   ├── providers/
│   │   ├── __init__.py
│   │   ├── base.py                 # Abstract ProviderAdapter & capability contracts
│   │   ├── registry.py             # 1,000+ site YAML/DB registry loader & matcher
│   │   ├── manifests/              # Declarative provider compatibility manifests (.yaml)
│   │   │   ├── tier1_platforms.yaml
│   │   │   ├── ytdlp_extractors.yaml
│   │   │   └── generic_rules.yaml
│   │   ├── ytdlp_adapter.py        # Hardened async yt-dlp wrapper (subprocesses, timeouts)
│   │   ├── generic_html_adapter.py # Static HTML5/OpenGraph/JSON-LD/HLS/DASH extractor
│   │   └── tier1/                  # Custom overrides for high-traffic platforms
│   ├── media/
│   │   ├── __init__.py
│   │   ├── models.py               # Normalized MediaItem, FormatOption, ExtractionResult DTOs
│   │   ├── normalizer.py           # Format deduplication, human size estimation, sorting
│   │   ├── ffmpeg_pipeline.py      # Fast remux, transcode, audio+ID3, opus voice, thumbnail
│   │   └── smart_router.py         # Zero-reencode fast-path & fallback format selector
│   ├── delivery/
│   │   ├── __init__.py
│   │   ├── router.py               # Chooses Cache -> Bot API (<=50MB) -> MTProto (<=2GB)
│   │   └── mtproto_client.py       # Telethon/Pyrogram async uploader & file_id bridge
│   └── queue/
│       ├── __init__.py
│       ├── redis_client.py         # Redis pool & keyspace helpers
│       ├── job_queue.py            # Enqueue/dequeue, priority lanes, progress pub/sub
│       └── circuit_breaker.py      # Per-provider failure rate tracker & admin alert trigger
│
├── workers/                        # [LAYER 3: ISOLATED BACKGROUND EXECUTION]
│   ├── __init__.py
│   ├── fast_worker.py              # Discovery + yt-dlp download + FFmpeg processing worker
│   ├── browser_worker.py           # Isolated Playwright + Chromium multi-video discovery worker
│   ├── mtproto_worker.py           # Dedicated 50MB-2GB MTProto upload worker
│   ├── cleanup_scheduler.py        # Orphaned temp dir reaper + provider canary health checker
│   └── sandbox.py                  # Per-job temp dir creator, disk quota & RLIMIT enforcement
│
├── database/                       # [PERSISTENCE LAYER]
│   ├── __init__.py
│   ├── session.py                  # AsyncEngine, async_sessionmaker
│   ├── models.py                   # SQLAlchemy 2.0 ORM models
│   ├── repositories/               # Clean data access repositories (jobs, cache, registry, audit)
│   └── migrations/                 # Alembic versions
│
├── scripts/
│   ├── sync_ytdlp_registry.py      # Generates/updates ytdlp_extractors.yaml from installed yt-dlp
│   └── verify_providers.py         # Automated compatibility verification harness
│
├── deploy/
│   ├── Dockerfile.bot              # Slim Python 3.12 image for bot & fast_worker
│   ├── Dockerfile.browser          # Isolated Playwright + Chromium non-root image
│   └── supervisord / systemd/      # Optional bare-metal process definitions
│
└── tests/
    ├── unit/                       # SSRF, normalizer, format picker, circuit breaker tests
    ├── integration/                # Postgres, Redis, FFmpeg, mocked yt-dlp pipeline tests
    ├── security/                   # DNS rebinding, redirect bypass, log redaction, path traversal
    └── providers/                  # Fixture-based compatibility tests for registry tiers
```

---

## 4. Functional & Non-Functional Requirements

### 4.1 Telegram Interface (`TG-*`)
| ID | Requirement | Priority |
|---|---|---|
| `TG-01` | Accept URLs via direct message, forwarded message, caption, or `/dl <url>` / `/audio <url>` commands. | P0 |
| `TG-02` | Maintain a **single status/progress message** per job, updating cleanly in-place and deleting/replacing upon final media delivery. | P0 |
| `TG-03` | Render paginated inline keyboards (5 items/page) when a URL yields multiple videos, with Prev/Next and Back navigation. | P0 |
| `TG-04` | Display normalized format options with estimated file sizes, resolution labels, and audio/voice/subtitle options. | P0 |
| `TG-05` | Support `/cancel` command and `[❌ Cancel]` inline button at every active stage (discovery, download, remux, upload). | P0 |
| `TG-06` | Reject stale or unauthorized inline callbacks (wrong `user_id` or expired token) without crashing or leaking state. | P0 |
| `TG-07` | Support Inline Mode (`@Bot <url or query>`) for instant cached media sharing in any Telegram chat. | P1 |

### 4.2 Security & Compliance (`SEC-*`)
| ID | Requirement | Priority |
|---|---|---|
| `SEC-01` | Allow `http://` and `https://` schemes only; reject `file://`, `ftp://`, `rtmp://`, `javascript:`, `data:`, etc. | P0 |
| `SEC-02` | Block loopback, private (RFC1918), link-local (`169.254.0.0/16`), CGNAT (`100.64.0.0/10`), reserved, multicast, and cloud metadata IPs (`169.254.169.254`, `metadata.google.internal`), including IPv6 equivalents and IPv4-mapped IPv6 (`::ffff:127.0.0.1`). | P0 |
| `SEC-03` | Defend against **DNS rebinding** by resolving DNS once, validating all returned IPs, and pinning the validated IP for the connection; re-validate every HTTP redirect hop (max 5 hops). | P0 |
| `SEC-04` | Enforce request-level SSRF interception (`page.route("**/*", ...)`) inside Playwright Chromium so embedded scripts/iframes cannot probe internal networks. | P0 |
| `SEC-05` | Never bypass DRM, paywalls, or private login barriers; never prompt for, accept, or store end-user passwords or user cookies. | P0 |
| `SEC-06` | Support optional operator-managed `cookies.txt` and PO-Token via `.env` solely for server-side rate-limit stability on public platforms. | P1 |
| `SEC-07` | Automatically redact sensitive query parameters (`token`, `sig`, `key`, `auth`, `expires`, `X-Amz-*`, cookies) from all logs, tracebacks, and Telegram error messages. | P0 |
| `SEC-08` | Run all worker containers as non-root users with no shell-interpolation (`subprocess` with argument arrays only, `yt-dlp --no-exec`). | P0 |

### 4.3 Extraction & Media Processing (`EXT-*`)
| ID | Requirement | Priority |
|---|---|---|
| `EXT-01` | Normalize URLs by stripping tracking parameters (`utm_*`, `igsh`, `si`, `fbclid`, `feature=share`) and canonicalizing hosts before hashing. | P0 |
| `EXT-02` | Execute `yt-dlp` in an isolated async subprocess with strict timeouts, restricted filenames, and standardized JSON metadata parsing. | P0 |
| `EXT-03` | Escalate JS-heavy or multi-embed webpages to an isolated `Playwright + Chromium` worker to intercept network `.m3u8`/`.mpd`/`.mp4` streams and `<video>` DOM elements. | P1 |
| `EXT-04` | Normalize formats into clean, deduplicated user-facing presets (e.g., `2160p`, `1080p`, `720p`, `480p`, `360p`, `MP3`, `M4A`, `Voice`, `Subtitles`). | P0 |
| `EXT-05` | Use `FFmpeg` fast remuxing (`-c copy -movflags +faststart`) whenever streams are already Telegram-compatible, avoiding unnecessary CPU-heavy re-encoding. | P0 |
| `EXT-06` | Embed video thumbnails, width/height/duration metadata, and audio ID3 tags + cover art. | P1 |

### 4.4 Job Execution & Resource Safety (`JOB-*`)
| ID | Requirement | Priority |
|---|---|---|
| `JOB-01` | Execute discovery, processing, and large uploads asynchronously via Redis queues—never blocking the `aiogram` event loop. | P0 |
| `JOB-02` | Enforce per-user concurrent job limits (e.g., max 2 active jobs) and sliding-window request rate limits. | P0 |
| `JOB-03` | Isolate every job in `/var/lib/mediasaveo/jobs/<job_id>` with strict disk-size caps (2.2 GB max scratch) and wall-clock timeouts. | P0 |
| `JOB-04` | Guarantee temp directory deletion in `finally` blocks plus a 15-minute background orphan reaper. | P0 |
| `JOB-05` | Route files `<= 50 MB` via standard Bot API and `50 MB – 2 GB` via MTProto uploader seamlessly. | P0 |

### 4.5 Admin Control Center (`ADM-*`)
| ID | Requirement | Priority |
|---|---|---|
| `ADM-01` | Restrict all admin commands strictly to `ADMIN_USER_IDS` from `.env` and record every action in `admin_audit_logs`. | P0 |
| `ADM-02` | Provide `/admin` (control dashboard), `/stats` (cache hit rate, jobs/24h, disk usage), `/jobs` (active queue & workers), `/limits` (view/adjust runtime rate limits). | P0 |
| `ADM-03` | Provide `/pause` and `/resume` to gracefully halt new job intake during maintenance without killing in-flight uploads. | P0 |
| `ADM-04` | Provide `/provider_status`, `/disable_provider <id>`, `/enable_provider <id>`, and `/cookies_status` (validates operator cookie file presence/expiry without exposing contents). | P1 |

### 4.6 Non-Functional Requirements (`NFR-*`)
- **Latency (`NFR-01`):** Cache-hit delivery `< 1.0s`; single-video metadata inspection `< 3.5s` (Fast Worker).
- **Throughput (`NFR-02`):** Horizontally scalable worker pools via Docker Compose `--scale worker-fast=N`.
- **Flood-Wait Resilience (`NFR-03`):** Zero unhandled `TelegramRetryAfter` exceptions; progress edits throttled to `>= 2.5s` per message.
- **Observability (`NFR-04`):** Structured JSON logs with `job_id`, `user_id`, `provider_id`, `duration_ms`, and `cache_hit` fields.

---

## 5. Database Schema (PostgreSQL) & Redis Queue Lifecycle

### 5.1 Entity-Relationship Diagram

```mermaid
erDiagram
    users ||--o{ jobs : submits
    jobs ||--o{ media_items : discovers
    users ||--o{ admin_audit_logs : performs
    provider_registry ||--o{ provider_health_events : tracks

    users {
        bigint telegram_user_id PK
        varchar username
        boolean is_banned
        int max_concurrent_jobs
        timestamptz created_at
        timestamptz last_active_at
    }

    jobs {
        uuid id PK
        bigint user_id FK
        bigint chat_id
        bigint status_message_id
        text raw_url_redacted
        text normalized_url
        varchar url_hash
        varchar provider_id
        varchar status
        varchar selected_format_id
        bigint file_size_bytes
        boolean cache_hit
        varchar error_code
        text error_message
        timestamptz created_at
        timestamptz updated_at
        timestamptz completed_at
    }

    media_items {
        uuid id PK
        uuid job_id FK
        int item_index
        text title
        int duration_seconds
        text source_media_url
        text thumbnail_url
        jsonb available_formats
        timestamptz created_at
    }

    media_cache {
        uuid id PK
        varchar url_hash
        varchar format_signature
        varchar telegram_file_id
        varchar telegram_file_unique_id
        varchar media_type
        bigint file_size_bytes
        int duration_seconds
        int hit_count
        timestamptz created_at
        timestamptz last_hit_at
    }

    provider_registry {
        varchar provider_id PK
        varchar display_name
        varchar tier
        jsonb domains
        jsonb capabilities
        varchar status
        float success_rate_24h
        timestamptz last_verified_at
        timestamptz updated_at
    }

    provider_health_events {
        bigserial id PK
        varchar provider_id FK
        boolean is_success
        varchar error_code
        int latency_ms
        timestamptz created_at
    }

    admin_audit_logs {
        bigserial id PK
        bigint admin_user_id FK
        varchar command
        jsonb payload
        timestamptz created_at
    }
```

### 5.2 Key PostgreSQL Indexes & Constraints
- `media_cache`: `UNIQUE INDEX uq_media_cache_hash_fmt ON media_cache (url_hash, format_signature)` — guarantees O(1) deduplication lookup.
- `jobs`: `INDEX idx_jobs_user_status ON jobs (user_id, status)` — fast per-user concurrency checks and `/jobs` admin queries.
- `jobs`: `INDEX idx_jobs_created_at ON jobs (created_at DESC)` — fast `/stats` 24h aggregations.
- `provider_health_events`: `INDEX idx_health_provider_time ON provider_health_events (provider_id, created_at DESC)` — fast sliding-window circuit breaker evaluation.

### 5.3 Redis Keyspace & Queue Lifecycle
| Key Pattern | Type | TTL | Purpose |
|---|---|---|---|
| `queue:fast` | List / Stream | Persistent | Discovery & standard `yt-dlp`/FFmpeg jobs |
| `queue:browser` | List / Stream | Persistent | Escalated Playwright/Chromium discovery jobs |
| `queue:mtproto` | List / Stream | Persistent | Large file (`50 MB - 2 GB`) MTProto upload jobs |
| `fsm:<bot_id>:<chat_id>:<user_id>` | Hash | 1 hour | `aiogram 3` FSM state |
| `cb:<token>` | Hash (JSON) | 30 min | Callback state `{user_id, job_id, action, page, version}` |
| `cancel:<job_id>` | String (`"1"`) | 2 hours | Cooperative cancellation flag polled by workers |
| `progress:<job_id>` | Pub/Sub + Hash | 1 hour | Worker progress payloads `{stage, pct, bytes_done, bytes_total}` |
| `throttle:edit:<chat_id>:<msg_id>` | String | 3 sec | Rate-limit lock preventing Telegram `RetryAfter` |
| `ratelimit:user:<user_id>` | ZSET | 60 sec | Sliding-window request counter per user |
| `cache:fileid:<url_hash>:<fmt>` | String | 7 days | Hot L1 cache for `telegram_file_id` before hitting Postgres |
| `cb_breaker:<provider_id>` | ZSET | 15 min | Sliding-window failure counter for provider circuit breaker |
| `bot:paused` | String (`"1"`) | Persistent | Global maintenance pause flag toggled by `/pause` / `/resume` |

---

## 6. Smart Value-Add Functions & Edge-Case Handling

Beyond baseline extraction, the following **8 high-impact `SMART-*` functions** are integrated natively into the Telegram experience:

1. **`SMART-01`: 2-Tier Instant Telegram `file_id` Deduplication Cache**
   - Keys on `SHA256(normalized_url) + format_signature` (e.g., `mp4_1080p`, `mp3_320k`, `voice_opus`).
   - L1 in Redis (7-day TTL) + L2 in PostgreSQL `media_cache`.
   - **Self-Healing Cache:** If Telegram ever returns `BadRequest: wrong file_id` on send, the bot automatically invalidates that cache row and seamlessly falls back to a fresh extraction without surfacing an error to the user.

2. **`SMART-02`: Smart URL Normalizer, Tracker Stripper & Safe Unshortener**
   - Strips 30+ known tracking parameters (`utm_*`, `igsh`, `si`, `fbclid`, `gclid`, `feature=share`, `ref`, `mc_cid`).
   - Safely resolves shorteners (`youtu.be`, `vm.tiktok.com`, `t.co`, `bit.ly`, `redd.it`) through the SSRF-hardened HTTP client so shortened links still hit the `file_id` cache!

3. **`SMART-03`: Audio & Creator Toolkit**
   - One-tap **MP3 / M4A** extraction with `FFmpeg` + cover art embedding + ID3 tags (`title`, `artist`, `source_url`).
   - One-tap **Telegram Voice Note** (`OGG/Opus`, `48kbps`, mono/stereo auto) delivered via `send_voice` so users can play clips directly in Telegram's voice player at 2x speed.
   - **Subtitle / Caption Extractor:** Extracts available `.srt`/`.vtt` tracks cleanly as downloadable `.srt` files.

4. **`SMART-04`: Inline Mode (`@YourBot <link or query>`)**
   - Typing `@YourBot <url>` in any group or DM instantly serves cached videos/audio via `InlineQueryResultCachedVideo`, or provides a one-tap `"⚡ Extract Media"` deep-link if not yet cached.

5. **`SMART-05`: Live Throttled Progress Engine**
   - Workers publish progress events to Redis; `bot/ui/progress_updater.py` coalesces updates and edits the single status message at most once every **2.5–3.5 seconds** (only when text actually changes), rendering clean Unicode progress bars (`[██████░░░░] 60%`) and respecting `TelegramRetryAfter` automatically.

6. **`SMART-06`: Smart Auto-Fallback & Provider Circuit-Breaker**
   - **Format Fallback:** If a requested `1080p` DASH merge fails upstream (e.g., CDN 403 on audio fragment), the worker automatically falls back to the best pre-muxed stream (e.g., `720p` progressive MP4) and notes it in the caption rather than failing the job.
   - **Circuit Breaker:** If a provider's 15-minute failure rate exceeds 60% (min 10 requests), Redis trips `cb_breaker:<provider_id>` to `DEGRADED`, alerts `ADMIN_USER_IDS` in Telegram, and prevents queue clog.

7. **`SMART-07`: Zero-Reencode Fast-Path & Pre-Download Size Routing**
   - Inspects codec metadata (`vcodec`, `acodec`, `ext`) before invoking `FFmpeg`. If already `H.264 + AAC` in `MP4`, skips transcoding and only runs fast remux (`-c copy -movflags +faststart`), cutting processing time by 80–95%.
   - Estimates final size pre-download to route `<= 50 MB` vs `50 MB – 2 GB` vs `> 2 GB (Reject)` immediately.

8. **`SMART-08`: Interactive Clip-Trimming & Playlist Guardrails**
   - Supports optional timestamp arguments (e.g., `https://youtube.com/... 01:15-02:30`) using `FFmpeg` input fast-seeking (`-ss` before `-i`) to extract just the requested clip—saving bandwidth and keeping long podcasts under Telegram limits.
   - Caps playlist/multi-video pages at 50 items per discovery to prevent memory/queue abuse.

### 6.1 Edge-Case Handling Matrix
| Edge Case | Detection | System Behavior |
|---|---|---|
| **Live Stream (Unbounded HLS/DASH)** | `is_live == True` in metadata | Reject early with clear message: *"Live streams cannot be extracted while broadcasting."* |
| **File > 2 GB** | Pre-download `filesize_approx` or post-download `stat()` | Abort before/after check, delete temp file, prompt user to pick a lower resolution or audio. |
| **0-Byte or Corrupt Output** | Post-FFmpeg `ffprobe` / `size == 0` check | Do not upload or cache; trigger fallback or report clean extraction failure. |
| **Duplicate Rapid Taps** | Redis idempotency lock `lock:cb:<token>` | Second tap is ignored silently via `answer_callback_query`. |
| **Bot/Worker Restart Mid-Job** | Startup recovery hook | Re-queues interrupted `DOWNLOADING` jobs or marks stale jobs `FAILED` with temp cleanup. |

---

## 7. Security, SSRF Protection, Worker Isolation & Auto-Cleanup Architecture

### 7.1 Multi-Layer SSRF & DNS Rebinding Defense (`core/security/url_validator.py`)
1. **Static URL Inspection:**
   - Parse with `urllib.parse.urlsplit`. Require `scheme in {"http", "https"}`. Reject embedded credentials (`user:pass@host`) unless explicitly sanitized, reject non-standard ports if configured (`ALLOW_NON_STANDARD_PORTS=false` by default, allowing `80, 443`).
2. **DNS Resolution & IP Blocklist:**
   - Resolve `hostname` via `socket.getaddrinfo` asynchronously.
   - Validate **every** returned IPv4/IPv6 address against `ipaddress` checks:
     - `is_private`, `is_loopback`, `is_link_local`, `is_multicast`, `is_reserved`, `is_unspecified`
     - Explicit CGNAT `100.64.0.0/10`
     - Explicit Cloud Metadata (`169.254.169.254`, `169.254.170.2`, `fd00:ec2::254`, `metadata.google.internal`)
     - Unwrap IPv4-mapped IPv6 (`::ffff:127.0.0.1`) before checking.
3. **Anti-DNS-Rebinding (IP Pinning):**
   - Pin the validated IP address directly into the `httpx` / `aiohttp` transport (`Host` header preserved, connecting directly to the validated IP) so a malicious authoritative DNS server cannot return a public IP on check #1 and `127.0.0.1` on connection #2.
4. **Redirect Hop Validation:**
   - Disable automatic redirects (`follow_redirects=False`). Manually inspect `Location` headers up to `MAX_REDIRECTS=5`, running the full SSRF validator on every hop.
5. **Playwright Network Interception (`worker-browser`):**
   - Attach `await page.route("**/*", ssrf_route_handler)` to every browser context. Every XHR, fetch, `<video>`, `<iframe>`, and stylesheet request is validated against the SSRF guard; blocked requests are aborted (`route.abort("blockedbyclient")`).

### 7.2 Log & Error Redaction (`core/security/redactor.py`)
- All `structlog` processors and exception formatters pass URLs and strings through `redact_sensitive_data()`:
  - Replaces values of sensitive query keys (`token`, `sig`, `signature`, `key`, `api_key`, `auth`, `password`, `cookie`, `expires`, `X-Amz-Signature`, `X-Amz-Credential`) with `[REDACTED]`.
  - Strips `Authorization` and `Cookie` headers from any debug dumps.

### 7.3 Worker Isolation & Resource Caps
- **Container Separation:** `bot`, `worker-fast`, `worker-browser`, `worker-mtproto`, and `cleanup-scheduler` run in separate Docker containers.
- **Browser Hardening (`Dockerfile.browser`):** Non-root `pwuser`, `--no-sandbox` avoided where `SYS_ADMIN` or seccomp allows (or Chromium user-namespace sandboxing), `shm_size: 1gb`, `--disable-dev-shm-usage`, strict `RLIMIT_AS` memory cap (e.g., 1.5 GB per browser job), hard 45s page timeout.
- **Subprocess Safety:** `yt-dlp` and `FFmpeg` are invoked via `asyncio.create_subprocess_exec` (never `shell=True`), with `--no-exec`, `--no-config`, and hard `asyncio.wait_for` timeouts (e.g., 15 min max download, 10 min max remux).

### 7.4 Auto-Cleanup Guarantee
- Every job creates `/var/lib/mediasaveo/jobs/<job_id>/`.
- `try ... finally: shutil.rmtree(job_dir, ignore_errors=True)` guarantees immediate cleanup on success, error, or cancellation.
- `cleanup_scheduler.py` runs every 15 minutes and deletes any directory in `/var/lib/mediasaveo/jobs/` older than `JOB_TEMP_TTL_SECONDS` (default: 3600s) whose `job_id` is not actively `PROCESSING`/`UPLOADING` in PostgreSQL.

---

## 8. Evidence-Based 1,000+ Website Compatibility Registry Design

To scale reliably to **1,000+ websites** without spaghetti code:

### 8.1 Three-Tier Provider Architecture
1. **Tier 1 — First-Class Platform Adapters (`core/providers/tier1/`):**
   - Dedicated adapters for top high-volume platforms (YouTube, Instagram, TikTok, X/Twitter, Reddit, Vimeo, Twitch, Facebook) handling platform-specific quirks (e.g., PO-Token/cookies fallback, carousel multi-video extraction, clean title formatting).
2. **Tier 2 — `yt-dlp` Extractor Registry (`core/providers/manifests/ytdlp_extractors.yaml`):**
   - Generated and maintained by `scripts/sync_ytdlp_registry.py` from `yt_dlp.extractor.gen_extractor_classes()`.
   - Maps 1,000+ supported `yt-dlp` extractors to normalized metadata: `provider_id`, `ie_name`, `domains`, `supports_audio`, `requires_cookies_for_stability`, `status` (`verified`, `experimental`, `disabled`).
3. **Tier 3 — Generic Webpage & Stream Discovery (`generic_html_adapter.py` + `browser_worker.py`):**
   - Handles arbitrary public websites via OpenGraph (`og:video`), JSON-LD (`VideoObject`), HTML5 `<video>`/`<source>`, and Playwright network sniffing for `.m3u8` (HLS) / `.mpd` (DASH) / `.mp4`.

### 8.2 Runtime Registry & Automated Verification Harness
- On startup, `core/providers/registry.py` loads YAML manifests and syncs with PostgreSQL `provider_registry` (preserving admin `/disable_provider` overrides and live 24h success rates).
- `scripts/verify_providers.py` runs:
  - **CI Mode (Offline/Deterministic):** Validates domain matching, manifest schema integrity, and mocked extractor fixture parsing across all 1,000+ entries.
  - **Canary Mode (Live/Scheduled):** Periodically tests a curated canary set of top 50–100 public URLs, updating `last_verified_at` and alerting admins if a major extractor breaks after an upstream site change.

---

## 9. Step-by-Step Phased Implementation Roadmap (Phase 0 – Phase 8)

### Phase 0: Project Skeleton, Tooling, Docker Compose & DB/Redis Bootstrap
- **Deliverables:** `pyproject.toml`, `Makefile`, `docker-compose.yml`, `core/config.py`, `core/logging.py`, `database/session.py`, `database/models.py`, initial Alembic migration, `core/queue/redis_client.py`.
- **Exit Gate:** `docker compose up -d postgres redis` healthy; `alembic upgrade head` succeeds cleanly; `pytest` runs with 0 errors.
- **Verification Tests:** Config validation unit tests; Postgres & Redis async connectivity smoke test.

### Phase 1: Security Foundation (SSRF Guard, URL Normalizer, Redactor)
- **Deliverables:** `core/security/url_validator.py` (IP blocklist, DNS pinning, redirect checker), `core/security/url_normalizer.py`, `core/security/redactor.py`, `core/security/cookies_manager.py`.
- **Exit Gate:** 100% pass on security test suite blocking localhost, RFC1918, `169.254.169.254`, IPv6 loopback, IPv4-mapped IPv6, and simulated DNS rebinding.
- **Verification Tests:** `tests/security/test_ssrf.py`, `tests/unit/test_url_normalizer.py`, `tests/unit/test_redactor.py`.

### Phase 2: Core Extraction & Media Processing Engine
- **Deliverables:** `core/media/models.py`, `core/providers/ytdlp_adapter.py`, `core/media/normalizer.py`, `core/media/ffmpeg_pipeline.py`, `core/media/smart_router.py`.
- **Exit Gate:** Given a mocked or public test URL, engine extracts normalized `FormatOption` list, downloads to isolated temp dir, remuxes via `FFmpeg` fast-path, and verifies output with `ffprobe`.
- **Verification Tests:** `tests/unit/test_format_normalizer.py`, `tests/integration/test_ffmpeg_pipeline.py`, `tests/integration/test_ytdlp_adapter.py`.

### Phase 3: Telegram Bot UI, FSM, Keyboards & Throttled Progress
- **Deliverables:** `bot/main.py`, `bot/dispatcher.py`, `bot/handlers/*`, `bot/keyboards/*`, `bot/middlewares/*`, `bot/ui/progress_updater.py`.
- **Exit Gate:** Bot starts in polling/webhook mode, accepts URLs, renders paginated item/format keyboards, rejects stale callbacks, and edits progress without hitting `RetryAfter`.
- **Verification Tests:** `aiogram` handler & callback unit tests with mocked Bot API; progress-throttling timing tests.

### Phase 4: Async Job Queue, Fast Worker, Isolation & Auto-Cleanup
- **Deliverables:** `core/queue/job_queue.py`, `workers/fast_worker.py`, `workers/sandbox.py`, `workers/cleanup_scheduler.py`.
- **Exit Gate:** End-to-end async flow works from Telegram message -> Redis queue -> Fast Worker -> Bot API delivery (`<= 50 MB`) -> immediate temp dir deletion; `/cancel` aborts subprocesses cleanly.
- **Verification Tests:** Integration test for job lifecycle, cancellation mid-download, and orphan temp directory reaping.

### Phase 5: Large File Delivery (50 MB – 2 GB MTProto Bridge) & `file_id` Cache
- **Deliverables:** `core/delivery/mtproto_client.py`, `core/delivery/router.py`, `workers/mtproto_worker.py`, `database/repositories/cache_repo.py` (`SMART-01`).
- **Exit Gate:** Files `> 50 MB` and `<= 2 GB` route to `worker-mtproto`, stream upload progress to Telegram, deliver directly in chat, and cache `telegram_file_id` for `< 1s` repeat delivery.
- **Verification Tests:** Delivery router threshold tests (49 MB vs 51 MB vs 2.1 GB); cache hit/invalidation integration tests.

### Phase 6: Isolated Playwright + Chromium Multi-Video Discovery Worker
- **Deliverables:** `deploy/Dockerfile.browser`, `workers/browser_worker.py`, `core/providers/generic_html_adapter.py` with `page.route()` SSRF filter.
- **Exit Gate:** Dynamic JS-rendered pages with multiple embedded `<video>` / `.m3u8` streams are discovered safely in the isolated container and presented as a paginated list in Telegram.
- **Verification Tests:** Local test HTML fixture with dynamic JS-injected video & blocked SSRF `fetch("http://169.254.169.254")` proving SSRF interception works inside Chromium.

### Phase 7: Smart Value-Add Features (Audio Toolkit, Inline Mode, Circuit Breaker)
- **Deliverables:** `SMART-03` (MP3/M4A + ID3 + Voice Note + Subtitles), `SMART-04` (`bot/handlers/inline_mode.py`), `SMART-06` (`core/queue/circuit_breaker.py` + format auto-fallback), `SMART-08` (clip-trimming).
- **Exit Gate:** Inline queries return cached media; audio/voice conversions include cover art/Opus formatting; simulated provider failures trip the circuit breaker and notify admin.
- **Verification Tests:** Unit/integration tests for Opus conversion, ID3 tagging, inline query responses, and circuit-breaker state transitions.

### Phase 8: 1,000+ Provider Registry, Admin Control Center & Production Hardening
- **Deliverables:** `scripts/sync_ytdlp_registry.py`, `core/providers/manifests/*`, `scripts/verify_providers.py`, `bot/handlers/admin.py` (`/admin`, `/stats`, `/jobs`, `/limits`, `/pause`, `/resume`, `/provider_status`, `/disable_provider`, `/cookies_status`), production `docker-compose.yml`.
- **Exit Gate:** Registry loads 1,000+ verified extractor entries; all admin commands enforce `ADMIN_USER_IDS` and write to `admin_audit_logs`; full test suite (`unit + integration + security`) passes.
- **Verification Tests:** Registry manifest validation across 1,000+ entries, admin RBAC & audit log tests, end-to-end Docker Compose smoke test.

---

## 10. Production `.env.example` & Ready-to-Use AI Execution Prompts

### 10.1 Production `.env.example`

```env
# === TELEGRAM BOT & MTPROTO CREDENTIALS ===
BOT_TOKEN=1234567890:ABCdefGHIjklMNOpqrsTUVwxyz
BOT_MODE=polling                          # polling | webhook
WEBHOOK_URL=                              # Required if BOT_MODE=webhook
WEBHOOK_SECRET=                           # Random 32+ char secret

# Required for 50 MB - 2 GB MTProto Direct Delivery (https://my.telegram.org)
TELEGRAM_API_ID=12345678
TELEGRAM_API_HASH=0123456789abcdef0123456789abcdef
MTPROTO_SESSION_NAME=mediasaveo_mtproto
MTPROTO_DUMP_CHAT_ID=                     # Optional private channel ID (-100...) for file_id bridging

# === ADMIN CONTROL CENTER ===
ADMIN_USER_IDS=123456789,987654321        # Comma-separated Telegram numeric user IDs
ADMIN_ALERT_CHAT_ID=123456789             # Target chat for circuit-breaker & health alerts

# === DATABASE & REDIS ===
POSTGRES_HOST=postgres
POSTGRES_PORT=5432
POSTGRES_DB=mediasaveo
POSTGRES_USER=mediasaveo
POSTGRES_PASSWORD=change_me_strong_password
DATABASE_URL=postgresql+asyncpg://mediasaveo:change_me_strong_password@postgres:5432/mediasaveo

REDIS_HOST=redis
REDIS_PORT=6379
REDIS_PASSWORD=change_me_redis_password
REDIS_URL=redis://:change_me_redis_password@redis:6379/0

# === WORKER ISOLATION, LIMITS & STORAGE ===
JOB_TEMP_ROOT=/var/lib/mediasaveo/jobs
JOB_TEMP_TTL_SECONDS=3600
MAX_FILE_SIZE_BYTES=2097152000            # 2000 MB (2 GB Telegram MTProto limit)
BOT_API_MAX_BYTES=51380224                # 49 MB safe threshold for standard Bot API
MAX_CONCURRENT_JOBS_PER_USER=2
USER_RATE_LIMIT_REQUESTS=10
USER_RATE_LIMIT_WINDOW_SECONDS=60
DOWNLOAD_TIMEOUT_SECONDS=900
FFMPEG_TIMEOUT_SECONDS=600
PLAYWRIGHT_TIMEOUT_SECONDS=45
PROGRESS_EDIT_INTERVAL_SECONDS=3.0

# === SECURITY & SSRF ===
ALLOW_NON_STANDARD_PORTS=false
MAX_REDIRECT_HOPS=5
LOG_LEVEL=INFO
LOG_FORMAT=json

# === OPTIONAL OPERATOR-MANAGED STABILITY FALLBACK ===
# Strictly operator-managed for public platform rate-limit stability (never end-user cookies)
OPERATOR_COOKIES_PATH=/run/secrets/cookies.txt
OPERATOR_PO_TOKEN=
```

### 10.2 Ready-to-Use AI Prompts

#### Prompt A: Phase-by-Phase Implementation Prompt
> **Copy & use for each phase:**  
> *"We are implementing **Phase [X]** of `TELEGRAM_BOT_MASTER_PLAN.md`. Read the master plan first and strictly follow its folder structure (`bot/`, `core/`, `workers/`, `database/`), requirement IDs, and security rules. Do NOT put any extraction or FFmpeg logic inside `bot/`. Implement only the exact deliverables for Phase [X], write the corresponding unit/integration/security tests, run `pytest` and `ruff`/`mypy`, and report the test output and exit gate verification."*

#### Prompt B: Security & SSRF Audit Prompt
> *"Act as a Principal Security Engineer. Audit `core/security/`, `core/providers/`, and `workers/browser_worker.py` against `SEC-01` through `SEC-08` in `TELEGRAM_BOT_MASTER_PLAN.md`. Specifically test for: (1) IPv4-mapped IPv6 bypasses (`::ffff:127.0.0.1`), (2) DNS rebinding TOCTOU gaps, (3) HTTP redirect chains to `169.254.169.254`, (4) Playwright `page.route()` bypasses, (5) `subprocess` shell injection, and (6) sensitive query-param leakage in logs. Add regression tests for any gaps found."*

#### Prompt C: Performance & Flood-Wait Stress Audit Prompt
> *"Act as a Senior Python Async Systems Engineer. Audit `bot/ui/progress_updater.py`, `core/delivery/mtproto_client.py`, and `workers/fast_worker.py` for event-loop blocking, `TelegramRetryAfter` handling, FFmpeg zero-reencode fast-path usage (`SMART-07`), and `try/finally` temp-directory cleanup. Verify under simulated concurrent load that no blocking I/O runs on the `aiogram` loop and zero orphaned temp directories remain."*
