# Media Saveo Linux VPS Deployment (`systemd`, Ubuntu 24.04 LTS, No Docker)

These unit files run Media Saveo directly from `/home/codera1ex/MediaSaveo/.venv` under user `codera1ex` with horizontal worker scaling.

## Quick Setup

1. Prepare directories and permissions on the VPS:

```bash
sudo mkdir -p /home/codera1ex/MediaSaveo /var/lib/mediasaveo/jobs
sudo chown -R codera1ex:codera1ex /home/codera1ex/MediaSaveo /var/lib/mediasaveo
```

2. Ensure `/home/codera1ex/MediaSaveo/.env` has production settings:
   - **Long-polling on bare VPS IP (recommended without domain/TLS):**
     - `BOT_MODE=polling`
     - `WEBHOOK_URL=` (blank)
     - `WEBHOOK_SECRET=` (blank)
   - **Optional HTTPS webhook mode (with domain + Nginx/Caddy):**
     - `BOT_MODE=webhook`
     - `WEBHOOK_URL=https://bot.example.com/telegram/webhook`
     - `WEBHOOK_SECRET=<random-secret>`
   - Neon PostgreSQL pooler `DATABASE_URL` (`DB_POOL_SIZE=5`, `DB_MAX_OVERFLOW=10`)
   - Upstash/Redis TLS `REDIS_URL=rediss://...` (`REDIS_MAX_CONNECTIONS=100`)
   - `JOB_TEMP_ROOT=/var/lib/mediasaveo/jobs`, `ENABLE_TMPFS_WORKSPACE=false`, `JOB_TEMP_TTL_SECONDS=1800`
   - Optional `OPERATOR_COOKIES_PATH=/home/codera1ex/MediaSaveo/cookies.txt` (or `/home/codera1ex/cookies.txt`), leave blank if unused; leave `OPERATOR_PO_TOKEN=` blank if unused.

3. Copy `.service` and `@.service` files to `/etc/systemd/system/`, reload, and start:

```bash
sudo cp deploy/systemd/*.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now mediasaveo-bot.service
sudo systemctl enable --now mediasaveo-cleanup.service
sudo systemctl enable --now mediasaveo-discovery@{1..2}.service
sudo systemctl enable --now mediasaveo-processing@{1..4}.service
sudo systemctl enable --now mediasaveo-browser@1.service
```

4. If using `BOT_MODE=webhook`, reverse proxy `https://bot.example.com/telegram/webhook` -> `http://127.0.0.1:8080/telegram/webhook` (and `/healthz`) via Nginx or Caddy.
