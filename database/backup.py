"""Async PostgreSQL backup service using pg_dump, streaming gzip, and 7-file retention."""

import asyncio
import contextlib
import os
import zlib
from dataclasses import dataclass
from datetime import UTC, datetime
from html import escape
from pathlib import Path
from urllib.parse import unquote, urlsplit, urlunsplit

from aiogram import Bot
from aiogram.exceptions import TelegramRetryAfter
from aiogram.types import FSInputFile

from core.config import Settings
from core.security.redactor import redact_sensitive_text

DEFAULT_BACKUP_RETENTION = 7
DAILY_BACKUP_LAST_RUN_KEY = "backup:daily:last_run"
DAILY_BACKUP_LOCK_KEY = "backup:daily:lock"
DAILY_BACKUP_INTERVAL_SECONDS = 86_400


class DatabaseBackupError(RuntimeError):
    """Raised when creating or storing a PostgreSQL backup fails."""


@dataclass(frozen=True, slots=True)
class BackupArtifact:
    """Metadata describing a completed compressed PostgreSQL dump."""

    file_path: Path
    size_bytes: int
    pruned_count: int
    created_at: datetime


def parse_pg_dump_target(database_url: str) -> tuple[str, dict[str, str]]:
    """Return (sanitized_pg_dsn_without_password, extra_env) for pg_dump."""
    raw = database_url.strip()
    if not raw:
        raise DatabaseBackupError("DATABASE_URL is empty.")

    parts = urlsplit(raw)
    scheme_base = parts.scheme.split("+", 1)[0].lower()
    if scheme_base not in {"postgresql", "postgres"}:
        raise DatabaseBackupError(
            f"Unsupported database scheme for pg_dump: {parts.scheme or 'unknown'}."
        )

    username = unquote(parts.username) if parts.username else None
    password = unquote(parts.password) if parts.password is not None else None
    host = parts.hostname or "localhost"
    port = parts.port

    host_part = f"[{host}]" if ":" in host and not host.startswith("[") else host
    if port is not None:
        host_part = f"{host_part}:{port}"
    netloc = f"{username}@{host_part}" if username else host_part

    clean_dsn = urlunsplit(("postgresql", netloc, parts.path, parts.query, ""))
    extra_env: dict[str, str] = {}
    if password:
        extra_env["PGPASSWORD"] = password
    return clean_dsn, extra_env


def prune_old_backups(
    backup_dir: Path,
    *,
    keep_last: int = DEFAULT_BACKUP_RETENTION,
) -> int:
    """Keep the newest keep_last mediasaveo_backup_*.sql.gz files and delete older ones."""
    if not backup_dir.exists() or not backup_dir.is_dir():
        return 0

    retention = max(1, keep_last)
    files: list[Path] = [p for p in backup_dir.glob("mediasaveo_backup_*.sql.gz") if p.is_file()]
    files.sort(key=lambda p: (p.stat().st_mtime_ns, p.name), reverse=True)
    pruned = 0
    for stale in files[retention:]:
        try:
            stale.unlink(missing_ok=True)
            pruned += 1
        except OSError:
            continue
    return pruned


def _unique_backup_path(backup_dir: Path, stamp: str) -> Path:
    base = backup_dir / f"mediasaveo_backup_{stamp}.sql.gz"
    if not base.exists():
        return base
    for idx in range(1, 100):
        candidate = backup_dir / f"mediasaveo_backup_{stamp}_{idx}.sql.gz"
        if not candidate.exists():
            return candidate
    raise DatabaseBackupError("Could not allocate unique backup filename.")


async def create_postgres_backup(
    *,
    database_url: str,
    backup_dir: Path,
    keep_last: int = DEFAULT_BACKUP_RETENTION,
    timeout_seconds: float = 300.0,
) -> BackupArtifact:
    """Run pg_dump asynchronously, gzip-compress to backup_dir, and enforce retention."""
    clean_dsn, extra_env = parse_pg_dump_target(database_url)
    backup_dir.mkdir(parents=True, exist_ok=True)

    now = datetime.now(UTC)
    stamp = now.strftime("%Y%m%d_%H%M%S")
    final_path = _unique_backup_path(backup_dir, stamp)
    tmp_path = backup_dir / f".{final_path.name}.tmp"

    sub_env = os.environ.copy()
    sub_env.update(extra_env)

    try:
        proc = await asyncio.create_subprocess_exec(
            "pg_dump",
            "--format=plain",
            "--no-owner",
            "--no-acl",
            f"--dbname={clean_dsn}",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=sub_env,
        )
    except FileNotFoundError as exc:
        raise DatabaseBackupError(
            "pg_dump binary was not found on PATH (install postgresql-client)."
        ) from exc
    except OSError as exc:
        raise DatabaseBackupError(
            f"Failed to launch pg_dump: {redact_sensitive_text(str(exc))}"
        ) from exc

    raw_stdout_bytes = 0
    compressor = zlib.compressobj(level=6, method=zlib.DEFLATED, wbits=16 + zlib.MAX_WBITS)

    async def _stream_stdout_gzip() -> None:
        nonlocal raw_stdout_bytes
        if proc.stdout is None:
            return
        with tmp_path.open("wb") as handle:
            while True:
                chunk = await proc.stdout.read(65_536)
                if not chunk:
                    break
                raw_stdout_bytes += len(chunk)
                compressed = compressor.compress(chunk)
                if compressed:
                    handle.write(compressed)
            tail = compressor.flush()
            if tail:
                handle.write(tail)

    async def _read_stderr() -> bytes:
        if proc.stderr is None:
            return b""
        return await proc.stderr.read()

    try:
        _, stderr_bytes = await asyncio.wait_for(
            asyncio.gather(_stream_stdout_gzip(), _read_stderr()),
            timeout=timeout_seconds,
        )
        returncode = await asyncio.wait_for(proc.wait(), timeout=15.0)
    except TimeoutError as exc:
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        with contextlib.suppress(Exception):
            await proc.wait()
        tmp_path.unlink(missing_ok=True)
        raise DatabaseBackupError("pg_dump timed out before completing.") from exc
    except asyncio.CancelledError:
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        with contextlib.suppress(Exception):
            await proc.wait()
        tmp_path.unlink(missing_ok=True)
        raise
    except Exception as exc:
        with contextlib.suppress(ProcessLookupError):
            proc.kill()
        with contextlib.suppress(Exception):
            await proc.wait()
        tmp_path.unlink(missing_ok=True)
        raise DatabaseBackupError(
            f"pg_dump stream error: {redact_sensitive_text(str(exc))}"
        ) from exc

    if returncode != 0:
        tmp_path.unlink(missing_ok=True)
        err_msg = redact_sensitive_text(stderr_bytes.decode("utf-8", errors="replace").strip())
        detail = err_msg[:300] if err_msg else f"pg_dump exited with code {returncode}."
        raise DatabaseBackupError(detail)

    if raw_stdout_bytes <= 0 or not tmp_path.exists():
        tmp_path.unlink(missing_ok=True)
        raise DatabaseBackupError("pg_dump produced an empty dump.")

    tmp_path.replace(final_path)
    size_bytes = final_path.stat().st_size
    pruned = prune_old_backups(backup_dir, keep_last=keep_last)
    return BackupArtifact(
        file_path=final_path,
        size_bytes=size_bytes,
        pruned_count=pruned,
        created_at=now,
    )


def resolve_backup_chat_id(
    settings: Settings | None,
    *,
    requesting_chat_id: int | None = None,
) -> int | None:
    """Resolve destination Telegram chat ID for database backups."""
    if settings is not None and settings.backup_chat_id is not None:
        return settings.backup_chat_id
    if requesting_chat_id is not None:
        return requesting_chat_id
    if settings is not None:
        if settings.admin_user_ids:
            return settings.admin_user_ids[0]
        if settings.admin_alert_chat_id is not None:
            return settings.admin_alert_chat_id
    return None


def _format_bytes(size_bytes: int) -> str:
    if size_bytes >= 1024 * 1024:
        return f"{size_bytes / (1024 * 1024):.2f} MB"
    if size_bytes >= 1024:
        return f"{size_bytes / 1024:.1f} KB"
    return f"{size_bytes} B"


async def send_backup_document(
    *,
    bot: Bot,
    chat_id: int,
    artifact: BackupArtifact,
    trigger_label: str,
) -> None:
    """Upload compressed PostgreSQL backup to Telegram with FloodWait retry."""
    doc = FSInputFile(artifact.file_path, filename=artifact.file_path.name)
    caption = (
        f"💾 <b>PostgreSQL Database Backup</b> (<code>{escape(trigger_label)}</code>)\n"
        "<blockquote>"
        f"• <b>File:</b> <code>{escape(artifact.file_path.name)}</code>\n"
        f"• <b>Size:</b> <code>{_format_bytes(artifact.size_bytes)}</code>\n"
        f"• <b>Created:</b> <code>{artifact.created_at.strftime('%Y-%m-%d %H:%M:%S UTC')}</code>\n"
        f"• <b>Pruned Old:</b> <code>{artifact.pruned_count}</code>"
        "</blockquote>"
    )
    try:
        await bot.send_document(chat_id=chat_id, document=doc, caption=caption)
    except TelegramRetryAfter as exc:
        await asyncio.sleep(min(float(exc.retry_after) + 0.5, 15.0))
        await bot.send_document(
            chat_id=chat_id,
            document=FSInputFile(artifact.file_path, filename=artifact.file_path.name),
            caption=caption,
        )
