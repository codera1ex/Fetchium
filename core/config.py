"""Application configuration loaded and validated via Pydantic Settings."""

from functools import lru_cache
from pathlib import Path
from typing import Annotated, Any, Literal

from pydantic import AliasChoices, BeforeValidator, Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict


def _parse_int_list(value: Any) -> list[int]:
    if value is None or value == "":
        return []
    if isinstance(value, int):
        return [value]
    if isinstance(value, list):
        return [int(item) for item in value]
    if isinstance(value, str):
        parts = [part.strip() for part in value.split(",") if part.strip()]
        return [int(part) for part in parts]
    raise ValueError("Expected comma-separated integers or list of integers.")


AdminIdList = Annotated[list[int], NoDecode, BeforeValidator(_parse_int_list)]


class Settings(BaseSettings):
    """Typed, validated runtime configuration for Media Saveo."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    # Telegram Bot & Bot-Token MTProto (ADR-001: strictly bot-token auth)
    bot_token: SecretStr = Field(..., description="Telegram Bot API token from @BotFather")
    bot_mode: Literal["polling", "webhook"] = "polling"
    webhook_url: str | None = None
    webhook_secret: SecretStr | None = None
    webhook_host: str = "0.0.0.0"
    webhook_port: int = Field(default=8080, ge=1, le=65535)
    webhook_path: str = "/telegram/webhook"

    telegram_api_id: int | None = None
    telegram_api_hash: SecretStr | None = None
    mtproto_session_name: str = "mediasaveo_mtproto"
    mtproto_dump_chat_id: int | None = None
    inline_dump_chat_id: int | None = None

    # Admin Control Center
    admin_user_ids: AdminIdList = Field(default_factory=list)
    admin_alert_chat_id: int | None = None
    admin_contact_username: str | None = None

    # Automated PostgreSQL Backups
    backup_dir: Path = Path("/home/RAGHU/backups")
    backup_chat_id: int | None = None

    # Force-Join Channel Gate & Optional Stickers
    force_join_channel_id: str | None = None
    force_join_channel_url: str | None = None
    sticker_welcome_id: str | None = None
    sticker_locked_id: str | None = None
    sticker_success_id: str | None = None

    # PostgreSQL & Redis
    database_url: str = "postgresql+asyncpg://mediasaveo:change_me@localhost:5432/mediasaveo"
    db_pool_size: int = Field(default=5, ge=1, le=200)
    db_max_overflow: int = Field(default=10, ge=0, le=200)
    db_pool_recycle_seconds: int = Field(default=300, ge=30, le=3600)
    db_connect_timeout_seconds: int = Field(default=20, ge=1, le=120)
    db_statement_timeout_ms: int = Field(default=15_000, ge=1_000, le=120_000)

    redis_url: str = "redis://:change_me@localhost:6379/0"
    redis_max_connections: int = Field(default=100, ge=5, le=2_000)
    redis_socket_timeout_seconds: float = Field(default=15.0, ge=2.0, le=120.0)
    redis_socket_connect_timeout_seconds: float = Field(default=5.0, ge=1.0, le=60.0)
    redis_health_check_interval_seconds: int = Field(default=30, ge=5, le=300)

    # Worker Isolation, Limits & Storage
    job_temp_root: Path = Path("/var/lib/mediasaveo/jobs")
    enable_tmpfs_workspace: bool = False
    job_temp_ttl_seconds: int = Field(default=3600, ge=60)
    discovery_cache_ttl_seconds: int = Field(default=900, ge=30, le=86_400)
    media_cache_ttl_days: int = Field(default=7, ge=1, le=365)
    max_file_size_bytes: int = Field(default=2_097_152_000, ge=1_048_576)
    bot_api_max_bytes: int = Field(default=51_380_224, ge=1_048_576)
    max_concurrent_jobs_per_user: int = Field(default=2, ge=1, le=10)
    max_queue_depth: int = Field(default=5_000, ge=10, le=100_000)
    singleflight_lock_ttl_seconds: int = Field(default=120, ge=10, le=1_800)
    singleflight_wait_seconds: float = Field(default=15.0, ge=0.0, le=120.0)
    user_rate_limit_requests: int = Field(default=10, ge=1)
    user_rate_limit_window_seconds: int = Field(default=60, ge=1)
    download_timeout_seconds: int = Field(default=900, ge=30)
    ffmpeg_timeout_seconds: int = Field(default=600, ge=30)
    playwright_timeout_seconds: int = Field(default=45, ge=5)
    progress_edit_interval_seconds: float = Field(default=3.0, ge=1.0, le=30.0)
    ytdlp_concurrent_fragments: int = Field(default=6, ge=1, le=16)
    ytdlp_http_chunk_size: int = Field(default=10_485_760, ge=0)
    ytdlp_external_downloader: str | None = "auto"
    bot_api_upload_timeout_seconds: int = Field(default=180, ge=15, le=900)
    stale_request_max_age_seconds: int = Field(default=120, ge=10, le=86_400)

    # Security & Logging
    allow_non_standard_ports: bool = False
    max_redirect_hops: int = Field(default=5, ge=0, le=10)
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    log_format: Literal["json", "console"] = "json"

    # Optional Operator-Managed Stability Fallback
    operator_cookies_path: Path | None = None
    operator_po_token: SecretStr | None = None
    operator_youtube_proxy_url: str | None = None
    operator_terabox_proxy_url: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            "operator_terabox_proxy_url",
            "terabox_proxy_url",
            "OPERATOR_TERABOX_PROXY_URL",
            "TERABOX_PROXY_URL",
        ),
    )
    operator_terabox_cookie: SecretStr | None = Field(
        default=None,
        validation_alias=AliasChoices(
            "operator_terabox_cookie",
            "terabox_cookie",
            "OPERATOR_TERABOX_COOKIE",
            "TERABOX_COOKIE",
        ),
    )

    @field_validator(
        "webhook_url",
        "webhook_secret",
        "telegram_api_id",
        "telegram_api_hash",
        "mtproto_dump_chat_id",
        "inline_dump_chat_id",
        "admin_alert_chat_id",
        "admin_contact_username",
        "backup_chat_id",
        "force_join_channel_id",
        "force_join_channel_url",
        "sticker_welcome_id",
        "sticker_locked_id",
        "sticker_success_id",
        "ytdlp_external_downloader",
        "operator_po_token",
        "operator_youtube_proxy_url",
        "operator_terabox_proxy_url",
        "operator_terabox_cookie",
        mode="before",
    )
    @classmethod
    def _empty_str_to_none(cls, value: Any) -> Any:
        if isinstance(value, str):
            cleaned = value.strip()
            if len(cleaned) >= 2 and cleaned[0] == cleaned[-1] and cleaned[0] in {"'", '"'}:
                cleaned = cleaned[1:-1].strip()
            if not cleaned:
                return None
            return cleaned
        return value

    @field_validator("operator_cookies_path", mode="before")
    @classmethod
    def _empty_path_to_none(cls, value: Any) -> Any:
        if isinstance(value, str):
            cleaned = value.strip()
            if len(cleaned) >= 2 and cleaned[0] == cleaned[-1] and cleaned[0] in {"'", '"'}:
                cleaned = cleaned[1:-1].strip()
            if not cleaned:
                return None
            return str(Path(cleaned).expanduser()) if cleaned.startswith("~") else cleaned
        return value

    @field_validator("backup_dir", mode="before")
    @classmethod
    def _normalize_backup_dir(cls, value: Any) -> Any:
        if value is None:
            return Path("/home/RAGHU/backups")
        if isinstance(value, str):
            cleaned = value.strip()
            if len(cleaned) >= 2 and cleaned[0] == cleaned[-1] and cleaned[0] in {"'", '"'}:
                cleaned = cleaned[1:-1].strip()
            if not cleaned:
                return Path("/home/RAGHU/backups")
            return str(Path(cleaned).expanduser()) if cleaned.startswith("~") else cleaned
        return value


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached Settings singleton."""
    return Settings()
