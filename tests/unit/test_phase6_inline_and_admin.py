"""Unit tests for Inline Mode (SMART-04) and Telegram Admin Control Center (ADM-01..05)."""

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from aiogram.types import InlineQueryResultArticle, InlineQueryResultCachedVideo

from bot.handlers.admin import (
    handle_admin_stats,
    handle_cookies_status,
    handle_toggle_provider,
)
from bot.handlers.inline import handle_inline_query
from bot.middlewares.auth_admin import AdminOnlyFilter
from core.cache.media_cache import CachedMediaEntry, TwoTierMediaCache
from core.contracts.media import OutputKind
from core.providers.compatibility_registry import CompatibilityRegistry
from core.queue.circuit_breaker import ProviderCircuitBreaker


@pytest.mark.asyncio
async def test_inline_query_serves_cached_video_and_fallback_article() -> None:
    class _MemRedis:
        def __init__(self) -> None:
            self.d: dict[str, str] = {}

        async def get(self, k: str) -> str | None:
            return self.d.get(k)

        async def set(self, k: str, v: str, ex: int | None = None) -> bool:
            _ = ex
            self.d[k] = v
            return True

        async def delete(self, k: str) -> int:
            return 1 if self.d.pop(k, None) else 0

    from core.security.url_normalizer import normalize_url

    norm = normalize_url("https://youtube.com/watch?v=abc123&si=track")
    cache = TwoTierMediaCache(redis_client=_MemRedis(), repo=None)  # type: ignore[arg-type]
    await cache.put(
        url_hash=norm.url_hash,
        format_signature="mp4_720p",
        entry=CachedMediaEntry(
            telegram_file_id="vid_fid_1",
            telegram_file_unique_id="vid_uniq_1",
            media_type=OutputKind.VIDEO_MP4.value,
            file_size_bytes=5_000_000,
            duration_seconds=30,
        ),
    )

    registry = CompatibilityRegistry.load_from_manifests()

    # 1. Cache hit -> InlineQueryResultCachedVideo
    iq_hit = MagicMock()
    iq_hit.query = "https://youtube.com/watch?v=abc123"
    iq_hit.answer = AsyncMock()
    await handle_inline_query(
        iq_hit,
        media_cache=cache,
        compat_registry=registry,
        bot_username="mediasaveo_bot",
    )
    results_hit = iq_hit.answer.call_args.kwargs["results"]
    assert isinstance(results_hit[0], InlineQueryResultCachedVideo)
    assert results_hit[0].video_file_id == "vid_fid_1"

    # 2. Cache miss -> deep-link article
    iq_miss = MagicMock()
    iq_miss.query = "https://youtube.com/watch?v=uncached999"
    iq_miss.answer = AsyncMock()
    await handle_inline_query(
        iq_miss,
        media_cache=cache,
        compat_registry=registry,
        bot_username="mediasaveo_bot",
    )
    results_miss = iq_miss.answer.call_args.kwargs["results"]
    assert isinstance(results_miss[0], InlineQueryResultArticle)
    assert "YouTube" in results_miss[0].title


@pytest.mark.asyncio
async def test_admin_rbac_audit_logging_and_cookies_status(tmp_path: Path) -> None:
    flt = AdminOnlyFilter()
    non_admin_msg = MagicMock()
    non_admin_msg.from_user = SimpleNamespace(id=999)
    assert await flt(non_admin_msg, admin_user_ids=[111]) is False

    admin_msg = MagicMock()
    admin_msg.from_user = SimpleNamespace(id=111)
    admin_msg.answer = AsyncMock()
    assert await flt(admin_msg, admin_user_ids=[111]) is True

    admin_repo = MagicMock()
    admin_repo.get_stats_24h = AsyncMock(
        return_value={
            "total_jobs_24h": 42,
            "cache_hits_24h": 15,
            "failed_jobs_24h": 1,
            "active_jobs": 2,
            "cached_entries": 100,
        }
    )
    admin_repo.record_audit_log = AsyncMock()
    admin_repo.set_provider_status = AsyncMock()

    registry = CompatibilityRegistry.load_from_manifests()
    breaker = ProviderCircuitBreaker()

    await handle_admin_stats(
        admin_msg,
        admin_repo=admin_repo,
        redis_client=None,
        compat_registry=registry,
    )
    stats_text = admin_msg.answer.call_args.args[0]
    assert "Jobs (24h): <b>42</b>" in stats_text
    admin_repo.record_audit_log.assert_awaited_once_with(admin_user_id=111, command="/stats")

    # Disable provider & audit log
    admin_msg.text = "/disable_provider youtube"
    await handle_toggle_provider(
        admin_msg,
        compat_registry=registry,
        circuit_breaker=breaker,
        admin_repo=admin_repo,
    )
    assert registry.entries["youtube"].status == "disabled"
    admin_repo.set_provider_status.assert_awaited_once_with(
        provider_id="youtube",
        status="disabled",
    )

    # Cookies status check
    cookies_file = tmp_path / "cookies.txt"
    cookies_file.write_text(
        ".example.com\tTRUE\t/\tTRUE\t2000000000\tPREF\tsecret_val\n",
        encoding="utf-8",
    )
    settings = SimpleNamespace(operator_cookies_path=cookies_file)
    await handle_cookies_status(
        admin_msg,
        settings=settings,
        admin_repo=admin_repo,
    )
    cookies_text = admin_msg.answer.call_args.args[0]
    assert "HEALTHY" in cookies_text
    assert "secret_val" not in cookies_text
