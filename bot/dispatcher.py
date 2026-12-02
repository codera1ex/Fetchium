"""aiogram Dispatcher factory and router registration."""

from aiogram import Dispatcher
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.fsm.storage.redis import RedisStorage
from redis.asyncio import Redis

from bot.handlers.admin import router as admin_router
from bot.handlers.callbacks import router as callbacks_router
from bot.handlers.inline import router as inline_router
from bot.handlers.start_help import router as start_help_router
from bot.handlers.status import router as status_router
from bot.handlers.urls import router as urls_router
from bot.middlewares.access_control import BanCheckMiddleware
from bot.middlewares.force_join import ForceJoinMiddleware
from bot.services.callback_store import CallbackStore, InMemoryCallbackStore, RedisCallbackStore
from bot.services.force_join import ForceJoinService
from bot.services.job_facade import BotJobService
from core.cache.media_cache import TwoTierMediaCache
from core.config import Settings
from core.providers.compatibility_registry import CompatibilityRegistry
from core.queue.circuit_breaker import ProviderCircuitBreaker
from database.repositories.admin_repo import AdminRepository
from database.repositories.group_repo import GroupRepository
from database.repositories.referral_repo import ReferralRepository
from database.repositories.user_repo import UserRepository


def create_dispatcher(
    redis_client: Redis | None = None,
    *,
    job_service: BotJobService | None = None,
    callback_store: CallbackStore | None = None,
    admin_user_ids: list[int] | None = None,
    admin_repo: AdminRepository | None = None,
    user_repo: UserRepository | None = None,
    group_repo: GroupRepository | None = None,
    referral_repo: ReferralRepository | None = None,
    circuit_breaker: ProviderCircuitBreaker | None = None,
    compat_registry: CompatibilityRegistry | None = None,
    media_cache: TwoTierMediaCache | None = None,
    force_join_service: ForceJoinService | None = None,
    settings: Settings | None = None,
    bot_started_at: float | None = None,
    bot_username: str | None = None,
) -> Dispatcher:
    """Create and configure the aiogram Dispatcher with all UI, inline, and admin routers."""
    storage = RedisStorage(redis=redis_client) if redis_client is not None else MemoryStorage()
    resolved_store = callback_store or (
        RedisCallbackStore(redis_client) if redis_client is not None else InMemoryCallbackStore()
    )

    dp = Dispatcher(
        storage=storage,
        job_service=job_service,
        callback_store=resolved_store,
        redis_client=redis_client,
        admin_user_ids=admin_user_ids or [],
        admin_repo=admin_repo,
        user_repo=user_repo,
        group_repo=group_repo,
        referral_repo=referral_repo,
        circuit_breaker=circuit_breaker,
        compat_registry=compat_registry,
        media_cache=media_cache,
        force_join_service=force_join_service,
        settings=settings,
        bot_started_at=bot_started_at,
        bot_username=bot_username,
    )
    ban_middleware = BanCheckMiddleware()
    dp.message.outer_middleware(ban_middleware)
    dp.callback_query.outer_middleware(ban_middleware)
    dp.inline_query.outer_middleware(ban_middleware)

    fj_middleware = ForceJoinMiddleware()
    dp.message.outer_middleware(fj_middleware)
    dp.callback_query.outer_middleware(fj_middleware)
    dp.inline_query.outer_middleware(fj_middleware)

    dp.include_router(admin_router)
    dp.include_router(start_help_router)
    dp.include_router(status_router)
    dp.include_router(callbacks_router)
    dp.include_router(inline_router)
    dp.include_router(urls_router)
    return dp
