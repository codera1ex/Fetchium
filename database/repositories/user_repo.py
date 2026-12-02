"""Async repository for Telegram user records."""

from datetime import UTC, datetime

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from database.models import User


class UserRepository:
    """Data access for Telegram users."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def upsert_user(
        self,
        telegram_user_id: int,
        username: str | None = None,
        *,
        first_name: str | None = None,
    ) -> User:
        """Create or update a user's profile fields and last_active_at timestamp."""
        async with self._session_factory() as session:
            user = await session.get(User, telegram_user_id)
            now = datetime.now(UTC)
            if user is None:
                user = User(
                    telegram_user_id=telegram_user_id,
                    username=username,
                    first_name=first_name[:128] if first_name else None,
                    last_active_at=now,
                )
                session.add(user)
            else:
                if username is not None:
                    user.username = username
                if first_name is not None:
                    user.first_name = first_name[:128]
                user.last_active_at = now
            await session.commit()
            await session.refresh(user)
            return user

    async def get_user(self, telegram_user_id: int) -> User | None:
        """Fetch a user by Telegram ID."""
        async with self._session_factory() as session:
            stmt = select(User).where(User.telegram_user_id == telegram_user_id)
            result = await session.execute(stmt)
            return result.scalar_one_or_none()

    async def count_users(self) -> int:
        """Return total number of registered users."""
        async with self._session_factory() as session:
            count = await session.scalar(select(func.count(User.telegram_user_id)))
            return int(count or 0)

    async def list_broadcast_user_ids(self) -> list[int]:
        """Return Telegram user IDs eligible for admin broadcast (non-banned)."""
        async with self._session_factory() as session:
            stmt = (
                select(User.telegram_user_id)
                .where(User.is_banned.is_(False))
                .order_by(User.created_at.asc())
            )
            result = await session.execute(stmt)
            return [int(uid) for uid in result.scalars().all()]
