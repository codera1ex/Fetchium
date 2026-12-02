"""Async repository for Telegram group membership, interaction, and download analytics."""

from datetime import UTC, datetime, timedelta

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from database.models import TelegramGroup


class GroupRepository:
    """Data access for tracked Telegram groups and supergroups."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def upsert_group(
        self,
        telegram_chat_id: int,
        *,
        title: str | None = None,
        chat_type: str = "supergroup",
        username: str | None = None,
        is_active: bool = True,
        increment_interaction: bool = False,
        increment_download: bool = False,
    ) -> TelegramGroup:
        """Create or update group membership, metadata, and activity counters."""
        async with self._session_factory() as session:
            now = datetime.now(UTC)
            group = await session.get(TelegramGroup, telegram_chat_id)
            clean_title = title[:256] if title else None
            clean_username = username[:64] if username else None
            if group is None:
                group = TelegramGroup(
                    telegram_chat_id=telegram_chat_id,
                    title=clean_title,
                    chat_type=chat_type[:32],
                    username=clean_username,
                    is_active=is_active,
                    total_interactions=1 if increment_interaction else 0,
                    total_downloads=1 if increment_download else 0,
                    added_at=now,
                    last_active_at=now,
                    removed_at=None if is_active else now,
                )
                session.add(group)
            else:
                if clean_title is not None:
                    group.title = clean_title
                if chat_type:
                    group.chat_type = chat_type[:32]
                if clean_username is not None:
                    group.username = clean_username
                group.is_active = is_active
                group.removed_at = None if is_active else now
                group.last_active_at = now
                if increment_interaction:
                    group.total_interactions = int(group.total_interactions or 0) + 1
                if increment_download:
                    group.total_downloads = int(group.total_downloads or 0) + 1
            await session.commit()
            await session.refresh(group)
            return group

    async def mark_group_removed(self, telegram_chat_id: int) -> None:
        """Mark a group inactive when the bot leaves or is kicked."""
        async with self._session_factory() as session:
            now = datetime.now(UTC)
            group = await session.get(TelegramGroup, telegram_chat_id)
            if group is None:
                group = TelegramGroup(
                    telegram_chat_id=telegram_chat_id,
                    is_active=False,
                    added_at=now,
                    last_active_at=now,
                    removed_at=now,
                )
                session.add(group)
            else:
                group.is_active = False
                group.removed_at = now
            await session.commit()

    async def record_group_download(
        self,
        telegram_chat_id: int,
        *,
        title: str | None = None,
        chat_type: str = "supergroup",
    ) -> TelegramGroup | None:
        """Record a completed media download inside a group chat."""
        if telegram_chat_id >= 0:
            return None
        return await self.upsert_group(
            telegram_chat_id,
            title=title,
            chat_type=chat_type,
            is_active=True,
            increment_interaction=True,
            increment_download=True,
        )

    async def count_active_groups(self) -> int:
        """Return count of groups where the bot is currently active."""
        async with self._session_factory() as session:
            count = await session.scalar(
                select(func.count(TelegramGroup.telegram_chat_id)).where(
                    TelegramGroup.is_active.is_(True)
                )
            )
            return int(count or 0)

    async def count_daily_active_groups(self, *, hours: int = 24) -> int:
        """Return count of active groups with activity within the last `hours`."""
        since = datetime.now(UTC) - timedelta(hours=hours)
        async with self._session_factory() as session:
            count = await session.scalar(
                select(func.count(TelegramGroup.telegram_chat_id)).where(
                    TelegramGroup.is_active.is_(True),
                    TelegramGroup.last_active_at >= since,
                )
            )
            return int(count or 0)
