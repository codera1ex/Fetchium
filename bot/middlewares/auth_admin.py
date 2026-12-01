"""Admin RBAC helper and aiogram filter for owner-only commands (ADM-01)."""

from aiogram.filters import BaseFilter
from aiogram.types import CallbackQuery, Message


def is_admin_user(user_id: int | None, admin_user_ids: list[int] | set[int]) -> bool:
    """Return True strictly when user_id is in the configured ADMIN_USER_IDS allowlist."""
    if user_id is None:
        return False
    return user_id in admin_user_ids


class AdminOnlyFilter(BaseFilter):
    """aiogram Filter enforcing ADMIN_USER_IDS RBAC."""

    async def __call__(
        self,
        event: Message | CallbackQuery,
        admin_user_ids: list[int] | None = None,
    ) -> bool:
        user_id = event.from_user.id if event.from_user else None
        return is_admin_user(user_id, admin_user_ids or [])
