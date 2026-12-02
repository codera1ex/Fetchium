"""Atomic, idempotent repository for referrals, Star credits, leaderboard, and payouts."""

import re
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import func, or_, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from database.models import Referral, StarTransaction, User

REFERRAL_REWARD_STARS = 2
MIN_STAR_WITHDRAWAL = 15

_REF_PAYLOAD_RE = re.compile(r"^ref_([1-9][0-9]{0,19})$")


def parse_referral_referrer_id(raw: str | None) -> int | None:
    """Parse `/start ref_<telegram_id>` or `ref_<telegram_id>` payload safely."""
    if not raw or not isinstance(raw, str):
        return None
    cleaned = raw.strip()
    if not cleaned:
        return None
    if cleaned.startswith("/start"):
        parts = cleaned.split(maxsplit=1)
        cleaned = parts[1].strip() if len(parts) > 1 else ""
    match = _REF_PAYLOAD_RE.match(cleaned)
    if not match:
        return None
    try:
        uid = int(match.group(1))
        return uid if uid > 0 else None
    except ValueError:
        return None


@dataclass(frozen=True, slots=True)
class ReferralOutcome:
    """Result of atomic user registration and optional referral attribution."""

    credited: bool
    is_new_user: bool
    status: str
    referrer_id: int | None = None
    referrer_name: str | None = None
    referrer_username: str | None = None
    referred_user_id: int | None = None
    referred_name: str | None = None
    referred_username: str | None = None
    stars_awarded: int = 0
    new_referrer_balance: int | None = None
    new_referrer_count: int | None = None


@dataclass(frozen=True, slots=True)
class StarDeductionResult:
    """Result of an atomic admin Star deduction transaction."""

    applied: bool
    status: str
    user_id: int
    amount: int
    balance_before: int
    balance_after: int
    transaction_id: UUID | None = None
    idempotency_key: str = ""


class StarDeductionError(Exception):
    """Domain error raised when a Star deduction cannot proceed cleanly."""

    def __init__(
        self,
        code: str,
        detail: str,
        *,
        balance_before: int | None = None,
    ) -> None:
        super().__init__(detail)
        self.code = code
        self.detail = detail
        self.balance_before = balance_before


@dataclass(frozen=True, slots=True)
class ReferralUserSummary:
    """User's current referral statistics and Star balance."""

    user_id: int
    star_balance: int
    referral_count: int
    rank: int | None = None


@dataclass(frozen=True, slots=True)
class LeaderboardEntry:
    """Public top-referrer row for the in-bot leaderboard."""

    rank: int
    user_id: int
    username: str | None
    first_name: str | None
    referral_count: int
    star_balance: int


class ReferralRepository:
    """Transactional data access for referrals and Star credit/payout ledger."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def register_start_and_apply_referral(
        self,
        *,
        referred_user_id: int,
        username: str | None = None,
        first_name: str | None = None,
        referrer_id: int | None = None,
        reward_stars: int = REFERRAL_REWARD_STARS,
    ) -> ReferralOutcome:
        """Atomically register/touch a user and credit a valid new-user referral once."""
        now = datetime.now(UTC)
        clean_first = first_name[:128] if first_name else None

        async with self._session_factory() as session, session.begin():
            existing_user = (
                await session.execute(
                    select(User).where(User.telegram_user_id == referred_user_id).with_for_update()
                )
            ).scalar_one_or_none()

            if existing_user is not None:
                if username is not None:
                    existing_user.username = username
                if clean_first is not None:
                    existing_user.first_name = clean_first
                existing_user.last_active_at = now
                return ReferralOutcome(
                    credited=False,
                    is_new_user=False,
                    status="existing_user" if referrer_id is not None else "existing_user_no_ref",
                )

            new_user = User(
                telegram_user_id=referred_user_id,
                username=username,
                first_name=clean_first,
                last_active_at=now,
            )
            session.add(new_user)
            await session.flush()

            if referrer_id is None:
                return ReferralOutcome(
                    credited=False,
                    is_new_user=True,
                    status="new_user_no_ref",
                )

            if referrer_id <= 0 or referrer_id == referred_user_id:
                return ReferralOutcome(
                    credited=False,
                    is_new_user=True,
                    status="self_referral_rejected",
                    referrer_id=referrer_id,
                )

            referrer = (
                await session.execute(
                    select(User).where(User.telegram_user_id == referrer_id).with_for_update()
                )
            ).scalar_one_or_none()
            if referrer is None:
                return ReferralOutcome(
                    credited=False,
                    is_new_user=True,
                    status="referrer_not_found",
                    referrer_id=referrer_id,
                )

            idem_key = f"ref:{referred_user_id}"
            existing_ref = (
                await session.execute(
                    select(Referral.id).where(Referral.referred_user_id == referred_user_id)
                )
            ).scalar_one_or_none()
            existing_tx = (
                await session.execute(
                    select(StarTransaction.id).where(StarTransaction.idempotency_key == idem_key)
                )
            ).scalar_one_or_none()
            if existing_ref is not None or existing_tx is not None:
                return ReferralOutcome(
                    credited=False,
                    is_new_user=True,
                    status="already_referred",
                    referrer_id=referrer_id,
                )

            try:
                async with session.begin_nested():
                    session.add(
                        Referral(
                            referrer_id=referrer_id,
                            referred_user_id=referred_user_id,
                            stars_awarded=reward_stars,
                            created_at=now,
                        )
                    )
                    session.add(
                        StarTransaction(
                            user_id=referrer_id,
                            amount=reward_stars,
                            tx_type="referral_credit",
                            idempotency_key=idem_key,
                            note=f"Referral bonus for user {referred_user_id}",
                            created_at=now,
                        )
                    )
                    referrer.star_balance = int(referrer.star_balance or 0) + reward_stars
                    referrer.referral_count = int(referrer.referral_count or 0) + 1
                    await session.flush()
            except IntegrityError:
                return ReferralOutcome(
                    credited=False,
                    is_new_user=True,
                    status="already_referred",
                    referrer_id=referrer_id,
                )

            return ReferralOutcome(
                credited=True,
                is_new_user=True,
                status="credited",
                referrer_id=referrer_id,
                referrer_name=referrer.first_name,
                referrer_username=referrer.username,
                referred_user_id=referred_user_id,
                referred_name=clean_first,
                referred_username=username,
                stars_awarded=reward_stars,
                new_referrer_balance=int(referrer.star_balance),
                new_referrer_count=int(referrer.referral_count),
            )

    async def deduct_stars(
        self,
        *,
        user_id: int,
        amount: int,
        admin_id: int,
        idempotency_key: str,
        note: str | None = None,
    ) -> StarDeductionResult:
        """Atomically deduct Stars from a user's balance with idempotency & non-negative guard."""
        if amount <= 0:
            raise StarDeductionError("INVALID_AMOUNT", "Deduction amount must be positive.")

        clean_key = idempotency_key.strip()[:128]
        if not clean_key:
            raise StarDeductionError("INVALID_IDEMPOTENCY", "Idempotency key is required.")

        async with self._session_factory() as session, session.begin():
            existing_tx = (
                await session.execute(
                    select(StarTransaction).where(StarTransaction.idempotency_key == clean_key)
                )
            ).scalar_one_or_none()
            if existing_tx is not None:
                user_cur = await session.get(User, user_id)
                cur_bal = int(user_cur.star_balance) if user_cur is not None else 0
                return StarDeductionResult(
                    applied=False,
                    status="duplicate_idempotent",
                    user_id=user_id,
                    amount=abs(int(existing_tx.amount)),
                    balance_before=cur_bal,
                    balance_after=cur_bal,
                    transaction_id=existing_tx.id,
                    idempotency_key=clean_key,
                )

            user = (
                await session.execute(
                    select(User).where(User.telegram_user_id == user_id).with_for_update()
                )
            ).scalar_one_or_none()
            if user is None:
                raise StarDeductionError(
                    "USER_NOT_FOUND",
                    f"User {user_id} was not found in the database.",
                )

            balance_before = int(user.star_balance or 0)
            if balance_before < amount:
                raise StarDeductionError(
                    "INSUFFICIENT_BALANCE",
                    f"User {user_id} has {balance_before} Stars, cannot deduct {amount}.",
                    balance_before=balance_before,
                )

            balance_after = balance_before - amount
            user.star_balance = balance_after
            tx = StarTransaction(
                user_id=user_id,
                amount=-amount,
                tx_type="admin_payout",
                idempotency_key=clean_key,
                admin_id=admin_id,
                note=note.strip()[:256] if note and note.strip() else "Admin Stars payout",
                created_at=datetime.now(UTC),
            )
            session.add(tx)
            await session.flush()

            return StarDeductionResult(
                applied=True,
                status="deducted",
                user_id=user_id,
                amount=amount,
                balance_before=balance_before,
                balance_after=balance_after,
                transaction_id=tx.id,
                idempotency_key=clean_key,
            )

    async def get_user_summary(self, user_id: int) -> ReferralUserSummary:
        """Return user's current star_balance, referral_count, and leaderboard rank."""
        async with self._session_factory() as session:
            user = await session.get(User, user_id)
            if user is None:
                return ReferralUserSummary(user_id=user_id, star_balance=0, referral_count=0)
            ref_count = int(user.referral_count or 0)
            star_bal = int(user.star_balance or 0)
            rank: int | None = None
            if ref_count > 0:
                ahead = await session.scalar(
                    select(func.count(User.telegram_user_id)).where(
                        or_(
                            User.referral_count > ref_count,
                            (User.referral_count == ref_count) & (User.star_balance > star_bal),
                        )
                    )
                )
                rank = int(ahead or 0) + 1
            return ReferralUserSummary(
                user_id=user_id,
                star_balance=star_bal,
                referral_count=ref_count,
                rank=rank,
            )

    async def list_top_referrers(self, *, limit: int = 10) -> list[LeaderboardEntry]:
        """Return top referrers ordered by referral count desc, balance desc."""
        async with self._session_factory() as session:
            stmt = (
                select(User)
                .where(User.referral_count > 0)
                .order_by(
                    User.referral_count.desc(),
                    User.star_balance.desc(),
                    User.created_at.asc(),
                )
                .limit(limit)
            )
            rows = list((await session.execute(stmt)).scalars().all())
            return [
                LeaderboardEntry(
                    rank=idx + 1,
                    user_id=int(u.telegram_user_id),
                    username=u.username,
                    first_name=u.first_name,
                    referral_count=int(u.referral_count),
                    star_balance=int(u.star_balance),
                )
                for idx, u in enumerate(rows)
            ]

    async def get_referral_overview(self) -> dict[str, int]:
        """Return aggregate referral & Star ledger metrics for Admin Control Center."""
        async with self._session_factory() as session:
            total_referrals = await session.scalar(select(func.count(Referral.id)))
            total_issued = await session.scalar(
                select(func.coalesce(func.sum(StarTransaction.amount), 0)).where(
                    StarTransaction.amount > 0
                )
            )
            total_redeemed_raw = await session.scalar(
                select(func.coalesce(func.sum(StarTransaction.amount), 0)).where(
                    StarTransaction.amount < 0
                )
            )
            outstanding_stars = await session.scalar(
                select(func.coalesce(func.sum(User.star_balance), 0))
            )
            eligible_claimants = await session.scalar(
                select(func.count(User.telegram_user_id)).where(
                    User.star_balance >= MIN_STAR_WITHDRAWAL
                )
            )
            return {
                "total_referrals": int(total_referrals or 0),
                "total_stars_issued": int(total_issued or 0),
                "total_stars_redeemed": abs(int(total_redeemed_raw or 0)),
                "outstanding_stars": int(outstanding_stars or 0),
                "eligible_claimants": int(eligible_claimants or 0),
            }

    async def list_recent_transactions(self, *, limit: int = 5) -> list[StarTransaction]:
        """Return recent Star ledger transactions ordered newest-first."""
        async with self._session_factory() as session:
            stmt = select(StarTransaction).order_by(StarTransaction.created_at.desc()).limit(limit)
            return list((await session.execute(stmt)).scalars().all())
