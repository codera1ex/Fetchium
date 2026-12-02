"""Unit and integration tests for Referral & Star Rewards system."""

from __future__ import annotations

import copy
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from aiogram.exceptions import TelegramForbiddenError
from aiogram.filters import CommandObject
from aiogram.types import CallbackQuery, Message
from sqlalchemy.exc import IntegrityError

from bot.handlers.admin import (
    handle_admin_callback,
    handle_admin_deduct_stars,
    handle_admin_referrals,
    handle_unauthorized_admin_command,
)
from bot.handlers.referrals import handle_refer_callback, handle_refer_command
from bot.handlers.start_help import handle_start
from bot.keyboards.common import build_refer_keyboard, build_start_keyboard
from bot.middlewares.auth_admin import AdminOnlyFilter
from database.models import Referral, StarTransaction, User
from database.repositories.referral_repo import (
    MIN_STAR_WITHDRAWAL,
    REFERRAL_REWARD_STARS,
    ReferralRepository,
    StarDeductionError,
    parse_referral_referrer_id,
)


@dataclass
class _InMemoryDBState:
    users: dict[int, User] = field(default_factory=dict)
    referrals: list[Referral] = field(default_factory=list)
    star_transactions: list[StarTransaction] = field(default_factory=list)


class _ScalarResult:
    def __init__(self, rows: list[object]) -> None:
        self._rows = rows

    def all(self) -> list[object]:
        return list(self._rows)


class _ExecResult:
    def __init__(self, rows: list[object]) -> None:
        self._rows = rows

    def scalar_one_or_none(self) -> object | None:
        return self._rows[0] if self._rows else None

    def scalars(self) -> _ScalarResult:
        return _ScalarResult(self._rows)


class _FakeAsyncSession:
    """In-memory transactional AsyncSession enforcing DB constraints for ReferralRepository."""

    def __init__(self, state: _InMemoryDBState) -> None:
        self._live = state
        self._tx_snapshot: _InMemoryDBState | None = None
        self._working: _InMemoryDBState = copy.deepcopy(state)
        self._pending: list[object] = []

    @asynccontextmanager
    async def begin(self):
        self._tx_snapshot = copy.deepcopy(self._live)
        self._working = copy.deepcopy(self._live)
        self._pending.clear()
        try:
            yield self
            await self.flush()
            self._live.users = self._working.users
            self._live.referrals = self._working.referrals
            self._live.star_transactions = self._working.star_transactions
        except Exception:
            if self._tx_snapshot is not None:
                self._live.users = self._tx_snapshot.users
                self._live.referrals = self._tx_snapshot.referrals
                self._live.star_transactions = self._tx_snapshot.star_transactions
            raise

    @asynccontextmanager
    async def begin_nested(self):
        savepoint_state = copy.deepcopy(self._working)
        savepoint_pending = list(self._pending)
        try:
            yield self
            await self.flush()
        except Exception:
            self._working = savepoint_state
            self._pending = savepoint_pending
            raise

    def add(self, obj: object) -> None:
        self._pending.append(obj)

    async def get(self, model: type[object], pk: int) -> object | None:
        if model is User:
            return self._working.users.get(pk)
        return None

    async def flush(self) -> None:
        for obj in list(self._pending):
            if isinstance(obj, User):
                if int(obj.star_balance or 0) < 0 or int(obj.referral_count or 0) < 0:
                    raise IntegrityError("CHECK", {}, Exception("non-negative violated"))
                if obj.created_at is None:
                    obj.created_at = datetime.now(UTC)
                if obj.last_active_at is None:
                    obj.last_active_at = datetime.now(UTC)
                if obj.star_balance is None:
                    obj.star_balance = 0
                if obj.referral_count is None:
                    obj.referral_count = 0
                self._working.users[obj.telegram_user_id] = obj
            elif isinstance(obj, Referral):
                if obj.referrer_id == obj.referred_user_id:
                    raise IntegrityError("CHECK", {}, Exception("ck_referrals_no_self_referral"))
                if any(r.referred_user_id == obj.referred_user_id for r in self._working.referrals):
                    raise IntegrityError("UNIQUE", {}, Exception("uq_referrals_referred_user_id"))
                if obj.id is None:
                    obj.id = uuid4()
                self._working.referrals.append(obj)
            elif isinstance(obj, StarTransaction):
                if any(
                    tx.idempotency_key == obj.idempotency_key
                    for tx in self._working.star_transactions
                ):
                    raise IntegrityError("UNIQUE", {}, Exception("uq_star_tx_idempotency_key"))
                if obj.id is None:
                    obj.id = uuid4()
                self._working.star_transactions.append(obj)
        self._pending.clear()
        for user in self._working.users.values():
            if int(user.star_balance or 0) < 0:
                raise IntegrityError("CHECK", {}, Exception("ck_users_star_balance_non_negative"))

    async def execute(self, stmt: object) -> _ExecResult:
        sql_str = str(stmt)
        params = stmt.compile().params  # type: ignore[attr-defined]
        if "FROM users" in sql_str:
            if "telegram_user_id =" in sql_str:
                uid = int(next(iter(params.values())))
                found = self._working.users.get(uid)
                return _ExecResult([found] if found is not None else [])
            rows = [u for u in self._working.users.values() if int(u.referral_count or 0) > 0]
            rows.sort(
                key=lambda u: (
                    -int(u.referral_count or 0),
                    -int(u.star_balance or 0),
                    u.created_at or datetime.min.replace(tzinfo=UTC),
                )
            )
            limit_val = getattr(stmt, "_limit_clause", None)
            if limit_val is not None:
                rows = rows[: int(limit_val.value)]
            return _ExecResult(rows)
        if "FROM referrals" in sql_str and "referred_user_id =" in sql_str:
            ruid = int(next(iter(params.values())))
            matches = [r.id for r in self._working.referrals if r.referred_user_id == ruid]
            return _ExecResult(matches)
        if "FROM star_transactions" in sql_str:
            if "idempotency_key =" in sql_str:
                ikey = str(next(iter(params.values())))
                matches = [
                    tx for tx in self._working.star_transactions if tx.idempotency_key == ikey
                ]
                return _ExecResult(matches)
            rows = sorted(
                self._working.star_transactions,
                key=lambda tx: tx.created_at or datetime.min.replace(tzinfo=UTC),
                reverse=True,
            )
            limit_val = getattr(stmt, "_limit_clause", None)
            if limit_val is not None:
                rows = rows[: int(limit_val.value)]
            return _ExecResult(rows)
        return _ExecResult([])

    async def scalar(self, stmt: object) -> int:
        sql_str = str(stmt)
        params = stmt.compile().params  # type: ignore[attr-defined]
        if "FROM users" in sql_str and "star_balance >=" in sql_str:
            thresh = int(next(iter(params.values())))
            return sum(
                1 for u in self._working.users.values() if int(u.star_balance or 0) >= thresh
            )
        if "FROM users" in sql_str and "referral_count >" in sql_str:
            vals = list(params.values())
            rc = int(vals[0])
            sb = int(vals[-1])
            return sum(
                1
                for u in self._working.users.values()
                if int(u.referral_count or 0) > rc
                or (int(u.referral_count or 0) == rc and int(u.star_balance or 0) > sb)
            )
        if "sum(users.star_balance)" in sql_str:
            return sum(int(u.star_balance or 0) for u in self._working.users.values())
        if "count(referrals.id)" in sql_str:
            return len(self._working.referrals)
        if "sum(star_transactions.amount)" in sql_str:
            if "amount >" in sql_str:
                return sum(tx.amount for tx in self._working.star_transactions if tx.amount > 0)
            if "amount <" in sql_str:
                return sum(tx.amount for tx in self._working.star_transactions if tx.amount < 0)
        return 0


class _FakeSessionFactory:
    def __init__(self, state: _InMemoryDBState) -> None:
        self.state = state

    @asynccontextmanager
    async def __call__(self):
        yield _FakeAsyncSession(self.state)


def test_parse_referral_payload_and_schema_constraints() -> None:
    assert REFERRAL_REWARD_STARS == 2
    assert MIN_STAR_WITHDRAWAL == 15
    assert parse_referral_referrer_id("ref_123456") == 123456
    assert parse_referral_referrer_id("/start ref_98765") == 98765
    assert parse_referral_referrer_id("/start@MediaSaveoBot ref_42") == 42
    assert parse_referral_referrer_id("ref_0") is None
    assert parse_referral_referrer_id("ref_-5") is None
    assert parse_referral_referrer_id("ref_abc") is None
    assert parse_referral_referrer_id("/start") is None
    assert parse_referral_referrer_id(None) is None

    # DB schema constraints verify Single Referrer Forever, No Self-Referral, & Idempotency
    ref_constraints = {c.name for c in Referral.__table__.constraints}
    assert "uq_referrals_referred_user_id" in ref_constraints
    assert "ck_referrals_no_self_referral" in ref_constraints
    tx_constraints = {c.name for c in StarTransaction.__table__.constraints}
    assert "uq_star_tx_idempotency_key" in tx_constraints
    user_constraints = {c.name for c in User.__table__.constraints}
    assert "ck_users_star_balance_non_negative" in user_constraints


@pytest.mark.asyncio
async def test_referral_repository_anti_abuse_atomic_credits_deductions_and_leaderboard() -> None:
    db_state = _InMemoryDBState()
    repo = ReferralRepository(_FakeSessionFactory(db_state))  # type: ignore[arg-type]

    # 1. Self-referral is strictly rejected on a brand-new user
    self_res = await repo.register_start_and_apply_referral(
        referred_user_id=100,
        username="alice",
        first_name="Alice",
        referrer_id=100,
    )
    assert self_res.credited is False
    assert self_res.status == "self_referral_rejected"
    assert db_state.users[100].star_balance == 0
    assert db_state.users[100].referral_count == 0
    assert len(db_state.referrals) == 0

    # 2. Pre-existing user clicking another referrer's link NEVER credits referrer
    existing_join = await repo.register_start_and_apply_referral(
        referred_user_id=200,
        username="bob",
        first_name="Bob",
        referrer_id=None,
    )
    assert existing_join.is_new_user is True
    late_ref = await repo.register_start_and_apply_referral(
        referred_user_id=200,
        username="bob",
        first_name="Bob",
        referrer_id=100,
    )
    assert late_ref.credited is False
    assert late_ref.is_new_user is False
    assert late_ref.status == "existing_user"
    assert db_state.users[100].star_balance == 0

    # 3. Genuine new user clicking Alice's link credits +2 Stars once
    valid_ref = await repo.register_start_and_apply_referral(
        referred_user_id=301,
        username="charlie",
        first_name="Charlie",
        referrer_id=100,
    )
    assert valid_ref.credited is True
    assert valid_ref.stars_awarded == REFERRAL_REWARD_STARS == 2
    assert valid_ref.new_referrer_balance == 2
    assert valid_ref.new_referrer_count == 1

    # Duplicate click from same user (even trying a different referrer!) never credits again
    dup_click = await repo.register_start_and_apply_referral(
        referred_user_id=301,
        username="charlie",
        referrer_id=200,
    )
    assert dup_click.credited is False
    assert dup_click.status == "existing_user"
    assert db_state.users[200].star_balance == 0
    assert len(db_state.referrals) == 1

    # Invite 11 more unique users for Alice -> 12 referrals = 24 Stars (uncapped past 15 min)
    for uid in range(302, 313):
        res = await repo.register_start_and_apply_referral(
            referred_user_id=uid,
            username=f"u{uid}",
            first_name=f"User {uid}",
            referrer_id=100,
        )
        assert res.credited is True

    # Bob gets 2 valid referrals -> 4 Stars
    for uid in (401, 402):
        res = await repo.register_start_and_apply_referral(
            referred_user_id=uid,
            username=f"b{uid}",
            referrer_id=200,
        )
        assert res.credited is True

    # Verify Leaderboard Ordering (Alice #1 with 12 refs / 24 ⭐, Bob #2 with 2 refs / 4 ⭐)
    lb = await repo.list_top_referrers(limit=10)
    assert len(lb) == 2
    assert lb[0].user_id == 100 and lb[0].rank == 1 and lb[0].referral_count == 12
    assert lb[1].user_id == 200 and lb[1].rank == 2 and lb[1].referral_count == 2

    alice_summary = await repo.get_user_summary(100)
    assert alice_summary.star_balance == 24
    assert alice_summary.referral_count == 12
    assert alice_summary.rank == 1

    # 4. Atomic Admin Deduction + Idempotency + Insufficient Balance Guard
    with pytest.raises(StarDeductionError) as exc_low:
        await repo.deduct_stars(
            user_id=200,
            amount=10,
            admin_id=999,
            idempotency_key="payout:bob:1",
        )
    assert exc_low.value.code == "INSUFFICIENT_BALANCE"
    assert db_state.users[200].star_balance == 4

    with pytest.raises(StarDeductionError) as exc_missing:
        await repo.deduct_stars(
            user_id=999999,
            amount=5,
            admin_id=999,
            idempotency_key="payout:ghost:1",
        )
    assert exc_missing.value.code == "USER_NOT_FOUND"

    deduct_res = await repo.deduct_stars(
        user_id=100,
        amount=15,
        admin_id=999,
        idempotency_key="payout:alice:1",
        note="Telegram Stars gift sent",
    )
    assert deduct_res.applied is True
    assert deduct_res.balance_before == 24
    assert deduct_res.balance_after == 9
    assert db_state.users[100].star_balance == 9

    # Idempotent replay with same key must NOT deduct twice
    replay_res = await repo.deduct_stars(
        user_id=100,
        amount=15,
        admin_id=999,
        idempotency_key="payout:alice:1",
    )
    assert replay_res.applied is False
    assert replay_res.status == "duplicate_idempotent"
    assert db_state.users[100].star_balance == 9

    overview = await repo.get_referral_overview()
    assert overview["total_referrals"] == 14
    assert overview["total_stars_issued"] == 28
    assert overview["total_stars_redeemed"] == 15
    assert overview["outstanding_stars"] == 13
    assert overview["eligible_claimants"] == 0


@pytest.mark.asyncio
async def test_referral_handlers_deep_link_claim_leaderboard_and_admin_deduct() -> None:
    db_state = _InMemoryDBState()
    repo = ReferralRepository(_FakeSessionFactory(db_state))  # type: ignore[arg-type]

    bot = MagicMock()
    bot.id = 888001
    bot.get_me = AsyncMock(return_value=SimpleNamespace(username="MediaSaveoBot"))
    bot.get_chat = AsyncMock(return_value=SimpleNamespace(username="SaveoOwner"))
    bot.send_message = AsyncMock()

    # Register referrer (100) cleanly
    msg_ref = MagicMock(spec=Message)
    msg_ref.from_user = SimpleNamespace(id=100, first_name="Alice", username="alice")
    msg_ref.chat = SimpleNamespace(id=100, type="private", title=None, username="alice")
    msg_ref.text = "/start"
    msg_ref.bot = bot
    msg_ref.answer = AsyncMock()
    msg_ref.answer_photo = AsyncMock()
    await handle_start(msg_ref, referral_repo=repo)

    # New user (501) clicks /start ref_100; referrer's bot DM blocked -> still succeeds!
    bot.send_message = AsyncMock(
        side_effect=TelegramForbiddenError(method=MagicMock(), message="bot was blocked by user")
    )
    msg_new = MagicMock(spec=Message)
    msg_new.from_user = SimpleNamespace(id=501, first_name="Newbie", username="newbie")
    msg_new.chat = SimpleNamespace(id=501, type="private", title=None, username="newbie")
    msg_new.text = "/start ref_100"
    msg_new.bot = bot
    msg_new.answer = AsyncMock()
    msg_new.answer_photo = AsyncMock()
    await handle_start(
        msg_new,
        command=CommandObject(prefix="/", command="start", args="ref_100"),
        referral_repo=repo,
    )
    msg_new.answer_photo.assert_awaited_once()
    new_user_caption = msg_new.answer_photo.call_args.kwargs["caption"]
    assert "You were referred by" in new_user_caption
    assert "Alice (@alice)" in new_user_caption
    assert "<code>100</code>" in new_user_caption
    assert db_state.users[100].star_balance == 2

    # Second referral notifies referrer with Name, ID, +2 Stars & balance
    bot.send_message = AsyncMock()
    msg_new2 = MagicMock(spec=Message)
    msg_new2.from_user = SimpleNamespace(id=502, first_name="Nova", username="nova_u")
    msg_new2.chat = SimpleNamespace(id=502, type="private", title=None, username="nova_u")
    msg_new2.text = "/start ref_100"
    msg_new2.bot = bot
    msg_new2.answer = AsyncMock()
    msg_new2.answer_photo = AsyncMock()
    await handle_start(
        msg_new2,
        command=CommandObject(prefix="/", command="start", args="ref_100"),
        referral_repo=repo,
    )
    bot.send_message.assert_awaited_once()
    ref_notify_html = bot.send_message.call_args.kwargs["text"]
    assert bot.send_message.call_args.kwargs["chat_id"] == 100
    assert "Nova (@nova_u)" in ref_notify_html
    assert "<code>502</code>" in ref_notify_html
    assert "+2 Stars" in ref_notify_html
    assert "4 Stars" in ref_notify_html

    # /start inline keyboard contains Refer & Earn button
    start_kb = build_start_keyboard()
    assert any(btn.callback_data == "menu:refer" for row in start_kb.inline_keyboard for btn in row)

    # /refer shows user link, balance (no x/15 cap), Share, Top Referrers, and Claim Reward
    refer_msg = MagicMock(spec=Message)
    refer_msg.from_user = SimpleNamespace(id=100, first_name="Alice", username="alice")
    refer_msg.bot = bot
    refer_msg.answer = AsyncMock()
    await handle_refer_command(refer_msg, referral_repo=repo)
    refer_text = refer_msg.answer.call_args.kwargs["text"]
    assert "https://t.me/MediaSaveoBot?start=ref_100" in refer_text
    assert "<b>4 Stars</b>" in refer_text
    assert "/15" not in refer_text

    # Claim below 15 Stars triggers helpful alert without x/15 cap wording
    cb = MagicMock(spec=CallbackQuery)
    cb.from_user = SimpleNamespace(id=100, first_name="Alice", username="alice")
    cb.bot = bot
    cb.message = MagicMock(spec=Message)
    cb.message.photo = None
    cb.message.edit_text = AsyncMock()
    cb.answer = AsyncMock()

    cb.data = "ref:claim"
    await handle_refer_callback(cb, referral_repo=repo)
    alert_text = cb.answer.call_args.args[0]
    assert "11 more Stars" in alert_text
    assert "/15" not in alert_text
    assert cb.answer.call_args.kwargs["show_alert"] is True

    # Accumulate past 15 Stars (12 referrals = 24 Stars) and verify uncapped UI
    for uid in range(503, 513):
        await repo.register_start_and_apply_referral(referred_user_id=uid, referrer_id=100)
    await handle_refer_command(refer_msg, referral_repo=repo)
    uncapped_refer_text = refer_msg.answer.call_args.kwargs["text"]
    assert "Ready to Claim (<b>24 Stars</b> available)" in uncapped_refer_text
    assert "/15" not in uncapped_refer_text

    settings = SimpleNamespace(
        admin_user_ids=[999],
        admin_contact_username=None,
        admin_alert_chat_id=None,
    )
    cb.answer.reset_mock()
    await handle_refer_callback(
        cb,
        referral_repo=repo,
        settings=settings,  # type: ignore[arg-type]
    )
    claim_html = cb.message.edit_text.call_args.kwargs["text"]
    claim_kb = cb.message.edit_text.call_args.kwargs["reply_markup"]
    assert "SaveoOwner" in claim_html
    assert "<b>24 Stars</b>" in claim_html
    assert claim_kb.inline_keyboard[0][0].url == "https://t.me/SaveoOwner"

    # Leaderboard callback renders ranked users
    cb.data = "ref:top"
    await handle_refer_callback(cb, referral_repo=repo)
    lb_html = cb.message.edit_text.call_args.kwargs["text"]
    assert "Top Referrers Leaderboard" in lb_html
    assert "@alice" in lb_html
    assert "<b>12</b> refs" in lb_html

    # Keyboard builder sanity: Share + Leaderboard + Claim fit cleanly
    r_kb = build_refer_keyboard(
        referral_link="https://t.me/MediaSaveoBot?start=ref_100",
        star_balance=24,
    )
    assert "t.me/share/url" in (r_kb.inline_keyboard[0][0].url or "")

    # Admin RBAC rejects non-admin /deductstars, allows admin /deductstars and /referrals
    flt = AdminOnlyFilter()
    non_admin = MagicMock(spec=Message)
    non_admin.from_user = SimpleNamespace(id=100)
    non_admin.chat = SimpleNamespace(id=100)
    non_admin.text = "/deductstars 100 15"
    non_admin.answer = AsyncMock()
    assert await flt(non_admin, admin_user_ids=[999]) is False
    await handle_unauthorized_admin_command(non_admin)
    await handle_admin_deduct_stars(
        non_admin,
        referral_repo=repo,
        admin_user_ids=[999],
    )
    non_admin.answer.assert_not_awaited()
    assert db_state.users[100].star_balance == 24

    admin_repo = MagicMock()
    admin_repo.record_audit_log = AsyncMock()
    admin_msg = MagicMock(spec=Message)
    admin_msg.from_user = SimpleNamespace(id=999)
    admin_msg.chat = SimpleNamespace(id=999)
    admin_msg.message_id = 42
    admin_msg.text = "/deductstars 100 15 Sent Telegram gift"
    admin_msg.bot = bot
    admin_msg.answer = AsyncMock()

    await handle_admin_deduct_stars(
        admin_msg,
        referral_repo=repo,
        admin_repo=admin_repo,
        admin_user_ids=[999],
    )
    deduct_html = admin_msg.answer.call_args.args[0]
    assert "<code>24 ⭐</code> → <b>9 ⭐</b>" in deduct_html
    assert db_state.users[100].star_balance == 9
    admin_repo.record_audit_log.assert_awaited()

    await handle_admin_referrals(
        admin_msg,
        referral_repo=repo,
        admin_repo=admin_repo,
        admin_user_ids=[999],
    )
    admin_ref_html = admin_msg.answer.call_args.args[0]
    assert "Referrals &amp; Star Payouts" in admin_ref_html
    assert "Paid Out: <b>15 ⭐</b>" in admin_ref_html

    adm_cb = MagicMock(spec=CallbackQuery)
    adm_cb.from_user = SimpleNamespace(id=999)
    adm_cb.data = "adm:referrals"
    adm_cb.bot = bot
    adm_cb.message = MagicMock(spec=Message)
    adm_cb.message.edit_text = AsyncMock()
    adm_cb.answer = AsyncMock()
    await handle_admin_callback(
        adm_cb,
        admin_repo=admin_repo,
        referral_repo=repo,
        admin_user_ids=[999],
    )
    assert "Referrals &amp; Star Payouts" in adm_cb.message.edit_text.call_args.args[0]
