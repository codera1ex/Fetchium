"""Regression and security tests for Phase 1 P0 fixes."""

import asyncio
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from aiogram.types import CallbackQuery, Message

from bot.handlers.admin import handle_toggle_provider
from bot.handlers.start_help import handle_force_join_verify, handle_start
from bot.handlers.urls import handle_url_message
from bot.middlewares.access_control import BanCheckMiddleware
from bot.middlewares.force_join import ForceJoinMiddleware
from bot.services.callback_store import InMemoryCallbackStore
from bot.services.delivery_transport import AiogramDeliveryTransport
from bot.services.force_join import ForceJoinService
from bot.services.orchestrator import OrchestratorJobService
from core.config import Settings
from core.contracts.media import (
    DiscoveryCountKind,
    DiscoveryResult,
    MediaFormat,
    MediaItem,
    OutputKind,
    ProcessedOutput,
    ProcessingRequest,
)
from core.delivery.mtproto_client import BotTokenMTProtoUploader
from core.errors.taxonomy import ErrorCode, MediaSaveoError
from core.processing.ffmpeg_processor import FFmpegProcessor
from core.processing.workspace import resolve_fast_temp_root
from core.providers.compatibility_registry import CompatibilityRegistry
from core.providers.gallery_adapter import GalleryDlAdapter
from core.providers.terabox_provider import TeraboxProvider
from core.providers.ytdlp_adapter import YtDlpAdapter
from core.queue.circuit_breaker import ProviderCircuitBreaker
from core.queue.job_queue import (
    PROVIDER_DISABLED_KEY,
    DiscoveryTask,
    ProcessingTask,
    RedisJobQueue,
)
from core.security.ssrf import validate_url as real_validate_url
from database.repositories.referral_repo import ReferralOutcome, ReferralRepository
from database.repositories.user_repo import UserRepository
from workers.discovery_worker import process_discovery_task
from workers.processing_worker import process_media_task


def _make_settings(**overrides: object) -> Settings:
    defaults: dict[str, object] = {
        "bot_token": "123456:TEST_TOKEN",
        "database_url": "postgresql+asyncpg://user:pass@localhost/db",
    }
    defaults.update(overrides)
    return Settings(_env_file=None, **defaults)  # type: ignore[arg-type]


class _InMemoryRedis:
    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.sets: dict[str, set[str]] = {}
        self.expiry: dict[str, int] = {}
        self.eval_calls: int = 0
        self.published: list[str] = []

    async def get(self, key: str) -> str | None:
        return self.kv.get(key)

    async def set(self, key: str, value: str, ex: int | None = None) -> bool:
        self.kv[key] = value
        if ex is not None:
            self.expiry[key] = ex
        return True

    async def setex(self, key: str, ttl: int, value: str) -> bool:
        self.kv[key] = value
        self.expiry[key] = ttl
        return True

    async def delete(self, *keys: str) -> int:
        deleted = 0
        for key in keys:
            if key in self.kv:
                del self.kv[key]
                deleted += 1
        return deleted

    async def getdel(self, key: str) -> str | None:
        return self.kv.pop(key, None)

    async def sadd(self, key: str, *members: str) -> int:
        bucket = self.sets.setdefault(key, set())
        before = len(bucket)
        for m in members:
            bucket.add(str(m))
        return len(bucket) - before

    async def srem(self, key: str, *members: str) -> int:
        bucket = self.sets.setdefault(key, set())
        removed = 0
        for m in members:
            if str(m) in bucket:
                bucket.remove(str(m))
                removed += 1
        return removed

    async def smembers(self, key: str) -> set[str]:
        return set(self.sets.get(key, set()))

    async def sismember(self, key: str, member: str) -> bool:
        return str(member) in self.sets.get(key, set())

    async def scard(self, key: str) -> int:
        return len(self.sets.get(key, set()))

    async def llen(self, _key: str) -> int:
        return 0

    async def publish(self, _channel: str, payload: str) -> int:
        self.published.append(payload)
        return 1

    async def eval(self, _script: str, _numkeys: int, key: str, ttl_raw: str) -> int:
        self.eval_calls += 1
        nxt = int(self.kv.get(key, "0")) + 1
        self.kv[key] = str(nxt)
        if nxt == 1:
            self.expiry[key] = int(ttl_raw)
        return nxt


# ---------------------------------------------------------------------------
# 1. BUG-003 — Force-Join preserves referral attribution across verify / start
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_bug003_force_join_preserves_referral_across_verify_and_start() -> None:
    redis = _InMemoryRedis()
    svc = ForceJoinService(
        channel_id="-100123",
        channel_url="https://t.me/mediasaveo_updates",
        redis_client=redis,  # type: ignore[arg-type]
    )
    bot = MagicMock()
    bot.get_chat_member = AsyncMock(return_value=SimpleNamespace(status="left"))
    bot.send_sticker = AsyncMock()
    bot.send_message = AsyncMock()

    # Step 1: Blocked /start ref_777 must store pending referrer and block handler
    mw = ForceJoinMiddleware()
    msg = MagicMock(spec=Message)
    msg.text = "/start ref_777"
    msg.from_user = SimpleNamespace(id=501, first_name="NewUser", username="newbie")
    msg.chat = SimpleNamespace(id=501, type="private", title=None, username=None)
    msg.answer = AsyncMock()
    handler = AsyncMock()

    await mw(
        handler,
        msg,
        {
            "bot": bot,
            "force_join_service": svc,
            "settings": _make_settings(),
        },
    )
    handler.assert_not_awaited()
    assert redis.kv.get("fj:pending_ref:501") == "777"

    # Step 2: User joins and clicks "I Joined" (fj:verify) -> atomic referral + 2-way notify
    bot.get_chat_member = AsyncMock(return_value=SimpleNamespace(status="member"))
    verify_msg = MagicMock(spec=Message)
    verify_msg.chat = SimpleNamespace(id=501, type="private", title=None, username=None)
    verify_msg.edit_text = AsyncMock()
    cb = MagicMock(spec=CallbackQuery)
    cb.from_user = SimpleNamespace(id=501, first_name="NewUser", username="newbie")
    cb.bot = bot
    cb.message = verify_msg
    cb.answer = AsyncMock()

    outcome = ReferralOutcome(
        credited=True,
        is_new_user=True,
        status="credited",
        referrer_id=777,
        stars_awarded=2,
        new_referrer_balance=14,
        new_referrer_count=7,
        referrer_name="Alice",
        referrer_username="alice",
        referred_name="NewUser",
        referred_username="newbie",
    )
    referral_repo = MagicMock(spec=ReferralRepository)
    referral_repo.register_start_and_apply_referral = AsyncMock(return_value=outcome)

    await handle_force_join_verify(
        cb,
        force_join_service=svc,
        referral_repo=referral_repo,
        redis_client=redis,  # type: ignore[arg-type]
    )

    referral_repo.register_start_and_apply_referral.assert_awaited_once_with(
        referred_user_id=501,
        username="newbie",
        first_name="NewUser",
        referrer_id=777,
    )
    assert "fj:pending_ref:501" not in redis.kv
    edited_text = verify_msg.edit_text.call_args.kwargs["text"]
    assert "referred by" in edited_text.lower()
    bot.send_message.assert_awaited_once()
    assert bot.send_message.call_args.kwargs["chat_id"] == 777

    # Self-referral on blocked /start must NOT be stored; re-/start pops pending ref
    self_msg = MagicMock(spec=Message)
    self_msg.text = "/start ref_502"
    self_msg.from_user = SimpleNamespace(id=502, first_name="Self", username=None)
    self_msg.chat = SimpleNamespace(id=502, type="private", title=None, username=None)
    self_msg.answer = AsyncMock()
    await mw(handler, self_msg, {"bot": bot, "force_join_service": svc})
    assert "fj:pending_ref:502" not in redis.kv

    await svc.store_pending_referrer(503, 888)
    plain_start = MagicMock(spec=Message)
    plain_start.text = "/start"
    plain_start.from_user = SimpleNamespace(id=503, first_name="Late", username="late")
    plain_start.chat = SimpleNamespace(id=503, type="private", title=None, username=None)
    plain_start.bot = bot
    plain_start.answer_photo = AsyncMock()
    plain_start.answer = AsyncMock()
    referral_repo.register_start_and_apply_referral.reset_mock()
    await handle_start(
        plain_start,
        force_join_service=svc,
        referral_repo=referral_repo,
        redis_client=redis,  # type: ignore[arg-type]
    )
    assert referral_repo.register_start_and_apply_referral.call_args.kwargs["referrer_id"] == 888


# ---------------------------------------------------------------------------
# 2. SEC-003 — Strict TeraBox Cookie Hostname Allowlist
# ---------------------------------------------------------------------------


def test_sec003_terabox_cookie_strict_hostname_allowlist() -> None:
    provider = TeraboxProvider(operator_terabox_cookie="ndus=secret_cookie_token; csrfToken=xyz")
    assert provider._cookie_header_for_url("https://1024terabox.com/s/1abcd") is not None
    assert provider._cookie_header_for_url("https://d.1024tera.com/file/123") is not None
    assert provider._cookie_header_for_url("https://pcs.baidupcs.com/rest/2.0") is not None
    assert provider._cookie_header_for_url("https://cdn1.teraboxcdn.com/dl/obj") is not None

    # Lookalike / attacker hosts containing substrings must NEVER receive cookies
    assert provider._cookie_header_for_url("https://evil-terabox.com/steal") is None
    assert provider._cookie_header_for_url("https://terabox.attacker.io/steal") is None
    assert provider._cookie_header_for_url("https://my1024tera-cdn.net/leak") is None
    assert provider._cookie_header_for_url("https://baidupcs.evil.org/collect") is None
    assert provider._cookie_header_for_url("https://dubox-phishing.com/collect") is None


# ---------------------------------------------------------------------------
# 3. REL-003 — Temp workspaces default to disk, never /dev/shm
# ---------------------------------------------------------------------------


def test_rel003_temp_workspace_defaults_off_tmpfs() -> None:
    settings = _make_settings()
    assert settings.enable_tmpfs_workspace is False
    configured = Path("/var/lib/mediasaveo/jobs")
    assert settings.job_temp_root == configured
    assert resolve_fast_temp_root(configured) == configured

    env_example = Path(".env.example").read_text(encoding="utf-8")
    assert "ENABLE_TMPFS_WORKSPACE=false" in env_example
    proc_unit = Path("deploy/systemd/mediasaveo-processing@.service").read_text(encoding="utf-8")
    clean_unit = Path("deploy/systemd/mediasaveo-cleanup.service").read_text(encoding="utf-8")
    assert "/dev/shm" not in proc_unit
    assert "/dev/shm" not in clean_unit


# ---------------------------------------------------------------------------
# 4. BUG-007 — yt-dlp download and retry enforce noplaylist=True & preserve proxy
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_bug007_ytdlp_download_enforces_noplaylist_and_keeps_youtube_proxy(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import yt_dlp  # type: ignore[import-untyped]

    seen_opts: list[dict[str, object]] = []

    def fake_dl_with_retry(self: YtDlpAdapter, _url: str, opts: dict[str, object]) -> Path:
        _ = self
        seen_opts.append(dict(opts))
        if len(seen_opts) == 1:
            raise yt_dlp.utils.DownloadError("HTTP Error 416: Requested range not satisfiable")
        out = tmp_path / "video.mp4"
        out.write_bytes(b"mp4bytes")
        return out

    monkeypatch.setattr(YtDlpAdapter, "_download_sync", fake_dl_with_retry)
    monkeypatch.setattr("core.providers.ytdlp_adapter.validate_url", AsyncMock(return_value=None))

    adapter = YtDlpAdapter(operator_youtube_proxy_url="socks5h://127.0.0.1:40000")
    fmt = MediaFormat(
        format_id="22",
        format_signature="mp4_720p",
        label="720p",
        ext="mp4",
        output_kind=OutputKind.VIDEO_MP4,
    )
    req = ProcessingRequest(
        job_id="j-nopl",
        provider_id="ytdlp",
        source_url="https://www.youtube.com/watch?v=dQw4w9WgXcQ&list=PL12345",
        selected_format=fmt,
        output_kind=OutputKind.VIDEO_MP4,
    )
    result_path = await adapter.download(req, tmp_path)
    assert result_path.exists()
    assert len(seen_opts) >= 2
    for attempt_opts in seen_opts:
        assert attempt_opts.get("noplaylist") is True
        assert attempt_opts.get("playlist_items") == "1"
        assert attempt_opts.get("proxy") == "socks5h://127.0.0.1:40000"


# ---------------------------------------------------------------------------
# 5. BUG-010 — Zero shared mutable state races across concurrent tasks
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_bug010_concurrent_tasks_do_not_clobber_message_ids_or_metadata(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A. AiogramDeliveryTransport isolation
    bot = MagicMock()

    async def slow_send_video(*, chat_id: int, **_kwargs: object) -> SimpleNamespace:
        await asyncio.sleep(0.02 if chat_id == 1 else 0.005)
        return SimpleNamespace(
            message_id=chat_id * 1000,
            video=SimpleNamespace(file_id=f"f{chat_id}", file_unique_id=f"u{chat_id}"),
        )

    bot.send_video = AsyncMock(side_effect=slow_send_video)
    transport = AiogramDeliveryTransport(bot)
    vid1 = tmp_path / "a.mp4"
    vid2 = tmp_path / "b.mp4"
    vid1.write_bytes(b"a")
    vid2.write_bytes(b"b")

    async def _send_and_pop(cid: int, path: Path) -> tuple[int, ...]:
        await transport.send_output_bot_api(
            chat_id=cid,
            output=ProcessedOutput(
                file_path=path,
                output_kind=OutputKind.VIDEO_MP4,
                file_size_bytes=path.stat().st_size,
            ),
        )
        return transport.pop_last_message_ids()

    ids1, ids2 = await asyncio.gather(_send_and_pop(1, vid1), _send_and_pop(2, vid2))
    assert ids1 == (1000,)
    assert ids2 == (2000,)

    # B. BotTokenMTProtoUploader concurrent start lock + isolated message IDs
    start_calls = 0

    class _FakeClient:
        async def start(self, *, bot_token: str) -> None:
            nonlocal start_calls
            _ = bot_token
            start_calls += 1
            await asyncio.sleep(0.02)

        async def upload_file(self, path: str, **_kwargs: object) -> str:
            return path

        async def send_file(self, *, entity: int, **_kwargs: object) -> SimpleNamespace:
            await asyncio.sleep(0.01)
            return SimpleNamespace(id=entity + 500)

    monkeypatch.setattr(
        "core.delivery.mtproto_client.TelegramClient",
        lambda *_args, **_kwargs: _FakeClient(),
    )
    uploader = BotTokenMTProtoUploader(
        api_id=29876543,
        api_hash="a1b2c3d4e5f60718293a4b5c6d7e8f90",
        bot_token="123456:valid_bot_token",
    )
    await asyncio.gather(uploader.start(), uploader.start(), uploader.start())
    assert start_calls == 1

    async def _upload_and_pop(cid: int, path: Path) -> tuple[int, ...]:
        await uploader.upload_media(
            chat_id=cid,
            output=ProcessedOutput(
                file_path=path,
                output_kind=OutputKind.VIDEO_MP4,
                file_size_bytes=path.stat().st_size,
            ),
        )
        return uploader.pop_last_message_ids()

    m1, m2 = await asyncio.gather(_upload_and_pop(10, vid1), _upload_and_pop(20, vid2))
    assert m1 == (510,)
    assert m2 == (520,)

    # C. YtDlpAdapter metadata isolation across concurrent downloads
    monkeypatch.setattr("core.providers.ytdlp_adapter.validate_url", AsyncMock(return_value=None))

    class _ConcurrentYDL:
        def __init__(self, opts: dict[str, object]) -> None:
            self._out = Path(str(opts["outtmpl"]).replace("%(id)s.%(ext)s", "clip.mp4"))

        def __enter__(self) -> "_ConcurrentYDL":
            return self

        def __exit__(self, *_args: object) -> None:
            pass

        def extract_info(self, url: str, *, download: bool) -> dict[str, object]:
            _ = download
            if "slow" in url:
                import time

                time.sleep(0.03)
            self._out.parent.mkdir(parents=True, exist_ok=True)
            self._out.write_bytes(b"video")
            return {"title": f"title:{url}", "webpage_url": url, "ext": "mp4"}

        def prepare_filename(self, _info: dict[str, object]) -> str:
            return str(self._out)

    monkeypatch.setattr("core.providers.ytdlp_adapter.yt_dlp.YoutubeDL", _ConcurrentYDL)
    adapter = YtDlpAdapter()
    fmt = MediaFormat(
        format_id="22",
        format_signature="mp4_720p",
        label="720p",
        ext="mp4",
        output_kind=OutputKind.VIDEO_MP4,
    )
    ws_slow = tmp_path / "ws_slow"
    ws_fast = tmp_path / "ws_fast"
    meta_slow: dict[str, object] = {}
    meta_fast: dict[str, object] = {}
    await asyncio.gather(
        adapter.download(
            ProcessingRequest(
                job_id="slow",
                provider_id="ytdlp",
                source_url="https://example.com/slow",
                selected_format=fmt,
                output_kind=OutputKind.VIDEO_MP4,
            ),
            ws_slow,
            metadata_out=meta_slow,
        ),
        adapter.download(
            ProcessingRequest(
                job_id="fast",
                provider_id="ytdlp",
                source_url="https://example.com/fast",
                selected_format=fmt,
                output_kind=OutputKind.VIDEO_MP4,
            ),
            ws_fast,
            metadata_out=meta_fast,
        ),
    )
    assert meta_slow["title"] == "title:https://example.com/slow"
    assert meta_fast["title"] == "title:https://example.com/fast"


# ---------------------------------------------------------------------------
# 6. BUG-004 & SEC-006 — Bans, Rate-Limit Ordering & Admin Provider Disable
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_bug004_sec006_ban_rate_limit_ordering_and_provider_disable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A. DB UserRepository.is_user_banned & BanCheckMiddleware
    ban_states = {9001: True, 9002: False}

    class _FakeResult:
        def __init__(self, val: bool | None) -> None:
            self._val = val

        def scalar_one_or_none(self) -> bool | None:
            return self._val

    class _FakeSession:
        async def __aenter__(self) -> "_FakeSession":
            return self

        async def __aexit__(self, *_args: object) -> None:
            return None

        async def execute(self, stmt: object) -> _FakeResult:
            compiled = stmt.compile()  # type: ignore[attr-defined]
            uid = next(iter(compiled.params.values()))
            return _FakeResult(ban_states.get(uid))

    user_repo = UserRepository(lambda: _FakeSession())  # type: ignore[arg-type]
    assert await user_repo.is_user_banned(9001) is True
    assert await user_repo.is_user_banned(9002) is False
    assert await user_repo.is_user_banned(999999) is False

    redis = _InMemoryRedis()
    ban_mw = BanCheckMiddleware()
    banned_msg = MagicMock(spec=Message)
    banned_msg.from_user = SimpleNamespace(id=9001)
    banned_msg.chat = SimpleNamespace(id=9001, type="private")
    banned_msg.answer = AsyncMock()
    next_handler = AsyncMock()
    await ban_mw(
        next_handler,
        banned_msg,
        {
            "user_repo": user_repo,
            "redis_client": redis,
            "settings": _make_settings(admin_user_ids=[]),
        },
    )
    next_handler.assert_not_awaited()
    assert "restricted" in banned_msg.answer.call_args.args[0].lower()

    # Admin exempt from ban
    admin_msg = MagicMock(spec=Message)
    admin_msg.from_user = SimpleNamespace(id=9001)
    admin_msg.chat = SimpleNamespace(id=9001, type="private")
    await ban_mw(
        next_handler,
        admin_msg,
        {
            "user_repo": user_repo,
            "redis_client": redis,
            "settings": _make_settings(admin_user_ids=[9001]),
        },
    )
    next_handler.assert_awaited_once()

    # B. Atomic Lua rate-limit & pre-status rejection in URL intake
    monkeypatch.setattr("bot.services.orchestrator.validate_url", AsyncMock(return_value=None))
    queue = RedisJobQueue(redis)  # type: ignore[arg-type]
    compat_registry = CompatibilityRegistry.load_from_manifests()
    breaker = ProviderCircuitBreaker()
    job_repo = MagicMock()
    job_repo.list_active_user_jobs = AsyncMock(return_value=[])
    job_repo.create_job = AsyncMock()
    job_repo.update_status = AsyncMock()
    job_repo.save_media_items = AsyncMock()

    adapter = MagicMock()
    adapter.provider_id = "ytdlp"
    adapter.discover = AsyncMock(
        return_value=DiscoveryResult(
            provider_id="ytdlp",
            normalized_url="https://youtube.com/watch?v=abc",
            url_hash="z" * 64,
            count_kind=DiscoveryCountKind.SINGLE,
            items=[
                MediaItem(
                    item_index=0,
                    title="Clip",
                    source_url="https://youtube.com/watch?v=abc",
                    formats=[
                        MediaFormat(
                            format_id="22",
                            format_signature="mp4_720p",
                            label="720p",
                            ext="mp4",
                            output_kind=OutputKind.VIDEO_MP4,
                        )
                    ],
                )
            ],
            total_available_count=1,
        )
    )
    registry = MagicMock()
    registry.resolve.return_value = adapter

    orchestrator = OrchestratorJobService(
        user_repo=user_repo,
        job_repo=job_repo,
        queue=queue,
        registry=registry,
        rate_limit_requests=1,
        rate_limit_window_seconds=60,
        compat_registry=compat_registry,
        circuit_breaker=breaker,
    )

    cb_store = InMemoryCallbackStore()
    ok_msg = MagicMock(spec=Message)
    ok_msg.text = "https://youtube.com/watch?v=abc"
    ok_msg.from_user = SimpleNamespace(id=9002)
    ok_msg.chat = SimpleNamespace(id=9002, type="private", title=None, username=None)
    ok_msg.bot = None
    status_sent = SimpleNamespace(message_id=77, edit_text=AsyncMock())
    ok_msg.answer = AsyncMock(return_value=status_sent)

    await handle_url_message(
        ok_msg,
        job_service=orchestrator,
        callback_store=cb_store,
        redis_client=redis,  # type: ignore[arg-type]
    )
    # 1 atomic eval call (not double-charged) and status message was sent
    assert redis.eval_calls == 1
    assert "Starting fast download" in ok_msg.answer.call_args_list[0].args[0]

    # 2nd request triggers rate limit BEFORE sending any "Starting fast download..." message
    rl_msg = MagicMock(spec=Message)
    rl_msg.text = "https://youtube.com/watch?v=def"
    rl_msg.from_user = SimpleNamespace(id=9002)
    rl_msg.chat = SimpleNamespace(id=9002, type="private", title=None, username=None)
    rl_msg.bot = None
    rl_msg.answer = AsyncMock()
    await handle_url_message(
        rl_msg,
        job_service=orchestrator,
        callback_store=cb_store,
        redis_client=redis,  # type: ignore[arg-type]
    )
    assert rl_msg.answer.await_count == 1
    rl_reply = rl_msg.answer.call_args.args[0]
    assert "Starting fast download" not in rl_reply
    assert "Too many requests" in rl_reply

    # C. Admin /disable_provider enforces across Orchestrator and both workers
    toggle_msg = MagicMock(spec=Message)
    toggle_msg.text = "/disable_provider youtube"
    toggle_msg.from_user = SimpleNamespace(id=1)
    toggle_msg.answer = AsyncMock()
    await handle_toggle_provider(
        toggle_msg,
        compat_registry=compat_registry,
        circuit_breaker=breaker,
        admin_repo=None,
        redis_client=redis,  # type: ignore[arg-type]
    )
    assert "youtube" in redis.sets[PROVIDER_DISABLED_KEY]

    with pytest.raises(MediaSaveoError) as dis_exc:
        await orchestrator.preflight_intake(
            user_id=9002,
            url="https://www.youtube.com/watch?v=blocked",
            check_rate_limit=False,
        )
    assert dis_exc.value.code == ErrorCode.SOURCE_UNAVAILABLE

    d_task = DiscoveryTask(
        job_id="00000000-0000-0000-0000-000000000111",
        user_id=9002,
        chat_id=9002,
        url="https://www.youtube.com/watch?v=blocked",
        enqueued_at=9999999999.0,
    )
    d_res = await process_discovery_task(
        d_task,
        registry=registry,
        job_repo=job_repo,
        queue=queue,
        user_repo=user_repo,
        compat_registry=compat_registry,
        circuit_breaker=breaker,
    )
    assert d_res is None
    adapter.discover.assert_not_awaited()

    p_task = ProcessingTask(
        job_id="00000000-0000-0000-0000-000000000222",
        user_id=9002,
        chat_id=9002,
        status_message_id=10,
        item_index=0,
        source_url="https://www.youtube.com/watch?v=blocked",
        format_signature="mp4_720p",
        direct_mode=True,
        enqueued_at=9999999999.0,
    )
    await process_media_task(
        p_task,
        job_repo=job_repo,
        queue=queue,
        registry=registry,
        processor=FFmpegProcessor(),
        delivery_router=MagicMock(),
        temp_root=tmp_path,
        max_file_size_bytes=50 * 1024 * 1024,
        user_repo=user_repo,
        compat_registry=compat_registry,
        circuit_breaker=breaker,
    )
    assert len(redis.published) >= 1
    assert "temporarily disabled by an administrator" in redis.published[-1]
    # Re-enable clears Redis disable set
    toggle_msg.text = "/enable_provider youtube"
    await handle_toggle_provider(
        toggle_msg,
        compat_registry=compat_registry,
        circuit_breaker=breaker,
        admin_repo=None,
        redis_client=redis,  # type: ignore[arg-type]
    )
    assert "youtube" not in redis.sets[PROVIDER_DISABLED_KEY]


# ---------------------------------------------------------------------------
# 7. SEC-001 — SSRF Hardening inside yt-dlp and gallery-dl adapters
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_sec001_ytdlp_and_gallery_ssrf_guards(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _ = tmp_path
    # A. yt-dlp urlopen & extracted format URL guards block loopback/metadata/file
    adapter = YtDlpAdapter()
    monkeypatch.setattr("core.providers.ytdlp_adapter.validate_url", AsyncMock(return_value=None))

    class _FakeYdl:
        def __init__(self) -> None:
            self.called_inner = False

        def urlopen(self, _req: object) -> object:
            self.called_inner = True
            return SimpleNamespace(
                url="http://169.254.169.254/latest/meta-data/",
                close=lambda: None,
            )

    fake_ydl = _FakeYdl()
    adapter._wrap_ydl_ssrf_guard(fake_ydl, {"proxy": None})

    import yt_dlp  # type: ignore[import-untyped]

    with pytest.raises(yt_dlp.utils.DownloadError, match="SSRF_BLOCKED"):
        fake_ydl.urlopen("http://127.0.0.1:8080/internal")
    assert fake_ydl.called_inner is False

    # Post-redirect response URL to IMDS also blocked
    with pytest.raises(yt_dlp.utils.DownloadError, match="SSRF_BLOCKED"):
        fake_ydl.urlopen("https://93.184.216.34/redir")

    # Proxy-enabled opts block IMDS SSRF while allowing proxied YouTube hosts
    proxied_ydl = SimpleNamespace(
        urlopen=lambda req: SimpleNamespace(url=getattr(req, "url", str(req)), close=lambda: None)
    )
    adapter._wrap_ydl_ssrf_guard(proxied_ydl, {"proxy": "socks5h://127.0.0.1:40000"})
    resp = proxied_ydl.urlopen("https://www.youtube.com/watch?v=dQw4w9WgXcQ")
    assert resp.url == "https://www.youtube.com/watch?v=dQw4w9WgXcQ"
    with pytest.raises(yt_dlp.utils.DownloadError, match="SSRF_BLOCKED"):
        proxied_ydl.urlopen("http://169.254.169.254/latest/meta-data/")

    # Extracted format URL pointing to loopback/metadata is blocked
    monkeypatch.setattr(
        YtDlpAdapter,
        "_extract_info_sync",
        lambda _self, _u, _o: adapter._validate_extracted_info_urls(
            {"formats": [{"url": "http://169.254.169.254/latest/meta-data/"}]}
        ),
    )
    with pytest.raises(MediaSaveoError) as ssrf_disc_exc:
        await adapter.discover("https://93.184.216.34/video")
    assert ssrf_disc_exc.value.code == ErrorCode.UNSAFE_DESTINATION

    # B. GalleryDlAdapter rejects SSRF URL in extracted JSON output
    async def fake_gallery_runner(cmd: list[str], _timeout: int) -> tuple[int, bytes, bytes]:
        assert "--" in cmd
        return 0, b'[[3, "http://169.254.169.254/latest/meta-data/", {"title": "Bad"}]]', b""

    gallery = GalleryDlAdapter(runner=fake_gallery_runner)

    async def _gallery_validate(url: str, **kw: object) -> object:
        if "169.254" in url:
            return await real_validate_url(url, **kw)  # type: ignore[arg-type]
        return None

    monkeypatch.setattr("core.providers.gallery_adapter.validate_url", _gallery_validate)
    with pytest.raises(MediaSaveoError) as g_exc:
        await gallery.discover("https://93.184.216.34/post/1")
    assert g_exc.value.code == ErrorCode.UNSAFE_DESTINATION
