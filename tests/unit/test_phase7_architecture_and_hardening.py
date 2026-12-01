"""Architecture layering, maintenance pause, and orchestrator failure-mode regression tests."""

import ast
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

from bot.handlers.urls import handle_url_message
from bot.services.orchestrator import OrchestratorJobService
from core.errors.taxonomy import ErrorCode, MediaSaveoError
from core.security.ssrf import ValidatedTarget

_REPO_ROOT = Path(__file__).resolve().parents[2]


def _imported_modules(py_file: Path) -> set[str]:
    tree = ast.parse(py_file.read_text(encoding="utf-8"))
    modules: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                modules.add(alias.name.split(".")[0])
        elif isinstance(node, ast.ImportFrom) and node.module:
            modules.add(node.module.split(".")[0])
    return modules


def test_core_has_zero_aiogram_imports() -> None:
    for py_file in (_REPO_ROOT / "core").rglob("*.py"):
        assert "aiogram" not in _imported_modules(py_file), f"aiogram found in {py_file}"


def test_bot_handlers_and_keyboards_have_zero_extraction_imports() -> None:
    forbidden = {"yt_dlp", "gallery_dl", "ffmpeg", "playwright"}
    for folder in ("handlers", "keyboards"):
        for py_file in (_REPO_ROOT / "bot" / folder).rglob("*.py"):
            overlap = forbidden & _imported_modules(py_file)
            assert not overlap, f"Forbidden extraction imports {overlap} in {py_file}"


@pytest.mark.asyncio
async def test_paused_bot_blocks_new_url_intake() -> None:
    class _PausedRedis:
        async def get(self, key: str) -> str | None:
            return "1" if key == "bot:paused" else None

    msg = MagicMock()
    msg.from_user = MagicMock(id=42)
    msg.text = "https://example.com/video"
    msg.caption = None
    msg.answer = AsyncMock()

    job_service = MagicMock()
    job_service.start_discovery = AsyncMock()

    await handle_url_message(
        msg,
        job_service=job_service,
        callback_store=MagicMock(),
        redis_client=_PausedRedis(),
    )
    job_service.start_discovery.assert_not_awaited()
    assert "paused for maintenance" in msg.answer.call_args.args[0].lower()


@pytest.mark.asyncio
async def test_orchestrator_redacts_url_in_db_and_marks_failed_on_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake_validate(url: str, **_kwargs: object) -> ValidatedTarget:
        return ValidatedTarget(
            url=url,
            scheme="https",
            hostname="example.com",
            port=443,
            resolved_ips=("93.184.216.34",),
            pinned_ip="93.184.216.34",
        )

    monkeypatch.setattr("bot.services.orchestrator.validate_url", fake_validate)

    user_repo = MagicMock()
    user_repo.upsert_user = AsyncMock()
    job_repo = MagicMock()
    job_repo.create_job = AsyncMock()
    job_repo.update_status = AsyncMock()
    job_repo.purge_job = AsyncMock()
    queue = MagicMock()

    adapter = MagicMock()
    adapter.discover = AsyncMock(
        side_effect=MediaSaveoError(ErrorCode.ACCESS_RESTRICTED, "Private video")
    )
    registry = MagicMock()
    registry.resolve.return_value = adapter

    svc = OrchestratorJobService(
        user_repo=user_repo,
        job_repo=job_repo,
        queue=queue,
        registry=registry,
    )

    with pytest.raises(MediaSaveoError) as exc_info:
        await svc.start_discovery(
            user_id=10,
            chat_id=10,
            url="https://example.com/watch?v=1&token=secret999",
        )

    assert exc_info.value.code == ErrorCode.ACCESS_RESTRICTED
    stored_raw = job_repo.create_job.call_args.kwargs["raw_url_redacted"]
    assert "secret999" not in stored_raw
    assert "token=[REDACTED]" in stored_raw
    job_repo.purge_job.assert_awaited_once()
