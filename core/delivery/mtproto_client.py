"""Bot-Token MTProto uploader (Telethon) for 50 MB - 2 GB direct Telegram delivery (ADR-001)."""

from collections.abc import Awaitable, Callable
from typing import Any

from telethon import TelegramClient  # type: ignore[import-untyped]
from telethon.tl.types import (  # type: ignore[import-untyped]
    DocumentAttributeAudio,
    DocumentAttributeVideo,
)

from core.contracts.media import OutputKind, ProcessedOutput
from core.errors.taxonomy import ErrorCode, MediaSaveoError

MTProtoProgressCallback = Callable[[int, int], Awaitable[None]]


class BotTokenMTProtoUploader:
    """Uploads files 50 MB - 2 GB strictly using Bot-Token MTProto auth (no userbot)."""

    def __init__(
        self,
        *,
        api_id: int,
        api_hash: str,
        bot_token: str,
        session_name: str = "mediasaveo_mtproto",
    ) -> None:
        self._api_id = api_id
        self._api_hash = api_hash
        self._bot_token = bot_token
        self._session_name = session_name
        self._client: TelegramClient | None = None
        self._last_message_ids: list[int] = []

    def pop_last_message_ids(self) -> tuple[int, ...]:
        """Return and clear Telegram message IDs created by the most recent upload."""
        ids = tuple(self._last_message_ids)
        self._last_message_ids.clear()
        return ids

    async def start(self) -> None:
        """Initialize and authenticate Telethon strictly with bot_token."""
        if self._client is None:
            client = TelegramClient(self._session_name, self._api_id, self._api_hash)
            await client.start(bot_token=self._bot_token)
            self._client = client

    async def close(self) -> None:
        """Disconnect the MTProto client."""
        if self._client is not None:
            await self._client.disconnect()
            self._client = None

    async def upload_media(
        self,
        *,
        chat_id: int,
        output: ProcessedOutput,
        caption: str | None = None,
        progress_cb: MTProtoProgressCallback | None = None,
    ) -> tuple[str | None, str | None]:
        """Upload media up to 2 GB via Bot-Token MTProto and return (file_id, unique_id)."""
        if self._client is None:
            await self.start()
        assert self._client is not None

        if not output.file_path.exists():
            raise MediaSaveoError(ErrorCode.PROCESSING_FAILED, "Output file missing for MTProto.")

        attributes: list[Any] = []
        supports_streaming = False
        if output.output_kind == OutputKind.VIDEO_MP4:
            supports_streaming = True
            if output.width and output.height:
                attributes.append(
                    DocumentAttributeVideo(
                        duration=output.duration_seconds or 0,
                        w=output.width,
                        h=output.height,
                        supports_streaming=True,
                    )
                )
        elif output.output_kind in {
            OutputKind.AUDIO_MP3,
            OutputKind.AUDIO_M4A,
            OutputKind.VOICE_OPUS,
        }:
            attributes.append(
                DocumentAttributeAudio(
                    duration=output.duration_seconds or 0,
                    voice=(output.output_kind == OutputKind.VOICE_OPUS),
                    title=output.file_path.stem,
                )
            )

        async def _progress(sent: int, total: int) -> None:
            if progress_cb is not None:
                await progress_cb(sent, total)

        self._last_message_ids.clear()
        cb = _progress if progress_cb is not None else None
        file_handle: Any = str(output.file_path)
        upload_fn = getattr(self._client, "upload_file", None)
        if callable(upload_fn):
            uploaded = await upload_fn(
                str(output.file_path),
                part_size_kb=512,
                file_size=output.file_size_bytes,
                file_name=output.file_path.name,
                progress_callback=cb,
            )
            if uploaded is not None:
                file_handle = uploaded

        msg = await self._client.send_file(
            entity=chat_id,
            file=file_handle,
            caption=caption or "",
            parse_mode="html",
            file_size=output.file_size_bytes,
            supports_streaming=supports_streaming,
            voice_note=(output.output_kind == OutputKind.VOICE_OPUS),
            attributes=attributes or None,
            progress_callback=cb if file_handle == str(output.file_path) else None,
        )

        msg_id = getattr(msg, "id", None)
        if isinstance(msg_id, int):
            self._last_message_ids.append(msg_id)

        # Telethon messages do not expose Bot-API string file_id directly;
        # return document id string if available or None so caller handles safely.
        doc = getattr(msg, "document", None)
        doc_id = str(doc.id) if doc is not None else None
        return None, doc_id


def is_mtproto_configured(
    *,
    api_id: int | None,
    api_hash: str | None,
    bot_token: str | None,
) -> bool:
    """Return True when all Bot-Token MTProto credentials are present."""
    return bool(api_id and api_hash and bot_token)
