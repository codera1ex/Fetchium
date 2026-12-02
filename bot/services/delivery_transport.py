"""aiogram 3 implementation of core.delivery.router.DeliveryTransport."""

import asyncio
from collections.abc import Awaitable, Callable
from contextvars import ContextVar

from aiogram import Bot
from aiogram.exceptions import TelegramBadRequest, TelegramNetworkError, TelegramRetryAfter
from aiogram.types import (
    FSInputFile,
    InlineKeyboardMarkup,
    InputMediaAudio,
    InputMediaDocument,
    InputMediaLivePhoto,
    InputMediaPhoto,
    InputMediaVideo,
)

from core.contracts.media import OutputKind, ProcessedOutput
from core.delivery.router import StaleFileIdError
from core.errors.taxonomy import ErrorCode, MediaSaveoError

_TELEGRAM_PHOTO_MAX_BYTES = 10 * 1024 * 1024  # 10 MB Bot API photo cap
_TELEGRAM_MEDIA_GROUP_MAX = 10  # Max 10 items per send_media_group call


class AiogramDeliveryTransport:
    """Bot API media delivery adapter using aiogram.Bot."""

    def __init__(self, bot: Bot, *, upload_timeout_seconds: int = 180) -> None:
        self._bot = bot
        self._upload_timeout_seconds = upload_timeout_seconds
        self._last_message_ids_var: ContextVar[tuple[int, ...]] = ContextVar(
            f"aiogram_last_msg_ids_{id(self)}",
            default=(),
        )

    def pop_last_message_ids(self) -> tuple[int, ...]:
        """Return and clear message IDs created by the most recent send call."""
        ids = self._last_message_ids_var.get()
        self._last_message_ids_var.set(())
        return ids

    def _record_message_id(self, msg: object) -> None:
        mid = getattr(msg, "message_id", None)
        if isinstance(mid, int):
            self._last_message_ids_var.set((*self._last_message_ids_var.get(), mid))

    async def _send_with_retry[T](self, action: Callable[[], Awaitable[T]]) -> T:
        """Retry once on transient TelegramNetworkError or bounded TelegramRetryAfter."""
        try:
            return await action()
        except TelegramRetryAfter as exc:
            wait_seconds = max(0.0, float(exc.retry_after))
            if wait_seconds > 30.0:
                raise MediaSaveoError(
                    ErrorCode.SOURCE_UNAVAILABLE,
                    f"Telegram RetryAfter {wait_seconds}s exceeded delivery budget.",
                    user_message=(
                        "Telegram is temporarily rate-limiting uploads. Please try again shortly."
                    ),
                ) from exc
            await asyncio.sleep(wait_seconds + 0.5)
            return await action()
        except TelegramNetworkError:
            await asyncio.sleep(1.0)
            return await action()

    async def send_by_file_id(
        self,
        *,
        chat_id: int,
        file_id: str,
        media_type: str,
        caption: str | None = None,
        reply_markup: InlineKeyboardMarkup | None = None,
    ) -> None:
        self._last_message_ids_var.set(())
        try:
            if media_type == OutputKind.VIDEO_MP4.value:
                msg = await self._send_with_retry(
                    lambda: self._bot.send_video(
                        chat_id=chat_id,
                        video=file_id,
                        caption=caption,
                        reply_markup=reply_markup,
                        supports_streaming=True,
                    )
                )
            elif media_type in {OutputKind.AUDIO_MP3.value, OutputKind.AUDIO_M4A.value}:
                msg = await self._send_with_retry(
                    lambda: self._bot.send_audio(
                        chat_id=chat_id,
                        audio=file_id,
                        caption=caption,
                        reply_markup=reply_markup,
                    )
                )
            elif media_type == OutputKind.VOICE_OPUS.value:
                msg = await self._send_with_retry(
                    lambda: self._bot.send_voice(
                        chat_id=chat_id,
                        voice=file_id,
                        caption=caption,
                        reply_markup=reply_markup,
                    )
                )
            elif media_type == OutputKind.IMAGE.value:
                msg = await self._send_with_retry(
                    lambda: self._bot.send_photo(
                        chat_id=chat_id,
                        photo=file_id,
                        caption=caption,
                        reply_markup=reply_markup,
                    )
                )
            else:
                msg = await self._send_with_retry(
                    lambda: self._bot.send_document(
                        chat_id=chat_id,
                        document=file_id,
                        caption=caption,
                        reply_markup=reply_markup,
                    )
                )
            self._record_message_id(msg)
        except TelegramBadRequest as exc:
            raise StaleFileIdError(str(exc)) from exc

    async def send_output_bot_api(
        self,
        *,
        chat_id: int,
        output: ProcessedOutput,
        caption: str | None = None,
        reply_markup: InlineKeyboardMarkup | None = None,
    ) -> tuple[str | None, str | None]:
        self._last_message_ids_var.set(())
        paths_to_validate = (
            [output.file_path, *output.extra_file_paths]
            if output.output_kind == OutputKind.ALBUM
            else [output.file_path]
        )
        if output.file_size_bytes <= 0 or any(
            not p.exists() or p.stat().st_size == 0 for p in paths_to_validate
        ):
            raise MediaSaveoError(
                ErrorCode.PROCESSING_FAILED,
                "Processed media output file is missing or empty before Telegram send.",
            )
        if output.output_kind == OutputKind.ALBUM:
            all_paths = [output.file_path, *output.extra_file_paths]
            for idx in range(0, len(all_paths), _TELEGRAM_MEDIA_GROUP_MAX):
                batch = all_paths[idx : idx + _TELEGRAM_MEDIA_GROUP_MAX]
                media_group: list[
                    InputMediaAudio
                    | InputMediaDocument
                    | InputMediaLivePhoto
                    | InputMediaPhoto
                    | InputMediaVideo
                ] = [
                    InputMediaPhoto(
                        media=FSInputFile(path),
                        caption=caption if idx == 0 and item_i == 0 else None,
                    )
                    for item_i, path in enumerate(batch)
                ]

                async def _send_group(
                    batch_media: list[
                        InputMediaAudio
                        | InputMediaDocument
                        | InputMediaLivePhoto
                        | InputMediaPhoto
                        | InputMediaVideo
                    ] = media_group,
                ) -> object:
                    return await self._bot.send_media_group(
                        chat_id=chat_id,
                        media=batch_media,
                        request_timeout=self._upload_timeout_seconds,
                    )

                msgs = await self._send_with_retry(_send_group)
                if isinstance(msgs, list):
                    for m in msgs:
                        self._record_message_id(m)
            return None, None

        input_file = FSInputFile(output.file_path)
        if output.output_kind == OutputKind.IMAGE:
            if output.file_size_bytes <= _TELEGRAM_PHOTO_MAX_BYTES:
                try:
                    msg = await self._send_with_retry(
                        lambda: self._bot.send_photo(
                            chat_id=chat_id,
                            photo=FSInputFile(output.file_path),
                            caption=caption,
                            reply_markup=reply_markup,
                            request_timeout=self._upload_timeout_seconds,
                        )
                    )
                    self._record_message_id(msg)
                    if msg.photo:
                        largest = msg.photo[-1]
                        return largest.file_id, largest.file_unique_id
                    return None, None
                except TelegramBadRequest as exc:
                    err_upper = str(exc).upper()
                    if not (
                        "IMAGE_PROCESS_FAILED" in err_upper
                        or "PHOTO_INVALID_DIMENSIONS" in err_upper
                        or "PHOTO_EXT_INVALID" in err_upper
                    ):
                        raise
            msg = await self._send_with_retry(
                lambda: self._bot.send_document(
                    chat_id=chat_id,
                    document=FSInputFile(output.file_path),
                    caption=caption,
                    reply_markup=reply_markup,
                    request_timeout=self._upload_timeout_seconds,
                )
            )
            self._record_message_id(msg)
            doc = msg.document
            return (doc.file_id, doc.file_unique_id) if doc else (None, None)

        if output.output_kind == OutputKind.VIDEO_MP4:
            msg = await self._send_with_retry(
                lambda: self._bot.send_video(
                    chat_id=chat_id,
                    video=input_file,
                    caption=caption,
                    width=output.width,
                    height=output.height,
                    duration=output.duration_seconds,
                    reply_markup=reply_markup,
                    supports_streaming=True,
                    request_timeout=self._upload_timeout_seconds,
                )
            )
            self._record_message_id(msg)
            media = msg.video
            return (media.file_id, media.file_unique_id) if media else (None, None)

        if output.output_kind in {OutputKind.AUDIO_MP3, OutputKind.AUDIO_M4A}:
            msg = await self._send_with_retry(
                lambda: self._bot.send_audio(
                    chat_id=chat_id,
                    audio=input_file,
                    caption=caption,
                    duration=output.duration_seconds,
                    reply_markup=reply_markup,
                    request_timeout=self._upload_timeout_seconds,
                )
            )
            self._record_message_id(msg)
            audio = msg.audio
            return (audio.file_id, audio.file_unique_id) if audio else (None, None)

        if output.output_kind == OutputKind.VOICE_OPUS:
            msg = await self._send_with_retry(
                lambda: self._bot.send_voice(
                    chat_id=chat_id,
                    voice=input_file,
                    caption=caption,
                    duration=output.duration_seconds,
                    reply_markup=reply_markup,
                    request_timeout=self._upload_timeout_seconds,
                )
            )
            self._record_message_id(msg)
            voice = msg.voice
            return (voice.file_id, voice.file_unique_id) if voice else (None, None)

        msg = await self._send_with_retry(
            lambda: self._bot.send_document(
                chat_id=chat_id,
                document=input_file,
                caption=caption,
                reply_markup=reply_markup,
                request_timeout=self._upload_timeout_seconds,
            )
        )
        self._record_message_id(msg)
        doc = msg.document
        return (doc.file_id, doc.file_unique_id) if doc else (None, None)
