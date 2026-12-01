"""Symmetrical inline keyboards for paginated multi-video and format selection."""

from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup

from bot.services.callback_store import CallbackPayload, CallbackStore, make_callback_data
from core.contracts.media import MediaFormat, MediaItem, OutputKind


async def build_format_keyboard(
    *,
    store: CallbackStore,
    user_id: int,
    job_id: str,
    item: MediaItem,
    show_back: bool = False,
) -> InlineKeyboardMarkup:
    """Build a symmetrical format-selection keyboard (max 2-3 buttons per row)."""
    rows: list[list[InlineKeyboardButton]] = []
    current_row: list[InlineKeyboardButton] = []

    for fmt in item.formats:
        token = await store.create_token(
            CallbackPayload(
                user_id=user_id,
                job_id=job_id,
                action="fmt",
                item_index=item.item_index,
                format_signature=fmt.format_signature,
            )
        )
        current_row.append(
            InlineKeyboardButton(text=fmt.label, callback_data=make_callback_data(token))
        )
        if len(current_row) == 2:
            rows.append(current_row)
            current_row = []

    if current_row:
        rows.append(current_row)

    footer: list[InlineKeyboardButton] = []
    if show_back:
        back_token = await store.create_token(
            CallbackPayload(
                user_id=user_id,
                job_id=job_id,
                action="back",
                page=0,
            )
        )
        footer.append(
            InlineKeyboardButton(text="<< Back", callback_data=make_callback_data(back_token))
        )

    cancel_token = await store.create_token(
        CallbackPayload(user_id=user_id, job_id=job_id, action="cancel")
    )
    footer.append(
        InlineKeyboardButton(text="Cancel", callback_data=make_callback_data(cancel_token))
    )
    rows.append(footer)
    return InlineKeyboardMarkup(inline_keyboard=rows)


async def build_multi_item_keyboard(
    *,
    store: CallbackStore,
    user_id: int,
    job_id: str,
    items: list[MediaItem],
    page: int = 0,
    page_size: int = 5,
) -> InlineKeyboardMarkup:
    """Build a paginated item-selection keyboard with Prev / Page X/Y / Next / Cancel."""
    total_items = len(items)
    total_pages = max(1, (total_items + page_size - 1) // page_size)
    safe_page = max(0, min(page, total_pages - 1))
    start = safe_page * page_size
    end = min(start + page_size, total_items)

    rows: list[list[InlineKeyboardButton]] = []
    num_row: list[InlineKeyboardButton] = []
    for idx in range(start, end):
        token = await store.create_token(
            CallbackPayload(
                user_id=user_id,
                job_id=job_id,
                action="item",
                item_index=items[idx].item_index,
                page=safe_page,
            )
        )
        num_row.append(
            InlineKeyboardButton(text=str(idx + 1), callback_data=make_callback_data(token))
        )
        if len(num_row) == 3:
            rows.append(num_row)
            num_row = []
    if num_row:
        rows.append(num_row)

    nav_row: list[InlineKeyboardButton] = []
    if safe_page > 0:
        prev_tok = await store.create_token(
            CallbackPayload(user_id=user_id, job_id=job_id, action="page", page=safe_page - 1)
        )
        nav_row.append(
            InlineKeyboardButton(text="<< Prev", callback_data=make_callback_data(prev_tok))
        )

    noop_tok = await store.create_token(
        CallbackPayload(user_id=user_id, job_id=job_id, action="noop", page=safe_page)
    )
    nav_row.append(
        InlineKeyboardButton(
            text=f"Page {safe_page + 1}/{total_pages}",
            callback_data=make_callback_data(noop_tok),
        )
    )

    if safe_page < total_pages - 1:
        next_tok = await store.create_token(
            CallbackPayload(user_id=user_id, job_id=job_id, action="page", page=safe_page + 1)
        )
        nav_row.append(
            InlineKeyboardButton(text="Next >>", callback_data=make_callback_data(next_tok))
        )

    rows.append(nav_row)

    cancel_tok = await store.create_token(
        CallbackPayload(user_id=user_id, job_id=job_id, action="cancel")
    )
    rows.append([InlineKeyboardButton(text="Cancel", callback_data=make_callback_data(cancel_tok))])
    return InlineKeyboardMarkup(inline_keyboard=rows)


async def build_cancel_keyboard(
    *,
    store: CallbackStore,
    user_id: int,
    job_id: str,
) -> InlineKeyboardMarkup:
    """Return a single-button Cancel inline keyboard for active jobs."""
    cancel_tok = await store.create_token(
        CallbackPayload(user_id=user_id, job_id=job_id, action="cancel")
    )
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="Cancel", callback_data=make_callback_data(cancel_tok))]
        ]
    )


async def build_post_delivery_keyboard(
    *,
    store: CallbackStore,
    user_id: int,
    job_id: str,
    source_url: str,
    output_kind: OutputKind,
    format_signature: str,
) -> InlineKeyboardMarkup | None:
    """Build lightweight inline action buttons placed directly below delivered media."""
    if output_kind != OutputKind.VIDEO_MP4:
        return None

    buttons: list[InlineKeyboardButton] = []
    mp3_tok = await store.create_token(
        CallbackPayload(
            user_id=user_id,
            job_id=job_id,
            action="alt",
            format_signature="mp3_audio",
            source_url=source_url,
        ),
        ttl_seconds=900,
    )
    buttons.append(
        InlineKeyboardButton(
            text="🎵 Audio (MP3)",
            callback_data=make_callback_data(mp3_tok),
        )
    )

    if format_signature not in {"best_hd", "mp4_1080p", "mp4_1440p", "mp4_2160p"}:
        hd_tok = await store.create_token(
            CallbackPayload(
                user_id=user_id,
                job_id=job_id,
                action="alt",
                format_signature="best_hd",
                source_url=source_url,
            ),
            ttl_seconds=900,
        )
        buttons.append(
            InlineKeyboardButton(
                text="🎬 Best HD",
                callback_data=make_callback_data(hd_tok),
            )
        )

    return InlineKeyboardMarkup(inline_keyboard=[buttons])


def format_list_labels(formats: list[MediaFormat]) -> list[str]:
    """Return display labels for a list of MediaFormat items."""
    return [fmt.label for fmt in formats]
