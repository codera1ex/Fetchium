"""Excel (.xlsx) export builder for admin Telegram group analytics."""

from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from openpyxl import Workbook
from openpyxl.styles import Alignment, Font, PatternFill

_GROUP_EXPORT_HEADERS = (
    "Chat ID",
    "Title",
    "Status (Active/Inactive)",
    "Total Downloads",
    "Total Interactions",
    "Added At",
    "Last Active",
)

_FORMULA_PREFIXES = ("=", "+", "-", "@", "\t", "\r")


def _safe_text_cell(value: str | None, *, fallback: str = "") -> str:
    if not value:
        return fallback
    cleaned = value.strip()
    if cleaned.startswith(_FORMULA_PREFIXES):
        return f"'{cleaned}"
    return cleaned


def _format_utc_timestamp(dt: datetime | None) -> str:
    if dt is None:
        return ""
    if dt.tzinfo is None:
        return dt.strftime("%Y-%m-%d %H:%M:%S UTC")
    return dt.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S UTC")


def build_groups_excel_workbook(groups: Sequence[Any], dest_path: Path) -> Path:
    """Write all tracked Telegram groups into a styled Excel workbook at dest_path."""
    wb = Workbook()
    ws = wb.active
    assert ws is not None
    ws.title = "Telegram Groups"

    ws.append(list(_GROUP_EXPORT_HEADERS))
    header_font = Font(bold=True, color="FFFFFF")
    header_fill = PatternFill(start_color="0F172A", end_color="0F172A", fill_type="solid")
    for col_idx in range(1, len(_GROUP_EXPORT_HEADERS) + 1):
        cell = ws.cell(row=1, column=col_idx)
        cell.font = header_font
        cell.fill = header_fill
        cell.alignment = Alignment(horizontal="left", vertical="center")
    ws.freeze_panes = "A2"

    for row_idx, grp in enumerate(groups, start=2):
        chat_id = int(getattr(grp, "telegram_chat_id", 0))
        raw_title = getattr(grp, "title", None)
        title = _safe_text_cell(str(raw_title) if raw_title is not None else None, fallback="-")
        status = "Active" if bool(getattr(grp, "is_active", False)) else "Inactive"
        total_downloads = int(getattr(grp, "total_downloads", 0) or 0)
        total_interactions = int(getattr(grp, "total_interactions", 0) or 0)
        added_at = _format_utc_timestamp(getattr(grp, "added_at", None))
        last_active = _format_utc_timestamp(getattr(grp, "last_active_at", None))

        ws.cell(row=row_idx, column=1, value=chat_id)
        title_cell = ws.cell(row=row_idx, column=2, value=title)
        title_cell.data_type = "s"
        ws.cell(row=row_idx, column=3, value=status)
        ws.cell(row=row_idx, column=4, value=total_downloads)
        ws.cell(row=row_idx, column=5, value=total_interactions)
        ws.cell(row=row_idx, column=6, value=added_at)
        ws.cell(row=row_idx, column=7, value=last_active)

    col_widths = (18, 36, 24, 18, 20, 24, 24)
    for idx, width in enumerate(col_widths, start=1):
        col_letter = ws.cell(row=1, column=idx).column_letter
        ws.column_dimensions[col_letter].width = width

    wb.save(dest_path)
    return dest_path
