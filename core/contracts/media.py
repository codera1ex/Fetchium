"""Strict Pydantic v2 schemas for discovery, format normalization, and media processing."""

from enum import StrEnum
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, Field, model_validator


class OutputKind(StrEnum):
    """Supported final output types delivered to Telegram."""

    VIDEO_MP4 = "video_mp4"
    AUDIO_MP3 = "audio_mp3"
    AUDIO_M4A = "audio_m4a"
    VOICE_OPUS = "voice_opus"
    SUBTITLES = "subtitles"
    IMAGE = "image"
    ALBUM = "album"
    DOCUMENT = "document"


class DiscoveryCountKind(StrEnum):
    """Explicit cardinality classification of discovered media items."""

    ZERO = "zero"
    SINGLE = "single"
    MULTIPLE = "multiple"


class MediaFormat(BaseModel):
    """Normalized selectable format option for a MediaItem."""

    format_id: str = Field(..., min_length=1, max_length=512)
    format_signature: str = Field(..., min_length=1, max_length=128)
    label: str = Field(..., min_length=1, max_length=64)
    ext: str = Field(..., min_length=1, max_length=16)
    output_kind: OutputKind = OutputKind.VIDEO_MP4
    height: int | None = Field(default=None, ge=1)
    width: int | None = Field(default=None, ge=1)
    fps: float | None = Field(default=None, gt=0)
    vcodec: str | None = None
    acodec: str | None = None
    tbr_kbps: float | None = Field(default=None, gt=0)
    filesize_bytes: int | None = Field(default=None, ge=0)
    is_audio_only: bool = False
    needs_merge: bool = False
    direct_url: str | None = Field(default=None, repr=False)


class MediaItem(BaseModel):
    """Single discovered media entry with normalized format choices."""

    item_index: int = Field(default=0, ge=0)
    source_id: str | None = None
    title: str = Field(..., min_length=1, max_length=512)
    source_url: str = Field(..., min_length=1)
    webpage_url: str | None = None
    thumbnail_url: str | None = None
    uploader: str | None = None
    duration_seconds: int | None = Field(default=None, ge=0)
    is_live: bool = False
    formats: list[MediaFormat] = Field(default_factory=list)


class DiscoveryResult(BaseModel):
    """Result of inspecting a URL, explicitly distinguishing 0, 1, or multiple items."""

    provider_id: str = Field(..., min_length=1, max_length=128)
    normalized_url: str = Field(..., min_length=1)
    url_hash: str = Field(..., min_length=64, max_length=64)
    count_kind: DiscoveryCountKind
    items: list[MediaItem] = Field(default_factory=list)
    total_available_count: int = Field(default=0, ge=0)
    was_truncated: bool = False
    redirect_ms: float = Field(default=0.0, ge=0.0)
    extract_ms: float = Field(default=0.0, ge=0.0)

    @model_validator(mode="after")
    def _validate_count_consistency(self) -> "DiscoveryResult":
        count = len(self.items)
        expected: Literal[
            DiscoveryCountKind.ZERO,
            DiscoveryCountKind.SINGLE,
            DiscoveryCountKind.MULTIPLE,
        ]
        if count == 0:
            expected = DiscoveryCountKind.ZERO
        elif count == 1:
            expected = DiscoveryCountKind.SINGLE
        else:
            expected = DiscoveryCountKind.MULTIPLE

        if self.count_kind != expected:
            raise ValueError(f"count_kind '{self.count_kind}' does not match items length {count}.")
        return self


class ClipRange(BaseModel):
    """Validated start/end timestamp range (in seconds) for clip trimming (SMART-08)."""

    start_seconds: float = Field(..., ge=0.0)
    end_seconds: float = Field(..., gt=0.0)

    @model_validator(mode="after")
    def _validate_order(self) -> "ClipRange":
        if self.end_seconds <= self.start_seconds:
            raise ValueError("end_seconds must be strictly greater than start_seconds.")
        return self


class ProcessingRequest(BaseModel):
    """Input contract for downloading and processing a chosen format."""

    job_id: str = Field(..., min_length=1, max_length=64)
    provider_id: str = Field(..., min_length=1, max_length=128)
    source_url: str = Field(..., min_length=1)
    selected_format: MediaFormat
    output_kind: OutputKind = OutputKind.VIDEO_MP4
    title: str = Field(default="media", min_length=1, max_length=512)
    artist: str | None = None
    thumbnail_path: Path | None = None
    clip_range: ClipRange | None = None
    max_file_size_bytes: int = Field(default=2_097_152_000, ge=1_048_576)


class ProcessedOutput(BaseModel):
    """Validated output file ready for Telegram Bot API or MTProto delivery."""

    file_path: Path
    extra_file_paths: list[Path] = Field(default_factory=list)
    output_kind: OutputKind
    file_size_bytes: int = Field(..., gt=0)
    duration_seconds: int | None = Field(default=None, ge=0)
    width: int | None = Field(default=None, ge=1)
    height: int | None = Field(default=None, ge=1)
    mime_type: str | None = None
    audio_codec: str | None = None
    was_fast_remuxed: bool = False
    fallback_used: bool = False
