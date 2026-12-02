"""Provider adapters, format normalizer, and provider routing registry."""

from core.providers.base import BaseProviderAdapter, ProgressCallback
from core.providers.direct_media_adapter import DirectMediaAdapter
from core.providers.format_normalizer import normalize_ytdlp_formats, select_fallback_format
from core.providers.gallery_adapter import GalleryDlAdapter
from core.providers.registry import ProviderRegistry
from core.providers.terabox_provider import (
    TeraboxProvider,
    extract_terabox_surl,
    is_terabox_url,
    normalize_terabox_url,
)
from core.providers.ytdlp_adapter import YtDlpAdapter

__all__ = [
    "BaseProviderAdapter",
    "DirectMediaAdapter",
    "GalleryDlAdapter",
    "ProgressCallback",
    "ProviderRegistry",
    "TeraboxProvider",
    "YtDlpAdapter",
    "extract_terabox_surl",
    "is_terabox_url",
    "normalize_terabox_url",
    "normalize_ytdlp_formats",
    "select_fallback_format",
]
