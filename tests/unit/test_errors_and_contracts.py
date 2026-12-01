"""Unit tests for ErrorCode taxonomy and strict Pydantic media contracts."""

import pytest
from pydantic import ValidationError

from core.contracts.media import (
    ClipRange,
    DiscoveryCountKind,
    DiscoveryResult,
    MediaItem,
)
from core.errors.taxonomy import ErrorCode, MediaSaveoError, get_user_safe_message


def test_every_error_code_has_user_safe_message() -> None:
    for code in ErrorCode:
        msg = get_user_safe_message(code)
        assert isinstance(msg, str)
        assert len(msg) > 10


def test_mediasaveo_error_carries_code_and_safe_message() -> None:
    err = MediaSaveoError(ErrorCode.ACCESS_RESTRICTED, "yt-dlp: Private video")
    assert err.code == ErrorCode.ACCESS_RESTRICTED
    assert "DRM" in err.user_message
    assert "yt-dlp" not in err.user_message


def test_discovery_result_validates_count_consistency() -> None:
    with pytest.raises(ValidationError):
        DiscoveryResult(
            provider_id="ytdlp",
            normalized_url="https://example.com/v",
            url_hash="a" * 64,
            count_kind=DiscoveryCountKind.SINGLE,
            items=[],
        )

    item = MediaItem(title="Test", source_url="https://example.com/v")
    res = DiscoveryResult(
        provider_id="ytdlp",
        normalized_url="https://example.com/v",
        url_hash="a" * 64,
        count_kind=DiscoveryCountKind.SINGLE,
        items=[item],
        total_available_count=1,
    )
    assert res.count_kind == DiscoveryCountKind.SINGLE


def test_clip_range_validates_start_before_end() -> None:
    valid = ClipRange(start_seconds=10.0, end_seconds=25.5)
    assert valid.end_seconds > valid.start_seconds

    with pytest.raises(ValidationError):
        ClipRange(start_seconds=30.0, end_seconds=20.0)
