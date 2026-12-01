"""Unit tests for URL normalizer and tracker stripper (SMART-02)."""

import pytest

from core.security.url_normalizer import normalize_url


def test_normalize_url_strips_trackers_and_preserves_media_ids() -> None:
    raw = "HTTPS://YouTube.COM:443/watch?v=dQw4w9WgXcQ&si=abc123&utm_source=ig&feature=share#t=10"
    res = normalize_url(raw)
    assert res.normalized_url == "https://youtube.com/watch?v=dQw4w9WgXcQ"
    assert res.host == "youtube.com"
    assert res.preserved_query_keys == ("v",)


def test_normalize_url_produces_identical_hash_for_tracked_variants() -> None:
    url_a = "https://www.instagram.com/reel/Cxyz123/?igsh=MTRkZg=="
    url_b = "https://www.instagram.com/reel/Cxyz123?utm_medium=copy_link&utm_source=ig_web"
    assert normalize_url(url_a).url_hash == normalize_url(url_b).url_hash


def test_normalize_url_preserves_non_share_feature_and_sorts_params() -> None:
    raw = "https://example.com/video?t=45&list=PL123&v=abc&feature=emb_title"
    res = normalize_url(raw)
    assert res.normalized_url == "https://example.com/video?feature=emb_title&list=PL123&t=45&v=abc"


def test_normalize_url_rejects_non_http_scheme() -> None:
    with pytest.raises(ValueError):
        normalize_url("ftp://example.com/video.mp4")
