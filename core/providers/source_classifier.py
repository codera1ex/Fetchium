"""Source platform classification and 1-minute safety auto-delete rules."""

from dataclasses import dataclass
from html import escape
from urllib.parse import urlsplit

_CORE_TRUSTED_PLATFORMS: dict[str, str] = {
    "youtube.com": "YouTube",
    "youtu.be": "YouTube",
    "music.youtube.com": "YouTube",
    "youtube-nocookie.com": "YouTube",
    "instagram.com": "Instagram",
    "instagr.am": "Instagram",
    "pinterest.com": "Pinterest",
    "pin.it": "Pinterest",
}

_KNOWN_OTHER_PLATFORMS: dict[str, str] = {
    "tiktok.com": "TikTok",
    "vm.tiktok.com": "TikTok",
    "vt.tiktok.com": "TikTok",
    "x.com": "X (Twitter)",
    "twitter.com": "X (Twitter)",
    "t.co": "X (Twitter)",
    "reddit.com": "Reddit",
    "redd.it": "Reddit",
    "v.redd.it": "Reddit",
    "vimeo.com": "Vimeo",
    "player.vimeo.com": "Vimeo",
    "twitch.tv": "Twitch",
    "clips.twitch.tv": "Twitch",
    "facebook.com": "Facebook",
    "fb.watch": "Facebook",
    "dailymotion.com": "Dailymotion",
    "soundcloud.com": "SoundCloud",
    "terabox.com": "TeraBox",
    "1024terabox.com": "TeraBox",
    "1024tera.com": "TeraBox",
    "teraboxapp.com": "TeraBox",
    "teraboxlink.com": "TeraBox",
    "terasharelink.com": "TeraBox",
    "teraboxshare.com": "TeraBox",
    "teraboxurl.com": "TeraBox",
    "mirrobox.com": "TeraBox",
    "nephobox.com": "TeraBox",
    "freeterabox.com": "TeraBox",
    "4funbox.com": "TeraBox",
    "4funbox.co": "TeraBox",
    "momerybox.com": "TeraBox",
    "tibibox.com": "TeraBox",
}

SAFETY_AUTODELETE_SECONDS = 60
TERABOX_RETENTION_SECONDS = 3600


@dataclass(frozen=True, slots=True)
class SourceClassification:
    """Normalized source name and safety auto-delete policy for a URL."""

    source_name: str
    is_core_trusted: bool
    auto_delete_seconds: int | None


def _match_domain(host: str, mapping: dict[str, str]) -> str | None:
    clean = host.lower().rstrip(".")
    for domain, label in mapping.items():
        if clean == domain or clean.endswith(f".{domain}"):
            return label
    return None


def _format_retention_duration(seconds: int) -> str:
    if seconds >= 3600:
        hours = seconds // 3600
        return "1 hour" if hours == 1 else f"{hours} hours"
    if seconds >= 60:
        mins = seconds // 60
        return "1 minute" if mins == 1 else f"{mins} minutes"
    return "1 second" if seconds == 1 else f"{seconds} seconds"


def classify_source(url: str, *, provider_id: str | None = None) -> SourceClassification:
    """Classify URL into normalized source name and core-platform safety policy."""
    host = (urlsplit(url).hostname or "").lower().rstrip(".")
    if host.startswith("www."):
        host = host[4:]

    # Handle regional Pinterest domains (e.g., pinterest.co.uk, in.pinterest.com)
    if (
        _match_domain(host, _CORE_TRUSTED_PLATFORMS) is not None
        or host.startswith("pinterest.")
        or ".pinterest." in host
    ):
        matched = _match_domain(host, _CORE_TRUSTED_PLATFORMS) or "Pinterest"
        return SourceClassification(
            source_name=matched,
            is_core_trusted=True,
            auto_delete_seconds=None,
        )

    other = _match_domain(host, _KNOWN_OTHER_PLATFORMS)
    if other == "TeraBox" or (provider_id or "").strip().lower() == "terabox":
        return SourceClassification(
            source_name="TeraBox",
            is_core_trusted=False,
            auto_delete_seconds=TERABOX_RETENTION_SECONDS,
        )

    if other is not None:
        return SourceClassification(
            source_name=other,
            is_core_trusted=False,
            auto_delete_seconds=SAFETY_AUTODELETE_SECONDS,
        )

    if host:
        label = host.capitalize()
    elif provider_id:
        label = provider_id.replace("_", " ").title()
    else:
        label = "External Web"

    return SourceClassification(
        source_name=label,
        is_core_trusted=False,
        auto_delete_seconds=SAFETY_AUTODELETE_SECONDS,
    )


def build_delivery_caption(
    title: str,
    classification: SourceClassification,
    *,
    is_companion_audio: bool = False,
) -> str:
    """Build clean HTML delivery caption mentioning source and safety auto-delete rule."""
    safe_title = escape(title[:220])
    safe_source = escape(classification.source_name)
    prefix = "🎵 " if is_companion_audio else "🎬 "
    lines = [
        f"{prefix}<b>{safe_title}</b>",
        f"📌 <b>Source:</b> <code>{safe_source}</code>",
    ]
    if not classification.is_core_trusted and classification.auto_delete_seconds is not None:
        ttl_label = _format_retention_duration(classification.auto_delete_seconds)
        lines.append(
            "\n<blockquote>⏳ <b>Safety Notice:</b> Links outside YouTube, Instagram, "
            "and Pinterest are temporary safety downloads and will be automatically "
            f"deleted in <b>{ttl_label}</b>.</blockquote>"
        )
    return "\n".join(lines)
