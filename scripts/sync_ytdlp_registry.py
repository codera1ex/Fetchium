"""Generate core/providers/manifests/ytdlp_extractors.json from installed yt-dlp."""

import json
import re
from pathlib import Path
from typing import Any

import yt_dlp  # type: ignore[import-untyped]

_HOST_EXTRACT_RE = re.compile(r"([a-zA-Z0-9-]+(?:\.[a-zA-Z0-9-]+)+)")


def generate_ytdlp_manifest(output_path: Path) -> int:
    """Inspect yt-dlp extractors and write a structured compatibility manifest."""
    entries: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    for cls in yt_dlp.extractor.gen_extractor_classes():
        ie_name = getattr(cls, "IE_NAME", None) or cls.__name__
        if not isinstance(ie_name, str) or ie_name == "generic":
            continue
        provider_id = f"ytdlp_{re.sub(r'[^a-z0-9_]+', '_', ie_name.lower()).strip('_')}"
        if provider_id in seen_ids:
            continue
        seen_ids.add(provider_id)

        valid_url = str(getattr(cls, "_VALID_URL", "") or "")
        domains = sorted({m.lower() for m in _HOST_EXTRACT_RE.findall(valid_url)})[:8]
        working = getattr(cls, "_WORKING", True)

        entries.append(
            {
                "provider_id": provider_id,
                "display_name": str(getattr(cls, "IE_DESC", None) or ie_name),
                "tier": "ytdlp",
                "domains": domains,
                "capabilities": ["video", "audio"],
                "requires_browser": False,
                "status": "verified" if working else "experimental",
                "ie_name": ie_name,
            }
        )

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(entries, indent=2), encoding="utf-8")
    return len(entries)


if __name__ == "__main__":
    target = (
        Path(__file__).resolve().parents[1]
        / "core"
        / "providers"
        / "manifests"
        / "ytdlp_extractors.json"
    )
    count = generate_ytdlp_manifest(target)
    print(f"Generated {count} yt-dlp extractor entries at {target}")
