"""Evidence-based 1,000+ website compatibility registry (EXT-07)."""

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit

ProviderTier = Literal["tier1", "ytdlp", "gallery", "generic"]
ProviderStatus = Literal["verified", "degraded", "disabled", "experimental"]


@dataclass(frozen=True, slots=True)
class ProviderEntry:
    """Single website/extractor entry in the compatibility registry."""

    provider_id: str
    display_name: str
    tier: ProviderTier
    domains: tuple[str, ...] = ()
    capabilities: tuple[str, ...] = ("video",)
    requires_browser: bool = False
    status: ProviderStatus = "verified"
    ie_name: str | None = None


@dataclass
class CompatibilityRegistry:
    """In-memory indexed registry of 1,000+ supported platforms and fallback rules."""

    entries: dict[str, ProviderEntry] = field(default_factory=dict)
    _domain_index: dict[str, list[ProviderEntry]] = field(default_factory=dict)

    def register(self, entry: ProviderEntry) -> None:
        """Register or update a ProviderEntry and index its domains."""
        self.entries[entry.provider_id] = entry
        for domain in entry.domains:
            norm = domain.lower().lstrip("*.")
            if norm:
                self._domain_index.setdefault(norm, []).append(entry)

    def match_url(self, url: str) -> ProviderEntry | None:
        """Find the highest-priority matching ProviderEntry for a URL's host."""
        host = (urlsplit(url).hostname or "").lower().rstrip(".")
        if not host:
            return None

        # Walk host labels from most specific (sub.example.com) to root (example.com)
        parts = host.split(".")
        candidates: list[ProviderEntry] = []
        for idx in range(len(parts)):
            suffix = ".".join(parts[idx:])
            if suffix in self._domain_index:
                candidates.extend(self._domain_index[suffix])

        if not candidates:
            return self.entries.get("generic_html")

        tier_rank = {"tier1": 0, "ytdlp": 1, "gallery": 2, "generic": 3}
        candidates.sort(key=lambda e: tier_rank.get(e.tier, 99))
        return candidates[0]

    def set_status(self, provider_id: str, status: ProviderStatus) -> bool:
        """Update status of a provider entry (e.g., admin /disable_provider)."""
        existing = self.entries.get(provider_id)
        if existing is None:
            return False
        updated = ProviderEntry(
            provider_id=existing.provider_id,
            display_name=existing.display_name,
            tier=existing.tier,
            domains=existing.domains,
            capabilities=existing.capabilities,
            requires_browser=existing.requires_browser,
            status=status,
            ie_name=existing.ie_name,
        )
        self.entries[provider_id] = updated
        # Refresh domain index references
        for domain in existing.domains:
            norm = domain.lower().lstrip("*.")
            if norm in self._domain_index:
                self._domain_index[norm] = [
                    updated if e.provider_id == provider_id else e for e in self._domain_index[norm]
                ]
        return True

    @classmethod
    def load_from_manifests(cls, manifests_dir: Path | None = None) -> "CompatibilityRegistry":
        """Load tier1, ytdlp (1,000+), and generic JSON manifests into a registry."""
        base = manifests_dir or (Path(__file__).resolve().parent / "manifests")
        registry = cls()
        for filename in ("tier1_platforms.json", "ytdlp_extractors.json", "generic_rules.json"):
            path = base / filename
            if not path.exists():
                continue
            raw_list = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(raw_list, list):
                continue
            for item in raw_list:
                if not isinstance(item, dict) or "provider_id" not in item:
                    continue
                registry.register(
                    ProviderEntry(
                        provider_id=str(item["provider_id"]),
                        display_name=str(item.get("display_name") or item["provider_id"]),
                        tier=item.get("tier", "ytdlp"),
                        domains=tuple(str(d) for d in item.get("domains", [])),
                        capabilities=tuple(str(c) for c in item.get("capabilities", ["video"])),
                        requires_browser=bool(item.get("requires_browser", False)),
                        status=item.get("status", "verified"),
                        ie_name=item.get("ie_name"),
                    )
                )
        return registry
