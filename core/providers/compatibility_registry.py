"""Evidence-based 1,000+ website compatibility registry (EXT-07)."""

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal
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


def resolve_candidate_provider_ids(
    url: str,
    *,
    adapter_id: str | None = None,
    compat_registry: CompatibilityRegistry | None = None,
) -> tuple[str, ...]:
    """Resolve normalized provider IDs (platform + adapter) that apply to a URL."""
    candidates: list[str] = []
    if adapter_id:
        norm_adapter = adapter_id.strip().lower()
        if norm_adapter:
            candidates.append(norm_adapter)

    if compat_registry is not None:
        matched = compat_registry.match_url(url)
        if matched is not None:
            pid = matched.provider_id.strip().lower()
            if pid and pid not in candidates:
                candidates.append(pid)

    host = (urlsplit(url).hostname or "").strip().lower().rstrip(".")
    if host:
        is_tb = "terabox" in host or host in {
            "1024tera.com",
            "dubox.com",
            "nephobox.com",
            "freeterabox.com",
            "mirrobox.com",
            "momerybox.com",
        }
        if host == "youtu.be" or host == "youtube.com" or host.endswith(".youtube.com"):
            if "youtube" not in candidates:
                candidates.append("youtube")
        elif is_tb and "terabox" not in candidates:
            candidates.append("terabox")
    return tuple(candidates)


def assert_provider_available(
    url: str,
    *,
    adapter_id: str | None = None,
    compat_registry: CompatibilityRegistry | None = None,
    circuit_breaker: Any | None = None,
    disabled_providers: set[str] | None = None,
) -> None:
    """Raise MediaSaveoError(SOURCE_UNAVAILABLE) if the matched provider is disabled or open."""
    from core.errors.taxonomy import ErrorCode, MediaSaveoError

    matched = compat_registry.match_url(url) if compat_registry is not None else None
    if matched is not None and matched.status == "disabled":
        raise MediaSaveoError(
            ErrorCode.SOURCE_UNAVAILABLE,
            f"Provider {matched.provider_id} is disabled.",
            user_message=(
                f"The {matched.display_name} extractor is temporarily disabled by an administrator."
            ),
        )

    candidates = resolve_candidate_provider_ids(
        url,
        adapter_id=adapter_id,
        compat_registry=compat_registry,
    )
    disabled_set = {p.strip().lower() for p in disabled_providers} if disabled_providers else set()
    for pid in candidates:
        if pid in disabled_set:
            raise MediaSaveoError(
                ErrorCode.SOURCE_UNAVAILABLE,
                f"Provider {pid} is disabled by admin.",
                user_message=f"The {pid} extractor is temporarily disabled by an administrator.",
            )
        if circuit_breaker is not None and not circuit_breaker.allow_request(pid):
            raise MediaSaveoError(
                ErrorCode.SOURCE_UNAVAILABLE,
                f"Provider circuit breaker open for {pid}.",
                user_message=(
                    f"The {pid} extractor is temporarily paused due to upstream errors. "
                    "Please try again later."
                ),
            )
