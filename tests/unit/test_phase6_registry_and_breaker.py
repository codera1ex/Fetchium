"""Unit tests for 1,000+ CompatibilityRegistry and ProviderCircuitBreaker."""

from core.providers.compatibility_registry import CompatibilityRegistry
from core.queue.circuit_breaker import BreakerState, ProviderCircuitBreaker


def test_compatibility_registry_loads_over_1000_entries_and_matches_tiers() -> None:
    registry = CompatibilityRegistry.load_from_manifests()
    assert len(registry.entries) >= 1000

    yt = registry.match_url("https://www.youtube.com/watch?v=dQw4w9WgXcQ")
    assert yt is not None
    assert yt.provider_id == "youtube"
    assert yt.tier == "tier1"

    generic = registry.match_url("https://unknown-blog-site.example.org/post/1")
    assert generic is not None
    assert generic.provider_id == "generic_html"

    assert registry.set_status("youtube", "disabled") is True
    yt_after = registry.match_url("https://youtube.com/watch?v=1")
    assert yt_after is not None and yt_after.status == "disabled"


def test_circuit_breaker_closed_open_half_open_closed_transitions() -> None:
    now = 100.0

    def clock() -> float:
        return now

    breaker = ProviderCircuitBreaker(failure_threshold=3, cooldown_seconds=60.0, clock=clock)
    assert breaker.get_state("yt") == BreakerState.CLOSED
    assert breaker.allow_request("yt") is True

    # 3 failures trip OPEN
    breaker.record_failure("yt", "err1")
    breaker.record_failure("yt", "err2")
    state = breaker.record_failure("yt", "err3")
    assert state == BreakerState.OPEN
    assert breaker.allow_request("yt") is False

    # After cooldown -> HALF_OPEN allows 1 probe
    now = 165.0
    assert breaker.get_state("yt") == BreakerState.HALF_OPEN
    assert breaker.allow_request("yt") is True
    assert breaker.allow_request("yt") is False  # Second concurrent probe blocked

    # Success closes circuit
    breaker.record_success("yt")
    assert breaker.get_state("yt") == BreakerState.CLOSED
    assert breaker.allow_request("yt") is True
