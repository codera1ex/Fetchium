"""Provider circuit breaker (closed -> open -> half-open -> closed) (SMART-06)."""

import time
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum


class BreakerState(StrEnum):
    """Circuit breaker states."""

    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


@dataclass
class _ProviderCircuit:
    state: BreakerState = BreakerState.CLOSED
    failures: int = 0
    opened_at: float = 0.0
    last_error: str | None = None
    half_open_in_flight: bool = False


class ProviderCircuitBreaker:
    """Tracks provider failures and trips open during upstream outages/rate-limits."""

    def __init__(
        self,
        *,
        failure_threshold: int = 5,
        cooldown_seconds: float = 120.0,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self._failure_threshold = failure_threshold
        self._cooldown_seconds = cooldown_seconds
        self._monotonic = clock if clock is not None else time.monotonic
        self._circuits: dict[str, _ProviderCircuit] = {}

    def get_state(self, provider_id: str) -> BreakerState:
        """Return current breaker state, transitioning OPEN -> HALF_OPEN after cooldown."""
        circuit = self._circuits.get(provider_id)
        if circuit is None:
            return BreakerState.CLOSED
        if (
            circuit.state == BreakerState.OPEN
            and (self._monotonic() - circuit.opened_at) >= self._cooldown_seconds
        ):
            circuit.state = BreakerState.HALF_OPEN
            circuit.half_open_in_flight = False
        return circuit.state

    def allow_request(self, provider_id: str) -> bool:
        """Return True if a request may proceed for provider_id."""
        state = self.get_state(provider_id)
        if state == BreakerState.CLOSED:
            return True
        if state == BreakerState.OPEN:
            return False
        # HALF_OPEN allows a single probe request
        circuit = self._circuits[provider_id]
        if not circuit.half_open_in_flight:
            circuit.half_open_in_flight = True
            return True
        return False

    def record_success(self, provider_id: str) -> None:
        """Reset failures and close the circuit on successful extraction."""
        circuit = self._circuits.setdefault(provider_id, _ProviderCircuit())
        circuit.state = BreakerState.CLOSED
        circuit.failures = 0
        circuit.last_error = None
        circuit.half_open_in_flight = False

    def record_failure(self, provider_id: str, error: str | None = None) -> BreakerState:
        """Increment failure count and trip OPEN if threshold is reached or probe fails."""
        circuit = self._circuits.setdefault(provider_id, _ProviderCircuit())
        circuit.failures += 1
        circuit.last_error = error
        if circuit.state == BreakerState.HALF_OPEN or circuit.failures >= self._failure_threshold:
            circuit.state = BreakerState.OPEN
            circuit.opened_at = self._monotonic()
            circuit.half_open_in_flight = False
        return circuit.state

    def reset(self, provider_id: str) -> None:
        """Manually reset a provider circuit back to CLOSED (admin override)."""
        self._circuits[provider_id] = _ProviderCircuit()

    def snapshot(self) -> dict[str, dict[str, object]]:
        """Return a summary of all tracked provider circuits for /provider_status."""
        out: dict[str, dict[str, object]] = {}
        for pid, circuit in self._circuits.items():
            out[pid] = {
                "state": self.get_state(pid).value,
                "failures": circuit.failures,
                "last_error": circuit.last_error,
            }
        return out
