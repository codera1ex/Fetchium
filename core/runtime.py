"""Shared runtime signal helpers for Windows and Linux systemd services."""

import asyncio
import contextlib
import signal


def install_shutdown_signals(stop_event: asyncio.Event) -> None:
    """Register SIGINT and SIGTERM handlers that trigger stop_event cleanly."""
    loop = asyncio.get_running_loop()

    def _request_stop() -> None:
        stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _request_stop)
        except (NotImplementedError, RuntimeError):
            with contextlib.suppress(ValueError, OSError):
                signal.signal(sig, lambda _signum, _frame: _request_stop())
