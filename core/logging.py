"""Structured logging configuration using structlog with secret redaction."""

import logging
import sys
from typing import Any
from uuid import uuid4

import structlog
from structlog.types import EventDict, Processor

from core.security.redactor import redact_sensitive_text

__all__ = [
    "bind_request_context",
    "clear_request_context",
    "configure_logging",
    "current_request_id",
    "generate_request_id",
    "get_logger",
    "redact_sensitive_text",
]


def generate_request_id() -> str:
    """Return a compact, unique request trace ID for correlating intake to delivery."""
    return uuid4().hex[:16]


def current_request_id() -> str | None:
    """Return the active structlog contextvar request_id if present."""
    ctx = structlog.contextvars.get_contextvars()
    val = ctx.get("request_id")
    return str(val) if val else None


def bind_request_context(
    *,
    request_id: str | None = None,
    job_id: str | None = None,
    **extra: Any,
) -> str:
    """Bind request_id and non-sensitive correlation fields into structlog contextvars."""
    resolved = request_id or current_request_id() or generate_request_id()
    payload: dict[str, Any] = {"request_id": resolved}
    if job_id is not None:
        payload["job_id"] = job_id
    for key, value in extra.items():
        if value is not None:
            payload[key] = value
    structlog.contextvars.bind_contextvars(**payload)
    return resolved


def clear_request_context() -> None:
    """Clear bound structlog contextvars at the end of a request or worker task."""
    structlog.contextvars.clear_contextvars()


def _redact_event_dict(
    _logger: Any,
    _method_name: str,
    event_dict: EventDict,
) -> EventDict:
    for key, val in list(event_dict.items()):
        if isinstance(val, str):
            event_dict[key] = redact_sensitive_text(val)
    return event_dict


def configure_logging(log_level: str = "INFO", log_format: str = "json") -> None:
    """Configure standard logging and structlog processors."""
    level = getattr(logging, log_level.upper(), logging.INFO)

    shared_processors: list[Processor] = [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        _redact_event_dict,
    ]

    renderer: Processor = (
        structlog.processors.JSONRenderer()
        if log_format == "json"
        else structlog.dev.ConsoleRenderer(colors=True)
    )

    structlog.configure(
        processors=[*shared_processors, renderer],
        wrapper_class=structlog.make_filtering_bound_logger(level),
        context_class=dict,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )

    logging.basicConfig(
        format="%(message)s",
        stream=sys.stdout,
        level=level,
        force=True,
    )


def get_logger(name: str) -> structlog.stdlib.BoundLogger:
    """Return a bound structlog logger."""
    return structlog.get_logger(name)  # type: ignore[no-any-return]
