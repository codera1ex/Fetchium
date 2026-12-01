"""Stable internal error taxonomy and user-safe message mapping."""

from core.errors.taxonomy import ErrorCode, FetchiumError, get_user_safe_message

__all__ = ["ErrorCode", "FetchiumError", "get_user_safe_message"]
