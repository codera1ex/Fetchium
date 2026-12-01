"""Stable error codes and user-safe message mapping for Media Saveo."""

from enum import StrEnum


class ErrorCode(StrEnum):
    """Canonical internal error codes across extraction, processing, and delivery."""

    INVALID_URL = "INVALID_URL"
    UNSAFE_DESTINATION = "UNSAFE_DESTINATION"
    SOURCE_UNSUPPORTED = "SOURCE_UNSUPPORTED"
    SOURCE_UNAVAILABLE = "SOURCE_UNAVAILABLE"
    ACCESS_RESTRICTED = "ACCESS_RESTRICTED"
    NO_MEDIA_FOUND = "NO_MEDIA_FOUND"
    FORMAT_UNAVAILABLE = "FORMAT_UNAVAILABLE"
    FILE_TOO_LARGE = "FILE_TOO_LARGE"
    JOB_TIMEOUT = "JOB_TIMEOUT"
    PROCESSING_FAILED = "PROCESSING_FAILED"


_USER_SAFE_MESSAGES: dict[ErrorCode, str] = {
    ErrorCode.INVALID_URL: "Please send a valid public HTTP or HTTPS link.",
    ErrorCode.UNSAFE_DESTINATION: "This link points to a restricted or unsafe network destination.",
    ErrorCode.SOURCE_UNSUPPORTED: "This website or media format is not currently supported.",
    ErrorCode.SOURCE_UNAVAILABLE: "The media source is unavailable or could not be reached.",
    ErrorCode.ACCESS_RESTRICTED: (
        "This media is DRM-protected, paywalled, or requires private login, which is not supported."
    ),
    ErrorCode.NO_MEDIA_FOUND: "No downloadable public video or audio was found on this page.",
    ErrorCode.FORMAT_UNAVAILABLE: "The requested quality or format is unavailable for this media.",
    ErrorCode.FILE_TOO_LARGE: (
        "This file exceeds Telegram's 2 GB limit. Try a lower resolution or audio-only."
    ),
    ErrorCode.JOB_TIMEOUT: "Processing timed out. Please try a shorter clip or lower quality.",
    ErrorCode.PROCESSING_FAILED: "Media processing failed unexpectedly. Please try again later.",
}


def get_user_safe_message(code: ErrorCode) -> str:
    """Return a clean, non-technical error message safe to display in Telegram."""
    return _USER_SAFE_MESSAGES[code]


class MediaSaveoError(Exception):
    """Domain exception carrying a stable ErrorCode and safe user message."""

    def __init__(
        self,
        code: ErrorCode,
        detail: str | None = None,
        *,
        user_message: str | None = None,
    ) -> None:
        super().__init__(detail or get_user_safe_message(code))
        self.code = code
        self.detail = detail or get_user_safe_message(code)
        self.user_message = user_message or get_user_safe_message(code)
