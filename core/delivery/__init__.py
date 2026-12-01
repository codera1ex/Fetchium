"""Hybrid Telegram delivery engine (Cache -> Bot API <=50MB -> Bot-Token MTProto 2GB)."""

from core.delivery.mtproto_client import BotTokenMTProtoUploader
from core.delivery.router import (
    DeliveryResult,
    DeliveryTransport,
    HybridDeliveryRouter,
    StaleFileIdError,
)

__all__ = [
    "BotTokenMTProtoUploader",
    "DeliveryResult",
    "DeliveryTransport",
    "HybridDeliveryRouter",
    "StaleFileIdError",
]
