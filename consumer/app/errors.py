from __future__ import annotations

from enum import StrEnum


class ErrorCode(StrEnum):
    DESERIALIZATION_ERROR = "DESERIALIZATION_ERROR"
    UNSUPPORTED_SCHEMA_VERSION = "UNSUPPORTED_SCHEMA_VERSION"
    VALIDATION_ERROR = "VALIDATION_ERROR"
    INSUFFICIENT_STOCK = "INSUFFICIENT_STOCK"
    INSUFFICIENT_RESERVE = "INSUFFICIENT_RESERVE"
    ORDER_NOT_FOUND = "ORDER_NOT_FOUND"
    ORDER_ALREADY_EXISTS = "ORDER_ALREADY_EXISTS"
    INVALID_ORDER_STATE = "INVALID_ORDER_STATE"
    INTERNAL_ERROR = "INTERNAL_ERROR"


class EventError(Exception):
    """The event itself cannot be processed: it goes to the DLQ. `retryable`: another partition may still fix it."""

    def __init__(self, code: ErrorCode, reason: str, *, retryable: bool = False) -> None:
        super().__init__(reason)
        self.code = code
        self.reason = reason
        self.retryable = retryable


class StaleEvent(Exception):
    """The event is older than the state it wants to change: it is recorded and ignored."""


class TransientError(Exception):
    """Infrastructure is unavailable (Cassandra, Kafka, Schema Registry). The event is fine: retry it, no DLQ."""
