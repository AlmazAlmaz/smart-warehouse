"""Dead letter queue: JSON messages in the warehouse-events-dlq topic."""
from __future__ import annotations

import base64
import json
from datetime import datetime, timezone

from confluent_kafka import KafkaException, Message, Producer

from .decoder import Decoded
from .errors import ErrorCode, TransientError


def _iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _json_default(value):
    return _iso(value) if isinstance(value, datetime) else str(value)


class DeadLetterQueue:
    def __init__(self, bootstrap_servers: str, topic: str) -> None:
        self._topic = topic
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "client.id": "warehouse-consumer-dlq",
                "acks": "all",
                "enable.idempotence": True,
                "message.timeout.ms": 10000,
            }
        )

    def send(
        self, message: Message, decoded: Decoded | None, code: ErrorCode, reason: str, stacktrace: str | None
    ) -> None:
        """Returns only after the broker has acknowledged the message: the offset is committed after that."""
        value = message.value()
        key = message.key()
        body = {
            "original_event": decoded.payload if decoded else None,
            # the exact bytes: enough to replay the event, also when it could not be decoded
            "original_message_base64": base64.b64encode(value).decode("ascii") if value else None,
            "error_reason": reason,
            "error_code": code.value,
            "error_stacktrace": stacktrace,
            "failed_at": _iso(datetime.now(timezone.utc)),
            "kafka_metadata": {
                "topic": message.topic(),
                "partition": message.partition(),
                "offset": message.offset(),
                "key": key.decode("utf-8", "replace") if key else None,
                "timestamp": _iso(datetime.fromtimestamp(message.timestamp()[1] / 1000, timezone.utc)),
            },
            "schema": {
                "subject": decoded.schema.subject, "version": decoded.schema.version, "id": decoded.schema.schema_id,
            } if decoded else None,
        }
        errors: list = []
        try:
            self._producer.produce(
                self._topic, key=key, value=json.dumps(body, ensure_ascii=False, default=_json_default).encode("utf-8"),
                on_delivery=lambda err, _: errors.append(err) if err else None,
            )
        except (BufferError, KafkaException) as exc:
            raise TransientError(f"cannot write to the DLQ: {exc}") from exc
        if self._producer.flush(15) > 0 or errors:
            raise TransientError(f"cannot write to the DLQ: {errors or 'timeout'}")
