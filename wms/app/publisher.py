"""Writes events to Kafka: Avro + Schema Registry, acks=all, idempotent producer."""
from __future__ import annotations

import asyncio
import logging
import threading
from dataclasses import dataclass

from confluent_kafka import KafkaError, Message, Producer

from .clock import MonotonicClock
from .config import Settings
from .events import BaseEvent
from .schemas import AvroEncoder, SchemaRegistry, load_local_schemas

logger = logging.getLogger("wms.kafka")


class PublishError(Exception):
    pass


@dataclass(frozen=True)
class Delivery:
    topic: str
    partition: int
    offset: int


def _resolve(future: asyncio.Future, error: KafkaError | None, message: Message | None) -> None:
    if future.done():
        return
    if error is not None:
        future.set_exception(PublishError(str(error)))
    else:
        future.set_result(Delivery(message.topic(), message.partition(), message.offset()))


class EventPublisher:
    def __init__(self, settings: Settings) -> None:
        self._topic = settings.topic
        self._clock = MonotonicClock()
        self._producer = Producer(
            {
                "bootstrap.servers": settings.bootstrap_servers,
                "client.id": "wms-service",
                "acks": "all",
                "enable.idempotence": True,
                "partitioner": "murmur2_random",
                "linger.ms": 5,
                "message.timeout.ms": settings.delivery_timeout_ms,
            }
        )
        self._encoders = self._load_encoders(settings)
        self._stop = threading.Event()
        self._poller = threading.Thread(target=self._poll_loop, name="kafka-poll", daemon=True)

    @staticmethod
    def _load_encoders(settings: Settings) -> dict[tuple[str, int], AvroEncoder]:
        """The schemas are registered by the schema-init job; the service only looks up their ids."""
        registry = SchemaRegistry(settings.schema_registry_url)
        encoders = {}
        for schema in load_local_schemas(settings.schemas_dir):
            registered = registry.lookup(schema.subject(settings.topic), schema.text)
            if registered is None:
                raise RuntimeError(f"schema {schema.directory} v{schema.version} is not registered")
            encoders[(schema.directory, schema.version)] = AvroEncoder(schema, registered["id"])
        return encoders

    def start(self) -> None:
        self._poller.start()

    def close(self) -> None:
        self._producer.flush(10)
        self._stop.set()
        self._poller.join(timeout=5)

    def _poll_loop(self) -> None:
        while not self._stop.is_set():
            self._producer.poll(0.1)

    def schemas(self) -> list[dict]:
        return [
            {"subject": e.local.subject(self._topic), "version": e.local.version, "id": e.schema_id}
            for e in self._encoders.values()
        ]

    def check(self) -> None:
        self._producer.list_topics(topic=self._topic, timeout=3)

    async def publish(self, event: BaseEvent) -> Delivery:
        encoder = self._encoders[(event.schema_directory(), event.schema_version_to_use())]
        # the timestamp is assigned and the message is queued without an await in between:
        # two events of one product cannot overtake each other
        delivery = await self._send(event.key().encode("utf-8"), encoder.encode(event.record(self._clock.now())))
        logger.info(
            "published event_id=%s event_type=%s schema_version=%d key=%s partition=%d offset=%d",
            event.event_id, event.event_type, event.schema_version_to_use(), event.key(),
            delivery.partition, delivery.offset,
        )
        return delivery

    async def publish_raw(self, value: bytes, key: str | None) -> Delivery:
        delivery = await self._send(key.encode("utf-8") if key else None, value)
        logger.info("published raw bytes=%d partition=%d offset=%d", len(value), delivery.partition, delivery.offset)
        return delivery

    async def _send(self, key: bytes | None, value: bytes) -> Delivery:
        loop = asyncio.get_running_loop()
        future: asyncio.Future[Delivery] = loop.create_future()
        try:
            self._producer.produce(
                self._topic, key=key, value=value,
                on_delivery=lambda err, msg: loop.call_soon_threadsafe(_resolve, future, err, msg),
            )
        except BufferError as exc:
            raise PublishError("producer queue is full") from exc
        return await future
