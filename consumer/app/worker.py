"""Kafka loop with at-least-once semantics.

The offset of a message is committed only after its result is stored: a batch in Cassandra (applied or stale event)
or a message in the DLQ. Duplicates that this causes after a crash are filtered by processed_events."""
from __future__ import annotations

import logging
import os
import signal
import threading
import time
import traceback
from collections import deque
from dataclasses import dataclass

from confluent_kafka import Consumer, KafkaError, KafkaException, Message, TopicPartition

from . import domain, metrics
from .config import Settings
from .decoder import Decoded, Decoder
from .dlq import DeadLetterQueue
from .errors import ErrorCode, EventError, StaleEvent, TransientError
from .events import parse
from .store import Position, Store

logger = logging.getLogger("consumer")


@dataclass
class _Parked:
    message: Message
    attempts: int
    due: float


class Worker(threading.Thread):
    def __init__(self, settings: Settings, store: Store) -> None:
        super().__init__(name="worker", daemon=True)
        self._settings = settings
        self._store = store
        self._decoder = Decoder(settings.schema_registry_url, settings.topic)
        self._dlq = DeadLetterQueue(settings.bootstrap_servers, settings.dlq_topic)
        self._consumer = Consumer(
            {
                "bootstrap.servers": settings.bootstrap_servers,
                "group.id": settings.group_id,
                "client.id": "warehouse-consumer",
                # offsets are committed explicitly, after the result is stored
                "enable.auto.commit": False,
                # a new group reads the topic from the beginning
                "auto.offset.reset": "earliest",
                "session.timeout.ms": 10000,
                "heartbeat.interval.ms": 3000,
                "partition.assignment.strategy": "roundrobin",
            }
        )
        self._stopping = threading.Event()
        self._assigned: set[int] = set()
        self._parked: dict[int, _Parked] = {}
        self._backlog: deque[Message] = deque()
        self._last_poll = time.monotonic()

    # ------------------------------------------------------------------ lifecycle
    def stop(self) -> None:
        self._stopping.set()

    def problem(self) -> str | None:
        """Why the consumer is not consuming; None if it is."""
        if not self.is_alive():
            return "worker thread is not running"
        if not self._assigned:
            return "no partitions assigned"
        if time.monotonic() - self._last_poll > 60:
            return "the poll loop is stuck"
        return None

    def run(self) -> None:
        if not self._connect_store():
            return
        self._consumer.subscribe(
            [self._settings.topic], on_assign=self._on_assign, on_revoke=self._on_revoke, on_lost=self._on_revoke
        )
        logger.info("subscribed to %s as %s", self._settings.topic, self._settings.group_id)
        try:
            while not self._stopping.is_set():
                self._step()
        except Exception:
            # without the loop the process is useless: stop it, docker starts a new one
            logger.exception("worker crashed, stopping the service")
            os.kill(os.getpid(), signal.SIGTERM)
        finally:
            self._consumer.close()
            logger.info("consumer closed")

    def _connect_store(self) -> bool:
        while not self._stopping.is_set():
            try:
                self._store.connect()
                logger.info("connected to Cassandra")
                return True
            except Exception as exc:
                logger.warning("cannot connect to Cassandra, retrying: %s", exc)
                self._stopping.wait(3)
        return False

    def _on_assign(self, _: Consumer, partitions: list[TopicPartition]) -> None:
        self._assigned.update(p.partition for p in partitions)
        metrics.ASSIGNED_PARTITIONS.set(len(self._assigned))
        logger.info("partitions assigned: %s", sorted(self._assigned))

    def _on_revoke(self, _: Consumer, partitions: list[TopicPartition]) -> None:
        for partition in (p.partition for p in partitions):
            self._assigned.discard(partition)
            self._parked.pop(partition, None)  # not committed: the next owner receives it again
            self._backlog = deque(m for m in self._backlog if m.partition() != partition)
        metrics.ASSIGNED_PARTITIONS.set(len(self._assigned))
        logger.info("partitions revoked, left: %s", sorted(self._assigned))

    # ------------------------------------------------------------------ loop
    def _step(self) -> None:
        now = time.monotonic()
        for partition, parked in list(self._parked.items()):
            if parked.due <= now:
                del self._parked[partition]
                self._handle(parked.message, parked.attempts)
                if partition not in self._parked and partition in self._assigned:
                    self._consumer.resume([TopicPartition(self._settings.topic, partition)])
        message = self._backlog.popleft() if self._backlog else self._poll(0.2)
        if message is not None:
            self._handle(message, 0)

    def _poll(self, timeout: float) -> Message | None:
        message = self._consumer.poll(timeout)
        self._last_poll = time.monotonic()
        if message is None:
            return None
        if message.error():
            if message.error().fatal():
                raise KafkaException(message.error())
            if message.error().code() != KafkaError._PARTITION_EOF:
                logger.warning("kafka error: %s", message.error())
            return None
        return message

    def _handle(self, message: Message, attempts: int) -> None:
        """Processes the message until there is a final result, then commits its offset."""
        delay = self._settings.retry_base_seconds
        while True:
            try:
                parked = self._process(message, attempts)
                break
            except TransientError as exc:
                # The event is fine, the infrastructure is not. Nothing else is processed meanwhile: the next events
                # must see the result of this one.
                metrics.EVENT_RETRIES.labels("infrastructure").inc()
                logger.error(
                    "partition=%d offset=%d is not processed, retry in %.0fs: %s",
                    message.partition(), message.offset(), delay, exc,
                )
                if not self._wait_paused(message.partition(), delay):
                    return
                delay = min(delay * 2, self._settings.retry_max_seconds)
        if not parked:
            self._commit(message)

    def _wait_paused(self, partition: int, seconds: float) -> bool:
        """Waits without leaving the consumer group: paused partitions are polled but return nothing.
        False if the message must be abandoned (shutdown or the partition now belongs to another consumer)."""
        paused = self._consumer.assignment()
        self._consumer.pause(paused)
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline and not self._stopping.is_set():
            message = self._poll(0.2)
            if message is not None:  # a partition assigned during the wait
                self._consumer.pause([TopicPartition(message.topic(), message.partition())])
                self._backlog.append(message)
        self._consumer.resume(
            [tp for tp in self._consumer.assignment() if tp.partition not in self._parked]
        )
        return not self._stopping.is_set() and partition in self._assigned

    def _commit(self, message: Message) -> None:
        offset = TopicPartition(message.topic(), message.partition(), message.offset() + 1)
        try:
            self._consumer.commit(offsets=[offset], asynchronous=False)
        except KafkaException as exc:
            # the event is stored: if it is delivered again, it is skipped as a duplicate
            logger.warning("offset %d of partition %d is not committed: %s", offset.offset, offset.partition, exc)

    # ------------------------------------------------------------------ one message
    def _process(self, message: Message, attempts: int) -> bool:
        """True if the message is parked for a later attempt."""
        started = time.perf_counter()
        decoded: Decoded | None = None
        try:
            decoded = self._decoder.decode(message.value())
            self._apply(message, decoded, started)
        except TransientError:
            raise
        except EventError as exc:
            if exc.retryable and attempts < self._settings.order_retry_attempts:
                self._park(message, attempts + 1, exc)
                return True
            self._to_dlq(message, decoded, exc.code, exc.reason, None)
        except Exception as exc:
            # a bug must not stop the stream: the event is kept in the DLQ together with the stack trace
            logger.exception("unexpected error, partition=%d offset=%d", message.partition(), message.offset())
            self._to_dlq(
                message, decoded, ErrorCode.INTERNAL_ERROR, f"{type(exc).__name__}: {exc}", traceback.format_exc()
            )
        metrics.PROCESSING_SECONDS.observe(time.perf_counter() - started)
        return False

    def _apply(self, message: Message, decoded: Decoded, started: float) -> None:
        event = parse(
            decoded.schema.record_name, decoded.schema.version, decoded.payload, self._settings.max_future_seconds
        )
        position = Position(message.partition(), message.offset())
        processed, snapshot = self._store.read(event)
        detail = ""
        if processed:
            outcome = "duplicate"
            metrics.EVENTS_SKIPPED.labels("duplicate").inc()
        else:
            try:
                changes = domain.apply(event, snapshot)
            except StaleEvent as exc:
                self._store.save_stale(event, position)
                outcome, detail = "stale", f" ({exc})"
                metrics.EVENTS_SKIPPED.labels("stale").inc()
            else:
                self._store.save(event, snapshot, changes, position)
                outcome = "applied"
                metrics.EVENTS_PROCESSED.labels(event.event_type).inc()
        logger.info(
            "event processed event_id=%s event_type=%s schema_version=%d partition=%d offset=%d outcome=%s "
            "duration_ms=%.1f%s",
            event.event_id, event.event_type, event.schema_version, position.partition, position.offset, outcome,
            (time.perf_counter() - started) * 1000, detail,
        )

    def _park(self, message: Message, attempts: int, error: EventError) -> None:
        """Only this partition waits; the others go on and may bring the missing stock."""
        metrics.EVENT_RETRIES.labels("order_waits_for_stock").inc()
        logger.warning(
            "partition=%d offset=%d waits, attempt %d/%d: %s",
            message.partition(), message.offset(), attempts, self._settings.order_retry_attempts, error.reason,
        )
        self._consumer.pause([TopicPartition(message.topic(), message.partition())])
        self._parked[message.partition()] = _Parked(
            message, attempts, time.monotonic() + self._settings.order_retry_seconds
        )

    def _to_dlq(
        self, message: Message, decoded: Decoded | None, code: ErrorCode, reason: str, stacktrace: str | None
    ) -> None:
        self._dlq.send(message, decoded, code, reason, stacktrace)
        metrics.EVENTS_DLQ.labels(code.value).inc()
        payload = decoded.payload if decoded else {}
        logger.error(
            "event sent to DLQ event_id=%s event_type=%s partition=%d offset=%d error_code=%s reason=%s",
            payload.get("event_id"), payload.get("event_type"), message.partition(), message.offset(), code.value,
            reason,
        )
