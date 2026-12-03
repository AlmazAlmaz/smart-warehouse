"""Consumer lag: latest offset of the partition minus the committed offset of the group."""
from __future__ import annotations

import logging
import threading

from confluent_kafka import Consumer, KafkaException, TopicPartition
from prometheus_client import Gauge

from .config import Settings

logger = logging.getLogger("consumer.lag")

CONSUMER_LAG = Gauge(
    "consumer_lag", "Messages of the partition that the consumer group has not committed yet", ["topic", "partition"]
)


class LagMonitor(threading.Thread):
    """Asks the broker for the committed offsets of the group without joining it: works whether or not the consumer
    itself is running (see lag_exporter)."""

    def __init__(self, settings: Settings) -> None:
        super().__init__(name="lag-monitor", daemon=True)
        self._topic = settings.topic
        self._interval = settings.lag_interval_seconds
        self._stopping = threading.Event()
        self._client = Consumer(
            {
                "bootstrap.servers": settings.bootstrap_servers,
                "group.id": settings.group_id,
                "client.id": "lag-monitor",
                "enable.auto.commit": False,
            }
        )

    def run(self) -> None:
        while not self._stopping.is_set():
            try:
                self.update()
            except KafkaException as exc:
                logger.warning("cannot read consumer lag: %s", exc)
            self._stopping.wait(self._interval)
        self._client.close()

    def stop(self) -> None:
        self._stopping.set()

    def update(self) -> None:
        metadata = self._client.list_topics(topic=self._topic, timeout=5)
        partitions = [TopicPartition(self._topic, p) for p in metadata.topics[self._topic].partitions]
        for committed in self._client.committed(partitions, timeout=5):
            low, high = self._client.get_watermark_offsets(
                TopicPartition(self._topic, committed.partition), timeout=5, cached=False
            )
            position = committed.offset if committed.offset >= 0 else low  # nothing committed yet
            CONSUMER_LAG.labels(self._topic, str(committed.partition)).set(max(high - position, 0))
