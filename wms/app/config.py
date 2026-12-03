from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    bootstrap_servers: str = field(default_factory=lambda: os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    topic: str = field(default_factory=lambda: os.getenv("KAFKA_TOPIC", "warehouse-events"))
    schema_registry_url: str = field(default_factory=lambda: os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081"))
    schemas_dir: Path = field(default_factory=lambda: Path(os.getenv("SCHEMAS_DIR", "schemas")))
    delivery_timeout_ms: int = field(default_factory=lambda: int(os.getenv("DELIVERY_TIMEOUT_MS", "15000")))
    generator_enabled: bool = field(default_factory=lambda: os.getenv("GENERATOR_ENABLED", "true").lower() == "true")
    generator_rate: float = field(default_factory=lambda: float(os.getenv("GENERATOR_EVENTS_PER_SECOND", "2")))


settings = Settings()
