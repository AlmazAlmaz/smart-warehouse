"""Avro schemas from the repository and a minimal Schema Registry client.

Several event types live in one topic, so the subject is <topic>-<record name> (TopicRecordNameStrategy):
every event type has its own version history and its own compatibility check."""
from __future__ import annotations

import io
import json
from dataclasses import dataclass
from pathlib import Path

import fastavro
import httpx

MAGIC_BYTE = b"\x00"


@dataclass(frozen=True)
class LocalSchema:
    directory: str  # product_received
    version: int
    text: str

    @property
    def record_name(self) -> str:
        schema = json.loads(self.text)
        return f"{schema['namespace']}.{schema['name']}"

    def subject(self, topic: str) -> str:
        return f"{topic}-{self.record_name}"


def load_local_schemas(root: Path) -> list[LocalSchema]:
    """All schemas/<event>/v<N>.avsc files, versions of one event in ascending order."""
    found = [
        LocalSchema(path.parent.name, int(path.stem.removeprefix("v")), path.read_text(encoding="utf-8"))
        for path in root.glob("*/v*.avsc")
    ]
    return sorted(found, key=lambda s: (s.directory, s.version))


class SchemaRegistry:
    def __init__(self, url: str) -> None:
        self._http = httpx.Client(
            base_url=url, timeout=10, headers={"Content-Type": "application/vnd.schemaregistry.v1+json"}
        )

    def lookup(self, subject: str, schema: str) -> dict | None:
        """{'id', 'version', ...} of a registered schema, None if it is not registered."""
        response = self._http.post(f"/subjects/{subject}", json={"schema": schema})
        if response.status_code == 404:
            return None
        response.raise_for_status()
        return response.json()

    def set_compatibility(self, subject: str, level: str) -> None:
        self._http.put(f"/config/{subject}", json={"compatibility": level}).raise_for_status()

    def is_compatible(self, subject: str, schema: str) -> tuple[bool, list]:
        response = self._http.post(
            f"/compatibility/subjects/{subject}/versions/latest", params={"verbose": "true"}, json={"schema": schema}
        )
        if response.status_code == 404:  # the subject has no versions yet
            return True, []
        response.raise_for_status()
        body = response.json()
        return body["is_compatible"], body.get("messages", [])

    def register(self, subject: str, schema: str) -> int:
        response = self._http.post(f"/subjects/{subject}/versions", json={"schema": schema})
        response.raise_for_status()
        return response.json()["id"]


class AvroEncoder:
    """Confluent wire format: magic byte, 4-byte schema id, Avro body."""

    def __init__(self, schema: LocalSchema, schema_id: int) -> None:
        self.local = schema
        self.schema_id = schema_id
        self._parsed = fastavro.parse_schema(json.loads(schema.text))

    def encode(self, record: dict) -> bytes:
        buffer = io.BytesIO()
        buffer.write(MAGIC_BYTE)
        buffer.write(self.schema_id.to_bytes(4, "big"))
        fastavro.schemaless_writer(buffer, self._parsed, record, strict=True)
        return buffer.getvalue()
