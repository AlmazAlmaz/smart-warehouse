"""Confluent wire format -> (record name, schema version, payload)."""
from __future__ import annotations

import io
import json
from dataclasses import dataclass

import fastavro
import httpx

from .errors import ErrorCode, EventError, TransientError


@dataclass(frozen=True)
class WriterSchema:
    schema_id: int
    subject: str
    version: int
    record_name: str
    parsed: dict


@dataclass(frozen=True)
class Decoded:
    schema: WriterSchema
    payload: dict


class Decoder:
    """The message is read with the schema it was written with: its id is in the message, the schema and its version
    are in Schema Registry. The version decides which parser handles the payload (see events.PARSERS)."""

    def __init__(self, registry_url: str, topic: str) -> None:
        self._http = httpx.Client(base_url=registry_url, timeout=5)
        self._topic = topic
        self._cache: dict[int, WriterSchema] = {}

    def decode(self, value: bytes | None) -> Decoded:
        if not value or len(value) < 6 or value[0] != 0:
            raise EventError(ErrorCode.DESERIALIZATION_ERROR, "Not a Schema Registry message: magic byte is missing")
        schema = self._schema(int.from_bytes(value[1:5], "big"))
        body = io.BytesIO(value[5:])
        try:
            payload = fastavro.schemaless_reader(body, schema.parsed, None)
        except Exception as exc:
            raise EventError(
                ErrorCode.DESERIALIZATION_ERROR,
                f"Cannot decode {schema.record_name} v{schema.version}: {type(exc).__name__}: {exc}",
            ) from exc
        if body.read(1):
            raise EventError(
                ErrorCode.DESERIALIZATION_ERROR, f"Unexpected bytes after {schema.record_name} v{schema.version}"
            )
        return Decoded(schema, payload)

    def _schema(self, schema_id: int) -> WriterSchema:
        if schema_id not in self._cache:
            self._cache[schema_id] = self._fetch(schema_id)
        return self._cache[schema_id]

    def _fetch(self, schema_id: int) -> WriterSchema:
        text = self._get(f"/schemas/ids/{schema_id}", schema_id)["schema"]
        parsed = json.loads(text)
        full_name = f"{parsed['namespace']}.{parsed['name']}" if isinstance(parsed, dict) and "name" in parsed else ""
        subject = f"{self._topic}-{full_name}"
        versions = self._get(f"/schemas/ids/{schema_id}/versions", schema_id)
        version = next((v["version"] for v in versions if v["subject"] == subject), None)
        if version is None:
            raise EventError(
                ErrorCode.UNSUPPORTED_SCHEMA_VERSION, f"Schema id {schema_id} does not belong to topic {self._topic}"
            )
        return WriterSchema(schema_id, subject, version, parsed["name"], fastavro.parse_schema(parsed))

    def _get(self, path: str, schema_id: int):
        try:
            response = self._http.get(path)
        except httpx.HTTPError as exc:
            raise TransientError(f"Schema Registry is unavailable: {exc}") from exc
        if response.status_code == 404:
            raise EventError(ErrorCode.DESERIALIZATION_ERROR, f"Unknown schema id {schema_id}")
        if response.status_code >= 400:
            raise TransientError(f"Schema Registry error {response.status_code}: {response.text}")
        return response.json()
