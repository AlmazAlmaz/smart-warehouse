"""One-off job: registers every version of every event schema, checking BACKWARD compatibility first.

Idempotent: a schema that is already registered is skipped. An incompatible change stops the stack."""
from __future__ import annotations

import logging
import sys

from .config import settings
from .schemas import SchemaRegistry, load_local_schemas

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
logger = logging.getLogger("schema-init")


def main() -> int:
    registry = SchemaRegistry(settings.schema_registry_url)
    for schema in load_local_schemas(settings.schemas_dir):
        subject = schema.subject(settings.topic)
        registry.set_compatibility(subject, "BACKWARD")
        if registry.lookup(subject, schema.text) is None:
            compatible, messages = registry.is_compatible(subject, schema.text)
            if not compatible:
                logger.error("%s v%d is not BACKWARD compatible: %s", subject, schema.version, messages)
                return 1
            registry.register(subject, schema.text)
            logger.info("registered %s v%d", subject, schema.version)
        registered = registry.lookup(subject, schema.text)
        if registered["version"] != schema.version:
            logger.error(
                "%s: file v%d is registered as version %d", subject, schema.version, registered["version"]
            )
            return 1
        logger.info("%s version=%d id=%d", subject, registered["version"], registered["id"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
