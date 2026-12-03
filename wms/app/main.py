"""WMS Service: accepts warehouse operations over HTTP, generates a background stream, publishes both to Kafka."""
from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import Body, FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse

from .config import settings
from .events import WarehouseEvent
from .generator import Generator
from .publisher import EventPublisher, PublishError

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)


@asynccontextmanager
async def lifespan(app: FastAPI):
    publisher = await asyncio.to_thread(EventPublisher, settings)
    publisher.start()
    generator = Generator(publisher, settings.generator_rate)
    app.state.publisher, app.state.generator = publisher, generator
    if settings.generator_enabled:
        generator.start()
    try:
        yield
    finally:
        await generator.stop()
        await asyncio.to_thread(publisher.close)


app = FastAPI(
    title="WMS Service",
    description="Publishes warehouse events (Avro, Schema Registry) to the warehouse-events topic.",
    version="1.0.0",
    lifespan=lifespan,
)


@app.post("/events", status_code=201)
async def publish_event(request: Request, event: WarehouseEvent = Body()) -> dict:
    try:
        delivery = await request.app.state.publisher.publish(event)
    except PublishError as exc:
        raise HTTPException(503, f"event was not published: {exc}") from exc
    return {
        "event_id": event.event_id,
        "event_type": event.event_type,
        "schema_version": event.schema_version_to_use(),
        "topic": delivery.topic,
        "partition": delivery.partition,
        "offset": delivery.offset,
    }


@app.post("/events/raw", status_code=201, description="Publishes the body as is: a message that is not valid Avro")
async def publish_raw(request: Request, key: str | None = None) -> dict:
    try:
        delivery = await request.app.state.publisher.publish_raw(await request.body(), key)
    except PublishError as exc:
        raise HTTPException(503, f"message was not published: {exc}") from exc
    return {"topic": delivery.topic, "partition": delivery.partition, "offset": delivery.offset}


@app.get("/schemas")
async def schemas(request: Request) -> list[dict]:
    return request.app.state.publisher.schemas()


@app.get("/generator")
async def generator_status(request: Request) -> dict:
    return request.app.state.generator.status()


@app.post("/generator/start")
async def generator_start(request: Request) -> dict:
    request.app.state.generator.start()
    return request.app.state.generator.status()


@app.post("/generator/stop")
async def generator_stop(request: Request) -> dict:
    await request.app.state.generator.stop()
    return request.app.state.generator.status()


@app.get("/health")
async def health(request: Request) -> Response:
    try:
        await asyncio.to_thread(request.app.state.publisher.check)
    except Exception as exc:
        return JSONResponse({"status": "error", "kafka": str(exc)}, status_code=503)
    return JSONResponse({"status": "ok"})
