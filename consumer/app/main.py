"""Consumer Service: the Kafka loop runs in a thread, HTTP serves /health and /metrics."""
from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager

from confluent_kafka.admin import AdminClient
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from .config import settings
from .lag import LagMonitor
from .store import Store
from .worker import Worker

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("cassandra").setLevel(logging.ERROR)  # reconnection attempts to a stopped node
logger = logging.getLogger("consumer.http")


@asynccontextmanager
async def lifespan(app: FastAPI):
    store = Store(settings)
    worker = Worker(settings, store)
    lag = LagMonitor(settings)
    app.state.store, app.state.worker = store, worker
    app.state.admin = AdminClient({"bootstrap.servers": settings.bootstrap_servers})
    worker.start()
    lag.start()
    try:
        yield
    finally:
        worker.stop()
        lag.stop()
        await asyncio.to_thread(worker.join, 20)
        await asyncio.to_thread(lag.join, 5)
        await asyncio.to_thread(store.close)


app = FastAPI(title="Warehouse State Consumer", version="1.0.0", lifespan=lifespan)


def _check_kafka(state) -> str:
    state.admin.list_topics(topic=settings.topic, timeout=3)
    problem = state.worker.problem()
    if problem is not None:
        raise RuntimeError(problem)
    return "ok"


def _check_cassandra(state) -> str:
    state.store.ping()
    return "ok"


async def _run(check, state) -> str:
    try:
        return await asyncio.wait_for(asyncio.to_thread(check, state), timeout=6)
    except Exception as exc:
        return f"error: {type(exc).__name__}: {exc}"


@app.get("/health")
async def health(request: Request) -> Response:
    kafka, cassandra = await asyncio.gather(
        _run(_check_kafka, request.app.state), _run(_check_cassandra, request.app.state)
    )
    healthy = kafka == cassandra == "ok"
    return JSONResponse(
        {"status": "ok" if healthy else "unavailable", "kafka": kafka, "cassandra": cassandra},
        status_code=200 if healthy else 503,
    )


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
