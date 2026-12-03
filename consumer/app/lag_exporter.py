"""Separate process that exports consumer_lag. A stopped consumer cannot report its own lag, and that is exactly when
the lag matters: the alert is based on this exporter."""
from __future__ import annotations

import logging
import signal
import threading

from prometheus_client import start_http_server

from .config import settings
from .lag import LagMonitor

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")


def main() -> None:
    stop = threading.Event()
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, lambda *_: stop.set())
    start_http_server(8000)
    monitor = LagMonitor(settings)
    monitor.start()
    stop.wait()
    monitor.stop()
    monitor.join(timeout=5)


if __name__ == "__main__":
    main()
