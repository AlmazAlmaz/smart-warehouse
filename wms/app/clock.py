from __future__ import annotations

from datetime import datetime, timezone
from typing import Callable


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


class MonotonicClock:
    """UTC time that never goes back.

    The consumer ignores an event that is older than the last one of the same product and zone, and the system clock
    may be stepped back at any moment (NTP; Lima/Colima on macOS corrects the VM clock by -140 ms every 10 s).
    With the raw clock the events published right after such a step would be dropped as stale."""

    def __init__(self, source: Callable[[], datetime] = _utc_now) -> None:
        self._source = source
        self._last: datetime | None = None

    def now(self) -> datetime:
        current = self._source()
        if self._last is None or current > self._last:
            self._last = current
        return self._last
