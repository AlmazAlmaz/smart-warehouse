"""The time WMS assigns to events never goes back, even if the system clock does."""
from datetime import datetime, timedelta, timezone

from wms_clock import MonotonicClock

T0 = datetime(2026, 4, 1, 12, tzinfo=timezone.utc)


def test_clock_does_not_go_back():
    steps = iter([0, 10, -130, -60, 11])  # milliseconds: the clock is stepped back by 140 ms
    clock = MonotonicClock(lambda: T0 + timedelta(milliseconds=next(steps)))
    assert [(clock.now() - T0) // timedelta(milliseconds=1) for _ in range(5)] == [0, 10, 10, 10, 11]
