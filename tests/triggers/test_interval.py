from __future__ import annotations

from datetime import datetime, timedelta

import pytest

from apscheduler.triggers.interval import IntervalTrigger


def test_bad_interval():
    exc = pytest.raises(ValueError, IntervalTrigger)
    exc.match("The time interval must be positive")


def test_bad_end_time(timezone):
    start_time = datetime(2020, 5, 16, tzinfo=timezone)
    end_time = datetime(2020, 5, 15, tzinfo=timezone)
    exc = pytest.raises(
        ValueError, IntervalTrigger, seconds=1, start_time=start_time, end_time=end_time
    )
    exc.match("end_time cannot be earlier than start_time")


def test_end_time(timezone, serializer):
    start_time = datetime(2020, 5, 16, 19, 32, 44, 649521, tzinfo=timezone)
    end_time = datetime(2020, 5, 16, 22, 33, 1, tzinfo=timezone)
    interval = timedelta(hours=1, seconds=6)
    trigger = IntervalTrigger(
        start_time=start_time, end_time=end_time, hours=1, seconds=6
    )
    assert trigger.next() == start_time

    if serializer:
        trigger = serializer.deserialize(serializer.serialize(trigger))

    assert trigger.next() == start_time + interval
    assert trigger.next() == start_time + interval * 2
    assert trigger.next() is None


def test_repr(timezone, serializer):
    start_time = datetime(2020, 5, 15, 12, 55, 32, 954032, tzinfo=timezone)
    end_time = datetime(2020, 6, 4, 16, 18, 49, 306942, tzinfo=timezone)
    trigger = IntervalTrigger(
        weeks=1,
        days=2,
        hours=3,
        minutes=4,
        seconds=5,
        microseconds=123525,
        start_time=start_time,
        end_time=end_time,
    )
    if serializer:
        trigger = serializer.deserialize(serializer.serialize(trigger))

    assert repr(trigger) == (
        "IntervalTrigger(weeks=1, days=2, hours=3, minutes=4, seconds=5, "
        "microseconds=123525, start_time='2020-05-15 12:55:32.954032+02:00', "
        "end_time='2020-06-04 16:18:49.306942+02:00')"
    )


def test_dst_fallback_elapsed_time():
    from zoneinfo import ZoneInfo

    zone = ZoneInfo("Europe/Berlin")
    start_time = datetime(2026, 10, 25, 2, 59, 59, tzinfo=zone)
    trigger = IntervalTrigger(seconds=1, start_time=start_time)

    first = trigger.next()
    second = trigger.next()
    assert first == start_time
    assert second == datetime(2026, 10, 25, 2, 0, 0, tzinfo=zone, fold=1)
    assert second.timestamp() - first.timestamp() == 1.0


def test_dst_fallback_start_in_second_fold():
    from zoneinfo import ZoneInfo

    zone = ZoneInfo("Europe/Berlin")
    start_time = datetime(2026, 10, 25, 2, 30, 0, tzinfo=zone, fold=1)
    trigger = IntervalTrigger(minutes=10, start_time=start_time)

    first = trigger.next()
    second = trigger.next()
    assert first == start_time
    assert second == datetime(2026, 10, 25, 2, 40, 0, tzinfo=zone, fold=1)
    assert second.timestamp() - first.timestamp() == 600.0


def test_dst_spring_forward_elapsed_time():
    from zoneinfo import ZoneInfo

    zone = ZoneInfo("Europe/Berlin")
    start_time = datetime(2026, 3, 29, 1, 59, 30, tzinfo=zone)
    trigger = IntervalTrigger(minutes=1, start_time=start_time)

    first = trigger.next()
    second = trigger.next()
    assert first == start_time
    assert second == datetime(2026, 3, 29, 3, 0, 30, tzinfo=zone)
    assert second.timestamp() - first.timestamp() == 60.0


def test_dst_fallback_end_time_comparison():
    from zoneinfo import ZoneInfo

    zone = ZoneInfo("Europe/Berlin")
    start_time = datetime(2026, 10, 25, 2, 45, 0, tzinfo=zone, fold=0)
    end_time = datetime(2026, 10, 25, 2, 15, 0, tzinfo=zone, fold=1)
    trigger = IntervalTrigger(minutes=20, start_time=start_time, end_time=end_time)

    assert trigger.next() == start_time
    assert trigger.next() == datetime(2026, 10, 25, 2, 5, 0, tzinfo=zone, fold=1)
    assert trigger.next() is None
