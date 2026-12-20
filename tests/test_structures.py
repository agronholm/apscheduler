from __future__ import annotations

from datetime import datetime, timezone

from apscheduler._structures import Schedule
from apscheduler.triggers.date import DateTrigger


def make_schedule(schedule_id: str, next_fire_time: datetime | None) -> Schedule:
    return Schedule(
        id=schedule_id,
        task_id="task",
        trigger=DateTrigger(datetime(2030, 1, 1, tzinfo=timezone.utc)),
        job_executor="default",
        next_fire_time=next_fire_time,
    )


def test_schedule_ordering_exhausted_schedules_sort_by_id():
    first = make_schedule("a", None)
    second = make_schedule("b", None)
    assert first < second
    assert not second < first
    assert [s.id for s in sorted([second, first])] == ["a", "b"]


def test_schedule_ordering_same_fire_time_sorts_by_id():
    fire_time = datetime(2030, 1, 1, tzinfo=timezone.utc)
    first = make_schedule("a", fire_time)
    second = make_schedule("b", fire_time)
    assert first < second
    assert not second < first
    assert [s.id for s in sorted([second, first])] == ["a", "b"]


def test_schedule_ordering_exhausted_schedules_sort_last():
    fire_time = datetime(2030, 1, 1, tzinfo=timezone.utc)
    active = make_schedule("z", fire_time)
    exhausted = make_schedule("a", None)
    assert active < exhausted
    assert not exhausted < active
    assert [s.id for s in sorted([exhausted, active])] == ["z", "a"]
