from __future__ import annotations

import platform
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import UTC, datetime, timedelta
from logging import Logger
from pathlib import Path
from typing import TYPE_CHECKING
from unittest.mock import Mock
from urllib.parse import unquote
from zoneinfo import ZoneInfo

import anyio
import pytest
from anyio import CancelScope
from pytest_mock.plugin import MockerFixture

from apscheduler import (
    CoalescePolicy,
    ConflictPolicy,
    DeserializationError,
    Event,
    Job,
    JobOutcome,
    JobResult,
    Schedule,
    ScheduleAdded,
    ScheduleRemoved,
    ScheduleUpdated,
    SerializationError,
    Task,
    TaskAdded,
    TaskLookupError,
    TaskRemoved,
    TaskUpdated,
)
from apscheduler._structures import ScheduleResult
from apscheduler.abc import DataStore, EventBroker, Serializer
from apscheduler.datastores.base import BaseExternalDataStore
from apscheduler.datastores.memory import MemoryDataStore
from apscheduler.datastores.mongodb import MongoDBDataStore
from apscheduler.datastores.sqlalchemy import SQLAlchemyDataStore
from apscheduler.triggers.date import DateTrigger

if TYPE_CHECKING:
    from time_machine import TimeMachineFixture

pytestmark = pytest.mark.anyio


@pytest.fixture
async def datastore(
    raw_datastore: DataStore, local_broker: EventBroker, logger: Logger
) -> AsyncGenerator[DataStore, None]:
    async with AsyncExitStack() as exit_stack:
        await local_broker.start(exit_stack, logger)
        await raw_datastore.start(exit_stack, local_broker, logger)
        yield raw_datastore


@pytest.fixture
def schedules() -> list[Schedule]:
    trigger = DateTrigger(datetime(2020, 9, 13, tzinfo=UTC))
    schedule1 = Schedule(
        id="s1", task_id="task1", job_executor="async", trigger=trigger
    )
    schedule1.next_fire_time = trigger.next()

    trigger = DateTrigger(datetime(2020, 9, 14, tzinfo=UTC))
    schedule2 = Schedule(
        id="s2", task_id="task2", job_executor="async", trigger=trigger
    )
    schedule2.next_fire_time = trigger.next()

    trigger = DateTrigger(datetime(2020, 9, 15, tzinfo=UTC))
    schedule3 = Schedule(
        id="s3", task_id="task1", job_executor="async", trigger=trigger
    )
    schedule3.next_fire_time = trigger.next()

    return [schedule1, schedule2, schedule3]


@asynccontextmanager
async def capture_events(
    datastore: DataStore,
    limit: int,
    event_types: set[type[Event]] | None = None,
) -> AsyncGenerator[list[Event], None]:
    def listener(event: Event) -> None:
        events.append(event)
        if len(events) == limit:
            limit_event.set()
            subscription.unsubscribe()

    events: list[Event] = []
    limit_event = anyio.Event()
    subscription = datastore._event_broker.subscribe(listener, event_types)
    yield events
    if limit:
        with anyio.fail_after(3):
            await limit_event.wait()


async def test_add_replace_task(datastore: DataStore) -> None:
    event_types = {TaskAdded, TaskUpdated}
    async with capture_events(datastore, 3, event_types) as events:
        await datastore.add_task(
            Task(id="test_task", func="builtins:print", job_executor="async")
        )
        await datastore.add_task(
            Task(id="test_task2", func="math:ceil", job_executor="async")
        )
        await datastore.add_task(
            Task(id="test_task", func="builtins:repr", job_executor="async")
        )

        tasks = await datastore.get_tasks()
        assert len(tasks) == 2
        assert tasks[0].id == "test_task"
        assert tasks[0].func == "builtins:repr"
        assert tasks[1].id == "test_task2"
        assert tasks[1].func == "math:ceil"

    received_event = events.pop(0)
    assert isinstance(received_event, TaskAdded)
    assert received_event.task_id == "test_task"

    received_event = events.pop(0)
    assert isinstance(received_event, TaskAdded)
    assert received_event.task_id == "test_task2"

    received_event = events.pop(0)
    assert isinstance(received_event, TaskUpdated)
    assert received_event.task_id == "test_task"

    assert not events


async def test_add_schedules(datastore: DataStore, schedules: list[Schedule]) -> None:
    async with capture_events(datastore, 3, {ScheduleAdded}) as events:
        for schedule in schedules:
            await datastore.add_schedule(schedule, ConflictPolicy.exception)

        assert await datastore.get_schedules() == schedules
        assert await datastore.get_schedules({"s1", "s2", "s3"}) == schedules
        assert await datastore.get_schedules({"s1"}) == [schedules[0]]
        assert await datastore.get_schedules({"s2"}) == [schedules[1]]
        assert await datastore.get_schedules({"s3"}) == [schedules[2]]

    for event, schedule in zip(events, schedules, strict=True):
        assert isinstance(event, ScheduleAdded)
        assert event.schedule_id == schedule.id
        assert event.task_id == schedule.task_id
        assert event.next_fire_time == schedule.next_fire_time


async def test_replace_schedules(
    datastore: DataStore, schedules: list[Schedule]
) -> None:
    async with capture_events(datastore, 1, {ScheduleUpdated}) as events:
        for schedule in schedules:
            await datastore.add_schedule(schedule, ConflictPolicy.exception)

        trigger = DateTrigger(datetime(2020, 9, 16, tzinfo=UTC))
        next_fire_time = trigger.next()
        schedule = Schedule(
            id="s3",
            task_id="foo",
            trigger=trigger,
            args=(),
            kwargs={},
            job_executor="async",
            coalesce=CoalescePolicy.earliest,
            misfire_grace_time=None,
        )
        schedule.next_fire_time = next_fire_time
        await datastore.add_schedule(schedule, ConflictPolicy.replace)

        schedules = await datastore.get_schedules({schedule.id})
        assert schedules[0].task_id == "foo"
        assert schedules[0].next_fire_time == next_fire_time
        assert schedules[0].args == ()
        assert schedules[0].kwargs == {}
        assert schedules[0].coalesce is CoalescePolicy.earliest
        assert schedules[0].misfire_grace_time is None

    received_event = events.pop(0)
    assert isinstance(received_event, ScheduleUpdated)
    assert received_event.schedule_id == "s3"
    assert received_event.task_id == "foo"
    assert received_event.next_fire_time == datetime(2020, 9, 16, tzinfo=UTC)
    assert not events


async def test_remove_schedules(
    datastore: DataStore, schedules: list[Schedule]
) -> None:
    async with capture_events(datastore, 2, {ScheduleRemoved}) as events:
        for schedule in schedules:
            await datastore.add_schedule(schedule, ConflictPolicy.exception)

        await datastore.remove_schedules(["s1", "s2"])
        assert await datastore.get_schedules() == [schedules[2]]

    received_event = events.pop(0)
    assert isinstance(received_event, ScheduleRemoved)
    assert received_event.schedule_id == "s1"

    received_event = events.pop(0)
    assert isinstance(received_event, ScheduleRemoved)
    assert received_event.schedule_id == "s2"

    assert not events


@pytest.mark.skipif(
    platform.python_implementation() != "CPython",
    reason="time-machine is not available",
)
async def test_acquire_release_schedules(
    datastore: DataStore, schedules: list[Schedule], time_machine: TimeMachineFixture
) -> None:
    time_machine.move_to(datetime(2020, 9, 14, tzinfo=UTC))

    event_types = {ScheduleRemoved, ScheduleUpdated}
    async with capture_events(datastore, 2, event_types) as events:
        for schedule in schedules:
            await datastore.add_schedule(schedule, ConflictPolicy.exception)

        # The first scheduler gets the first due schedule
        schedules1 = await datastore.acquire_schedules(
            "dummy-id1", timedelta(seconds=30), 1
        )
        assert len(schedules1) == 1
        assert schedules1[0].id == "s1"

        # The second scheduler gets the second due schedule
        schedules2 = await datastore.acquire_schedules(
            "dummy-id2",
            timedelta(seconds=30),
            1,
        )
        assert len(schedules2) == 1
        assert schedules2[0].id == "s2"

        # The third scheduler gets nothing
        schedules3 = await datastore.acquire_schedules(
            "dummy-id3",
            timedelta(seconds=30),
            1,
        )
        assert not schedules3

        # Update the schedules and check that the job store actually deletes the
        # first one and updates the second one
        results1: list[ScheduleResult] = []
        results2: list[ScheduleResult] = []
        results1.append(
            ScheduleResult(
                schedule_id=schedules1[0].id,
                task_id=schedules1[0].task_id,
                trigger=schedules1[0].trigger,
                last_fire_time=datetime(2020, 9, 14, tzinfo=UTC),
                next_fire_time=None,
            )
        )
        results2.append(
            ScheduleResult(
                schedule_id=schedules2[0].id,
                task_id=schedules2[0].task_id,
                trigger=schedules1[0].trigger,
                last_fire_time=datetime(2020, 9, 14, tzinfo=UTC),
                next_fire_time=datetime(2020, 9, 15, tzinfo=UTC),
            )
        )

        # Release all the schedules
        await datastore.release_schedules("dummy-id1", results1)
        await datastore.release_schedules("dummy-id2", results2)

        # Check that the first schedule has its next fire time nullified
        schedules = await datastore.get_schedules()
        assert len(schedules) == 3
        schedules.sort(key=lambda s: s.id)
        assert schedules[0].id == "s1"
        assert schedules[0].last_fire_time == datetime(2020, 9, 14, tzinfo=UTC)
        assert schedules[0].next_fire_time is None
        assert schedules[1].id == "s2"
        assert schedules[1].last_fire_time == datetime(2020, 9, 14, tzinfo=UTC)
        assert schedules[1].next_fire_time == datetime(2020, 9, 15, tzinfo=UTC)
        assert schedules[2].id == "s3"
        assert schedules[2].last_fire_time is None
        assert schedules[2].next_fire_time == datetime(2020, 9, 15, tzinfo=UTC)

    # Check for the appropriate update and delete events
    received_event = events.pop(0)
    assert isinstance(received_event, ScheduleUpdated)
    assert received_event.schedule_id == "s1"
    assert received_event.next_fire_time is None

    received_event = events.pop(0)
    assert isinstance(received_event, ScheduleUpdated)
    assert received_event.schedule_id == "s2"
    assert received_event.next_fire_time == datetime(2020, 9, 15, tzinfo=UTC)

    assert not events


async def test_release_schedule_two_identical_fire_times(datastore: DataStore) -> None:
    """Regression test for #616."""
    for i in range(1, 3):
        trigger = DateTrigger(datetime(2020, 9, 13, tzinfo=UTC))
        schedule = Schedule(
            id=f"s{i}", task_id="task1", job_executor="async", trigger=trigger
        )
        schedule.next_fire_time = trigger.next()
        await datastore.add_schedule(schedule, ConflictPolicy.exception)

    schedules = await datastore.acquire_schedules(
        "foo",
        timedelta(seconds=30),
        3,
    )
    results = [
        ScheduleResult(
            schedule_id=schedules[0].id,
            task_id=schedules[0].task_id,
            trigger=schedules[0].trigger,
            last_fire_time=datetime(2020, 9, 10, tzinfo=UTC),
            next_fire_time=None,
        ),
    ]
    await datastore.release_schedules("foo", results)

    remaining = await datastore.get_schedules({s.id for s in schedules})
    assert len(remaining) == 2
    remaining.sort(key=lambda s: s.id)
    assert remaining[0].id == schedules[0].id
    assert remaining[0].next_fire_time is None
    assert remaining[1].id == schedules[1].id
    assert remaining[1].next_fire_time


async def test_release_two_schedules_at_once(datastore: DataStore) -> None:
    """Regression test for #621."""
    for i in range(2):
        trigger = DateTrigger(datetime(2020, 9, 13, tzinfo=UTC))
        schedule = Schedule(
            id=f"s{i}", task_id="task1", job_executor="async", trigger=trigger
        )
        schedule.next_fire_time = trigger.next()
        await datastore.add_schedule(schedule, ConflictPolicy.exception)

    schedules = await datastore.acquire_schedules("foo", timedelta(seconds=30), 3)
    results = [
        ScheduleResult(
            schedule_id=schedules[0].id,
            task_id=schedules[0].task_id,
            trigger=schedules[0].trigger,
            last_fire_time=datetime(2020, 9, 10, tzinfo=UTC),
            next_fire_time=None,
        ),
    ]
    await datastore.release_schedules("foo", results)

    remaining = await datastore.get_schedules({s.id for s in schedules})
    assert len(remaining) == 2


@pytest.mark.skipif(
    platform.python_implementation() != "CPython",
    reason="time-machine is not available",
)
async def test_acquire_schedules_lock_timeout(
    datastore: DataStore,
    schedules: list[Schedule],
    time_machine: TimeMachineFixture,
) -> None:
    """
    Test that a scheduler can acquire schedules that were acquired by another
    scheduler but not released within the lock timeout period.

    """
    time_machine.move_to(datetime.now(UTC), tick=False)
    await datastore.add_schedule(schedules[0], ConflictPolicy.exception)

    # First, one scheduler acquires the first available schedule
    acquired1 = await datastore.acquire_schedules(
        "dummy-id1",
        timedelta(seconds=30),
        1,
    )
    assert len(acquired1) == 1
    assert acquired1[0].id == "s1"

    # Try to acquire the schedule just at the threshold (now == acquired_until).
    # This should not yield any schedules.
    time_machine.shift(30)
    acquired2 = await datastore.acquire_schedules(
        "dummy-id2",
        timedelta(seconds=30),
        1,
    )
    assert not acquired2

    # Right after that, the schedule should be available
    time_machine.shift(1)
    acquired3 = await datastore.acquire_schedules(
        "dummy-id2",
        timedelta(seconds=30),
        1,
    )
    assert len(acquired3) == 1
    assert acquired3[0].id == "s1"


async def test_acquire_multiple_workers(datastore: DataStore) -> None:
    await datastore.add_task(
        Task(id="task1", func="contextlib:asynccontextmanager", job_executor="async")
    )
    jobs = [Job(task_id="task1", executor="async") for _ in range(2)]
    for job in jobs:
        await datastore.add_job(job)

    # The first worker gets the first job in the queue
    jobs1 = await datastore.acquire_jobs("worker1", timedelta(seconds=30), 1)
    assert len(jobs1) == 1
    assert jobs1[0].id == jobs[0].id

    # The second worker gets the second job
    jobs2 = await datastore.acquire_jobs("worker2", timedelta(seconds=30), 1)
    assert len(jobs2) == 1
    assert jobs2[0].id == jobs[1].id

    # The third worker gets nothing
    jobs3 = await datastore.acquire_jobs("worker3", timedelta(seconds=30), 1)
    assert not jobs3


async def test_job_release_success(datastore: DataStore) -> None:
    await datastore.add_task(
        Task(id="task1", func="contextlib:asynccontextmanager", job_executor="async")
    )
    job = Job(
        task_id="task1", executor="async", result_expiration_time=timedelta(minutes=1)
    )
    await datastore.add_job(job)

    acquired = await datastore.acquire_jobs("worker_id", timedelta(seconds=30), 2)
    assert len(acquired) == 1
    assert acquired[0].id == job.id

    await datastore.release_job(
        "worker_id",
        acquired[0],
        JobResult.from_job(
            acquired[0],
            JobOutcome.success,
            return_value="foo",
        ),
    )
    result = await datastore.get_job_result(acquired[0].id)
    assert result
    assert result.outcome is JobOutcome.success
    assert result.exception is None
    assert result.return_value == "foo"

    # Check that the job and its result are gone
    assert not await datastore.get_jobs({acquired[0].id})
    assert not await datastore.get_job_result(acquired[0].id)


async def test_job_release_failure(datastore: DataStore) -> None:
    await datastore.add_task(
        Task(id="task1", job_executor="async", func="contextlib:asynccontextmanager")
    )
    job = Job(
        task_id="task1", executor="async", result_expiration_time=timedelta(minutes=1)
    )
    await datastore.add_job(job)

    acquired = await datastore.acquire_jobs("worker_id", timedelta(seconds=30), 2)
    assert len(acquired) == 1
    assert acquired[0].id == job.id

    await datastore.release_job(
        "worker_id",
        acquired[0],
        JobResult.from_job(
            acquired[0],
            JobOutcome.error,
            exception=ValueError("foo"),
        ),
    )
    result = await datastore.get_job_result(acquired[0].id)
    assert result
    assert result.outcome is JobOutcome.error
    assert isinstance(result.exception, ValueError)
    assert result.exception.args == ("foo",)
    assert result.return_value is None

    # Check that the job and its result are gone
    assert not await datastore.get_jobs({acquired[0].id})
    assert not await datastore.get_job_result(acquired[0].id)


async def test_job_release_missed_deadline(datastore: DataStore):
    await datastore.add_task(
        Task(id="task1", func="contextlib:asynccontextmanager", job_executor="async")
    )
    job = Job(
        task_id="task1", executor="async", result_expiration_time=timedelta(minutes=1)
    )
    await datastore.add_job(job)

    acquired = await datastore.acquire_jobs("worker_id", timedelta(seconds=30), 2)
    assert len(acquired) == 1
    assert acquired[0].id == job.id

    await datastore.release_job(
        "worker_id",
        acquired[0],
        JobResult.from_job(
            acquired[0],
            JobOutcome.missed_start_deadline,
        ),
    )
    result = await datastore.get_job_result(acquired[0].id)
    assert result
    assert result.outcome is JobOutcome.missed_start_deadline
    assert result.exception is None
    assert result.return_value is None

    # Check that the job and its result are gone
    assert not await datastore.get_jobs({acquired[0].id})
    assert not await datastore.get_job_result(acquired[0].id)


async def test_job_release_cancelled(datastore: DataStore) -> None:
    await datastore.add_task(
        Task(id="task1", func="contextlib:asynccontextmanager", job_executor="async")
    )
    job = Job(
        task_id="task1", executor="async", result_expiration_time=timedelta(minutes=1)
    )
    await datastore.add_job(job)

    acquired = await datastore.acquire_jobs("worker1", timedelta(seconds=30), 2)
    assert len(acquired) == 1
    assert acquired[0].id == job.id

    await datastore.release_job(
        "worker1",
        acquired[0],
        JobResult.from_job(acquired[0], JobOutcome.cancelled),
    )
    result = await datastore.get_job_result(acquired[0].id)
    assert result
    assert result.outcome is JobOutcome.cancelled
    assert result.exception is None
    assert result.return_value is None

    # Check that the job and its result are gone
    assert not await datastore.get_jobs({acquired[0].id})
    assert not await datastore.get_job_result(acquired[0].id)


@pytest.mark.skipif(
    platform.python_implementation() != "CPython",
    reason="time-machine is not available",
)
async def test_acquire_jobs_lock_timeout(
    datastore: DataStore, time_machine: TimeMachineFixture
) -> None:
    """
    Test that a worker can acquire jobs that were acquired by another scheduler but
    not released within the lock timeout period.

    """
    await datastore.add_task(
        Task(id="task1", func="contextlib:asynccontextmanager", job_executor="async")
    )
    job = Job(
        task_id="task1", executor="async", result_expiration_time=timedelta(minutes=1)
    )
    await datastore.add_job(job)

    # First, one worker acquires the first available job
    time_machine.move_to(datetime.now(UTC), tick=False)
    acquired = await datastore.acquire_jobs("worker1", timedelta(seconds=30), 1)
    assert len(acquired) == 1
    assert acquired[0].id == job.id

    # Try to acquire the job just at the threshold (now == acquired_until).
    # This should not yield any jobs.
    time_machine.shift(30)
    assert not await datastore.acquire_jobs("worker2", timedelta(seconds=30), 1)

    # Right after that, the job should be available
    time_machine.shift(1)
    acquired = await datastore.acquire_jobs("worker2", timedelta(seconds=30), 1)
    assert len(acquired) == 1
    assert acquired[0].id == job.id


async def test_acquire_jobs_max_number_exceeded(datastore: DataStore) -> None:
    await datastore.add_task(
        Task(
            id="task1",
            func="contextlib:asynccontextmanager",
            job_executor="async",
            max_running_jobs=2,
        )
    )
    assert (await datastore.get_task("task1")).running_jobs == 0

    jobs = [
        Job(task_id="task1", executor="async"),
        Job(task_id="task1", executor="async"),
        Job(task_id="task1", executor="async"),
    ]
    for job in jobs:
        await datastore.add_job(job)

    # Check that only 2 jobs are returned from acquire_jobs() even though the limit
    # was 3
    acquired_jobs = await datastore.acquire_jobs("worker1", timedelta(seconds=30), 3)
    assert len(acquired_jobs) == 2
    assert [job.id for job in acquired_jobs] == [job.id for job in jobs[:2]]
    assert (await datastore.get_task("task1")).running_jobs == 2
    for job in acquired_jobs:
        assert job.acquired_by == "worker1"
        assert job.acquired_until

    # Check that no jobs are acquired now that the task is at capacity
    assert not await datastore.acquire_jobs("worker1", timedelta(seconds=30), 3)

    # Release one job, and the worker should be able to acquire the third job
    await datastore.release_job(
        "worker1",
        acquired_jobs[0],
        JobResult.from_job(
            acquired_jobs[0],
            JobOutcome.success,
            return_value=None,
        ),
    )
    assert (await datastore.get_task("task1")).running_jobs == 1
    remaining_jobs = await datastore.get_jobs()
    assert len(remaining_jobs) == 2

    acquired_jobs = await datastore.acquire_jobs("worker1", timedelta(seconds=30), 3)
    assert [job.id for job in acquired_jobs] == [jobs[2].id]
    assert (await datastore.get_task("task1")).running_jobs == 2


async def test_add_get_task(datastore: DataStore) -> None:
    with pytest.raises(TaskLookupError):
        await datastore.get_task("dummyid")

    await datastore.add_task(
        Task(id="dummyid", func="contextlib:asynccontextmanager", job_executor="async")
    )
    task = await datastore.get_task("dummyid")
    assert task.id == "dummyid"
    assert task.func == "contextlib:asynccontextmanager"


async def test_cancel_start(
    raw_datastore: DataStore, local_broker: EventBroker, logger: Logger
) -> None:
    with CancelScope() as scope:
        scope.cancel()
        async with AsyncExitStack() as exit_stack:
            await raw_datastore.start(exit_stack, local_broker, logger)


async def test_cancel_stop(
    raw_datastore: DataStore, local_broker: EventBroker, logger: Logger
) -> None:
    with CancelScope() as scope:
        async with AsyncExitStack() as exit_stack:
            await raw_datastore.start(exit_stack, local_broker, logger)
            scope.cancel()


async def test_next_schedule_run_time(datastore: DataStore, schedules: list[Schedule]):
    next_schedule_run_time = await datastore.get_next_schedule_run_time()
    assert next_schedule_run_time is None

    for schedule in schedules:
        await datastore.add_schedule(schedule, ConflictPolicy.exception)

    next_schedule_run_time = await datastore.get_next_schedule_run_time()
    assert next_schedule_run_time == datetime(2020, 9, 13, tzinfo=UTC)


async def test_next_schedule_run_time_skips_inactive_schedules(
    datastore: DataStore, schedules: list[Schedule]
) -> None:
    """
    Test that paused and already acquired schedules are not offered as the next run
    time.

    """
    schedules[0].paused = True
    await datastore.add_schedule(schedules[0], ConflictPolicy.exception)
    assert await datastore.get_next_schedule_run_time() is None

    await datastore.add_schedule(schedules[1], ConflictPolicy.exception)
    acquired = await datastore.acquire_schedules("scheduler1", timedelta(seconds=30), 1)
    assert [schedule.id for schedule in acquired] == ["s2"]
    assert await datastore.get_next_schedule_run_time() is None

    # A schedule that is neither paused nor acquired is still offered
    await datastore.add_schedule(schedules[2], ConflictPolicy.exception)
    assert await datastore.get_next_schedule_run_time() == datetime(
        2020, 9, 15, tzinfo=UTC
    )


@pytest.mark.skipif(
    platform.python_implementation() != "CPython",
    reason="time-machine is not available",
)
async def test_cleanup_expired_schedule_leases(
    datastore: DataStore, schedules: list[Schedule], time_machine: TimeMachineFixture
) -> None:
    """
    Test that clean-up releases schedules whose leases have expired, and notifies
    schedulers about it.

    """
    time_machine.move_to(datetime(2020, 9, 14, tzinfo=UTC))
    await datastore.add_schedule(schedules[0], ConflictPolicy.exception)

    # Acquire the schedule with a scheduler that then dies without releasing it
    acquired = await datastore.acquire_schedules("scheduler1", timedelta(seconds=30), 1)
    assert len(acquired) == 1

    # The lease has not expired yet, so clean-up must leave the schedule alone
    time_machine.shift(20)
    await datastore.cleanup()
    assert not await datastore.acquire_schedules("scheduler2", timedelta(seconds=30), 1)

    # The lease has expired now, so clean-up releases the schedule
    time_machine.shift(20)
    async with capture_events(datastore, 1, {ScheduleUpdated}) as events:
        await datastore.cleanup()

    assert len(events) == 1
    event = events[0]
    assert isinstance(event, ScheduleUpdated)
    assert event.schedule_id == schedules[0].id
    assert event.task_id == schedules[0].task_id
    assert event.next_fire_time == schedules[0].next_fire_time

    acquired = await datastore.acquire_schedules("scheduler2", timedelta(seconds=30), 1)
    assert [schedule.id for schedule in acquired] == [schedules[0].id]


@pytest.mark.skipif(
    platform.python_implementation() != "CPython",
    reason="time-machine is not available",
)
async def test_extend_acquired_schedule_leases(
    datastore: DataStore, time_machine: TimeMachineFixture, schedules: list[Schedule]
) -> None:
    """
    Test that the leases on acquired schedules are updated to prevent other schedulers
    from acquiring them.

    """
    time_machine.move_to(datetime(2020, 9, 14, tzinfo=UTC))

    # Add a schedule to the data store
    await datastore.add_schedule(schedules[0], ConflictPolicy.exception)

    # Acquire the schedule
    schedules = await datastore.acquire_schedules(
        "scheduler_id",
        timedelta(seconds=30),
        1,
    )
    assert len(schedules) == 1

    # Move 20 seconds forward, then call extend_acquired_schedule_leases(). This should
    # set the acquired_until timestamp to 30 seconds from the new current time.
    time_machine.shift(20)
    await datastore.extend_acquired_schedule_leases(
        "scheduler_id", {schedules[0].id}, timedelta(seconds=30)
    )

    # The schedule was acquired by scheduler_id so scheduler2_id should not be able to
    # acquire it, as it's still within the original lock expiration delay
    assert not await datastore.acquire_schedules(
        "scheduler2_id",
        timedelta(seconds=30),
        1,
    )

    # Move 20 more seconds forward (beyond the initial lock expiration delay), then try
    # to have the second scheduler acquire the schedule again. This should also fail.
    time_machine.shift(20)
    assert not await datastore.acquire_schedules(
        "scheduler2_id",
        timedelta(seconds=30),
        1,
    )

    # Move 20 more seconds forward - this time the schedule should be available
    time_machine.shift(20)
    schedules = await datastore.acquire_schedules(
        "scheduler2_id",
        timedelta(seconds=30),
        1,
    )
    assert len(schedules) == 1


@pytest.mark.skipif(
    platform.python_implementation() != "CPython",
    reason="time-machine is not available",
)
async def test_extend_acquired_job_leases(
    datastore: DataStore, time_machine: TimeMachineFixture
) -> None:
    """
    Test that the leases on acquired jobs are updated to prevent them from being cleaned
    up as if they had been abandoned.

    """
    time_machine.move_to(datetime(2020, 9, 14, tzinfo=UTC))

    # Add a task to the data store
    task = Task(id="task1", func="contextlib:asynccontextmanager", job_executor="async")
    await datastore.add_task(task)

    # Add a job to the data store
    job = Job(
        task_id="task1", executor="async", result_expiration_time=timedelta(seconds=30)
    )
    await datastore.add_job(job)

    # Acquire the job
    jobs = await datastore.acquire_jobs("scheduler_id", timedelta(seconds=30), 1)
    assert len(jobs) == 1

    # Move 20 seconds forward, then call extend_acquired_job_leases(). This should set
    # the acquired_until timestamp to 30 seconds from the new current time.
    time_machine.shift(20)
    await datastore.extend_acquired_job_leases(
        "scheduler_id", {job.id}, timedelta(seconds=30)
    )

    # The job was acquired by scheduler_id so scheduler2_id should not be able to
    # acquire it
    assert not await datastore.acquire_jobs("scheduler2_id", timedelta(seconds=30), 1)

    # Move 20 more seconds forward (beyond the initial lock expiration delay), then make
    # sure that the job is still within the data store.
    time_machine.shift(20)
    await datastore.cleanup()
    jobs = await datastore.get_jobs({job.id})
    assert len(jobs) == 1

    # Move 20 more seconds forward - this time the job's lease will have expired
    time_machine.shift(20)
    await datastore.cleanup()
    assert not await datastore.get_jobs({job.id})

    # Check that a result was recorded, with the "abandoned" outcome
    result = await datastore.get_job_result(job.id)
    assert result
    assert result.outcome is JobOutcome.abandoned


async def test_acquire_jobs_deserialization_failure(
    datastore: DataStore, mocker: MockerFixture
) -> None:
    if not isinstance(datastore, BaseExternalDataStore):
        pytest.skip("Only applicable to external data stores")

    # Add a task to the data store
    task = Task(id="task1", func="contextlib:asynccontextmanager", job_executor="async")
    await datastore.add_task(task)

    # Add a job to the data store
    job = Job(
        task_id="task1", executor="async", result_expiration_time=timedelta(seconds=30)
    )
    await datastore.add_job(job)

    # Make the serializer fail deserialization
    assert isinstance(datastore, BaseExternalDataStore)
    datastore.serializer = Mock(Serializer)
    datastore.serializer.deserialize.configure_mock(side_effect=DeserializationError)

    # This should not yield any jobs
    assert await datastore.acquire_jobs("scheduler_id", timedelta(seconds=30), 1) == []


async def test_reap_abandoned_jobs(
    datastore: DataStore, local_broker: EventBroker, logger: Logger
) -> None:
    # Add a task, schedule and job and acquire the latter two
    task = Task(id="task1", func="contextlib:asynccontextmanager", job_executor="async")
    await datastore.add_task(task)

    job = Job(
        task_id="task1",
        executor="async",
        result_expiration_time=timedelta(seconds=30),
    )
    await datastore.add_job(job)
    await datastore.reap_abandoned_jobs("testscheduler")
    jobs = await datastore.acquire_jobs("testscheduler", timedelta(seconds=30), 1)
    assert len(jobs) == 1

    await datastore.reap_abandoned_jobs("testscheduler")
    assert not await datastore.get_jobs()
    abandoned_job_result = await datastore.get_job_result(jobs[0].id)
    assert abandoned_job_result.outcome is JobOutcome.abandoned

    task = await datastore.get_task("task1")
    assert task.running_jobs == 0


class TestRepr:
    async def test_memory(self, memory_store: MemoryDataStore) -> None:
        assert repr(memory_store) == "MemoryDataStore()"

    async def test_sqlite(self, tmp_path: Path) -> None:
        from sqlalchemy import create_engine

        engine = create_engine(f"sqlite:///{tmp_path}")
        data_store = SQLAlchemyDataStore(engine)
        data_store_repr = unquote(repr(data_store)).replace("\\\\", "\\")
        assert data_store_repr == (f"SQLAlchemyDataStore(url='sqlite:///{tmp_path}')")

    async def test_psycopg(self) -> None:
        from sqlalchemy.ext.asyncio import create_async_engine

        pytest.importorskip("psycopg", reason="psycopg not available")
        engine = create_async_engine(
            "postgresql+psycopg://postgres:secret@localhost/testdb"
        )
        data_store = SQLAlchemyDataStore(engine, schema="myschema")
        assert repr(data_store) == (
            "SQLAlchemyDataStore(url='postgresql+psycopg://postgres:***@localhost/"
            "testdb', schema='myschema')"
        )

    async def test_mongodb(self) -> None:
        from pymongo.asynchronous.mongo_client import AsyncMongoClient

        async with AsyncMongoClient() as client:
            data_store = MongoDBDataStore(client)
            assert repr(data_store) == "MongoDBDataStore(host=[('localhost', 27017)])"


async def test_acquire_schedules_same_fire_time_ties_break_by_id(
    datastore: DataStore,
) -> None:
    trigger = DateTrigger(datetime(2020, 9, 13, tzinfo=UTC))
    for schedule_id, next_fire_time in [
        ("b", trigger.run_time),
        ("a", trigger.run_time),
        ("d", None),
        ("c", None),
    ]:
        await datastore.add_schedule(
            Schedule(
                id=schedule_id,
                task_id="task",
                trigger=trigger,
                job_executor="default",
                next_fire_time=next_fire_time,
            ),
            ConflictPolicy.exception,
        )

    # Schedules due at the same time are acquired in schedule ID order,
    # regardless of insertion order, in every data store
    first = await datastore.acquire_schedules("dummy-id1", timedelta(seconds=30), 1)
    assert [schedule.id for schedule in first] == ["a"]

    second = await datastore.acquire_schedules("dummy-id2", timedelta(seconds=30), 1)
    assert [schedule.id for schedule in second] == ["b"]

    # Exhausted schedules are never acquired
    assert not await datastore.acquire_schedules("dummy-id3", timedelta(seconds=30), 1)


async def test_acquire_schedules_across_dst_fold(
    datastore: DataStore, timezone: ZoneInfo
) -> None:
    # In Berlin the clock goes back from 03:00 to 02:00.
    first = datetime(2024, 10, 27, 2, 30, tzinfo=timezone)
    for schedule_id, fire_time in [
        ("a", first.replace(fold=1)),
        ("b", first),
        ("c", first.replace(minute=45)),
    ]:
        await datastore.add_schedule(
            Schedule(
                id=schedule_id,
                task_id="task",
                trigger=DateTrigger(fire_time),
                job_executor="default",
                next_fire_time=fire_time,
            ),
            ConflictPolicy.exception,
        )

    for scheduler_id, expected_id in [("s1", "b"), ("s2", "c"), ("s3", "a")]:
        acquired = await datastore.acquire_schedules(
            scheduler_id, timedelta(seconds=30), 1
        )
        assert [schedule.id for schedule in acquired] == [expected_id]


@pytest.mark.parametrize("is_async", [True, False], ids=["async", "sync"])
async def test_sqlalchemy_static_pool_serializes_transactions(
    is_async: bool, local_broker: EventBroker, logger: Logger
) -> None:
    from sqlalchemy import create_engine
    from sqlalchemy.ext.asyncio import create_async_engine
    from sqlalchemy.pool import StaticPool

    if is_async:
        engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    else:
        engine = create_engine(
            "sqlite:///:memory:",
            poolclass=StaticPool,
            connect_args={"check_same_thread": False},
        )
    store = SQLAlchemyDataStore(engine)
    active = 0
    max_active = 0

    async def hold_transaction() -> None:
        nonlocal active, max_active
        async with store._begin_transaction():
            active += 1
            max_active = max(max_active, active)
            await anyio.sleep(0.02)
            active -= 1

    async with AsyncExitStack() as exit_stack:
        if is_async:
            exit_stack.push_async_callback(engine.dispose)
        else:
            exit_stack.callback(engine.dispose)
        await local_broker.start(exit_stack, logger)
        await store.start(exit_stack, local_broker, logger)
        async with anyio.create_task_group() as task_group:
            for _ in range(3):
                task_group.start_soon(hold_transaction)

    assert max_active == 1


async def test_sqlalchemy_static_pool_concurrent_operations(
    local_broker: EventBroker, logger: Logger
) -> None:
    from sqlalchemy.ext.asyncio import create_async_engine

    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    store = SQLAlchemyDataStore(engine)
    due = datetime.now(UTC) - timedelta(seconds=1)
    future = datetime.now(UTC) + timedelta(hours=1)
    acquired_ids: list[str] = []
    expected_ids: set[str] = set()

    async def worker(worker_id: int) -> None:
        for i in range(10):
            schedule_id = f"s-{worker_id}-{i}"
            expected_ids.add(schedule_id)
            await store.add_schedule(
                Schedule(
                    id=schedule_id,
                    task_id="task",
                    trigger=DateTrigger(due),
                    job_executor="default",
                    next_fire_time=due,
                ),
                ConflictPolicy.exception,
            )
            acquired = await store.acquire_schedules(
                f"sched-{worker_id}", timedelta(seconds=30), 5
            )
            acquired_ids.extend(s.id for s in acquired)
            if acquired:
                await store.extend_acquired_schedule_leases(
                    f"sched-{worker_id}",
                    {s.id for s in acquired},
                    timedelta(seconds=30),
                )
                await store.release_schedules(
                    f"sched-{worker_id}",
                    [
                        ScheduleResult(
                            schedule_id=s.id,
                            task_id=s.task_id,
                            trigger=s.trigger,
                            last_fire_time=due,
                            next_fire_time=future,
                        )
                        for s in acquired
                    ],
                )
            await store.get_schedules()
            await store.get_next_schedule_run_time()
            await store.cleanup()

    async with AsyncExitStack() as exit_stack:
        exit_stack.push_async_callback(engine.dispose)
        await local_broker.start(exit_stack, logger)
        await store.start(exit_stack, local_broker, logger)
        async with anyio.create_task_group() as task_group:
            for worker_id in range(4):
                task_group.start_soon(worker, worker_id)

        remaining = await store.get_schedules()
        assert {s.id for s in remaining} == expected_ids
        assert len(acquired_ids) == len(set(acquired_ids))


async def test_sqlalchemy_static_pool_releases_lock_on_error_and_cancelled_waiter(
    local_broker: EventBroker, logger: Logger
) -> None:
    from sqlalchemy.ext.asyncio import create_async_engine

    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    store = SQLAlchemyDataStore(engine)
    holder_entered = anyio.Event()
    release_holder = anyio.Event()
    waiter_started = anyio.Event()
    waiter_entered_body = False
    waiter_scope: CancelScope | None = None
    due = datetime.now(UTC) + timedelta(hours=1)

    async def failing_holder() -> None:
        with pytest.raises(RuntimeError, match="boom"):
            async with store._begin_transaction() as conn:
                values = store._convert_outgoing_fire_times(
                    Schedule(
                        id="rolled-back",
                        task_id="task",
                        trigger=DateTrigger(due),
                        job_executor="default",
                        next_fire_time=due,
                    ).marshal(store.serializer)
                )
                await store._execute(conn, store._t_schedules.insert().values(**values))
                holder_entered.set()
                await release_holder.wait()
                raise RuntimeError("boom")

    async def cancelled_waiter() -> None:
        nonlocal waiter_entered_body, waiter_scope
        await holder_entered.wait()
        with CancelScope() as scope:
            waiter_scope = scope
            waiter_started.set()
            async with store._begin_transaction():
                waiter_entered_body = True

    async with AsyncExitStack() as exit_stack:
        exit_stack.push_async_callback(engine.dispose)
        await local_broker.start(exit_stack, logger)
        await store.start(exit_stack, local_broker, logger)
        async with anyio.create_task_group() as task_group:
            task_group.start_soon(failing_holder)
            task_group.start_soon(cancelled_waiter)
            await waiter_started.wait()
            await anyio.wait_all_tasks_blocked()
            assert waiter_scope is not None
            waiter_scope.cancel()
            await anyio.wait_all_tasks_blocked()
            release_holder.set()

        assert not waiter_entered_body
        assert await store.get_schedules() == []
        assert await store.get_next_schedule_run_time() is None


async def test_sqlalchemy_static_pool_publish_does_not_hold_lock(
    local_broker: EventBroker, logger: Logger
) -> None:
    from sqlalchemy.ext.asyncio import create_async_engine

    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    store = SQLAlchemyDataStore(engine)
    reentered_ok = False
    original_publish = local_broker.publish

    async def reentrant_publish(event: Event) -> None:
        nonlocal reentered_ok
        if isinstance(event, TaskRemoved):
            assert await store.get_tasks() == []
            reentered_ok = True
        await original_publish(event)

    async with AsyncExitStack() as exit_stack:
        exit_stack.push_async_callback(engine.dispose)
        await local_broker.start(exit_stack, logger)
        await store.start(exit_stack, local_broker, logger)
        await store.add_task(
            Task(
                id="t1",
                func="tests.test_datastores:dummy_async_job",
                job_executor="default",
            )
        )
        local_broker.publish = reentrant_publish  # type: ignore[method-assign]
        try:
            await store.remove_task("t1")
        finally:
            local_broker.publish = original_publish  # type: ignore[method-assign]

    assert reentered_ok


async def test_sqlalchemy_sync_static_pool_get_schedules_survives_concurrent_remove(
    logger: Logger,
) -> None:
    from sqlalchemy import create_engine
    from sqlalchemy.pool import StaticPool

    from apscheduler.eventbrokers.local import LocalEventBroker
    from apscheduler.serializers.pickle import PickleSerializer

    class FailOnceSerializer(PickleSerializer):
        def __init__(self) -> None:
            super().__init__()
            self.failed = False

        def deserialize(self, serialized: bytes):
            if not self.failed:
                self.failed = True
                raise SerializationError("simulated deserialization failure")
            return super().deserialize(serialized)

    engine = create_engine(
        "sqlite:///:memory:",
        poolclass=StaticPool,
        connect_args={"check_same_thread": False},
    )
    broker = LocalEventBroker()
    store = SQLAlchemyDataStore(engine, serializer=FailOnceSerializer())
    due = datetime.now(UTC) + timedelta(hours=1)
    original_publish = broker.publish
    removed = False

    async def removing_publish(event: Event) -> None:
        nonlocal removed
        if not removed:
            removed = True
            await store.remove_schedules(["s-0"])
        await original_publish(event)

    async with AsyncExitStack() as exit_stack:
        exit_stack.callback(engine.dispose)
        await broker.start(exit_stack, logger)
        await store.start(exit_stack, broker, logger)
        for i in range(10):
            await store.add_schedule(
                Schedule(
                    id=f"s-{i}",
                    task_id="task",
                    trigger=DateTrigger(due),
                    job_executor="default",
                    next_fire_time=due,
                ),
                ConflictPolicy.exception,
            )
        broker.publish = removing_publish  # type: ignore[method-assign]
        try:
            schedules = await store.get_schedules()
        finally:
            broker.publish = original_publish  # type: ignore[method-assign]

        assert removed
        # s-0 failed deserialization (first row ordered by id) and was removed;
        # all remaining 9 schedules must still be returned.
        assert {s.id for s in schedules} == {f"s-{i}" for i in range(1, 10)}


async def test_sqlalchemy_transaction_lock_matches_static_pool(
    tmp_path: Path, logger: Logger
) -> None:
    from sqlalchemy import create_engine
    from sqlalchemy.ext.asyncio import create_async_engine
    from sqlalchemy.pool import StaticPool

    from apscheduler.eventbrokers.local import LocalEventBroker

    cases = [
        (lambda: create_async_engine("sqlite+aiosqlite:///:memory:"), True, True),
        (
            lambda: create_async_engine(f"sqlite+aiosqlite:///{tmp_path}/async.db"),
            True,
            False,
        ),
        (
            lambda: create_engine(
                "sqlite:///:memory:",
                poolclass=StaticPool,
                connect_args={"check_same_thread": False},
            ),
            False,
            True,
        ),
        (lambda: create_engine(f"sqlite:///{tmp_path}/sync.db"), False, False),
    ]
    for make_engine, is_async, expect_lock in cases:
        engine = make_engine()
        store = SQLAlchemyDataStore(engine)
        broker = LocalEventBroker()
        async with AsyncExitStack() as exit_stack:
            if is_async:
                exit_stack.push_async_callback(engine.dispose)
            else:
                exit_stack.callback(engine.dispose)
            await broker.start(exit_stack, logger)
            await store.start(exit_stack, broker, logger)
            assert (store._transaction_lock is not None) is expect_lock
