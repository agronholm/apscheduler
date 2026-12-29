from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from apscheduler import MaxIterationsReached
from apscheduler.abc import Serializer, Trigger
from apscheduler.triggers.calendarinterval import CalendarIntervalTrigger
from apscheduler.triggers.combining import AndTrigger, OrTrigger
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.date import DateTrigger
from apscheduler.triggers.interval import IntervalTrigger

DST_START_TIMES = [
    pytest.param(datetime(2024, 10, 27, 1, 30), id="fall_back"),
    pytest.param(datetime(2024, 3, 31, 0, 30), id="spring_forward"),
]


def assert_elapsed_minutes(
    trigger: Trigger,
    serializer: Serializer | None,
    start_time: datetime,
    expected_minutes: list[int],
) -> None:
    elapsed_minutes: list[float] = []
    for _ in expected_minutes:
        fire_time = trigger.next()
        assert fire_time is not None
        elapsed_minutes.append((fire_time.timestamp() - start_time.timestamp()) / 60)
        if serializer:
            trigger = serializer.deserialize(serializer.serialize(trigger))

    assert elapsed_minutes == expected_minutes


class TestAndTrigger:
    def test_microsecond_threshold(self, timezone):
        date1 = datetime(2024, 10, 27, 2, 30, microsecond=2, tzinfo=timezone)
        date2 = date1 + timedelta(microseconds=1)
        trigger = AndTrigger(
            [DateTrigger(date1), DateTrigger(date2)],
            threshold=timedelta(microseconds=1),
        )

        assert trigger.next() == date1
        assert trigger.next() is None

    @pytest.mark.parametrize(
        "date1, date2, expected_match",
        [
            pytest.param(
                datetime(2024, 10, 27, 2, 30),
                datetime(2024, 10, 27, 2, 30, fold=1),
                False,
                id="distinct_folds",
            ),
            pytest.param(
                datetime(2024, 10, 27, 2, 30, fold=1),
                datetime(2024, 10, 27, 2, 30),
                False,
                id="distinct_folds_reversed",
            ),
            pytest.param(
                datetime(2024, 10, 27, 2, 59, 59, 500000),
                datetime(2024, 10, 27, 2, fold=1),
                True,
                id="fall_back",
            ),
            pytest.param(
                datetime(2024, 3, 31, 1, 59, 59, 500000),
                datetime(2024, 3, 31, 3),
                True,
                id="spring_forward",
            ),
        ],
    )
    def test_dst_threshold(self, timezone, date1, date2, expected_match):
        date1 = date1.replace(tzinfo=timezone)
        date2 = date2.replace(tzinfo=timezone)
        trigger = AndTrigger([DateTrigger(date1), DateTrigger(date2)], threshold=1)
        if expected_match:
            result = trigger.next()
            assert result is not None
            assert result.timestamp() == date1.timestamp()

        assert trigger.next() is None

    @pytest.mark.parametrize("start_time", DST_START_TIMES)
    def test_dst_recurring_triggers(self, timezone, serializer, start_time):
        start_time = start_time.replace(tzinfo=timezone)
        trigger = AndTrigger(
            [
                IntervalTrigger(minutes=20, start_time=start_time),
                IntervalTrigger(minutes=30, start_time=start_time),
            ]
        )
        assert_elapsed_minutes(trigger, serializer, start_time, [0, 60, 120, 180, 240])

    @pytest.mark.parametrize("threshold", [1, 0])
    def test_two_datetriggers(self, timezone, serializer, threshold):
        date1 = datetime(2020, 5, 16, 14, 17, 30, 254212, tzinfo=timezone)
        date2 = datetime(2020, 5, 16, 14, 17, 31, 254212, tzinfo=timezone)
        trigger = AndTrigger(
            [DateTrigger(date1), DateTrigger(date2)], threshold=threshold
        )
        if serializer:
            trigger = serializer.deserialize(serializer.serialize(trigger))

        if threshold:
            # date2 was within the threshold so it will not be used
            assert trigger.next() == date1

        assert trigger.next() is None

    def test_only_earliest_trigger_advances(self, timezone):
        start_time = datetime(2020, 5, 16, 14, 17, 30, tzinfo=timezone)

        def dates(*seconds: int) -> OrTrigger:
            return OrTrigger(
                [DateTrigger(start_time + timedelta(seconds=s)) for s in seconds]
            )

        # The first fire times (0, 50, 100) are not within the threshold, so only the
        # first trigger may advance, giving (60, 50, 100), which is within it
        trigger = AndTrigger(
            [dates(0, 60), dates(50, 500), dates(100, 600)], threshold=60
        )

        assert trigger.next() == start_time + timedelta(seconds=50)
        assert trigger.next() is None

    def test_only_earliest_instant_advances(self, timezone):
        first_two = datetime(2024, 10, 27, 2, tzinfo=timezone)
        second_two = first_two.replace(fold=1)
        # The first and second 02:00 have equal local times but are an hour apart, so
        # only the first trigger may advance
        trigger = AndTrigger(
            [
                OrTrigger(
                    [DateTrigger(first_two), DateTrigger(second_two.replace(second=30))]
                ),
                DateTrigger(second_two),
                DateTrigger(second_two.replace(second=40)),
            ],
            threshold=60,
        )
        result = trigger.next()
        assert result is not None
        assert result.timestamp() == second_two.timestamp()
        assert trigger.next() is None

    def test_max_iterations(self, timezone, serializer):
        start_time = datetime(2020, 5, 16, 14, 17, 30, 254212, tzinfo=timezone)
        trigger = AndTrigger(
            [
                IntervalTrigger(seconds=4, start_time=start_time),
                IntervalTrigger(
                    seconds=4, start_time=start_time + timedelta(seconds=2)
                ),
            ]
        )
        if serializer:
            trigger = serializer.deserialize(serializer.serialize(trigger))

        pytest.raises(MaxIterationsReached, trigger.next)

    def test_empty_triggers_rejected(self):
        with pytest.raises(ValueError, match="Length of 'triggers' must be >= 1"):
            AndTrigger([])

    @pytest.mark.parametrize("threshold", [-1, timedelta(seconds=-1)])
    def test_negative_threshold_rejected(self, threshold):
        trigger = IntervalTrigger(seconds=10)
        with pytest.raises(ValueError, match="'threshold' must be >= 0:00:00"):
            AndTrigger([trigger], threshold=threshold)

    @pytest.mark.parametrize("max_iterations", [0, -1])
    def test_non_positive_max_iterations_rejected(self, max_iterations):
        trigger = IntervalTrigger(seconds=10)
        with pytest.raises(ValueError, match="'max_iterations' must be > 0"):
            AndTrigger([trigger], max_iterations=max_iterations)

    def test_repr(self, timezone, serializer):
        start_time = datetime(2020, 5, 16, 14, 17, 30, 254212, tzinfo=timezone)
        trigger = AndTrigger(
            [
                IntervalTrigger(seconds=4, start_time=start_time),
                IntervalTrigger(
                    seconds=4, start_time=start_time + timedelta(seconds=2)
                ),
            ]
        )
        if serializer:
            trigger = serializer.deserialize(serializer.serialize(trigger))

        assert repr(trigger) == (
            "AndTrigger([IntervalTrigger(seconds=4, "
            "start_time='2020-05-16 14:17:30.254212+02:00'), IntervalTrigger("
            "seconds=4, start_time='2020-05-16 14:17:32.254212+02:00')], "
            "threshold=1.0, max_iterations=10000)"
        )

    @pytest.mark.parametrize(
        "left_trigger,right_trigger,expected_datetimes",
        [
            (
                IntervalTrigger(hours=6, start_time=datetime(2024, 5, 1, tzinfo=UTC)),
                IntervalTrigger(hours=12, start_time=datetime(2024, 5, 1, tzinfo=UTC)),
                [
                    datetime(2024, 5, 1, 0, tzinfo=UTC),
                    datetime(2024, 5, 1, 12, tzinfo=UTC),
                    datetime(2024, 5, 2, 0, tzinfo=UTC),
                ],
            ),
            (
                IntervalTrigger(days=1, start_time=datetime(2024, 5, 1, tzinfo=UTC)),
                IntervalTrigger(weeks=1, start_time=datetime(2024, 5, 1, tzinfo=UTC)),
                [
                    datetime(2024, 5, 1, tzinfo=UTC),
                    datetime(2024, 5, 8, tzinfo=UTC),
                    datetime(2024, 5, 15, tzinfo=UTC),
                ],
            ),
            (
                CronTrigger(
                    day_of_week="mon-fri",
                    hour="*",
                    timezone=UTC,
                    start_time=datetime(2024, 5, 3, tzinfo=UTC),
                ),
                IntervalTrigger(hours=12, start_time=datetime(2024, 5, 3, tzinfo=UTC)),
                [
                    datetime(2024, 5, 3, 0, tzinfo=UTC),
                    datetime(2024, 5, 3, 12, tzinfo=UTC),
                    datetime(2024, 5, 6, 0, tzinfo=UTC),
                ],
            ),
            (
                CronTrigger(
                    day_of_week="mon-fri",
                    timezone=UTC,
                    start_time=datetime(2024, 5, 13, tzinfo=UTC),
                ),
                IntervalTrigger(days=4, start_time=datetime(2024, 5, 13, tzinfo=UTC)),
                [
                    datetime(2024, 5, 13, tzinfo=UTC),
                    datetime(2024, 5, 17, tzinfo=UTC),
                    datetime(2024, 5, 21, tzinfo=UTC),
                    datetime(2024, 5, 29, tzinfo=UTC),
                ],
            ),
            (
                CalendarIntervalTrigger(
                    months=1,
                    timezone=UTC,
                    start_date=datetime(2024, 1, 1, tzinfo=UTC),
                ),
                CronTrigger(
                    day_of_week="mon-fri",
                    timezone=UTC,
                    start_time=datetime(2024, 1, 1, tzinfo=UTC),
                ),
                [
                    datetime(2024, 1, 1, tzinfo=UTC),
                    datetime(2024, 2, 1, tzinfo=UTC),
                    datetime(2024, 3, 1, tzinfo=UTC),
                    datetime(2024, 4, 1, tzinfo=UTC),
                    datetime(2024, 5, 1, tzinfo=UTC),
                    datetime(2024, 7, 1, tzinfo=UTC),
                    datetime(2024, 8, 1, tzinfo=UTC),
                    datetime(2024, 10, 1, tzinfo=UTC),
                    datetime(2024, 11, 1, tzinfo=UTC),
                ],
            ),
        ],
    )
    def test_overlapping_triggers(
        self, left_trigger, right_trigger, expected_datetimes
    ):
        """
        Verify that the `AndTrigger` fires at the intersection of two triggers.
        """
        and_trigger = AndTrigger([left_trigger, right_trigger])
        for expected_datetime in expected_datetimes:
            next_datetime = and_trigger.next()
            assert next_datetime == expected_datetime


class TestOrTrigger:
    @pytest.mark.parametrize("start_time", DST_START_TIMES)
    def test_dst_recurring_triggers(self, timezone, serializer, start_time):
        start_time = start_time.replace(tzinfo=timezone)
        trigger = OrTrigger(
            [
                IntervalTrigger(minutes=20, start_time=start_time),
                IntervalTrigger(minutes=30, start_time=start_time),
            ]
        )
        assert_elapsed_minutes(
            trigger,
            serializer,
            start_time,
            [0, 20, 30, 40, 60, 80, 90, 100, 120, 140, 150, 160, 180],
        )

    def test_dst_same_instant(self, timezone, utc_timezone):
        date = datetime(2024, 10, 27, 2, 30, tzinfo=timezone)
        trigger = OrTrigger(
            [DateTrigger(date), DateTrigger(date.astimezone(utc_timezone))]
        )
        result = trigger.next()
        assert result is not None
        assert result.timestamp() == date.timestamp()
        assert trigger.next() is None

    def test_two_datetriggers(self, timezone, serializer):
        date1 = datetime(2020, 5, 16, 14, 17, 30, 254212, tzinfo=timezone)
        date2 = datetime(2020, 5, 18, 15, 1, 53, 940564, tzinfo=timezone)
        trigger = OrTrigger([DateTrigger(date1), DateTrigger(date2)])

        assert trigger.next() == date1

        if serializer:
            trigger = serializer.deserialize(serializer.serialize(trigger))

        assert trigger.next() == date2
        assert trigger.next() is None

    def test_two_interval_triggers(self, timezone, serializer):
        start_time = datetime(2020, 5, 16, 14, 17, 30, 254212, tzinfo=timezone)
        end_time1 = start_time + timedelta(seconds=16)
        end_time2 = start_time + timedelta(seconds=18)
        trigger = OrTrigger(
            [
                IntervalTrigger(seconds=4, start_time=start_time, end_time=end_time1),
                IntervalTrigger(seconds=6, start_time=start_time, end_time=end_time2),
            ]
        )
        if serializer:
            trigger = serializer.deserialize(serializer.serialize(trigger))

        assert trigger.next() == start_time
        assert trigger.next() == start_time + timedelta(seconds=4)
        assert trigger.next() == start_time + timedelta(seconds=6)
        assert trigger.next() == start_time + timedelta(seconds=8)
        assert trigger.next() == start_time + timedelta(seconds=12)
        assert trigger.next() == start_time + timedelta(seconds=16)
        # The end time of the 4 second interval has been reached
        assert trigger.next() == start_time + timedelta(seconds=18)
        # The end time of the 6 second interval has been reached
        assert trigger.next() is None

    def test_repr(self, timezone):
        date1 = datetime(2020, 5, 16, 14, 17, 30, 254212, tzinfo=timezone)
        date2 = datetime(2020, 5, 18, 15, 1, 53, 940564, tzinfo=timezone)
        trigger = OrTrigger([DateTrigger(date1), DateTrigger(date2)])
        assert repr(trigger) == (
            "OrTrigger([DateTrigger('2020-05-16 14:17:30.254212+02:00'), "
            "DateTrigger('2020-05-18 15:01:53.940564+02:00')])"
        )
