import pickle
import sys
from datetime import datetime, timedelta, timezone

import pytest

from apscheduler.triggers.combining import AndTrigger, BaseCombiningTrigger, OrTrigger
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.date import DateTrigger
from apscheduler.util import localize

if sys.version_info < (3, 9):
    from backports.zoneinfo import ZoneInfo
else:
    from zoneinfo import ZoneInfo


class TestAndTrigger:
    @pytest.fixture
    def trigger(self, timezone):
        return AndTrigger(
            [
                CronTrigger(
                    month="5-8",
                    day="6-15",
                    end_date=localize(datetime(2017, 8, 10), timezone),
                ),
                CronTrigger(
                    month="6-9",
                    day="*/3",
                    end_date=localize(datetime(2017, 9, 7), timezone),
                ),
            ]
        )

    @pytest.mark.parametrize(
        "start_time, expected",
        [
            (datetime(2017, 8, 6), datetime(2017, 8, 7)),
            (datetime(2017, 8, 10, 1), None),
        ],
        ids=["firstmatch", "end"],
    )
    def test_next_fire_time(self, trigger, timezone, start_time, expected):
        expected = localize(expected, timezone) if expected else None
        assert (
            trigger.get_next_fire_time(None, localize(start_time, timezone)) == expected
        )

    def test_jitter(self, trigger, timezone):
        trigger.jitter = 5
        start_time = localize(datetime(2017, 8, 6), timezone)
        expected = localize(datetime(2017, 8, 7), timezone)
        for _ in range(100):
            next_fire_time = trigger.get_next_fire_time(None, start_time)
            assert abs(expected - next_fire_time) <= timedelta(seconds=5)

    @pytest.mark.timeout(5)
    def test_next_fire_time_after_previous_fire_time(self):
        # The triggers disagree after the first fire time (Mondays vs. the first
        # week of the month), so the search has to advance past Jan 5 to Feb 2
        # instead of asking for the fire times after Jan 5 over and over.
        trigger = AndTrigger(
            [
                CronTrigger(day_of_week="mon", timezone=timezone.utc),
                CronTrigger(day="1-7", timezone=timezone.utc),
            ]
        )
        first = trigger.get_next_fire_time(
            None, datetime(2026, 1, 1, tzinfo=timezone.utc)
        )
        assert first == datetime(2026, 1, 5, tzinfo=timezone.utc)
        assert trigger.get_next_fire_time(first, first) == datetime(
            2026, 2, 2, tzinfo=timezone.utc
        )

    @pytest.mark.timeout(5)
    def test_no_agreement_with_date_trigger(self):
        # A date trigger only fires once, so if that time does not match the
        # other trigger, there is no later time they can agree on.
        trigger = AndTrigger(
            [
                CronTrigger(day_of_week="mon", timezone=timezone.utc),
                DateTrigger(datetime(2026, 1, 6, tzinfo=timezone.utc)),
            ]
        )
        assert (
            trigger.get_next_fire_time(None, datetime(2026, 1, 1, tzinfo=timezone.utc))
            is None
        )

    @pytest.mark.parametrize("jitter", [None, 5], ids=["nojitter", "jitter"])
    def test_repr(self, trigger, jitter):
        trigger.jitter = jitter
        jitter_part = f", jitter={jitter}" if jitter else ""
        assert repr(trigger) == (
            "<AndTrigger([<CronTrigger (month='5-8', day='6-15', "
            "end_date='2017-08-10 00:00:00 CEST', timezone='Europe/Berlin')>, <CronTrigger "
            "(month='6-9', day='*/3', end_date='2017-09-07 00:00:00 CEST', "
            f"timezone='Europe/Berlin')>]{jitter_part})>"
        )

    def test_str(self, trigger):
        assert (
            str(trigger)
            == "and[cron[month='5-8', day='6-15'], cron[month='6-9', day='*/3']]"
        )

    @pytest.mark.timeout(5)
    @pytest.mark.parametrize(
        "other_trigger, now",
        [
            (
                CronTrigger(minute="15,50", timezone=ZoneInfo("Europe/Berlin")),
                datetime(2026, 10, 25, 2, 45),
            ),
            (
                DateTrigger(
                    datetime(
                        2026, 10, 25, 2, 15, tzinfo=ZoneInfo("Europe/Berlin"), fold=1
                    )
                ),
                datetime(2026, 10, 25, 2),
            ),
        ],
        ids=["later-wall-time", "same-wall-time"],
    )
    def test_dst_fold(self, other_trigger, now):
        """
        Fire times in different occurrences of a repeated DST hour are compared as instants.

        """
        timezone = ZoneInfo("Europe/Berlin")
        trigger = AndTrigger([CronTrigger(minute=15, timezone=timezone), other_trigger])
        next_fire_time = trigger.get_next_fire_time(None, now.replace(tzinfo=timezone))
        assert next_fire_time.isoformat() == "2026-10-25T02:15:00+01:00"

    @pytest.mark.parametrize("jitter", [None, 5], ids=["nojitter", "jitter"])
    def test_pickle(self, trigger, jitter):
        """Test that the trigger is pickleable."""
        trigger.jitter = jitter
        data = pickle.dumps(trigger, 2)
        trigger2 = pickle.loads(data)

        for attr in BaseCombiningTrigger.__slots__:
            assert repr(getattr(trigger2, attr)) == repr(getattr(trigger, attr))


class TestOrTrigger:
    @pytest.fixture
    def trigger(self, timezone):
        return OrTrigger(
            [
                CronTrigger(
                    month="5-8",
                    day="6-15",
                    end_date=localize(datetime(2017, 8, 10), timezone),
                ),
                CronTrigger(
                    month="6-9",
                    day="*/3",
                    end_date=localize(datetime(2017, 9, 7), timezone),
                ),
            ]
        )

    @pytest.mark.parametrize(
        "start_time, expected",
        [(datetime(2017, 8, 6), datetime(2017, 8, 6)), (datetime(2017, 9, 7, 1), None)],
        ids=["earliest", "end"],
    )
    def test_next_fire_time(self, trigger, timezone, start_time, expected):
        expected = localize(expected, timezone) if expected else None
        assert (
            trigger.get_next_fire_time(None, localize(start_time, timezone)) == expected
        )

    def test_jitter(self, trigger, timezone):
        trigger.jitter = 5
        start_time = expected = localize(datetime(2017, 8, 6), timezone)
        for _ in range(100):
            next_fire_time = trigger.get_next_fire_time(None, start_time)
            assert abs(expected - next_fire_time) <= timedelta(seconds=5)

    @pytest.mark.parametrize("jitter", [None, 5], ids=["nojitter", "jitter"])
    def test_repr(self, trigger, jitter):
        trigger.jitter = jitter
        jitter_part = f", jitter={jitter}" if jitter else ""
        assert repr(trigger) == (
            "<OrTrigger([<CronTrigger (month='5-8', day='6-15', "
            "end_date='2017-08-10 00:00:00 CEST', timezone='Europe/Berlin')>, <CronTrigger "
            "(month='6-9', day='*/3', end_date='2017-09-07 00:00:00 CEST', "
            f"timezone='Europe/Berlin')>]{jitter_part})>"
        )

    def test_str(self, trigger):
        assert (
            str(trigger)
            == "or[cron[month='5-8', day='6-15'], cron[month='6-9', day='*/3']]"
        )

    def test_dst_fold(self):
        """
        The earliest fire time is picked by instant, even when another trigger's fire time
        has an earlier wall time in the repeated DST hour.

        """
        timezone = ZoneInfo("Europe/Berlin")
        trigger = OrTrigger(
            [
                CronTrigger(minute=45, timezone=timezone),
                CronTrigger(minute=15, timezone=timezone),
            ]
        )
        now = datetime(2026, 10, 25, 2, 30, tzinfo=timezone)
        next_fire_time = trigger.get_next_fire_time(None, now)
        assert next_fire_time.isoformat() == "2026-10-25T02:45:00+02:00"

    @pytest.mark.parametrize("jitter", [None, 5], ids=["nojitter", "jitter"])
    def test_pickle(self, trigger, jitter):
        """Test that the trigger is pickleable."""
        trigger.jitter = jitter
        data = pickle.dumps(trigger, 2)
        trigger2 = pickle.loads(data)

        for attr in BaseCombiningTrigger.__slots__:
            assert repr(getattr(trigger2, attr)) == repr(getattr(trigger, attr))
