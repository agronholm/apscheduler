import pickle
import sys
from datetime import datetime, timedelta
from datetime import timezone as datetime_timezone
from unittest.mock import Mock

import pytest
import pytz

from apscheduler.triggers.cron import CronTrigger
from apscheduler.util import localize

if sys.version_info < (3, 9):
    from backports.zoneinfo import ZoneInfo
else:
    from zoneinfo import ZoneInfo


def test_cron_trigger_1(timezone):
    trigger = CronTrigger(year="2009/2", month="1/3", day="5-13", timezone=timezone)
    assert repr(trigger) == (
        "<CronTrigger (year='2009/2', month='1/3', day='5-13', "
        "timezone='Europe/Berlin')>"
    )
    assert str(trigger) == "cron[year='2009/2', month='1/3', day='5-13']"
    start_date = localize(datetime(2008, 12, 1), timezone)
    correct_next_date = localize(datetime(2009, 1, 5), timezone)
    assert trigger.get_next_fire_time(None, start_date) == correct_next_date


def test_cron_trigger_2(timezone):
    trigger = CronTrigger(year="2009/2", month="1/3", day="5-13", timezone=timezone)
    start_date = localize(datetime(2009, 10, 14), timezone)
    correct_next_date = localize(datetime(2011, 1, 5), timezone)
    assert trigger.get_next_fire_time(None, start_date) == correct_next_date


def test_cron_trigger_3(timezone):
    trigger = CronTrigger(year="2009", month="feb-dec", hour="8-10", timezone=timezone)
    assert repr(trigger) == (
        "<CronTrigger (year='2009', month='feb-dec', hour='8-10', "
        "timezone='Europe/Berlin')>"
    )
    start_date = localize(datetime(2009, 1, 1), timezone)
    correct_next_date = localize(datetime(2009, 2, 1, 8), timezone)
    assert trigger.get_next_fire_time(None, start_date) == correct_next_date


def test_cron_trigger_4(timezone):
    trigger = CronTrigger(year="2012", month="2", day="last", timezone=timezone)
    assert repr(trigger) == (
        "<CronTrigger (year='2012', month='2', day='last', timezone='Europe/Berlin')>"
    )
    start_date = localize(datetime(2012, 2, 1), timezone)
    correct_next_date = localize(datetime(2012, 2, 29), timezone)
    assert trigger.get_next_fire_time(None, start_date) == correct_next_date


def test_start_end_times_string(timezone, monkeypatch):
    monkeypatch.setattr(
        "apscheduler.triggers.cron.get_localzone", Mock(return_value=timezone)
    )
    trigger = CronTrigger(
        start_date="2016-11-05 05:06:53", end_date="2017-11-05 05:11:32"
    )
    assert trigger.start_date == localize(datetime(2016, 11, 5, 5, 6, 53), timezone)
    assert trigger.end_date == localize(datetime(2017, 11, 5, 5, 11, 32), timezone)


def test_cron_zero_value(timezone):
    trigger = CronTrigger(year=2009, month=2, hour=0, timezone=timezone)
    assert repr(trigger) == (
        "<CronTrigger (year='2009', month='2', hour='0', timezone='Europe/Berlin')>"
    )


def test_cron_year_list(timezone):
    trigger = CronTrigger(year="2009,2008", timezone=timezone)
    assert repr(trigger) == "<CronTrigger (year='2009,2008', timezone='Europe/Berlin')>"
    assert str(trigger) == "cron[year='2009,2008']"
    start_date = localize(datetime(2009, 1, 1), timezone)
    correct_next_date = localize(datetime(2009, 1, 1), timezone)
    assert trigger.get_next_fire_time(None, start_date) == correct_next_date


def test_cron_start_date(timezone):
    trigger = CronTrigger(
        year="2009",
        month="2",
        hour="8-10",
        start_date="2009-02-03 11:00:00",
        timezone=timezone,
    )
    assert repr(trigger) == (
        "<CronTrigger (year='2009', month='2', hour='8-10', "
        "start_date='2009-02-03 11:00:00 CET', "
        "timezone='Europe/Berlin')>"
    )
    assert str(trigger) == "cron[year='2009', month='2', hour='8-10']"
    start_date = localize(datetime(2009, 1, 1), timezone)
    correct_next_date = localize(datetime(2009, 2, 4, 8), timezone)
    assert trigger.get_next_fire_time(None, start_date) == correct_next_date


def test_previous_fire_time_1(timezone):
    """Test for previous_fire_time arg in get_next_fire_time()"""
    trigger = CronTrigger(day="*", timezone=timezone)
    previous_fire_time = localize(datetime(2015, 11, 23), timezone)
    now = localize(datetime(2015, 11, 26), timezone)
    correct_next_date = localize(datetime(2015, 11, 24), timezone)
    assert trigger.get_next_fire_time(previous_fire_time, now) == correct_next_date


def test_previous_fire_time_2(timezone):
    trigger = CronTrigger(day="*", timezone=timezone)
    previous_fire_time = localize(datetime(2015, 11, 23), timezone)
    now = localize(datetime(2015, 11, 22), timezone)
    correct_next_date = localize(datetime(2015, 11, 22), timezone)
    assert trigger.get_next_fire_time(previous_fire_time, now) == correct_next_date


def test_previous_fire_time_3(timezone):
    trigger = CronTrigger(day="*", timezone=timezone)
    previous_fire_time = localize(datetime(2016, 4, 25), timezone)
    now = localize(datetime(2016, 4, 25), timezone)
    correct_next_date = localize(datetime(2016, 4, 26), timezone)
    assert trigger.get_next_fire_time(previous_fire_time, now) == correct_next_date


@pytest.mark.parametrize(
    "zone, expr, previous_fire_time, correct_next_date",
    [
        # At 02:30 -04:30 the clocks moved to 03:00 -04:00: the same instant
        (
            "America/Caracas",
            "*/15 * * * *",
            datetime(2016, 5, 1, 2, 30),
            datetime(2016, 5, 1, 3, 15),
        ),
        # At 02:00 +10:30 the clocks moved to 02:30 +11:00: the same instant
        (
            "Australia/Lord_Howe",
            "*/5 2 * * *",
            datetime(2021, 10, 3, 2),
            datetime(2021, 10, 3, 2, 35),
        ),
    ],
    ids=["caracas", "lord_howe"],
)
def test_previous_fire_time_at_dst_gap(
    zone, expr, previous_fire_time, correct_next_date
):
    """
    The next fire time is a later instant than the previous one, even when the previous one is a
    wall time inside the DST gap that is the same instant as the wall time after the gap.

    This only happens when ``now`` equals ``previous_fire_time``, hence the same value for both.
    """
    timezone = ZoneInfo(zone)
    trigger = CronTrigger.from_crontab(expr, timezone=timezone)
    previous_fire_time = previous_fire_time.replace(tzinfo=timezone)
    next_fire_time = trigger.get_next_fire_time(previous_fire_time, previous_fire_time)
    assert str(next_fire_time) == str(correct_next_date.replace(tzinfo=timezone))
    assert next_fire_time.timestamp() > previous_fire_time.timestamp()


def test_cron_weekday_overlap(timezone):
    trigger = CronTrigger(
        year=2009, month=1, day="6-10", day_of_week="2-4", timezone=timezone
    )
    assert repr(trigger) == (
        "<CronTrigger (year='2009', month='1', day='6-10', "
        "day_of_week='2-4', timezone='Europe/Berlin')>"
    )
    assert str(trigger) == "cron[year='2009', month='1', day='6-10', day_of_week='2-4']"
    start_date = localize(datetime(2009, 1, 1), timezone)
    correct_next_date = localize(datetime(2009, 1, 7), timezone)
    assert trigger.get_next_fire_time(None, start_date) == correct_next_date


def test_cron_weekday_nomatch(timezone):
    trigger = CronTrigger(
        year=2009, month=1, day="6-10", day_of_week="0,6", timezone=timezone
    )
    assert repr(trigger) == (
        "<CronTrigger (year='2009', month='1', day='6-10', "
        "day_of_week='0,6', timezone='Europe/Berlin')>"
    )
    assert str(trigger) == "cron[year='2009', month='1', day='6-10', day_of_week='0,6']"
    start_date = localize(datetime(2009, 1, 1), timezone)
    correct_next_date = None
    assert trigger.get_next_fire_time(None, start_date) == correct_next_date


def test_cron_weekday_positional(timezone):
    trigger = CronTrigger(year=2009, month=1, day="4th wed", timezone=timezone)
    assert repr(trigger) == (
        "<CronTrigger (year='2009', month='1', day='4th wed', "
        "timezone='Europe/Berlin')>"
    )
    assert str(trigger) == "cron[year='2009', month='1', day='4th wed']"
    start_date = localize(datetime(2009, 1, 1), timezone)
    correct_next_date = localize(datetime(2009, 1, 28), timezone)
    assert trigger.get_next_fire_time(None, start_date) == correct_next_date


def test_week_1(timezone):
    trigger = CronTrigger(year=2009, month=2, week=8, timezone=timezone)
    assert repr(trigger) == (
        "<CronTrigger (year='2009', month='2', week='8', timezone='Europe/Berlin')>"
    )
    assert str(trigger) == "cron[year='2009', month='2', week='8']"
    start_date = localize(datetime(2009, 1, 1), timezone)
    correct_next_date = localize(datetime(2009, 2, 16), timezone)
    assert trigger.get_next_fire_time(None, start_date) == correct_next_date


def test_week_2(timezone):
    trigger = CronTrigger(year=2009, week=15, day_of_week=2, timezone=timezone)
    assert repr(trigger) == (
        "<CronTrigger (year='2009', week='15', day_of_week='2', "
        "timezone='Europe/Berlin')>"
    )
    assert str(trigger) == "cron[year='2009', week='15', day_of_week='2']"
    start_date = localize(datetime(2009, 1, 1), timezone)
    correct_next_date = localize(datetime(2009, 4, 8), timezone)
    assert trigger.get_next_fire_time(None, start_date) == correct_next_date


def test_cron_extra_coverage(timezone):
    # This test has no value other than patching holes in test coverage
    trigger = CronTrigger(day="6,8", timezone=timezone)
    assert repr(trigger) == "<CronTrigger (day='6,8', timezone='Europe/Berlin')>"
    assert str(trigger) == "cron[day='6,8']"
    start_date = localize(datetime(2009, 12, 31), timezone)
    correct_next_date = localize(datetime(2010, 1, 6), timezone)
    assert trigger.get_next_fire_time(None, start_date) == correct_next_date


def test_cron_faulty_expr(timezone):
    pytest.raises(ValueError, CronTrigger, year="2009-fault", timezone=timezone)


def test_cron_increment_weekday(timezone):
    """
    Tests that incrementing the weekday field in the process of calculating the next matching
    date won't cause problems.

    """
    trigger = CronTrigger(hour="5-6", timezone=timezone)
    assert repr(trigger) == "<CronTrigger (hour='5-6', timezone='Europe/Berlin')>"
    assert str(trigger) == "cron[hour='5-6']"
    start_date = localize(datetime(2009, 9, 25, 7), timezone)
    correct_next_date = localize(datetime(2009, 9, 26, 5), timezone)
    assert trigger.get_next_fire_time(None, start_date) == correct_next_date


def test_cron_bad_kwarg(timezone):
    pytest.raises(TypeError, CronTrigger, second=0, third=1, timezone=timezone)


def test_month_rollover(timezone):
    trigger = CronTrigger(timezone=timezone, day=30)
    now = localize(datetime(2016, 2, 1), timezone)
    expected = localize(datetime(2016, 3, 30), timezone)
    assert trigger.get_next_fire_time(None, now) == expected


def test_timezone_from_start_date(timezone):
    """
    Tests that the trigger takes the timezone from the start_date parameter if no
    timezone is supplied.

    """
    start_date = localize(datetime(2014, 4, 13, 5, 30), timezone)
    trigger = CronTrigger(year=2014, hour=4, start_date=start_date)
    assert trigger.timezone.key == "Europe/Berlin"


def test_end_date(timezone):
    end_date = localize(datetime(2014, 4, 13, 3), timezone)
    trigger = CronTrigger(year=2014, hour=4, end_date=end_date)

    start_date = localize(datetime(2014, 4, 13, 2, 30), timezone)
    assert trigger.get_next_fire_time(
        None, start_date - timedelta(1)
    ) == start_date.replace(day=12, hour=4, minute=0)
    assert trigger.get_next_fire_time(None, start_date) is None


@pytest.mark.parametrize(
    "now, end_date, expected",
    [
        (
            datetime(2026, 10, 25, 2, 30, fold=1),
            datetime(2026, 10, 25, 2, 30),
            None,
        ),
        (
            datetime(2026, 10, 25, 2, 45),
            datetime(2026, 10, 25, 2, 15, fold=1),
            "2026-10-25T02:45:00+02:00",
        ),
    ],
    ids=["after-end-date", "before-end-date"],
)
def test_end_date_dst_fold(now, end_date, expected):
    timezone = ZoneInfo("Europe/Zagreb")
    now = now.replace(tzinfo=timezone)
    end_date = end_date.replace(tzinfo=timezone)
    trigger = CronTrigger(
        hour=2, minute=now.minute, end_date=end_date, timezone=timezone
    )

    next_fire_time = trigger.get_next_fire_time(None, now)

    assert (next_fire_time and next_fire_time.isoformat()) == expected


def test_different_tz(timezone):
    alter_tz = pytz.FixedOffset(-600)
    trigger = CronTrigger(year=2009, week=15, day_of_week=2, timezone=timezone)
    assert repr(trigger) == (
        "<CronTrigger (year='2009', week='15', day_of_week='2', "
        "timezone='Europe/Berlin')>"
    )
    assert str(trigger) == "cron[year='2009', week='15', day_of_week='2']"
    start_date = alter_tz.localize(datetime(2008, 12, 31, 22))
    correct_next_date = localize(datetime(2009, 4, 8), timezone)
    assert trigger.get_next_fire_time(None, start_date) == correct_next_date


@pytest.mark.parametrize(
    "trigger_args, start_date, start_date_fold, correct_next_date, correct_next_date_fold",
    [
        ({"hour": 8}, datetime(2013, 3, 9, 12), 0, datetime(2013, 3, 10, 8), 0),
        ({"hour": 8}, datetime(2013, 11, 2, 12), 1, datetime(2013, 11, 3, 8), 0),
        (
            {"hour": 1, "minute": 30},
            datetime(2013, 11, 3, 0, 30),
            0,
            datetime(2013, 11, 3, 1, 30),
            0,
        ),
        (
            {"hour": 1, "minute": 30},
            datetime(2013, 11, 3, 1, 30, 5),
            0,
            datetime(2013, 11, 3, 1, 30),
            1,
        ),
        (
            {"hour": 1, "minute": 30},
            datetime(2013, 11, 3, 1, 30, 5),
            1,
            datetime(2013, 11, 4, 1, 30),
            0,
        ),
        (
            {"minute": "*/30"},
            datetime(2013, 3, 10, 1, 35),
            1,
            datetime(2013, 3, 10, 3),
            0,
        ),
        (
            {"minute": "*/30"},
            datetime(2013, 11, 3, 1, 35),
            0,
            datetime(2013, 11, 3, 1),
            1,
        ),
    ],
    ids=[
        "absolute_spring",
        "absolute_autumn",
        "absolute_autumn_from_before_into_repeated_interval",
        "absolute_autumn_from_repeated_into_repeated_interval",
        "absolute_autumn_from_repeated_interval_to_after",
        "interval_spring",
        "interval_autumn",
    ],
)
def test_dst_change(
    trigger_args, start_date, start_date_fold, correct_next_date, correct_next_date_fold
):
    """
    Making sure that CronTrigger works correctly when crossing the DST switch threshold.
    Note that you should explicitly compare datetimes as strings to avoid the internal datetime
    comparison which would test for equality in the UTC timezone.

    """
    timezone = ZoneInfo("America/New_York")
    trigger = CronTrigger(timezone=timezone, **trigger_args)
    start_date = start_date.replace(tzinfo=timezone, fold=start_date_fold)
    correct_next_date = correct_next_date.replace(
        tzinfo=timezone, fold=correct_next_date_fold
    )
    assert str(trigger.get_next_fire_time(None, start_date)) == str(correct_next_date)
    assert str(trigger.get_next_fire_time(start_date, start_date)) == str(
        correct_next_date
    )
    assert str(trigger.get_next_fire_time(start_date, correct_next_date)) == str(
        correct_next_date
    )


def test_dst_change_2(timezone):
    """
    Ensure that get_next_fire_time doesn't become stuck when trying to progress a
    fold=1 datetime (during the fall back DST change) to the next matching time.
    """
    timezone = ZoneInfo("Europe/Helsinki")
    trigger = CronTrigger(minute=30, timezone=timezone)
    start_date = datetime(2017, 10, 29, 3, 30, 0, 5, tzinfo=timezone, fold=1)
    correct_next_date = datetime(2017, 10, 29, 4, 30, tzinfo=timezone, fold=0)
    assert str(trigger.get_next_fire_time(None, start_date)) == str(correct_next_date)
    assert str(trigger.get_next_fire_time(start_date, start_date)) == str(
        correct_next_date
    )
    assert str(trigger.get_next_fire_time(start_date, correct_next_date)) == str(
        correct_next_date
    )


def test_timezone_change(timezone):
    """
    Ensure that get_next_fire_time method returns datetimes in the timezone of the trigger and
    not in the timezone of the passed in start_date.

    """
    est = pytz.FixedOffset(-300)
    cst = pytz.FixedOffset(-360)
    trigger = CronTrigger(hour=11, minute="*/5", timezone=est)
    start_date = cst.localize(datetime(2009, 9, 26, 10, 16))
    correct_next_date = est.localize(datetime(2009, 9, 26, 11, 20))
    assert str(trigger.get_next_fire_time(None, start_date)) == str(correct_next_date)


def test_pickle(timezone):
    """Test that the trigger is pickleable."""

    trigger = CronTrigger(
        year=2016,
        month="5-6",
        day="20-28",
        hour=7,
        minute=25,
        second="*",
        timezone=timezone,
    )
    data = pickle.dumps(trigger, 2)
    trigger2 = pickle.loads(data)

    for attr in CronTrigger.__slots__:
        assert getattr(trigger2, attr) == getattr(trigger, attr)


def test_jitter_produces_differrent_valid_results(timezone):
    trigger = CronTrigger(minute="*", jitter=5)
    now = localize(datetime(2017, 11, 12, 6, 55, 30), timezone)

    results = set()
    for _ in range(0, 100):
        next_fire_time = trigger.get_next_fire_time(None, now)
        results.add(next_fire_time)
        assert timedelta(seconds=25) <= (next_fire_time - now) <= timedelta(seconds=35)

    assert 1 < len(results)


def test_jitter_with_timezone(timezone):
    est = pytz.FixedOffset(-300)
    cst = pytz.FixedOffset(-360)
    trigger = CronTrigger(hour=11, minute="*/5", timezone=est, jitter=5)
    start_date = cst.localize(datetime(2009, 9, 26, 10, 16))
    correct_next_date = est.localize(datetime(2009, 9, 26, 11, 20))
    for _ in range(0, 100):
        assert abs(
            trigger.get_next_fire_time(None, start_date) - correct_next_date
        ) <= timedelta(seconds=5)


@pytest.mark.parametrize(
    "trigger_args, start_date, fold, correct_next_date",
    [
        ({"hour": 8}, datetime(2013, 3, 9, 12), False, datetime(2013, 3, 10, 8)),
        ({"hour": 8}, datetime(2013, 11, 2, 12), True, datetime(2013, 11, 3, 8)),
        (
            {"minute": "*/30"},
            datetime(2013, 3, 10, 1, 35),
            False,
            datetime(2013, 3, 10, 3),
        ),
        (
            {"minute": "*/30"},
            datetime(2013, 11, 3, 1, 35),
            True,
            datetime(2013, 11, 3, 1),
        ),
    ],
    ids=[
        "absolute_spring",
        "absolute_autumn",
        "interval_spring",
        "interval_autumn",
    ],
)
def test_jitter_dst_change(trigger_args, start_date, fold, correct_next_date):
    timezone = ZoneInfo("America/New_York")
    trigger = CronTrigger(timezone=timezone, jitter=5, **trigger_args)
    start_date = start_date.replace(tzinfo=timezone)
    correct_next_date = correct_next_date.replace(tzinfo=timezone)

    for _ in range(0, 100):
        next_fire_time = trigger.get_next_fire_time(None, start_date)
        assert abs(next_fire_time - correct_next_date) <= timedelta(seconds=5)


def test_jitter_advances_past_dst_fold(monkeypatch):
    timezone = ZoneInfo("Europe/Zagreb")
    trigger = CronTrigger(hour=2, minute=0, jitter=3600, timezone=timezone)
    monkeypatch.setattr(
        "apscheduler.triggers.base.random.uniform", Mock(return_value=1800)
    )
    previous_fire_time = datetime(2026, 10, 25, 2, 8, tzinfo=timezone)
    now = datetime(2026, 10, 26, 11, tzinfo=timezone)

    next_fire_time = trigger.get_next_fire_time(previous_fire_time, now)
    assert next_fire_time.isoformat() == "2026-10-25T02:30:00+01:00"

    next_fire_time = trigger.get_next_fire_time(next_fire_time, now)
    assert next_fire_time.isoformat() == "2026-10-26T02:30:00+01:00"


def test_jitter_dst_gap(monkeypatch):
    timezone = ZoneInfo("Europe/Zagreb")
    trigger = CronTrigger(hour=1, minute=45, jitter=3600, timezone=timezone)
    monkeypatch.setattr(
        "apscheduler.triggers.base.random.uniform", Mock(return_value=1800)
    )
    now = datetime(2026, 3, 29, tzinfo=timezone)

    next_fire_time = trigger.get_next_fire_time(None, now)
    assert next_fire_time.isoformat() == "2026-03-29T03:15:00+02:00"


def test_jitter_with_end_date(timezone):
    now = localize(datetime(2017, 11, 12, 6, 55, 30), timezone)
    end_date = localize(datetime(2017, 11, 12, 6, 56, 0), timezone)
    trigger = CronTrigger(minute="*", jitter=5, end_date=end_date)

    for _ in range(0, 100):
        next_fire_time = trigger.get_next_fire_time(None, now)
        assert next_fire_time is None or next_fire_time <= end_date


@pytest.mark.parametrize(
    "values, expected",
    [
        (
            dict(day="*/31"),
            r"Error validating expression '\*/31': the step value \(31\) is higher "
            r"than the total range of the expression \(30\)",
        ),
        (
            dict(day="4-6/3"),
            r"Error validating expression '4-6/3': the step value \(3\) is higher "
            r"than the total range of the expression \(2\)",
        ),
        (
            dict(hour="0-24"),
            r"Error validating expression '0-24': the last value \(24\) is higher "
            r"than the maximum value \(23\)",
        ),
        (
            dict(day="0-3"),
            r"Error validating expression '0-3': the first value \(0\) is lower "
            r"than the minimum value \(1\)",
        ),
    ],
    ids=[
        "too_large_step_all",
        "too_large_step_range",
        "too_high_last",
        "too_low_first",
    ],
)
def test_invalid_ranges(values, expected):
    pytest.raises(ValueError, CronTrigger, **values).match(expected)


@pytest.mark.parametrize(
    "expr, expected_repr",
    [
        (
            "* * * * *",
            "<CronTrigger (month='*', day='*', day_of_week='*', hour='*', minute='*', "
            "timezone='Europe/Berlin')>",
        ),
        (
            "0-14 * 14-28 jul fri",
            "<CronTrigger (month='jul', day='14-28', day_of_week='fri', hour='*', minute='0-14', "
            "timezone='Europe/Berlin')>",
        ),
        (
            " 0-14   * 14-28   jul       fri",
            "<CronTrigger (month='jul', day='14-28', day_of_week='fri', hour='*', minute='0-14', "
            "timezone='Europe/Berlin')>",
        ),
    ],
    ids=["always", "assorted", "multiple_spaces_in_format"],
)
def test_from_crontab(expr, expected_repr, timezone):
    trigger = CronTrigger.from_crontab(expr, timezone)
    assert repr(trigger) == expected_repr


@pytest.mark.parametrize(
    "field_name, named_expression, numeric_expression, crontab, expected_dates",
    [
        (
            "day_of_week",
            "mon-fri/2",
            "0-4/2",
            "0 9 * * {}",
            [(2026, 1, 5), (2026, 1, 7), (2026, 1, 9), (2026, 1, 12)],
        ),
        (
            "day_of_week",
            "tue/2",
            "1/2",
            "0 9 * * {}",
            [(2026, 1, 6), (2026, 1, 8), (2026, 1, 10), (2026, 1, 13)],
        ),
        (
            "month",
            "jan-mar/2",
            "1-3/2",
            "0 9 1 {} *",
            [(2026, 1, 1), (2026, 3, 1), (2027, 1, 1), (2027, 3, 1)],
        ),
        (
            "month",
            "may/3",
            "5/3",
            "0 9 1 {} *",
            [(2026, 5, 1), (2026, 8, 1), (2026, 11, 1), (2027, 5, 1)],
        ),
    ],
)
def test_named_range_step_fire_times(
    field_name, named_expression, numeric_expression, crontab, expected_dates
):
    named_trigger = CronTrigger.from_crontab(
        crontab.format(named_expression), datetime_timezone.utc
    )
    numeric_trigger = CronTrigger.from_crontab(
        crontab.format(numeric_expression), datetime_timezone.utc
    )
    restored_trigger = pickle.loads(pickle.dumps(named_trigger, 2))
    now = datetime(*expected_dates[0], tzinfo=datetime_timezone.utc)
    previous_fire_time = None

    for trigger in (named_trigger, restored_trigger):
        assert f"{field_name}='{named_expression}'" in str(trigger)
        assert f"{field_name}='{named_expression}'" in repr(trigger)

    for date in expected_dates:
        expected = datetime(*date, 9, tzinfo=datetime_timezone.utc)
        for trigger in (named_trigger, numeric_trigger, restored_trigger):
            assert trigger.get_next_fire_time(previous_fire_time, now) == expected
        previous_fire_time = expected
        now = expected


@pytest.mark.parametrize(
    "zone, trigger_args, now, expected",
    [
        (
            "Europe/Berlin",
            {"hour": 0},
            datetime(2026, 3, 29, 0, 0, 1),
            "2026-03-30T00:00:00+02:00",
        ),
        (
            "America/New_York",
            {"hour": 0, "minute": 30},
            datetime(2026, 3, 8, 0, 30, 1),
            "2026-03-09T00:30:00-04:00",
        ),
        (
            "Europe/Berlin",
            {"day": 1},
            datetime(2026, 3, 20, 12),
            "2026-04-01T00:00:00+02:00",
        ),
        (
            "Australia/Sydney",
            {"month": 1, "day": 1},
            datetime(2026, 8, 15),
            "2027-01-01T00:00:00+11:00",
        ),
    ],
    ids=["day", "day-minute", "month", "year"],
)
def test_increment_across_dst_gap(zone, trigger_args, now, expected):
    """
    Incrementing a field across a forward DST shift must not overshoot the target wall time
    and thus skip it.

    """
    timezone = ZoneInfo(zone)
    trigger = CronTrigger(timezone=timezone, **trigger_args)
    next_fire_time = trigger.get_next_fire_time(None, now.replace(tzinfo=timezone))
    assert next_fire_time.isoformat() == expected


@pytest.mark.parametrize(
    "zone, trigger_args, now, expected",
    [
        (
            "Europe/Berlin",
            {"hour": 2, "minute": 30},
            datetime(2026, 3, 28, 12),
            "2026-03-29T03:30:00+02:00",
        ),
        (
            "Africa/Cairo",
            {"hour": 0, "minute": 15},
            datetime(2023, 4, 27, 12),
            "2023-04-28T01:15:00+03:00",
        ),
    ],
    ids=["field-set", "field-incremented"],
)
def test_wall_time_in_dst_gap(zone, trigger_args, now, expected):
    """
    A wall time inside a DST gap fires at the same instant regardless of how the trigger
    arrived at that day, and is returned as an existing wall time.

    """
    timezone = ZoneInfo(zone)
    trigger = CronTrigger(timezone=timezone, **trigger_args)
    next_fire_time = trigger.get_next_fire_time(None, now.replace(tzinfo=timezone))
    assert next_fire_time.isoformat() == expected
