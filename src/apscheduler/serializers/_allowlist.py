from __future__ import annotations

from collections.abc import Iterable

from .._marshalling import class_ref
from ..triggers.calendarinterval import CalendarIntervalTrigger
from ..triggers.combining import AndTrigger, OrTrigger
from ..triggers.cron import CronTrigger
from ..triggers.date import DateTrigger
from ..triggers.interval import IntervalTrigger

BUILTIN_ALLOWED_TYPES: tuple[type, ...] = (
    AndTrigger,
    CalendarIntervalTrigger,
    CronTrigger,
    DateTrigger,
    IntervalTrigger,
    OrTrigger,
)


def allowed_class_refs(allowed_types: Iterable[type]) -> frozenset[str]:
    return frozenset(class_ref(cls) for cls in (*BUILTIN_ALLOWED_TYPES, *allowed_types))
