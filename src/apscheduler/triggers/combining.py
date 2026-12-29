from __future__ import annotations

from abc import abstractmethod
from datetime import UTC, datetime, timedelta
from typing import Any

import attrs
from attrs.validators import ge, gt, instance_of, min_len

from .._converters import as_aware_datetime, as_timedelta, list_converter
from .._exceptions import MaxIterationsReached
from .._marshalling import marshal_object, unmarshal_object
from .._utils import absolute_datetime_diff, require_state_version
from ..abc import Trigger


@attrs.define
class BaseCombiningTrigger(Trigger):
    triggers: list[Trigger]
    _next_fire_times: list[datetime | None] = attrs.field(
        init=False, eq=False, converter=list_converter(as_aware_datetime), factory=list
    )

    def __getstate__(self) -> dict[str, Any]:
        return {
            "version": 1,
            "triggers": [marshal_object(trigger) for trigger in self.triggers],
            "next_fire_times": self._next_fire_times,
        }

    @abstractmethod
    def __setstate__(self, state: dict[str, Any]) -> None:
        self.triggers = [
            unmarshal_object(*trigger_state) for trigger_state in state["triggers"]
        ]
        self._next_fire_times = state["next_fire_times"]


@attrs.define
class AndTrigger(BaseCombiningTrigger):
    """
    Fires on times produced by the enclosed triggers whenever the fire times are within
    the given threshold.

    If the produced fire times are not within the given threshold of each other, the
    trigger(s) that produced the earliest fire time will be asked for their next fire
    time and the iteration is restarted. If instead all the triggers agree on a fire
    time, all the triggers are asked for their next fire times and the earliest of the
    previously produced fire times will be returned.

    This trigger will be finished when any of the enclosed trigger has finished.

    :param triggers: triggers to combine
    :param threshold: maximum time difference between the next fire times of the
        triggers in order for the earliest of them to be returned from :meth:`next` (in
        seconds, or as timedelta)
    :param max_iterations: maximum number of iterations of fire time calculations before
        giving up
    """

    triggers: list[Trigger] = attrs.field(validator=min_len(1))
    threshold: timedelta = attrs.field(
        converter=as_timedelta, validator=ge(timedelta(0)), default=1
    )
    max_iterations: int = attrs.field(
        validator=[instance_of(int), gt(0)], default=10000
    )

    def next(self) -> datetime | None:
        if not self._next_fire_times:
            # Fill out the fire times on the first run
            self._next_fire_times = [t.next() for t in self.triggers]

        threshold = self.threshold.total_seconds()
        for _ in range(self.max_iterations):
            # Find the earliest and latest fire times
            earliest_fire_time: datetime | None = None
            latest_fire_time: datetime | None = None
            for fire_time in self._next_fire_times:
                # If any of the fire times is None, this trigger is finished
                if fire_time is None:
                    return None

                if (
                    earliest_fire_time is None
                    or absolute_datetime_diff(earliest_fire_time, fire_time) > 0
                ):
                    earliest_fire_time = fire_time

                if (
                    latest_fire_time is None
                    or absolute_datetime_diff(latest_fire_time, fire_time) < 0
                ):
                    latest_fire_time = fire_time

            # If all the fire times were within the threshold, replace all of them and
            # return the earliest one
            if (
                absolute_datetime_diff(latest_fire_time, earliest_fire_time)
                <= threshold
            ):
                for i, trigger in enumerate(self.triggers):
                    self._next_fire_times[i] = trigger.next()

                return earliest_fire_time

            # Otherwise, replace only the fire times that were the earliest
            for i, trigger in enumerate(self.triggers):
                if (
                    absolute_datetime_diff(self._next_fire_times[i], earliest_fire_time)
                    == 0
                ):
                    self._next_fire_times[i] = trigger.next()
        else:
            raise MaxIterationsReached

    def __getstate__(self) -> dict[str, Any]:
        state = super().__getstate__()
        state["threshold"] = self.threshold
        state["max_iterations"] = self.max_iterations
        return state

    def __setstate__(self, state: dict[str, Any]) -> None:
        require_state_version(self, state, 1)
        super().__setstate__(state)
        self.threshold = state["threshold"]
        self.max_iterations = state["max_iterations"]

    def __repr__(self) -> str:
        return (
            f"{self.__class__.__name__}({self.triggers}, "
            f"threshold={self.threshold.total_seconds()}, "
            f"max_iterations={self.max_iterations})"
        )


@attrs.define
class OrTrigger(BaseCombiningTrigger):
    """
    Fires on every fire time of every trigger in chronological order.
    If two or more triggers produce the same fire time, it will only be used once.

    This trigger will be finished when none of the enclosed triggers can produce any new
    fire times.

    :param triggers: triggers to combine
    """

    def next(self) -> datetime | None:
        # Fill out the fire times on the first run
        if not self._next_fire_times:
            self._next_fire_times = [t.next() for t in self.triggers]

        # Find out the earliest of the fire times
        earliest_time: datetime | None = min(
            (fire_time for fire_time in self._next_fire_times if fire_time is not None),
            key=lambda fire_time: fire_time.astimezone(UTC),
            default=None,
        )
        if earliest_time is not None:
            # Generate new fire times for the trigger(s) that generated the earliest
            # fire time
            for i, fire_time in enumerate(self._next_fire_times):
                if (
                    fire_time is not None
                    and absolute_datetime_diff(fire_time, earliest_time) == 0
                ):
                    self._next_fire_times[i] = self.triggers[i].next()

        return earliest_time

    def __setstate__(self, state: dict[str, Any]) -> None:
        require_state_version(self, state, 1)
        super().__setstate__(state)

    def __repr__(self) -> str:
        return f"{self.__class__.__name__}({self.triggers})"
