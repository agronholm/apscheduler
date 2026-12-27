from __future__ import annotations

from datetime import timedelta

import attrs
import pytest
from attr.validators import instance_of

from apscheduler._decorators import TaskParameters
from apscheduler._structures import TaskDefaults
from apscheduler._utils import unset
from apscheduler._validators import if_not_unset


def test_if_not_unset_returns_validator() -> None:
    assert callable(if_not_unset(instance_of(str)))


def test_if_not_unset_skips_unset() -> None:
    validate = if_not_unset(instance_of(str))
    validate(None, None, unset)


def test_if_not_unset_delegates() -> None:
    attribute = attrs.fields(TaskDefaults).job_executor
    validate = if_not_unset(instance_of(str))
    validate(None, attribute, "ok")
    with pytest.raises(TypeError):
        validate(None, attribute, 1)


def test_task_defaults_validates_job_executor() -> None:
    with pytest.raises(TypeError):
        TaskDefaults(job_executor=1)  # type: ignore[arg-type]


def test_task_parameters_validates_unset_fields() -> None:
    with pytest.raises(TypeError):
        TaskParameters(job_executor=1)  # type: ignore[arg-type]

    with pytest.raises(TypeError):
        TaskParameters(max_running_jobs="many")  # type: ignore[arg-type]

    with pytest.raises(TypeError):
        TaskParameters(misfire_grace_time="soon")  # type: ignore[arg-type]

    with pytest.raises(ValueError):
        TaskParameters(metadata=[])  # type: ignore[arg-type]

    with pytest.raises(ValueError):
        TaskParameters(metadata={1: "value"})  # type: ignore[dict-item]


def test_task_parameters_accepts_valid_values() -> None:
    params = TaskParameters(
        job_executor="default",
        max_running_jobs=2,
        misfire_grace_time=timedelta(seconds=5),
        metadata={"key": ["value", 1, True]},
    )
    assert params.job_executor == "default"
    assert params.max_running_jobs == 2
    assert params.misfire_grace_time == timedelta(seconds=5)

    empty = TaskParameters()
    assert empty.job_executor is unset
    assert empty.max_running_jobs is unset
    assert empty.metadata is unset
