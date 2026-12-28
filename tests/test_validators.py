from __future__ import annotations

import math

import pytest

from apscheduler._structures import Task


@pytest.mark.parametrize("value", [math.nan, math.inf, -math.inf])
def test_metadata_rejects_non_finite_floats(value: float) -> None:
    with pytest.raises(ValueError, match="not JSON compatible"):
        Task(
            id="task",
            func=None,
            job_executor="default",
            metadata={"nested": [{"value": value}]},
        )


def test_metadata_accepts_finite_float() -> None:
    task = Task(
        id="task", func=None, job_executor="default", metadata={"value": 1.5}
    )
    assert task.metadata == {"value": 1.5}
