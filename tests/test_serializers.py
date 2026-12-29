from __future__ import annotations

import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, NoReturn
from uuid import uuid4

import pytest

from apscheduler import (
    DeserializationError,
    Event,
    JobAdded,
    JobOutcome,
    JobReleased,
    SerializationError,
)
from apscheduler.abc import Serializer
from apscheduler.serializers.cbor import CBORSerializer
from apscheduler.serializers.json import JSONSerializer
from apscheduler.triggers.combining import AndTrigger
from apscheduler.triggers.date import DateTrigger

restricted_serializers = pytest.mark.parametrize(
    "serializer_class",
    [
        pytest.param(CBORSerializer, id="cbor"),
        pytest.param(JSONSerializer, id="json"),
    ],
)


class CustomType:
    def __init__(self, value: int) -> None:
        self.value = value

    def __getstate__(self) -> dict[str, Any]:
        return {"value": self.value}

    def __setstate__(self, state: dict[str, Any]) -> None:
        self.value = state["value"]


def forge_object(ref: str, state: Any) -> object:
    """Create an object that serializes into a reference to an arbitrary class."""
    module, qualname = ref.split(":")
    cls = type(
        qualname,
        (),
        {
            "__module__": module,
            "__qualname__": qualname,
            "__getstate__": lambda _: state,
        },
    )
    return cls()


def assert_rejected_class(exc: BaseException, ref: str) -> None:
    messages = []
    cause: BaseException | None = exc
    while cause is not None:
        messages.append(str(cause))
        cause = cause.__cause__ or cause.__context__

    assert f"Refusing to deserialize an instance of {ref!r}" in "\n".join(messages)


@pytest.fixture
def gadget_module(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> str:
    """An importable module with a class that would be dangerous to deserialize."""
    name = "apscheduler_gadget_module"
    tmp_path.joinpath(f"{name}.py").write_text(
        "class Gadget:\n"
        "    def __setstate__(self, state):\n"
        "        raise RuntimeError('Gadget.__setstate__() was called')\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    yield name
    sys.modules.pop(name, None)


@pytest.mark.parametrize(
    "event",
    [
        pytest.param(
            JobAdded(
                job_id=uuid4(),
                task_id="task",
                schedule_id="schedule",
            ),
            id="job_added",
        ),
        pytest.param(
            JobReleased(
                job_id=uuid4(),
                scheduler_id="testscheduler",
                task_id="task",
                schedule_id="schedule",
                outcome=JobOutcome.success,
                scheduled_start=datetime.now(UTC),
                started_at=datetime.now(UTC),
            ),
            id="job_released",
        ),
    ],
)
def test_serialize_event(event: Event, serializer: Serializer) -> None:
    payload = serializer.serialize(event.marshal())
    deserialized = type(event).unmarshal(serializer.deserialize(payload))
    assert deserialized == event


def test_serialization_error(serializer: Serializer) -> None:
    class Unserializable:
        def __getstate__(self) -> NoReturn:
            raise ValueError("cannot be serialized")

    # An open file cannot be serialized
    with pytest.raises(SerializationError) as exc:
        serializer.serialize(Unserializable())

    assert isinstance(exc.value.__cause__, ValueError)


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param(b"", id="empty"),
        pytest.param(b"\x61\x98", id="invalid"),
    ],
)
def test_deserialization_error(payload: bytes, serializer: Serializer) -> None:
    with pytest.raises(DeserializationError) as exc:
        serializer.deserialize(payload)

    assert exc.value.__cause__ is not None


@restricted_serializers
def test_deserialize_disallowed_class(
    serializer_class: type[Serializer], gadget_module: str
) -> None:
    serializer = serializer_class()
    payload = serializer.serialize(forge_object(f"{gadget_module}:Gadget", {}))
    with pytest.raises(DeserializationError) as exc:
        serializer.deserialize(payload)

    assert_rejected_class(exc.value, f"{gadget_module}:Gadget")
    assert gadget_module not in sys.modules


@restricted_serializers
def test_deserialize_disallowed_class_in_combining_trigger(
    serializer_class: type[Serializer], gadget_module: str
) -> None:
    serializer = serializer_class()
    trigger = AndTrigger(
        [
            DateTrigger(datetime(2020, 5, 16, tzinfo=UTC)),
            forge_object(f"{gadget_module}:Gadget", {}),
        ]
    )
    payload = serializer.serialize(trigger)
    with pytest.raises(DeserializationError) as exc:
        serializer.deserialize(payload)

    assert_rejected_class(exc.value, f"{gadget_module}:Gadget")
    assert gadget_module not in sys.modules


@restricted_serializers
def test_deserialize_allowed_type(serializer_class: type[Serializer]) -> None:
    payload = serializer_class().serialize(CustomType(5))
    with pytest.raises(DeserializationError):
        serializer_class().deserialize(payload)

    # A generator must work for more than one deserialization
    serializer = serializer_class(allowed_types=(t for t in [CustomType]))
    for _ in range(2):
        deserialized = serializer.deserialize(payload)
        assert isinstance(deserialized, CustomType)
        assert deserialized.value == 5


@restricted_serializers
def test_deserialize_builtin_exception(serializer_class: type[Serializer]) -> None:
    serializer = serializer_class()
    deserialized = serializer.deserialize(serializer.serialize(ValueError("foo")))
    assert type(deserialized) is ValueError
