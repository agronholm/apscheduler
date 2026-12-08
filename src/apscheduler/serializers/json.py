from __future__ import annotations

from datetime import date, timedelta, tzinfo
from enum import Enum
from json import dumps, loads
from typing import Any
from uuid import UUID

import attrs

from .. import DeserializationError, SerializationError
from .._marshalling import (
    marshal_object,
    marshal_timezone,
    restrict_unmarshalling,
    unmarshal_object,
)
from ..abc import Serializer
from ._allowlist import allowed_class_refs


@attrs.define(kw_only=True, eq=False)
class JSONSerializer(Serializer):
    """
    Serializes objects using JSON.

    Can serialize types not normally CBOR serializable, if they implement
    ``__getstate__()`` and ``__setstate__()``. These objects are serialized into dicts
    that contain the necessary information for deserialization in ``magic_key``.

    For security reasons, only the built-in triggers, built-in exception classes and the
    classes listed in ``allowed_types`` can be deserialized this way.

    :param magic_key: name of a specially handled dict key that indicates that a dict
        contains a serialized instance of an arbitrary type
    :param allowed_types: additional classes (such as custom triggers) that are allowed
        to be deserialized
    :param dump_options: keyword arguments passed to :func:`json.dumps`
    :param load_options: keyword arguments passed to :func:`json.loads`
    """

    magic_key: str = "_apscheduler_json"
    allowed_types: tuple[type, ...] = attrs.field(default=(), converter=tuple)
    dump_options: dict[str, Any] = attrs.field(factory=dict)
    load_options: dict[str, Any] = attrs.field(factory=dict)

    def __attrs_post_init__(self):
        self.dump_options["default"] = self._default_hook
        self.load_options["object_hook"] = self._object_hook

    def _default_hook(self, obj):
        if isinstance(obj, date):
            return obj.isoformat()
        elif isinstance(obj, timedelta):
            return obj.total_seconds()
        elif isinstance(obj, tzinfo):
            return marshal_timezone(obj)
        elif isinstance(obj, UUID):
            return str(obj)
        elif isinstance(obj, Enum):
            return obj.name
        elif hasattr(obj, "__getstate__"):
            cls_ref, state = marshal_object(obj)
            return {self.magic_key: [cls_ref, state]}

        raise TypeError(
            f"Object of type {obj.__class__.__name__!r} is not JSON serializable"
        )

    def _object_hook(self, obj_state: dict[str, Any]):
        if self.magic_key in obj_state:
            ref, state = obj_state[self.magic_key]
            return unmarshal_object(ref, state)

        return obj_state

    def serialize(self, obj: object) -> bytes:
        try:
            return dumps(obj, ensure_ascii=False, **self.dump_options).encode("utf-8")
        except Exception as exc:
            raise SerializationError from exc

    def deserialize(self, serialized: bytes):
        try:
            with restrict_unmarshalling(allowed_class_refs(self.allowed_types)):
                return loads(serialized, **self.load_options)
        except Exception as exc:
            raise DeserializationError from exc
