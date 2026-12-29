from __future__ import annotations

import builtins
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import tzinfo
from functools import partial
from inspect import isclass, ismethod, ismethoddescriptor
from typing import Any
from zoneinfo import ZoneInfo

from ._exceptions import DeserializationError, SerializationError

_allowed_class_refs: ContextVar[frozenset[str] | None] = ContextVar(
    "_allowed_class_refs", default=None
)


def class_ref(cls: type) -> str:
    return f"{cls.__module__}:{cls.__qualname__}"


@contextmanager
def restrict_unmarshalling(allowed_class_refs: frozenset[str]) -> Iterator[None]:
    """
    Only allow :func:`unmarshal_object` to instantiate the given classes and built-in
    exception classes within this context.

    """
    token = _allowed_class_refs.set(allowed_class_refs)
    try:
        yield
    finally:
        _allowed_class_refs.reset(token)


def _is_unmarshalling_allowed(ref: str, allowed_class_refs: frozenset[str]) -> bool:
    if ref in allowed_class_refs:
        return True

    # Built-in exception classes are needed to restore exceptions raised by jobs
    modulename, _, name = ref.partition(":")
    if modulename == "builtins":
        obj = getattr(builtins, name, None)
        return isinstance(obj, type) and issubclass(obj, BaseException)

    return False


def marshal_object(obj) -> tuple[str, Any]:
    return class_ref(obj.__class__), obj.__getstate__()


def unmarshal_object(ref: str, state: Any) -> Any:
    allowed_class_refs = _allowed_class_refs.get()
    if allowed_class_refs is not None and not _is_unmarshalling_allowed(
        ref, allowed_class_refs
    ):
        raise DeserializationError(
            f"Refusing to deserialize an instance of {ref!r}: class is not allowed"
        )

    cls = callable_from_ref(ref)
    if not isinstance(cls, type):
        raise TypeError(f"{ref} is not a class")

    instance = cls.__new__(cls)
    # Like pickle, skip __setstate__() when __getstate__() returned None (as it does
    # for exceptions without instance attributes); PyPy's exceptions reject None here
    if state is not None:
        instance.__setstate__(state)

    return instance


def marshal_timezone(value: tzinfo) -> str:
    if isinstance(value, ZoneInfo):
        return value.key
    elif hasattr(value, "zone"):  # pytz timezones
        return value.zone

    raise SerializationError(
        f"Unserializable time zone: {value!r}\n"
        f"Only time zones from the zoneinfo or pytz modules can be serialized."
    )


def unmarshal_timezone(value: str) -> ZoneInfo:
    return ZoneInfo(value)


def callable_to_ref(func: Callable) -> str:
    """
    Return a reference to the given callable.

    :raises SerializationError: if the given object is not callable, is a partial(),
        bound method, lambda or local function or does not have the ``__module__`` and
        ``__qualname__`` attributes

    """
    if isinstance(func, partial):
        raise SerializationError("Cannot create a reference to a partial()")

    if ismethod(func):
        if not isclass(func.__self__):
            raise SerializationError("Cannot create a reference to an instance method")

        return f"{func.__module__}:{func.__self__.__qualname__}.{func.__name__}"

    if ismethoddescriptor(func):
        return f"{func.__objclass__.__module__}:{func.__qualname__}"

    if not hasattr(func, "__module__"):
        raise SerializationError("Callable has no __module__ attribute")

    if not hasattr(func, "__qualname__"):
        raise SerializationError("Callable has no __qualname__ attribute")

    if "<lambda>" in func.__qualname__:
        raise SerializationError("Cannot create a reference to a lambda")

    if "<locals>" in func.__qualname__:
        raise SerializationError("Cannot create a reference to a nested function")

    return f"{func.__module__}:{func.__qualname__}"


def callable_from_ref(ref: str) -> Callable:
    """
    Return the callable pointed to by ``ref``.

    :raises DeserializationError: if the reference could not be resolved or the looked
        up object is not callable

    """
    if ":" not in ref:
        raise ValueError(f"Invalid reference: {ref}")

    modulename, rest = ref.split(":", 1)
    try:
        obj = __import__(modulename, fromlist=[rest])
    except ImportError as exc:
        raise LookupError(
            f"Error resolving reference {ref!r}: could not import module"
        ) from exc

    try:
        for name in rest.split("."):
            obj = getattr(obj, name)
    except Exception as exc:
        raise DeserializationError(
            f"Error resolving reference {ref!r}: error looking up object"
        ) from exc

    if not callable(obj):
        raise DeserializationError(
            f"{ref!r} points to an object of type "
            f"{obj.__class__.__qualname__} which is not callable"
        )

    return obj
