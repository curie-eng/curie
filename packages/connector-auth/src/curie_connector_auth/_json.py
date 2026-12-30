import json
from collections.abc import Callable
from typing import Any


def _object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    obj: dict[str, Any] = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError("duplicate JSON member")
        obj[key] = value
    return obj


def _invalid_constant(value: str) -> None:
    raise ValueError("invalid JSON number")


def _validate_unicode(value: Any) -> None:
    if isinstance(value, str):
        value.encode("utf-8")
    elif isinstance(value, dict):
        for key, child in value.items():
            key.encode("utf-8")
            _validate_unicode(child)
    elif isinstance(value, list):
        for child in value:
            _validate_unicode(child)


def decode_object(
    raw: bytes, *, parse_number: Callable[[str], Any] | None = None
) -> dict[str, Any]:
    obj = json.loads(
        raw.decode("utf-8"),
        object_pairs_hook=_object,
        parse_constant=_invalid_constant,
        parse_int=parse_number,
        parse_float=parse_number,
    )
    if not isinstance(obj, dict):
        raise ValueError("expected JSON object")
    _validate_unicode(obj)
    return obj
