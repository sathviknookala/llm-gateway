"""JSON for request, stream and job bodies: the standard library, made strict.

`loads` refuses what can't be written back out as valid JSON (NaN, infinities,
lone surrogates) and nesting deep enough to hit the recursion limit later, so a
body that parses can always be forwarded or stored. Every refusal is a ValueError.

`dumps` writes compact UTF-8. The mock's seeded scenarios hash these bytes, so
changing the format changes their draws.
"""

import json
import math
from typing import Any

MAX_DEPTH = 512


def _constant(name: str) -> float:
    raise ValueError(f"{name} is not valid JSON")


def _float(text: str) -> float:
    value = float(text)
    if math.isinf(value):
        raise ValueError(f"number out of range: {text[:32]}")
    return value


def _check_depth(value: Any) -> None:
    level = [value]
    for _ in range(MAX_DEPTH + 1):
        level = [
            child
            for node in level if isinstance(node, (dict, list))
            for child in (node.values() if isinstance(node, dict) else node)
        ]
        if not level:
            return
    raise ValueError(f"nested more than {MAX_DEPTH} levels deep")


def loads(raw: bytes | str) -> Any:
    text = raw if isinstance(raw, str) else raw.decode()
    try:
        value = json.loads(text, parse_constant=_constant, parse_float=_float)
    except RecursionError:
        raise ValueError("nested too deeply") from None
    if text.count("[") + text.count("{") > MAX_DEPTH:
        _check_depth(value)
    if "\\ud" in text or "\\uD" in text:
        dumps(value)  # a lone surrogate has no UTF-8 form: UnicodeEncodeError, a ValueError
    return value


def dumps(value: Any, *, sort_keys: bool = False) -> bytes:
    return json.dumps(
        value, ensure_ascii=False, allow_nan=False, separators=(",", ":"), sort_keys=sort_keys
    ).encode()
