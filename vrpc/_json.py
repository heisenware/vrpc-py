# vrpc/_json.py

import datetime
import json
import math


def _default(value):
    # as JSON.stringify has a Date
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return value.isoformat()
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")


def _finite(value):
    """The value with null for every number JSON has no word for"""
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return {key: _finite(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_finite(item) for item in value]
    return value


def dumps(value):
    """
    A value as the JSON that travels, as vrpc-js writes it: a number that is
    not finite (NaN, Infinity) is null, a date its ISO 8601 text. Raises a
    ValueError or a TypeError for what JSON cannot carry otherwise.
    """
    try:
        return json.dumps(value, allow_nan=False, default=_default)
    except ValueError as error:
        if "Out of range float" not in str(error):
            raise
    return json.dumps(_finite(value), allow_nan=False, default=_default)


def quoted(value):
    """A value as an error message quotes it: compact JSON, as JSON.stringify writes it"""
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False, default=str)


def wire_error(raised, depth=0):
    """
    An exception as it travels (protocol, MSG-7): {"message", "cause"?}. An
    exception that says nothing travels as the name of its type, which in
    Python often says it all (TimeoutError, NotImplementedError). The cause
    is what it was raised from.
    """
    error = {"message": str(raised) or type(raised).__name__}
    cause = getattr(raised, "__cause__", None)
    if cause is not None and depth < 5:
        error["cause"] = wire_error(cause, depth + 1)
    return error
