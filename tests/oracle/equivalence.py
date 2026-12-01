"""Comparison rules for the independent analytical reference."""

import math
from decimal import Decimal


def equivalent(actual, expected):
    if expected is None or actual is None:
        return actual is expected
    if isinstance(expected, bool) or isinstance(actual, bool):
        return actual is expected
    if isinstance(expected, float):
        if not isinstance(actual, (int, float, Decimal)):
            return False
        if not math.isfinite(expected):
            return actual == expected
        return math.isclose(actual, expected, rel_tol=1e-9, abs_tol=1e-9)
    if isinstance(expected, (list, tuple)):
        return isinstance(actual, (list, tuple)) and len(actual) == len(expected) and all(
            equivalent(a, e) for a, e in zip(actual, expected, strict=True)
        )
    return actual == expected
