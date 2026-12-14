"""The one text form of date and timestamp values on the wire.

Values leave the engine as ``isoformat()`` text: ``YYYY-MM-DD`` for dates and
``YYYY-MM-DDTHH:MM:SS[.ffffff][+HH:MM]`` for timestamps, with the fraction only
when it is not zero. The client emitter produces the same text
(``duckdbSqlEmitter.ts``), so canonical row keys agree across runtimes.

Inbound text is parsed the same way on every supported Python version. Python
3.10's ``fromisoformat`` rejects a ``Z`` suffix, offsets without a colon and
fractions other than 3 or 6 digits; these are normalized first.
"""

from __future__ import annotations

import re
from datetime import date, datetime

__all__ = ["parse_date", "parse_timestamp"]

_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")
_TIMESTAMP = re.compile(
    r"(?P<date>\d{4}-\d{2}-\d{2})[T ](?P<time>\d{2}:\d{2}(?::\d{2})?)"
    r"(?:\.(?P<fraction>\d{1,6}))?"
    r"(?P<offset>Z|z|[+-]\d{2}(?::?\d{2})?)?"
)


def parse_date(text: str) -> date:
    """A calendar date as ``YYYY-MM-DD``."""
    value = text.strip()
    if not _DATE.fullmatch(value):
        raise ValueError(f"{text!r} is not an ISO date (YYYY-MM-DD)")
    return date.fromisoformat(value)


def parse_timestamp(text: str) -> datetime:
    """An ISO 8601 timestamp; a bare date is midnight. At most microsecond precision."""
    value = text.strip()
    if _DATE.fullmatch(value):
        return datetime.fromisoformat(value)
    match = _TIMESTAMP.fullmatch(value)
    if match is None:
        raise ValueError(f"{text!r} is not an ISO timestamp")
    normalized = f"{match['date']}T{match['time']}"
    if match["fraction"]:
        normalized += "." + match["fraction"].ljust(6, "0")
    offset = match["offset"]
    if offset in {"Z", "z"}:
        normalized += "+00:00"
    elif offset:
        digits = offset[1:].replace(":", "")
        hours, minutes = digits[:2], digits[2:] or "00"
        if int(hours) > 23 or int(minutes) > 59:  # fromisoformat would carry +01:60 into +02:00
            raise ValueError(f"{text!r} has an invalid UTC offset")
        normalized += f"{offset[0]}{hours}:{minutes}"
    return datetime.fromisoformat(normalized)
