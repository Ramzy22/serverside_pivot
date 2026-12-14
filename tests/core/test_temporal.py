"""One text form for dates and timestamps, parsed the same on every supported Python."""
from datetime import date, datetime, timedelta, timezone

import pytest

from pivot_engine.core.identity import CanonicalScalarCodec
from pivot_engine.core.temporal import parse_date, parse_timestamp
from pivot_engine.transport.core_bridge import CoreUnsupported, _coerce


@pytest.mark.parametrize("text, expected", [
    ("2024-01-01T10:00:00Z", datetime(2024, 1, 1, 10, tzinfo=timezone.utc)),
    ("2024-01-01 10:00:00.5", datetime(2024, 1, 1, 10, 0, 0, 500000)),
    ("2024-01-01T10:00:00.500000+01:00", datetime(2024, 1, 1, 10, 0, 0, 500000, timezone(timedelta(hours=1)))),
    ("2024-01-01T10:00:00+01", datetime(2024, 1, 1, 10, tzinfo=timezone(timedelta(hours=1)))),
    ("2024-01-01T10:00:00-0530", datetime(2024, 1, 1, 10, tzinfo=timezone(-timedelta(hours=5, minutes=30)))),
    ("2024-01-01T10:00", datetime(2024, 1, 1, 10)),
    ("2024-01-01", datetime(2024, 1, 1)),
])
def test_timestamps_accept_iso_8601_forms_python_310_rejects(text, expected):
    assert parse_timestamp(text) == expected
    assert parse_timestamp(expected.isoformat()) == expected  # the wire form round-trips


@pytest.mark.parametrize("text", ["2024-01-01T10:00:00.1234567", "20240101", "2024-01-01T", "yesterday",
                                  "2024-01-01T10:00:00+01:60", "2024-01-01T10:00:00-0099", "2024-01-01T10:00:00+24:00",
                                  "2024-01-01T10:00:00+24", "2024-01-01T10:00:00+0", "2024-01-01T10:00:00+01:30:00"])
def test_timestamps_reject_ambiguous_or_sub_microsecond_text(text):
    with pytest.raises(ValueError):
        parse_timestamp(text)


@pytest.mark.parametrize("text", ["20240101", "2024-01-01T00:00:00", "2024-1-1"])
def test_dates_are_calendar_dates_only(text):
    with pytest.raises(ValueError):
        parse_date(text)


def test_filters_parameters_and_row_keys_share_the_parser():
    from pivot_engine.core.physical.oracle_parameters import _parameter_value

    stamp = "2024-01-01T10:00:00Z"
    expected = datetime(2024, 1, 1, 10, tzinfo=timezone.utc)
    assert _coerce(stamp, "timestamp") == expected
    assert _parameter_value("timestamp", stamp) == expected
    assert CanonicalScalarCodec.decode(CanonicalScalarCodec.encode(expected)) == expected
    assert _coerce("2024-01-01", "date") == date(2024, 1, 1)
    with pytest.raises(CoreUnsupported):
        _coerce("2024-01-01T00:00:00Z", "date")
