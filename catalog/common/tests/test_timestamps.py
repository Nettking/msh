"""Regression tests for H5: timestamp parsing must not drop valid rows or depend on row order."""

from __future__ import annotations

import logging
import random

import pandas as pd
import pytest

from catalog.common.telemetry_prep import prepare_timestamp_column


def _cppagent_like(n: int, first: str) -> list[str]:
    # cppagent strips trailing zeros: whole seconds carry no fraction at all.
    values = [first]
    for i in range(1, n):
        seconds, millis = divmod(i * 100, 1000)
        base = f"2026-12-01T08:{(seconds // 60) % 60:02d}:{seconds % 60:02d}"
        values.append(base + ("Z" if millis == 0 else f".{millis // 100}Z"))
    return values


@pytest.mark.parametrize("first", ["2026-12-01T07:59:59.001Z", "2026-12-01T07:59:59Z"])
def test_all_100000_valid_cppagent_timestamps_are_retained(first: str) -> None:
    frame = pd.DataFrame({"timestamp": _cppagent_like(100_000, first)})
    prepared = prepare_timestamp_column(frame)
    assert len(prepared) == 100_000  # fails on cfb78bd0: 99,900 or 100 rows are dropped
    assert prepared.attrs["timestamp_parse"]["dropped_rows"] == 0
    assert str(prepared["timestamp"].dt.tz) == "UTC"


def test_result_does_not_depend_on_row_order() -> None:
    from catalog.common.timestamps import parse_timestamps

    values = _cppagent_like(5_000, "2026-12-01T07:59:59Z")
    shuffled = values[:]
    random.Random(7).shuffle(shuffled)
    a, _ = parse_timestamps(values)
    b, _ = parse_timestamps(shuffled)
    assert sorted(a.tolist()) == sorted(b.tolist())
    assert a.notna().all() and b.notna().all()


def test_offsets_are_converted_and_naive_values_are_counted_as_utc() -> None:
    from catalog.common.timestamps import parse_timestamps

    parsed, report = parse_timestamps(["2026-12-01T09:00:00+01:00", "2026-12-01T08:00:00Z", "2026-12-01T08:00:00"])
    assert parsed.nunique() == 1
    assert report.naive_interpreted_as_utc == 1
    assert report.parsed == 3 and report.invalid == 0


def test_naive_values_can_be_rejected_explicitly() -> None:
    frame = pd.DataFrame({"timestamp": ["2026-12-01T08:00:00Z", "2026-12-01T08:00:01"]})
    prepared = prepare_timestamp_column(frame, naive="reject")
    assert len(prepared) == 1
    assert prepared.attrs["timestamp_parse"]["rejected_naive"] == 1


def test_malformed_and_missing_values_are_counted_and_logged(caplog: pytest.LogCaptureFixture) -> None:
    frame = pd.DataFrame({"timestamp": ["2026-12-01T08:00:00Z", "not a time", None, "", "2026-13-01T00:00:00Z"]})
    with caplog.at_level(logging.WARNING):
        prepared = prepare_timestamp_column(frame)
    report = prepared.attrs["timestamp_parse"]
    assert (report["parsed"], report["malformed"], report["missing"], report["dropped_rows"]) == (1, 2, 2, 4)
    assert any("dropped 4 of 5 rows" in message for message in caplog.messages)


def test_numeric_input_is_rejected_as_ambiguous() -> None:
    from catalog.common.timestamps import parse_timestamps

    with pytest.raises(TypeError):
        parse_timestamps(pd.Series([1_700_000_000, 1_700_000_001]))


def test_datetime_input_is_normalised_to_utc() -> None:
    from catalog.common.timestamps import parse_timestamps

    parsed, report = parse_timestamps(pd.Series(pd.to_datetime(["2026-12-01 08:00:00"])))
    assert str(parsed.dt.tz) == "UTC" and report.naive_interpreted_as_utc == 1
