"""Edge cases from the adversarial review of the H5 fix (``parse_timestamps``)."""

from __future__ import annotations

import pandas as pd
import pytest

from catalog.common.timestamps import parse_timestamps


def test_all_missing_numeric_column_counts_as_missing() -> None:
    parsed, report = parse_timestamps(pd.Series([float("nan")] * 3))
    assert parsed.isna().all()
    assert (report.total, report.missing, report.parsed, report.malformed) == (3, 3, 0, 0)


def test_empty_numeric_column_is_empty() -> None:
    parsed, report = parse_timestamps(pd.Series([], dtype="float64"))
    assert parsed.empty
    assert report.total == 0


def test_numeric_values_are_still_refused() -> None:
    with pytest.raises(TypeError):
        parse_timestamps(pd.Series([1.7e9, float("nan")]))


def test_date_only_value_is_interpreted_as_utc_without_an_offset() -> None:
    parsed, report = parse_timestamps(["2026-03-23"])
    assert report.naive_interpreted_as_utc == 1
    assert parsed.iloc[0] == pd.Timestamp("2026-03-23T00:00:00Z")


def test_date_only_value_is_rejected_when_offsets_are_required() -> None:
    parsed, report = parse_timestamps(["2026-03-23"], naive="reject")
    assert report.rejected_naive == 1
    assert parsed.isna().all()


def test_lower_case_designators_are_accepted() -> None:
    parsed, report = parse_timestamps(["2026-03-23t10:00:00.5z"], naive="reject")
    assert (report.malformed, report.rejected_naive, report.parsed) == (0, 0, 1)
    assert parsed.iloc[0] == pd.Timestamp("2026-03-23T10:00:00.5Z")


def test_offsets_are_converted_to_utc_days() -> None:
    parsed, _ = parse_timestamps(["2026-03-23T23:30:00-05:00"])
    assert parsed.iloc[0] == pd.Timestamp("2026-03-24T04:30:00Z")


def test_leap_second_is_reported_as_malformed() -> None:
    parsed, report = parse_timestamps(["2016-12-31T23:59:60Z"])
    assert report.malformed == 1
    assert parsed.isna().all()
