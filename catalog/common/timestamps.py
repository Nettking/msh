"""Explicit, order-independent parsing of telemetry timestamps.

Policy (see ``docs/specs/telemetry_semantics.md``):

* Each value is parsed on its own as ISO 8601 / RFC 3339. No format is inferred from
  the first value, so the result never depends on row order.
* Fractional seconds of any precision are accepted, including none: cppagent strips
  trailing zeros, so whole seconds carry no fraction at all.
* The designators ``T`` and ``Z`` may be lower case, as RFC 3339 section 5.6 allows.
* Values with an offset are converted to UTC, so day boundaries are UTC days. Values
  without an offset, including date-only values, are interpreted as UTC, because
  MTConnect timestamps are UTC by definition. ``naive="reject"`` counts them as invalid
  instead.
* Values that cannot be parsed become ``NaT``. This includes leap seconds
  (``23:59:60``), which pandas cannot represent. Nothing is dropped here, and every
  invalid value is counted in the returned report.
* Numbers are refused, because their unit is ambiguous. A numeric column without any
  values, which is how pandas reads an empty CSV column, counts as missing.
"""

from __future__ import annotations

import logging
from dataclasses import asdict, dataclass
from typing import Literal

import pandas as pd

LOGGER = logging.getLogger(__name__)
NaivePolicy = Literal["utc", "reject"]
#: An offset counts only after a time of day, so the day in a date-only value is not one.
_OFFSET = r"[T ]\d{2}(?::?\d{2}){0,2}(?:[.,]\d+)?\s*(?:Z|[+-]\d{2}(?::?\d{2})?)$"


@dataclass(frozen=True)
class TimestampParseReport:
    """Counts describing one parse; ``parsed + missing + malformed + rejected_naive == total``."""

    total: int
    parsed: int
    missing: int
    malformed: int
    naive_interpreted_as_utc: int
    rejected_naive: int

    @property
    def invalid(self) -> int:
        return self.malformed + self.rejected_naive

    def as_dict(self) -> dict[str, int]:
        return asdict(self)


def parse_timestamps(
    values: pd.Series | list | tuple,
    *,
    naive: NaivePolicy = "utc",
) -> tuple[pd.Series, TimestampParseReport]:
    """Parse ``values`` into a timezone-aware UTC series and report what happened."""
    if naive not in ("utc", "reject"):
        raise ValueError(f"unsupported naive-timestamp policy: {naive!r}")
    series = values if isinstance(values, pd.Series) else pd.Series(list(values), dtype="object")

    if pd.api.types.is_datetime64_any_dtype(series):
        parsed = series.dt.tz_localize("UTC") if series.dt.tz is None else series.dt.tz_convert("UTC")
        missing = int(parsed.isna().sum())
        naive_count = 0 if series.dt.tz is not None else len(series) - missing
        report = TimestampParseReport(len(series), len(series) - missing, missing, 0, naive_count, 0)
        if naive == "reject" and series.dt.tz is None:
            parsed = pd.Series(pd.NaT, index=series.index, dtype="datetime64[ns, UTC]")
            report = TimestampParseReport(len(series), 0, missing, 0, 0, naive_count)
        return parsed, report

    if pd.api.types.is_numeric_dtype(series) and not pd.api.types.is_bool_dtype(series):
        if not series.isna().all():
            raise TypeError("numeric timestamps are ambiguous; convert them with an explicit unit first")
        series = pd.Series(pd.NA, index=series.index, dtype="string")

    # ISO 8601 text has no letters other than the designators, so upper case is lossless.
    text = series.astype("string").str.strip().str.upper()
    missing_mask = text.isna() | (text == "")
    candidates = text.mask(missing_mask)
    parsed = pd.to_datetime(candidates, format="ISO8601", utc=True, errors="coerce")
    has_offset = candidates.str.contains(_OFFSET, regex=True, na=False)
    naive_mask = parsed.notna() & ~has_offset
    malformed = int((parsed.isna() & ~missing_mask).sum())
    rejected = 0
    if naive == "reject" and naive_mask.any():
        rejected = int(naive_mask.sum())
        parsed = parsed.mask(naive_mask)
    report = TimestampParseReport(
        total=len(series),
        parsed=int(parsed.notna().sum()),
        missing=int(missing_mask.sum()),
        malformed=malformed,
        naive_interpreted_as_utc=0 if naive == "reject" else int(naive_mask.sum()),
        rejected_naive=rejected,
    )
    if report.invalid:
        LOGGER.warning(
            "timestamp parsing: %d of %d values invalid (%d malformed, %d without an offset rejected)",
            report.invalid, report.total, report.malformed, report.rejected_naive,
        )
    return parsed, report
