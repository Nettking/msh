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
* No row is lost silently. :func:`parse_timestamp_series` and
  :func:`coerce_timestamp_column` record every missing or invalid value: counts per
  reason in ``attrs["timestamp_parse"]``, the index label, original value and reason of
  the first :data:`ANOMALY_SAMPLE_SIZE` of them in ``attrs["timestamp_anomalies"]``, and
  one log line naming the caller and the counts. Original values are never logged.
"""

from __future__ import annotations

import logging
from dataclasses import asdict, dataclass
from typing import Any, Literal

import numpy as np
import pandas as pd

LOGGER = logging.getLogger(__name__)
NaivePolicy = Literal["utc", "reject"]
#: An offset counts only after a time of day, so the day in a date-only value is not one.
#: How many invalid values keep their original text in ``attrs["timestamp_anomalies"]``.
ANOMALY_SAMPLE_SIZE = 20
MISSING = "missing"
MALFORMED = "malformed"
NAIVE_REJECTED = "naive-rejected"
NUMERIC = "numeric"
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


def _classify(
    series: pd.Series, naive: NaivePolicy
) -> tuple[pd.Series, np.ndarray, TimestampParseReport]:
    """Parse ``series``; return the values, one reason per value (None when valid), and counts."""
    if naive not in ("utc", "reject"):
        raise ValueError(f"unsupported naive-timestamp policy: {naive!r}")
    reasons = np.full(len(series), None, dtype=object)

    if pd.api.types.is_datetime64_any_dtype(series):
        parsed = series.dt.tz_localize("UTC") if series.dt.tz is None else series.dt.tz_convert("UTC")
        missing = parsed.isna().to_numpy()
        reasons[missing] = MISSING
        naive_count = 0 if series.dt.tz is not None else int((~missing).sum())
        if naive == "reject" and series.dt.tz is None:
            reasons[~missing] = NAIVE_REJECTED
            parsed = pd.Series(pd.NaT, index=series.index, dtype="datetime64[ns, UTC]")
            return parsed, reasons, TimestampParseReport(len(series), 0, int(missing.sum()), 0, 0, naive_count)
        report = TimestampParseReport(len(series), len(series) - int(missing.sum()), int(missing.sum()), 0, naive_count, 0)
        return parsed, reasons, report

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
    malformed_mask = parsed.isna() & ~missing_mask
    reasons[missing_mask.to_numpy()] = MISSING
    reasons[malformed_mask.to_numpy()] = MALFORMED
    rejected = 0
    if naive == "reject" and naive_mask.any():
        rejected = int(naive_mask.sum())
        reasons[naive_mask.to_numpy()] = NAIVE_REJECTED
        parsed = parsed.mask(naive_mask)
    report = TimestampParseReport(
        total=len(series),
        parsed=int(parsed.notna().sum()),
        missing=int(missing_mask.sum()),
        malformed=int(malformed_mask.sum()),
        naive_interpreted_as_utc=0 if naive == "reject" else int(naive_mask.sum()),
        rejected_naive=rejected,
    )
    return parsed, reasons, report


def _as_series(values: pd.Series | list | tuple) -> pd.Series:
    return values if isinstance(values, pd.Series) else pd.Series(list(values), dtype="object")


def parse_timestamps(
    values: pd.Series | list | tuple,
    *,
    naive: NaivePolicy = "utc",
) -> tuple[pd.Series, TimestampParseReport]:
    """Parse ``values`` into a timezone-aware UTC series and report what happened."""
    parsed, _reasons, report = _classify(_as_series(values), naive)
    if report.invalid:
        LOGGER.warning(
            "timestamp parsing: %d of %d values invalid (%d malformed, %d without an offset rejected)",
            report.invalid, report.total, report.malformed, report.rejected_naive,
        )
    return parsed, report


def _original_text(value: Any) -> str | None:
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    return str(value)


def _log_unusable(context: str, summary: dict[str, Any], *, dropped: int | None) -> None:
    by_reason = summary["by_reason"]
    if not by_reason:
        return
    level = logging.INFO if set(by_reason) == {MISSING} else logging.WARNING
    reasons = ", ".join(f"{reason} {count}" for reason, count in sorted(by_reason.items()))
    unusable = sum(by_reason.values())
    if dropped is None:
        LOGGER.log(level, "%s: %d of %d timestamps not usable (%s)", context, unusable, summary["total"], reasons)
    elif dropped:
        LOGGER.log(
            level, "%s: dropped %d of %d rows whose timestamp is not usable (%s)",
            context, dropped, summary["total"], reasons,
        )
    else:
        LOGGER.log(
            level, "%s: kept %d of %d rows with an unusable timestamp as NaT (%s)",
            context, unusable, summary["total"], reasons,
        )


def parse_timestamp_series(
    values: pd.Series | list | tuple,
    *,
    context: str,
    naive: NaivePolicy = "utc",
) -> pd.Series:
    """Parse telemetry timestamps for ``context`` without losing any value silently (H5).

    The policy is that of :func:`parse_timestamps`, except that numbers are recorded as
    invalid (reason ``numeric``) instead of raising, because a caller that receives
    them has no unit to apply. Missing and invalid values become ``NaT``; the result's
    ``attrs`` record them (see the module docstring) and one log line names ``context``
    and the counts: a warning for invalid values, information for missing ones only.
    """
    parsed = _parse_recorded(_as_series(values), context=context, naive=naive)
    _log_unusable(context, parsed.attrs["timestamp_parse"], dropped=None)
    return parsed


def _parse_recorded(series: pd.Series, *, context: str, naive: NaivePolicy) -> pd.Series:
    if (
        pd.api.types.is_numeric_dtype(series)
        and not pd.api.types.is_bool_dtype(series)
        and not series.isna().all()
    ):
        missing = series.isna().to_numpy()
        reasons = np.where(missing, MISSING, NUMERIC).astype(object)
        parsed = pd.Series(pd.NaT, index=series.index, dtype="datetime64[ns, UTC]")
        report = TimestampParseReport(len(series), 0, int(missing.sum()), int((~missing).sum()), 0, 0)
    else:
        parsed, reasons, report = _classify(series, naive)

    invalid = np.array([reason is not None for reason in reasons], dtype=bool)
    by_reason: dict[str, int] = {}
    for reason in reasons[invalid]:
        by_reason[reason] = by_reason.get(reason, 0) + 1
    positions = np.flatnonzero(invalid)[:ANOMALY_SAMPLE_SIZE]
    originals = series.to_numpy()
    sample = [
        {"row": series.index[i], "original": _original_text(originals[i]), "reason": reasons[i]}
        for i in positions
    ]
    parsed = parsed.copy()
    parsed.attrs = {
        "timestamp_parse": {**report.as_dict(), "by_reason": by_reason, "context": context},
        "timestamp_anomalies": {
            "total": int(invalid.sum()),
            "sample": sample,
            "truncated": int(invalid.sum()) > ANOMALY_SAMPLE_SIZE,
        },
    }
    return parsed


def coerce_timestamp_column(
    frame: pd.DataFrame,
    column: str = "timestamp",
    *,
    context: str,
    drop: bool = True,
    naive: NaivePolicy = "utc",
) -> pd.DataFrame:
    """Return a copy of ``frame`` with ``column`` parsed by :func:`parse_timestamp_series`.

    Rows whose timestamp is missing or invalid are removed when ``drop`` is true and
    kept as ``NaT`` otherwise. Either way the result's ``attrs["timestamp_parse"]``
    (with ``dropped_rows``) and ``attrs["timestamp_anomalies"]`` record them, so no row
    disappears without a trace. An absent column counts as all missing.
    """
    result = frame.copy()
    source = result[column] if column in result.columns else pd.Series(pd.NA, index=result.index, dtype="object")
    parsed = _parse_recorded(source, context=context, naive=naive)
    summary = dict(parsed.attrs["timestamp_parse"], dropped_rows=0)
    anomalies = parsed.attrs["timestamp_anomalies"]
    result[column] = parsed.array
    if drop:
        keep = parsed.notna().to_numpy()
        summary["dropped_rows"] = int((~keep).sum())
        result = result.loc[keep]
    _log_unusable(context, summary, dropped=summary["dropped_rows"] if drop else 0)
    result.attrs["timestamp_parse"] = summary
    result.attrs["timestamp_anomalies"] = anomalies
    return result
