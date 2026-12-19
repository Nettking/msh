"""Shared lightweight DataFrame preparation helpers for telemetry scripts.

This module centralizes low-level, repeated preprocessing steps that are common
across exploratory telemetry analyses, such as normalizing ``UNAVAILABLE``
markers, coercing columns to numeric, and preparing sortable timestamp columns.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence

import numpy as np
import pandas as pd

from catalog.common.timestamps import NaivePolicy, parse_timestamps

LOGGER = logging.getLogger(__name__)


def replace_unavailable(series: pd.Series) -> pd.Series:
    """Replace string sentinel ``"UNAVAILABLE"`` values with ``NaN``.

    Replacement is applied only for object- or string-like series.
    """
    if series.dtype == object or str(series.dtype).startswith("string"):
        return series.replace("UNAVAILABLE", np.nan)
    return series


def to_numeric(series: pd.Series) -> pd.Series:
    """Coerce a telemetry series to numeric after UNAVAILABLE normalization."""
    return pd.to_numeric(replace_unavailable(series), errors="coerce")


def prepare_timestamp_column(
    df: pd.DataFrame,
    *,
    time_col: str = "timestamp",
    drop_invalid: bool = True,
    sort: bool = True,
    reset_index: bool = False,
    naive: NaivePolicy = "utc",
) -> pd.DataFrame:
    """Parse one timestamp column and optionally drop invalid rows and sort.

    Returns a copy with ``time_col`` as timezone-aware UTC, parsed by
    :func:`catalog.common.timestamps.parse_timestamps`: every value is parsed on its
    own, so mixed precision and row order cannot cause valid rows to be lost. The
    parse report, including the number of rows dropped, is stored in
    ``result.attrs["timestamp_parse"]``, and dropped rows are logged.
    """
    prepared = df.copy()
    parsed, report = parse_timestamps(prepared[time_col], naive=naive)
    prepared[time_col] = parsed
    summary = report.as_dict()
    summary["dropped_rows"] = 0

    if drop_invalid:
        keep = prepared[time_col].notna()
        summary["dropped_rows"] = int((~keep).sum())
        prepared = prepared[keep].copy()
        if summary["dropped_rows"]:
            LOGGER.warning(
                "dropped %d of %d rows without a valid %r timestamp",
                summary["dropped_rows"], report.total, time_col,
            )

    if sort:
        prepared = prepared.sort_values(time_col, kind="stable")

    if reset_index:
        prepared = prepared.reset_index(drop=True)

    prepared.attrs["timestamp_parse"] = summary
    return prepared


def find_machine_column(
    df: pd.DataFrame,
    candidates: Sequence[str],
) -> str | None:
    """Return the first present machine-identifying column from candidates."""
    for col in candidates:
        if col in df.columns:
            return col
    return None


def add_machine_id_column(
    df: pd.DataFrame,
    *,
    source_col: str,
    target_col: str = "machine_id",
) -> pd.DataFrame:
    """Add a normalized machine-id column from a source machine column."""
    prepared = df.copy()
    prepared[target_col] = prepared[source_col].astype(str)
    return prepared


def add_date_column(
    df: pd.DataFrame,
    *,
    time_col: str = "timestamp",
    target_col: str = "date",
) -> pd.DataFrame:
    """Add a calendar-date column derived from a datetime timestamp column."""
    prepared = df.copy()
    prepared[target_col] = prepared[time_col].dt.date
    return prepared


def prepare_machine_telemetry_dataframe(
    df: pd.DataFrame,
    *,
    source_name: str,
    time_col: str = "timestamp",
    machine_candidates: Sequence[str] = ("machine", "machine_id", "resource"),
    numeric_cols: Sequence[str] = (),
    context_cols: Sequence[str] = (),
    target_machine_col: str = "machine_id",
    source_col_name: str = "source_file",
    date_col: str = "date",
) -> pd.DataFrame | None:
    """Prepare a telemetry dataframe for machine-oriented analysis scripts.

    This helper centralizes common preparation steps reused by multiple
    exploratory scripts: timestamp parsing, machine-id normalization, numeric
    coercion, context cleanup, source tracking, and day extraction.
    """
    prepared = df.copy()

    if time_col not in prepared.columns:
        return None

    prepared = prepare_timestamp_column(prepared, time_col=time_col, drop_invalid=True, sort=False)
    if prepared.empty:
        return None

    machine_col = find_machine_column(prepared, machine_candidates)
    if machine_col is None:
        prepared["machine_fallback"] = source_name
        machine_col = "machine_fallback"

    for col in numeric_cols:
        if col in prepared.columns:
            prepared[col] = to_numeric(prepared[col])

    for col in context_cols:
        if col in prepared.columns:
            prepared[col] = replace_unavailable(prepared[col]).astype("string")

    prepared = add_machine_id_column(prepared, source_col=machine_col, target_col=target_machine_col)
    prepared[source_col_name] = source_name
    prepared = add_date_column(prepared, time_col=time_col, target_col=date_col)

    return prepared
