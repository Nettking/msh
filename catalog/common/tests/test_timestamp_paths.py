"""H5: no timestamp parsing path loses a row silently.

Each path receives what a recorder really produces - whole and fractional seconds in
any order - plus one malformed and one missing value. Every valid row must survive, and
every unusable one must be recorded: counted by reason, its original value kept in
``attrs["timestamp_anomalies"]``, and named in the log with the caller's context.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from pathlib import Path

import pandas as pd
import pytest

from catalog.common.timestamps import (
    ANOMALY_SAMPLE_SIZE,
    coerce_timestamp_column,
    parse_timestamp_series,
)

VALID = ["2026-01-01T00:00:00.5Z", "2026-01-01T00:00:01Z", "2026-01-01T00:00:02.25Z"]
VALUES = [VALID[0], "not-a-time", VALID[1], None, VALID[2]]


def _logged(caplog: pytest.LogCaptureFixture, context: str) -> list[logging.LogRecord]:
    return [record for record in caplog.records if context in record.getMessage()]


def test_series_records_every_reason_with_its_original_value(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO)
    parsed = parse_timestamp_series(pd.Series(VALUES, index=[10, 11, 12, 13, 14]), context="unit test")
    assert parsed.notna().tolist() == [True, False, True, False, True]
    assert parsed.attrs["timestamp_parse"]["by_reason"] == {"malformed": 1, "missing": 1}
    assert [
        (item["row"], item["original"], item["reason"]) for item in parsed.attrs["timestamp_anomalies"]["sample"]
    ] == [(11, "not-a-time", "malformed"), (13, None, "missing")]
    (record,) = _logged(caplog, "unit test")
    assert record.levelno == logging.WARNING
    assert "not-a-time" not in record.getMessage(), "original values are never logged"


def test_missing_values_alone_are_logged_as_information(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO)
    parse_timestamp_series([VALID[0], None], context="sparse")
    (record,) = _logged(caplog, "sparse")
    assert record.levelno == logging.INFO


def test_numbers_and_rejected_naive_values_are_recorded_not_raised() -> None:
    numeric = parse_timestamp_series(pd.Series([1.7e9, None]), context="numbers")
    assert numeric.attrs["timestamp_parse"]["by_reason"] == {"numeric": 1, "missing": 1}
    naive = parse_timestamp_series(["2026-01-01T00:00:00"], context="naive", naive="reject")
    assert naive.attrs["timestamp_parse"]["by_reason"] == {"naive-rejected": 1}


def test_the_anomaly_sample_is_bounded() -> None:
    anomalies = parse_timestamp_series(["x"] * (ANOMALY_SAMPLE_SIZE + 5), context="bounded").attrs[
        "timestamp_anomalies"
    ]
    assert (anomalies["total"], len(anomalies["sample"]), anomalies["truncated"]) == (
        ANOMALY_SAMPLE_SIZE + 5,
        ANOMALY_SAMPLE_SIZE,
        True,
    )


@pytest.mark.parametrize("drop", [True, False])
def test_a_column_keeps_valid_rows_and_accounts_for_the_rest(drop: bool) -> None:
    frame = pd.DataFrame({"timestamp": VALUES, "value": range(5)}, index=[7, 7, 8, 9, 9])
    original = frame["timestamp"].copy()
    result = coerce_timestamp_column(frame, context="frame", drop=drop)
    assert result.attrs["timestamp_parse"]["dropped_rows"] == (2 if drop else 0)
    assert len(result) == (3 if drop else 5)
    assert int(result["timestamp"].notna().sum()) == 3
    assert result.attrs["timestamp_anomalies"]["total"] == 2
    assert frame["timestamp"].equals(original), "the caller's frame keeps its original values"


def _frame(**columns: object) -> pd.DataFrame:
    return pd.DataFrame({"timestamp": VALUES, **columns})


def _prepare() -> int:
    from catalog.common.telemetry_prep import prepare_timestamp_column

    result = prepare_timestamp_column(_frame(value=range(5)), time_col="timestamp")
    assert {item["original"] for item in result.attrs["timestamp_anomalies"]["sample"]} == {"not-a-time", None}
    return len(result)


def _timeline() -> int:
    from catalog.common.timeline_exports import _ensure_timeline_columns

    return len(_ensure_timeline_columns(_frame(machine_id=["m"] * 5)))


def _trend() -> int:
    from catalog.flask_app.services.chart_service import machine_day_trend

    trend = machine_day_trend(_frame(machine_id=["m"] * 5))
    return sum(sum(series["data"]) for series in trend["series"])


def _live() -> int:
    from catalog.flask_app.services.live_service import _prepare_machine_frame

    return len(_prepare_machine_frame([{"timestamp": value, "machine_id": "m"} for value in VALUES], machine_name="M1"))


def _playback() -> int:
    from catalog.flask_app.services.playback_service import prepare_playback_frame

    return len(prepare_playback_frame(_frame(machine_id=["m"] * 5, state=["running"] * 5)))


def _serialised() -> int:
    from catalog.flask_app.routes import _serialize_playback_timestamp

    return int(_serialize_playback_timestamp(pd.Series(VALUES)).notna().sum())


def _telemetry_cache() -> int:
    from catalog.common.telemetry_cache import _coerce_telemetry_frame

    return int(_coerce_telemetry_frame(_frame())["timestamp"].notna().sum())


def _audit() -> int:
    from catalog.data_analysis.data_analysis import dataset_audit

    result = dataset_audit(_frame(machine_id=["m"] * 5))
    assert result["timestamp_ok"] is False or not bool(result["timestamp_ok"])
    return 3


def _overview() -> int:
    from catalog.flask_app.services.overview_service import _latest_known_timestamp

    latest = _latest_known_timestamp([{"timestamp_max": value} for value in VALUES if value])
    assert latest == pd.Timestamp(VALID[2]).isoformat()
    return 3


PATHS: dict[str, tuple[Callable[[], int], str]] = {
    "prepare_timestamp_column": (_prepare, "'timestamp' column"),
    "timeline export": (_timeline, "timeline export"),
    "machine/day trend": (_trend, "machine/day trend"),
    "live view": (_live, "live view M1"),
    "playback frame": (_playback, "playback frame"),
    "playback serialisation": (_serialised, "playback serialisation"),
    "telemetry cache": (_telemetry_cache, "telemetry cache"),
    "dataset audit": (_audit, "dataset audit"),
    "overview": (_overview, "overview latest timestamp"),
}


@pytest.mark.parametrize("name", list(PATHS))
def test_every_path_keeps_valid_rows_and_names_the_rest(caplog: pytest.LogCaptureFixture, name: str) -> None:
    caplog.set_level(logging.INFO)
    call, context = PATHS[name]
    assert call() == 3
    assert _logged(caplog, context), f"{name} must record the values it could not use"


def test_interventions_reader_keeps_valid_rows_and_names_the_rest(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    from catalog.interventions.interventions import read_jsonl_selected

    path = tmp_path / "rows.jsonl"
    path.write_text("".join(json.dumps({"timestamp": v, "sequence": i}) + "\n" for i, v in enumerate(VALUES)), encoding="utf-8")
    caplog.set_level(logging.INFO)
    frame = read_jsonl_selected(path, ["timestamp", "sequence"])
    assert int(frame["timestamp"].notna().sum()) == 3 and len(frame) == 5
    assert _logged(caplog, "interventions")


def test_record_iterator_counts_skipped_records(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    from catalog.common.data_loading import iter_records_with_parsed_timestamps

    (tmp_path / "a.jsonl").write_text("".join(json.dumps({"timestamp": v}) + "\n" for v in VALUES), encoding="utf-8")
    caplog.set_level(logging.INFO)
    kept = list(iter_records_with_parsed_timestamps(tmp_path, allow_z_suffix=True))
    assert len(kept) == 3
    assert [r for r in caplog.records if "skipped 2 record(s)" in r.getMessage() and r.levelno == logging.WARNING]


def test_iso_timestamps_accept_lower_case_designators() -> None:
    from catalog.common.time_utils import parse_iso_timestamp

    assert parse_iso_timestamp("2026-01-01t00:00:00.5z", allow_z_suffix=True) == pd.Timestamp(VALID[0]).to_pydatetime()
