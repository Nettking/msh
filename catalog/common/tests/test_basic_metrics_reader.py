"""H5 residual from the third review: the basic-metrics reader counts the rows it skips."""

from __future__ import annotations

import logging
from pathlib import Path

import pytest

from catalog.common import basic_metrics


def test_rows_without_a_usable_timestamp_are_counted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    source = tmp_path / "basic_metrics.csv"
    source.write_text(
        "timestamp,machine,sequence\n"
        "2026-01-01T00:00:00+00:00,m,1\n"
        "not-a-time,m,2\n"
        ",m,3\n"
        "2026-01-01T00:00:03.5+00:00,m,4\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(basic_metrics, "basic_metrics_path", lambda _directory: source)
    caplog.set_level(logging.WARNING)
    rows = list(basic_metrics.iter_basic_metrics_rows(tmp_path))
    assert [sequence for _timestamp, _machine, sequence in rows] == [1, 4]
    assert any("skipped 2 basic-metrics row(s)" in record.getMessage() for record in caplog.records)
