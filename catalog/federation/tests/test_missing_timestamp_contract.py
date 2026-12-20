"""Regression test for the L1 follow-up: a flagged missing timestamp is a valid observation."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from catalog.federation.errors import FederationValidationError
from catalog.federation.telemetry_mirror import FederatedTelemetryMirror

from .test_telemetry_mirror import _content, _reference


def _without_timestamp(*, flagged: bool) -> dict:
    content = _content(1, 2, 3, raw_digest="a" * 64)
    content["observations"][1]["timestamp"] = None
    if flagged:
        content["observations"][1]["timestamp_missing"] = True
    return content


def test_flagged_missing_timestamp_is_accepted_and_mirrored(tmp_path: Path) -> None:
    content = _without_timestamp(flagged=True)
    mirror = FederatedTelemetryMirror(tmp_path / "shared")  # ingest validates the payload
    mirror.ingest(_reference(content), content)
    rows = {
        row["sequence"]: row
        for path in (tmp_path / "shared").rglob("*.jsonl")
        for row in map(json.loads, path.read_text().splitlines())
    }
    assert rows[2]["timestamp"] is None


def test_unflagged_missing_timestamp_is_still_rejected(tmp_path: Path) -> None:
    content = _without_timestamp(flagged=False)
    with pytest.raises(FederationValidationError):
        FederatedTelemetryMirror(tmp_path / "shared").ingest(_reference(content), content)
