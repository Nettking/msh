"""Regression test for H3: the mirror's wide view does not carry values across a gap."""

from __future__ import annotations

import json
from pathlib import Path

from catalog.federation.telemetry_mirror import FederatedTelemetryMirror

from .test_telemetry_mirror import _content, _reference


def _rows(root: Path) -> dict[int, dict]:
    rows = [json.loads(line) for path in sorted(root.rglob("*.jsonl")) for line in path.read_text().splitlines() if line.strip()]
    return {row["sequence"]: row for row in rows}


def _feed_override(content: dict, index: int, value: int) -> None:
    content["observations"][index].update(
        {"name": "Fovr", "data_item_id": "fovr", "value": value, "native_value": str(value), "category": "EVENT"}
    )


def test_values_are_not_carried_across_a_sequence_gap(tmp_path: Path) -> None:
    mirror = FederatedTelemetryMirror(tmp_path / "shared")
    first = _content(1, 2, 3, raw_digest="a" * 64)
    _feed_override(first, 1, 100)
    mirror.ingest(_reference(first), first)
    after_gap = _content(10, 11, 12, raw_digest="b" * 64)  # sequences 4-9 were lost
    mirror.ingest(_reference(after_gap), after_gap)

    rows = _rows(tmp_path / "shared")
    assert rows[3]["Fovr"] == 100
    assert all("Fovr" not in rows[sequence] for sequence in (10, 11, 12))


def test_contiguous_batches_still_carry_state(tmp_path: Path) -> None:
    mirror = FederatedTelemetryMirror(tmp_path / "shared")
    first = _content(1, 2, 3, raw_digest="a" * 64)
    _feed_override(first, 1, 100)
    mirror.ingest(_reference(first), first)
    second = _content(4, 5, 6, raw_digest="b" * 64)
    mirror.ingest(_reference(second), second)

    rows = _rows(tmp_path / "shared")
    assert [rows[sequence]["Fovr"] for sequence in (4, 5, 6)] == [100, 100, 100]
