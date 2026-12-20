"""H5 regression tests for the call sites found in the adversarial review.

cppagent strips trailing zeros, so one stream mixes whole and fractional seconds. A parse
that infers its format from the first value turns the others into ``NaT``.
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from catalog.common.intervention_strategy_runner import run_intervention_strategies
from catalog.flask_app.services.overview_service import _latest_known_timestamp

MIXED = ["2026-01-01T00:00:00Z", "2026-01-01T00:00:10.5Z", "2026-01-01T00:00:20.25Z", "2026-01-01T00:00:30Z"]


def test_latest_known_timestamp_considers_every_precision() -> None:
    artifacts = [{"timestamp_max": value} for value in MIXED[:3]]
    assert _latest_known_timestamp(artifacts) == pd.Timestamp("2026-01-01T00:00:20.25Z").isoformat()


def test_strategy_runner_keeps_rows_with_fractional_seconds(tmp_path: Path) -> None:
    labels = tmp_path / "labels.yaml"
    labels.write_text(
        "labels:\n  tool_change:\n    description: Tool changed.\n  unknown:\n    description: Needs review.\n",
        encoding="utf-8",
    )
    strategies = tmp_path / "strategies.yaml"
    strategies.write_text(
        "strategies:\n  - id: tool_number_change\n    enabled: true\n    type: value_change\n"
        "    suggested_label: tool_change\n    signal: Tool_number\n    window_seconds: 30\n"
        "    description: Tool number change.\n",
        encoding="utf-8",
    )
    telemetry = pd.DataFrame({"timestamp": MIXED, "machine_id": ["M1"] * 4, "Tool_number": [1, 2, 3, 4]})
    candidates = run_intervention_strategies(telemetry, strategies_path=strategies, labels_path=labels)
    assert len(candidates) == 3
