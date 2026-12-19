"""Regression tests from the adversarial review of M4 and L1: compact checkpoints stay strict
JSON, and a batch without Agent timestamps is stored under its receive day, not the clock day."""

from __future__ import annotations

import json

from catalog.mtconnect_recorder import parsing
from catalog.mtconnect_recorder._resource_pressure_impl import _compact_json
from catalog.mtconnect_recorder.storage import _observation_storage_day


def _strict(data: bytes) -> object:
    def reject(name: str) -> None:
        raise ValueError(f"non-standard JSON constant {name}")

    return json.loads(data, parse_constant=reject)


def test_compact_checkpoint_json_has_no_bare_non_finite_numbers() -> None:
    payload = {"value": float("nan"), "nested": [float("inf"), {"low": float("-inf")}]}
    assert _strict(_compact_json(payload)) == {"value": "NaN", "nested": ["Infinity", {"low": "-Infinity"}]}


def test_batch_without_agent_timestamps_is_stored_under_its_receive_day() -> None:
    doc = (
        '<MTConnectStreams xmlns="urn:mtconnect.org:MTConnectStreams:1.7">'
        '<Header instanceId="3" firstSequence="1" lastSequence="2" nextSequence="3"/>'
        '<Streams><DeviceStream name="m" uuid="m-1"><ComponentStream component="Path" componentId="c">'
        '<Events><Program dataItemId="p" sequence="1">A</Program><Program dataItemId="p" sequence="2">B</Program></Events>'
        "</ComponentStream></DeviceStream></Streams></MTConnectStreams>"
    )
    batch = parsing.parse_streams(doc, source_name="s", probe=None, received_at="2026-03-23T23:59:59.900Z")
    assert all(record["timestamp"] is None for record in batch.observations)
    assert _observation_storage_day(batch) == "2026-03-23"
