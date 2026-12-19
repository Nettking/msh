"""Regression tests for M3: signal columns never overwrite row fields or merge data items."""

from __future__ import annotations

import json
from pathlib import Path

from catalog.federation import telemetry_mirror
from catalog.mtconnect_recorder import parse_probe, parse_streams
from catalog.mtconnect_recorder.storage import DurableRecorderStore

PROBE = (
    '<MTConnectDevices xmlns="urn:mtconnect.org:MTConnectDevices:2.0"><Header instanceId="1"/>'
    '<Devices><Device id="d" name="Lathe" uuid="U1"><Components>'
    '<Path id="p1" name="path1"><DataItems>'
    '<DataItem id="p1exec" name="execution" category="EVENT" type="EXECUTION"/>'
    '<DataItem id="fovr" name="Fovr" category="EVENT" type="PATH_FEEDRATE_OVERRIDE"/>'
    '<DataItem id="ts" name="timestamp" category="EVENT" type="BLOCK"/></DataItems></Path>'
    '<Path id="p2" name="path2"><DataItems>'
    '<DataItem id="p2exec" name="execution" category="EVENT" type="EXECUTION"/>'
    '<DataItem id="srpm" name="Srpm" category="SAMPLE" type="ROTARY_VELOCITY"/>'
    '<DataItem id="sload" name="Sload" category="SAMPLE" type="LOAD"/></DataItems></Path>'
    "</Components></Device></Devices></MTConnectDevices>"
)


def _event(component: str, kind: str, item: str, name: str, seq: int, value: str) -> str:
    return (
        f'<ComponentStream component="Path" componentId="{component}"><Events>'
        f'<{kind} dataItemId="{item}" name="{name}" sequence="{seq}" timestamp="2026-12-01T08:00:0{seq}Z">{value}</{kind}>'
        "</Events></ComponentStream>"
    )


def _sample(item: str, name: str, seq: int, value: str) -> str:
    return (
        '<ComponentStream component="Path" componentId="p2"><Samples>'
        f'<Load dataItemId="{item}" name="{name}" sequence="{seq}" timestamp="2026-12-01T08:00:0{seq}Z">{value}</Load>'
        "</Samples></ComponentStream>"
    )


STREAM = (
    '<MTConnectStreams xmlns="urn:mtconnect.org:MTConnectStreams:2.0">'
    '<Header instanceId="1" firstSequence="1" lastSequence="7" nextSequence="8"/>'
    '<Streams><DeviceStream name="Lathe" uuid="U1">'
    + _event("p1", "Execution", "p1exec", "execution", 1, "ACTIVE")
    + _event("p2", "Execution", "p2exec", "execution", 2, "STOPPED")
    + _event("p1", "Block", "ts", "timestamp", 3, "N100 G01 X5")
    + _event("p1", "PathFeedrateOverride", "fovr", "Fovr", 4, "100")
    + _sample("srpm", "Srpm", 5, "1200")
    + _sample("sload", "Sload", 6, "12.5")
    + _event("p1", "Execution", "p1exec", "execution", 7, "READY")
    + "</DeviceStream></Streams></MTConnectStreams>"
)


def _rows(tmp_path: Path) -> list[dict]:
    batch = parse_streams(STREAM, source_name="lathe", probe=parse_probe(PROBE))
    path, _ = DurableRecorderStore(tmp_path).store_normalized_batch(source_name="lathe", batch=batch, initial_values={})
    return [json.loads(line) for line in Path(path).read_text(encoding="utf-8").splitlines()]


def test_a_data_item_named_timestamp_cannot_overwrite_the_row_timestamp(tmp_path: Path) -> None:
    rows = _rows(tmp_path)
    assert [row["timestamp"] for row in rows] == [f"2026-12-01T08:00:0{s}Z" for s in range(1, 8)]
    assert rows[-1]["__fcp_signal__timestamp"] == "N100 G01 X5"


def test_same_named_items_of_different_components_stay_separate_columns(tmp_path: Path) -> None:
    last = _rows(tmp_path)[-1]
    assert last["execution[p1exec]"] == "READY"
    assert last["execution[p2exec]"] == "STOPPED"
    assert "execution" not in last


def test_unique_names_such_as_fovr_srpm_and_sload_keep_their_columns(tmp_path: Path) -> None:
    last = _rows(tmp_path)[-1]
    assert (last["Fovr"], last["Srpm"], last["Sload"]) == (100, 1200, 12.5)


def test_the_mirror_uses_the_recorder_signal_identity() -> None:
    assert telemetry_mirror._signal_key({"signal_key": "execution[p2exec]", "name": "execution"}) == "execution[p2exec]"
    assert telemetry_mirror._signal_key({"name": "timestamp"}) == "__fcp_signal__timestamp"
