"""Regression tests for M4 and L1: values keep their identity, files stay valid JSON,
and a missing Agent timestamp is never replaced by the receive time."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from catalog.mtconnect_recorder import parsing
from catalog.mtconnect_recorder.bounded_storage import BoundedDurableRecorderStore
from catalog.mtconnect_recorder.storage import DurableRecorderStore


def _doc() -> str:
    def event(item: str, seq: int, value: str, ts: str | None = "2026-12-01T08:00:00Z") -> str:
        stamp = f' timestamp="{ts}"' if ts else ""
        return f'<Program dataItemId="{item}" sequence="{seq}"{stamp}>{value}</Program>'

    def sample(item: str, seq: int, value: str) -> str:
        return f'<Load dataItemId="{item}" sequence="{seq}" timestamp="2026-12-01T08:00:01Z">{value}</Load>'

    events = event("p1", 1, "0012") + event("p2", 2, "1E5") + event("f", 3, "100") + event("p3", 4, "x", ts=None)
    samples = sample("s1", 5, "1.5E-3") + sample("s2", 6, "NaN") + sample("s3", 7, "-INF") + sample("s4", 8, "12.5")
    return (
        '<MTConnectStreams xmlns="urn:mtconnect.org:MTConnectStreams:1.7">'
        '<Header instanceId="3" firstSequence="1" lastSequence="8" nextSequence="9"/>'
        '<Streams><DeviceStream name="m" uuid="m-1"><ComponentStream component="Path" componentId="c">'
        f"<Samples>{samples}</Samples><Events>{events}</Events>"
        "</ComponentStream></DeviceStream></Streams></MTConnectStreams>"
    )


def _batch():
    return parsing.parse_streams(_doc(), source_name="s", probe=None, received_at="2026-12-19T12:00:00Z")


def _values() -> dict[str, tuple[object, object]]:
    return {r["data_item_id"]: (r["native_value"], r["value"]) for r in _batch().observations}


def test_identifiers_with_leading_zeros_or_exponents_keep_their_identity() -> None:
    values = _values()
    assert values["p1"] == ("0012", "0012")
    assert values["p2"] == ("1E5", "1E5")
    assert values["f"] == ("100", 100)


def test_samples_are_numeric_and_non_finite_values_stay_explicit_text() -> None:
    values = _values()
    assert values["s1"] == ("1.5E-3", 0.0015)
    assert values["s4"] == ("12.5", 12.5)
    assert values["s2"] == ("NaN", "NaN")
    assert values["s3"] == ("-INF", "-INF")


def test_missing_agent_timestamp_is_not_replaced_by_receive_time() -> None:
    record = next(r for r in _batch().observations if r["data_item_id"] == "p3")
    assert record["timestamp"] is None
    assert record["timestamp_missing"] is True
    assert record["received_at"] == "2026-12-19T12:00:00Z"


def _strict(line: str) -> dict:
    def reject(constant: str) -> None:
        raise ValueError(f"non-standard JSON constant {constant}")

    return json.loads(line, parse_constant=reject)


@pytest.mark.parametrize("store_type", [DurableRecorderStore, BoundedDurableRecorderStore])
def test_every_written_line_is_strict_json(tmp_path: Path, store_type: type) -> None:
    store = store_type(tmp_path)
    batch = _batch()
    observations = store.store_observation_batch(source_name="s", batch=batch)
    # A float NaN carried over from a checkpoint written before the fix.
    carried = {"m-1": {"Old": float("nan")}}
    wide, _states = store.store_normalized_batch(source_name="s", batch=batch, initial_values=carried)
    for path in (observations, wide):
        for line in path.read_text(encoding="utf-8").splitlines():
            _strict(line)
    assert _strict(wide.read_text(encoding="utf-8").splitlines()[-1])["Old"] == "NaN"


def test_sample_values_with_leading_zeros_are_numbers() -> None:
    doc = (
        _doc()
        .replace(">12.5</Load>", ">0012.500</Load>")
        .replace(">1.5E-3</Load>", ">007</Load>")
        .replace(">NaN</Load>", ">-00.5E1</Load>")
    )
    batch = parsing.parse_streams(doc, source_name="s", probe=None, received_at="2026-12-19T12:00:00Z")
    values = {r["data_item_id"]: (r["native_value"], r["value"]) for r in batch.observations}
    assert values["s4"] == ("0012.500", 12.5)
    assert values["s1"] == ("007", 7)
    assert values["s2"] == ("-00.5E1", -5.0)
    assert values["p1"] == ("0012", "0012")
