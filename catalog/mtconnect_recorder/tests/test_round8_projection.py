"""PJ1: distinguish absent, unreadable and original times across representations."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from catalog.federation.recorder_publication import RecorderArchiveReconciler
from catalog.mtconnect_recorder.canonical.observation import (
    CanonicalObservation,
    CanonicalObservationError,
    source_key,
)
from catalog.mtconnect_recorder.canonical.projection import (
    CanonicalObservationProjection,
)
from catalog.mtconnect_recorder.canonical.store import CanonicalObservationStore
from catalog.mtconnect_recorder.parsing import parse_streams
from catalog.mtconnect_recorder.storage import DurableRecorderStore

RECEIVED = "2026-01-02T09:15:00.000000Z"
OBSERVED = "2026-01-01T08:10:00.000000Z"


def _batch(*attributes: str):
    events = "".join(
        f'<Program dataItemId="p" sequence="{i}" {attribute}>V{i}</Program>'
        for i, attribute in enumerate(attributes, 1)
    )
    xml = (
        '<MTConnectStreams><Header instanceId="7" firstSequence="1" '
        f'lastSequence="{len(attributes)}" nextSequence="{len(attributes) + 1}"/>'
        '<Streams><DeviceStream name="synthetic" uuid="fixture">'
        '<ComponentStream component="Path" componentId="c">'
        f"<Events>{events}</Events></ComponentStream></DeviceStream></Streams></MTConnectStreams>"
    )
    return xml, parse_streams(xml, source_name="synth", probe=None, received_at=RECEIVED)


@pytest.mark.parametrize(
    "attribute,original,invalid,wire_invalid",
    [
        ("", None, None, None),
        ('timestamp=""', None, None, None),
        ('timestamp="   "', "   ", "   ", "   "),
        ('timestamp="&#9;"', "\t", "\t", r"\t"),
        ('timestamp="bad"', "bad", "bad", "bad"),
    ],
)
def test_timestamp_fallback_preserves_invalid_input_and_valid_neighbor(
    tmp_path: Path, attribute: str, original: str | None, invalid: str | None, wire_invalid: str | None
) -> None:
    xml, batch = _batch(attribute, 'timestamp="2026-01-01T09:10:00+01:00"')
    store = DurableRecorderStore(tmp_path / "synthetic")
    stored = store.store_batch(source_name="synth", requested_from=1, xml_text=xml, batch=batch)
    detailed = json.loads(stored.observation_path.read_text(encoding="utf-8").splitlines()[0])
    assert detailed["timestamp"] == original
    assert detailed.get("timestamp_missing", False) is (original is None)
    assert detailed["received_at"] == RECEIVED

    sent, neighbor = RecorderArchiveReconciler._read_observations(stored.observation_path)
    assert sent["timestamp"] is None and sent["timestamp_missing"] is True
    assert ("timestamp_invalid" in sent) is (wire_invalid is not None)
    assert sent.get("timestamp_invalid") == wire_invalid
    assert neighbor["timestamp"] == "2026-01-01T09:10:00+01:00"

    db = CanonicalObservationStore(tmp_path / "projection.sqlite3")
    projection = CanonicalObservationProjection(store=store, database=db)
    report = projection.project_instance(source_name="synth", agent_instance_id=7)
    assert (report.projected_batches, report.rejected_batches) == (1, 0)
    rows = db.observations_for_agent_instance(source_key=source_key("synth"), agent_instance_id=7)
    first, second = sorted(rows, key=lambda row: row.sequence)
    assert (first.timestamp_source, first.observed_at, first.native_value) == ("batch", RECEIVED, "V1")
    assert ("timestamp_invalid" in first.attributes) is (invalid is not None)
    assert first.attributes.get("timestamp_invalid") == invalid
    assert (second.timestamp_source, second.observed_at) == ("observation", OBSERVED)
    assert "timestamp_invalid" not in second.attributes
    assert projection.project_instance(source_name="synth", agent_instance_id=7).already_projected_batches == 1


def test_whitespace_requires_a_recorded_fallback() -> None:
    _, batch = _batch('timestamp="   "')
    with pytest.raises(CanonicalObservationError, match="batch supplies none"):
        CanonicalObservation.from_recorder_record(
            batch.observations[0],
            source_name="synth",
            agent_instance_id=7,
            raw_batch_sha256="a" * 64,
            fallback_timestamp=None,
        )
