"""Regression tests for the defects found in the fifth independent review (recorder).

N1 - a plain-text batch with whitespace before a byte-order mark was stored with a
     decoded-text digest taken over one normalisation pass and replayed over two, so
     reading the batch back and projecting it failed.
N2 - received text whose class was loaded through the other package name of the recorder
     ("mtconnect_recorder" or "catalog.mtconnect_recorder") was named by its text
     re-encoded as UTF-8 instead of by its received bytes.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from catalog.mtconnect_recorder.archive_identity import (
    archive_digest,
    archive_payload,
    decoded_text_digest,
)
from catalog.mtconnect_recorder.canonical.projection import (
    CanonicalObservationProjection,
)
from catalog.mtconnect_recorder.canonical.store import CanonicalObservationStore
from catalog.mtconnect_recorder.parsing import parse_probe, parse_streams
from catalog.mtconnect_recorder.storage import DurableRecorderStore
from catalog.mtconnect_recorder.xml_text import decode_xml_payload

PROBE = (
    '<MTConnectDevices xmlns="urn:mtconnect.org:MTConnectDevices:1.3"><Header instanceId="7"/>'
    '<Devices><Device id="d" name="M"><DataItems>'
    '<DataItem id="x" name="Xabs" category="SAMPLE" type="POSITION"/>'
    '<DataItem id="p" name="program" category="EVENT" type="PROGRAM"/>'
    "</DataItems></Device></Devices></MTConnectDevices>"
)
BODY = (
    '<MTConnectStreams xmlns="urn:mtconnect.org:MTConnectStreams:1.7">'
    '<Header instanceId="7" firstSequence="1" lastSequence="2" nextSequence="3"/>'
    '<Streams><DeviceStream name="M"><ComponentStream>'
    '<Samples><Position dataItemId="x" sequence="1" timestamp="2026-07-28T00:00:00Z">1</Position></Samples>'
    '<Events><Program dataItemId="p" sequence="2" timestamp="2026-07-28T00:00:01Z">\u00d8 bl\u00e5</Program></Events>'
    "</ComponentStream></DeviceStream></Streams></MTConnectStreams>"
)
LATIN1 = '<?xml version="1.0" encoding="ISO-8859-1"?>' + BODY


@pytest.fixture(autouse=True)
def _independent_of_host_free_space(monkeypatch: pytest.MonkeyPatch) -> None:
    """These tests exercise archive identity, not the host's free disk (M8)."""
    from catalog.federation import process_resource_admission
    from catalog.federation.host_resources import PressureThresholds

    monkeypatch.setenv("FCP_FREE_SPACE_CRITICAL_GIB", "1")
    monkeypatch.setenv("FCP_FREE_SPACE_PRESSURE_GIB", "2")
    monkeypatch.setenv("FCP_FREE_SPACE_WARNING_GIB", "3")
    monkeypatch.setattr(
        process_resource_admission.PROCESS_RESOURCE_ADMISSION,
        "thresholds",
        PressureThresholds.from_environment(),
    )


# ---------------------------------------------------------------- N1

#: Prefixes whose batches failed to read back and to project before N1 (the first two) or
#: that work either way (the third). A byte-order mark left after one normalisation pass
#: is harmless: the XML parser accepts one leading U+FEFF. Capture refuses only text the
#: parser cannot read after that pass, such as a byte-order mark and whitespace before an
#: XML declaration; that is refused on every poll, on every version (a known limitation,
#: N1-r in the final cumulative review).
PREFIXES = ["  \ufeff", "\ufeff \ufeff", "\ufeff\ufeff"]


@pytest.mark.parametrize("prefix", PREFIXES, ids=["space-bom", "bom-space-bom", "bom-bom"])
def test_plain_text_with_whitespace_around_byte_order_marks_reads_back_and_projects(
    tmp_path: Path, prefix: str
) -> None:
    text = prefix + BODY.replace("><", ">\r\n<") + " \r\n "
    batch = parse_streams(text.lstrip("\ufeff \r\n"), source_name="S", probe=parse_probe(PROBE))
    store = DurableRecorderStore(tmp_path / "data")
    store.store_batch(source_name="S", requested_from=1, xml_text=text, batch=batch)

    (ref,) = store.iter_raw_batches(source_name="S", instance_id=7)
    replayed = store.read_raw_batch(ref)  # raised RawArchiveDecodeError
    assert replayed.lstrip("\ufeff").strip().startswith("<MTConnectStreams")

    report = CanonicalObservationProjection(
        store=store, database=CanonicalObservationStore(tmp_path / "canonical.sqlite3")
    ).project_instance(source_name="S", agent_instance_id=7)
    assert (report.projected_batches, report.rejected_batches) == (1, 0)


@pytest.mark.parametrize("prefix", ["", *PREFIXES, " \r\n\ufeff\ufeff  "])
def test_the_decoded_text_digest_is_the_same_however_often_the_text_was_normalised(prefix: str) -> None:
    text = prefix + "<a/>" + " \r\n "
    once = text.lstrip("\ufeff").strip()
    assert decoded_text_digest(text) == decoded_text_digest(once) == decoded_text_digest("<a/>")
    assert decoded_text_digest("<a> \ufeff</a>") != decoded_text_digest("<a></a>"), "inner text is kept"


# ---------------------------------------------------------------- N2 (identity)


def test_received_text_keeps_its_identity_through_either_package_name() -> None:
    other_root = pytest.importorskip("mtconnect_recorder.xml_text")
    raw = LATIN1.encode("latin-1")
    for decode in (decode_xml_payload, other_root.decode_xml_payload):
        received = decode(raw, "text/xml")
        payload = archive_payload(received)
        assert (payload.sha256, payload.raw_bytes) == (archive_digest(raw), raw), decode.__module__
    assert archive_payload(str(received)).sha256 != archive_digest(raw), "plain text is named as UTF-8"
