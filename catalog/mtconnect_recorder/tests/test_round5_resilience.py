"""Regression tests for the defects found in the fourth independent review (recorder).

E1 - after a loss at the end of the Agent's window, the next batches carried the values
     from before the loss into the wide view; the mirror, and the specification, start
     from empty signal state after a discontinuity.
E6 - with no checkpoint for the Agent instance (a first capture, or an Agent restart whose
     first observation exceeds the limits), the loss was fetched and recorded again on
     every poll.
E4 - a named item's bare column switched to an unnamed item whose id equals the name.
E5 - a second set-aside archive with the same name replaced the first.
E7 - changing a lenient manifest's ``raw_encoding`` replayed silently as different text.
"""

from __future__ import annotations

import contextlib
import gzip
import json
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest

from catalog.mtconnect_recorder.archive_identity import RawArchiveDecodeError
from catalog.mtconnect_recorder.model import ambiguous_data_item_ids, signal_key
from catalog.mtconnect_recorder.parsing import parse_streams
from catalog.mtconnect_recorder.recovery_frontier import RecorderRecoveryFrontier
from catalog.mtconnect_recorder.storage import DurableRecorderStore
from catalog.mtconnect_recorder.xml_text import decode_xml_payload

from .test_round4_resilience import _observation, _streams, _table, _worker


@pytest.fixture(autouse=True)
def _independent_of_host_free_space(monkeypatch: pytest.MonkeyPatch) -> None:
    """These tests exercise capture logic, not the host's free disk (M8)."""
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


class _Agent:
    """A synthetic Agent whose buffer and instance the test changes between polls."""

    def __init__(self) -> None:
        self.instance = 7
        self.buffer: dict[int, str] = {}
        self.requests: list[str] = []

    def document(self, path: str, query: dict[str, list[str]]) -> bytes:
        if path.endswith("/probe"):
            return (
                '<MTConnectDevices xmlns="urn:mtconnect.org:MTConnectDevices:1.7">'
                f'<Header instanceId="{self.instance}"/><Devices><Device id="machine" name="machine" '
                'uuid="machine-1"/></Devices></MTConnectDevices>'
            ).encode()
        first, last = min(self.buffer, default=1), max(self.buffer, default=0)
        if path.endswith("/current"):
            wanted = [last] if last else []
        else:
            start = int(query.get("from", [str(first)])[0])
            count = int(query.get("count", ["100"])[0])
            wanted = [s for s in range(start, min(last, start + count - 1) + 1) if s in self.buffer]
        body = _streams([self.buffer[s] for s in wanted], last=last, next_sequence=(wanted[-1] + 1) if wanted else last + 1)
        return body.replace('instanceId="7"', f'instanceId="{self.instance}"').replace(
            'firstSequence="1"', f'firstSequence="{first}"'
        ).encode("utf-8")


@contextlib.contextmanager
def _serve(agent: _Agent) -> Iterator[str]:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            url = urlsplit(self.path)
            agent.requests.append(self.path)
            payload = agent.document(url.path, parse_qs(url.query))
            self.send_response(200)
            self.send_header("Content-Type", "text/xml")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, _format: str, *args: object) -> None:
            del args

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def _fovr(sequence: int) -> str:
    return (
        f'<PathFeedrateOverride dataItemId="fovr" name="Fovr" sequence="{sequence}" '
        f'timestamp="2026-08-24T00:00:{sequence:02d}Z">100</PathFeedrateOverride>'
    )


def _wide_rows(tmp_path: Path) -> dict[int, dict]:
    return {
        row["sequence"]: row
        for path in (tmp_path / "data").rglob("*.jsonl")
        if "jsonl" in path.parts
        for row in map(json.loads, path.read_text(encoding="utf-8").splitlines())
    }


def _gaps(tmp_path: Path) -> list[tuple[int, int, str]]:
    return sorted(
        (g["missing_from"], g["missing_to"], g["reason"])
        for g in (json.loads(p.read_text(encoding="utf-8")) for p in (tmp_path / "data").rglob("gap-*.json"))
    )


# ---------------------------------------------------------------- E1


def test_values_from_before_a_loss_at_the_end_of_the_window_are_not_carried(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    agent = _Agent()
    agent.buffer = {1: _fovr(1), 2: _observation(2), 3: _observation(3)}
    with _serve(agent) as url, _worker(tmp_path, monkeypatch) as worker:
        assert worker.capture_source("synth", url).success
        agent.buffer[4] = _table(4)  # the newest sequence exceeds the limits on its own
        assert worker.capture_source("synth", url).success
        checkpoint = worker.checkpoints["synth"]
        after_loss = (checkpoint.next_sequence, checkpoint.latest_values)
        agent.buffer.update({5: _observation(5), 6: _observation(6)})
        assert worker.capture_source("synth", url).success
    assert _gaps(tmp_path) == [(4, 4, "recorder_ingress_limit")]
    rows = _wide_rows(tmp_path)
    assert "Fovr" in rows[3], "before the loss the override is known"
    assert [rows[s].get("p") for s in (5, 6)] == ["P5", "P6"]
    assert [s for s in (5, 6) if set(rows[s]) & {"Fovr", "tt"}] == [], "nothing is carried across the loss"
    assert after_loss == (5, {})


# ---------------------------------------------------------------- E6


@pytest.mark.parametrize("case", ["first_capture", "new_instance"])
def test_a_loss_without_a_checkpoint_for_the_instance_is_not_fetched_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    agent = _Agent()
    with _serve(agent) as url, _worker(tmp_path, monkeypatch) as worker:
        if case == "new_instance":
            agent.buffer = {1: _observation(1), 2: _observation(2)}
            assert worker.capture_source("synth", url).success
            agent.instance, agent.buffer = 8, {}
        agent.buffer[1] = _table(1)  # the instance's first and only observation is oversized
        assert worker.capture_source("synth", url).success
        gaps_after_loss = worker.gaps_detected
        for _ in range(3):
            before = len(agent.requests)
            assert worker.capture_source("synth", url).success
            idle = agent.requests[before:]
            assert len(idle) <= 2, f"{len(idle)} requests in an idle poll"
            assert not [r for r in idle if "/sample" in r and "from=1&" in r + "&"], "the loss is not fetched again"
        assert worker.gaps_detected == gaps_after_loss
        checkpoint = worker.checkpoints["synth"]
        assert (checkpoint.agent_instance_id, checkpoint.next_sequence, checkpoint.latest_values) == (agent.instance, 2, {})
    assert _gaps(tmp_path)[-1] == (1, 1, "recorder_ingress_limit")


# ---------------------------------------------------------------- E4


def test_a_named_item_keeps_its_bare_column_when_an_unnamed_items_id_equals_its_name() -> None:
    probe = SimpleNamespace(
        data_items={
            "x1": {"name": "Xact", "device_uuid": "machine-1"},
            "Xact": {"device_uuid": "machine-1"},
            "f1": {"name": "Fovr", "device_uuid": "machine-1"},
            "f2": {"name": "Fovr", "device_uuid": "machine-1"},
            "Fovr": {"device_uuid": "machine-1"},
        }
    )
    ambiguous = ambiguous_data_item_ids(probe)
    assert ambiguous == {"Xact", "f1", "f2", "Fovr"}
    assert signal_key({"name": "Xact", "data_item_id": "x1"}, ambiguous=ambiguous) == "Xact"
    assert signal_key({"data_item_id": "Xact"}, ambiguous=ambiguous) == "Xact[Xact]"
    assert signal_key({"name": "Fovr", "data_item_id": "f1"}, ambiguous=ambiguous) == "Fovr[f1]"
    assert signal_key({"data_item_id": "Fovr"}, ambiguous=ambiguous) == "Fovr[Fovr]"

    document = _streams(
        ['<Position dataItemId="x1" name="Xact" sequence="1" timestamp="2026-08-24T00:00:01Z">2.0</Position>',
         '<Position dataItemId="Xact" sequence="2" timestamp="2026-08-24T00:00:02Z">999.0</Position>'],
        last=2,
        next_sequence=3,
    )
    batch = parse_streams(document, source_name="synth", probe=None, received_at="2026-08-24T00:01:00Z")
    assert [record["signal_key"] for record in batch.observations] == ["Xact", "Xact[Xact]"]


# ---------------------------------------------------------------- E5 and E7

LENIENT = _streams([_observation(1, value="BADVALUE"), _observation(2, value="\u00e6\u00f8\u00e5")], last=2, next_sequence=3)


def _lenient_text():
    payload = LENIENT.encode("utf-8").replace(b"BADVALUE", b"Pr\xf8ve")
    text = decode_xml_payload(payload, "text/xml")
    assert text.decode_errors == "replace"
    return text


def _orphan(tmp_path: Path, text, *, torn: bytes | None = None):
    batch = parse_streams(text, source_name="synth", probe=None, received_at="2026-08-24T00:01:00Z")
    store = DurableRecorderStore(tmp_path / "data")
    frontier = RecorderRecoveryFrontier(store)
    pointer = frontier.mark_pending(source_name="synth", requested_from=1, xml_text=text, batch=batch)
    stored = store.store_batch(source_name="synth", requested_from=1, xml_text=text, batch=batch)
    stored.raw_path.with_suffix(".manifest.json").unlink()
    if torn is not None:
        stored.raw_path.write_bytes(torn)
    return frontier, pointer, stored


def test_a_second_set_aside_archive_does_not_replace_the_first(tmp_path: Path) -> None:
    text = _lenient_text()
    kept = []
    for torn in (b"first torn archive", b"second torn archive, longer"):
        frontier, _pointer, stored = _orphan(tmp_path, text, torn=torn)
        lookup = frontier.lookup(source_name="synth", instance_id=7, expected=1)
        assert lookup.orphan is None and not stored.raw_path.exists()
        kept.append(torn)
    aside = sorted(stored.raw_path.parent.glob(f".{stored.raw_path.name}.unregistered*"))
    assert sorted(p.read_bytes() for p in aside) == sorted(kept), "both pieces of evidence are kept"


def test_a_changed_encoding_in_a_lenient_manifest_is_detected_on_replay(tmp_path: Path) -> None:
    text = _lenient_text()
    store = DurableRecorderStore(tmp_path / "data")
    batch = parse_streams(text, source_name="synth", probe=None, received_at="2026-08-24T00:01:00Z")
    stored = store.store_batch(source_name="synth", requested_from=1, xml_text=text, batch=batch)
    (ref,) = store.iter_raw_batches(source_name="synth", instance_id=7)
    assert store.read_raw_batch(ref) == str(text)
    manifest_path = stored.raw_path.with_suffix(".manifest.json")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["raw_decode_errors"] == "replace"

    manifest["raw_encoding"] = "iso8859-1"  # decodes without error, to different text
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(RawArchiveDecodeError, match="different text"):
        store.read_raw_batch(ref)

    assert len(manifest.pop("decoded_sha256")) == 64  # a manifest written before the digest existed
    manifest["raw_encoding"] = "utf-8"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    assert store.read_raw_batch(ref) == str(text)


def test_an_orphan_whose_pointer_encoding_was_changed_is_set_aside(tmp_path: Path) -> None:
    text = _lenient_text()
    frontier, pointer, stored = _orphan(tmp_path, text)
    assert frontier.lookup(source_name="synth", instance_id=7, expected=1).orphan is not None
    payload = json.loads(pointer.read_text(encoding="utf-8"))
    payload["raw_encoding"] = "iso8859-1"
    pointer.write_text(json.dumps(payload), encoding="utf-8")
    lookup = frontier.lookup(source_name="synth", instance_id=7, expected=1)
    assert lookup.orphan is None and not stored.raw_path.exists()
    (aside,) = stored.raw_path.parent.glob(f".{stored.raw_path.name}.unregistered*")
    assert gzip.decompress(aside.read_bytes()) == text.archive.raw_bytes
