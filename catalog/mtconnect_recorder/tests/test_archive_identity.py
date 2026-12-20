"""M1: one batch identity, from the received bytes, in every component.

Covers the identity across storage, the recovery frontier, admission planning, replay
and pickling for non-ASCII, UTF-16, ISO-8859-1, CRLF and byte-order-mark bodies;
refusal of malformed encodings without archiving anything; archives and recovery
pointers written before M1; and a guard that keeps the digest in one module.
"""

from __future__ import annotations

import ast
import codecs
import contextlib
import gzip
import hashlib
import json
import pickle
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest

from catalog.mtconnect_recorder import runtime as recorder_runtime
from catalog.mtconnect_recorder._resource_pressure_impl import _planned_batch_paths
from catalog.mtconnect_recorder.archive_identity import archive_payload
from catalog.mtconnect_recorder.parsing import parse_streams
from catalog.mtconnect_recorder.recovery_frontier import RecorderRecoveryFrontier
from catalog.mtconnect_recorder.storage import DurableRecorderStore
from catalog.mtconnect_recorder.xml_text import decode_xml_payload


@pytest.fixture(autouse=True)
def _independent_of_host_free_space(monkeypatch: pytest.MonkeyPatch) -> None:
    """These tests exercise capture and publication logic, not the host's free disk (M8).

    The free-space thresholds are configured the supported way (M6, environment), and the
    process-wide admission, which reads them once at import, is given the same values.
    """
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


RECORDER = Path(__file__).resolve().parents[1]


def _streams(first: int, last: int, *, agent_first: int = 1, agent_last: int | None = None) -> str:
    events = "\n".join(
        f'<Program dataItemId="p" sequence="{s}" timestamp="2026-08-24T00:00:{s:02d}.5Z">Prøve µ{s}</Program>'
        for s in range(first, last + 1)
    )
    return (
        '<MTConnectStreams xmlns="urn:mtconnect.org:MTConnectStreams:1.7">\n'
        f'<Header instanceId="7" firstSequence="{agent_first}" lastSequence="{agent_last or last}" '
        f'nextSequence="{last + 1}"/>\n'
        '<Streams><DeviceStream name="machine" uuid="machine-1">'
        '<ComponentStream component="Path" componentId="c">\n'
        f"<Events>\n{events}\n</Events>\n"
        "</ComponentStream></DeviceStream></Streams></MTConnectStreams>\n"
    )


def _declared(text: str, encoding: str) -> str:
    return f'<?xml version="1.0" encoding="{encoding}"?>\n{text}'


#: name -> (received bytes, Content-Type)
BODIES = {
    "utf8-no-charset": (_declared(_streams(1, 3), "UTF-8").encode("utf-8"), "text/xml"),
    "utf8-crlf": (_declared(_streams(1, 3), "UTF-8").replace("\n", "\r\n").encode("utf-8"), "text/xml"),
    "utf16-bom": (codecs.BOM_UTF16_LE + _declared(_streams(1, 3), "UTF-16").encode("utf-16-le"), "text/xml"),
    "latin1-declared": (_declared(_streams(1, 3), "ISO-8859-1").encode("latin-1"), "application/xml"),
    "bom-over-charset": (codecs.BOM_UTF8 + _declared(_streams(1, 3), "UTF-8").encode("utf-8"), "text/xml; charset=ISO-8859-1"),
}


@pytest.mark.parametrize("name", sorted(BODIES))
def test_every_component_derives_one_identity_from_the_received_bytes(tmp_path: Path, name: str) -> None:
    payload, content_type = BODIES[name]
    identity = hashlib.sha256(payload).hexdigest()
    text = decode_xml_payload(payload, content_type)
    assert "Prøve µ1" in text, "values are decoded, not mangled"
    assert (archive_payload(text).raw_bytes, archive_payload(text).sha256) == (payload, identity)
    assert archive_payload(pickle.loads(pickle.dumps(text))).sha256 == identity

    batch = parse_streams(text, source_name="synth", probe=None, received_at="2026-08-24T00:01:00Z")
    store = DurableRecorderStore(tmp_path / "data")
    pointer = RecorderRecoveryFrontier(store).mark_pending(
        source_name="synth", requested_from=1, xml_text=text, batch=batch
    )
    assert json.loads(pointer.read_text(encoding="utf-8"))["raw_sha256"] == identity
    planned_raw, planned_manifest, _, _ = _planned_batch_paths(
        store, source_name="synth", batch=batch, raw_sha256=archive_payload(text).sha256
    )
    stored = store.store_batch(source_name="synth", requested_from=1, xml_text=text, batch=batch)
    assert stored.raw_sha256 == identity
    assert stored.raw_path == planned_raw, "admission planning names the same files"
    assert gzip.decompress(stored.raw_path.read_bytes()) == payload, "the archive holds the received bytes"
    manifest = json.loads(planned_manifest.read_text(encoding="utf-8"))
    assert manifest["raw_sha256"] == identity

    (ref,) = store.iter_raw_batches(source_name="synth", instance_id=7)
    replayed = store.read_raw_batch(ref)
    assert replayed == text
    assert archive_payload(replayed).sha256 == identity == ref.raw_sha256


@pytest.mark.parametrize(
    ("payload", "content_type"),
    [
        (b'<?xml version="1.0" encoding="UTF-8"?><a>\xc3\x28</a>', "text/xml"),
        (b"<a/>", "text/xml; charset=x-unknown-charset"),
        (b'<?xml version="1.0" encoding="x-unknown"?><a/>', "text/xml"),
        (codecs.BOM_UTF16_LE + "<a/>".encode("utf-16-le") + b"\x00", "text/xml"),
    ],
)
def test_malformed_encodings_are_decoded_with_substitution_and_noted(payload: bytes, content_type: str) -> None:
    """D1: a response is never refused for its text encoding; what happened is recorded."""
    text = decode_xml_payload(payload, content_type)
    assert text.notes, "every substitution or skipped label is noted"
    assert archive_payload(text).raw_bytes == payload, "the exact bytes are archived"


@contextlib.contextmanager
def _agent(bodies: dict[str, bytes]) -> Iterator[str]:
    """Serve ``bodies["probe"]`` and ``bodies["sample"]`` (any query) as text/xml."""

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            url = urlsplit(self.path)
            key = "probe" if url.path.endswith("/probe") else "sample"
            payload = bodies[key](parse_qs(url.query)) if callable(bodies[key]) else bodies[key]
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


PROBE = (
    b'<MTConnectDevices xmlns="urn:mtconnect.org:MTConnectDevices:1.7"><Header instanceId="7"/>'
    b'<Devices><Device id="machine" name="machine" uuid="machine-1"/></Devices></MTConnectDevices>'
)


def _runtime(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> recorder_runtime.RecorderRuntime:
    monkeypatch.setattr(recorder_runtime, "DATA_DIR", tmp_path / "default-data")
    monkeypatch.setattr(recorder_runtime, "STATE_FILE", tmp_path / "state.json")
    monkeypatch.setattr(recorder_runtime, "REQUEST_TIMEOUT", 2)
    worker = recorder_runtime.RecorderRuntime()
    worker.store = DurableRecorderStore(tmp_path / "data")
    worker.load_state()
    return worker


def _close(worker: recorder_runtime.RecorderRuntime) -> None:
    worker.executor.shutdown(wait=True, cancel_futures=True)
    recorder_runtime.unregister_stop_target(worker)


def _sample(last: int):
    def respond(query: dict[str, list[str]]) -> bytes:
        start = int(query.get("from", [str(last)])[0])
        return _declared(_streams(start, last, agent_last=last), "UTF-8").encode("utf-8")

    return respond


def test_a_response_that_is_not_mtconnect_is_refused_without_archiving_or_advancing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _agent({"probe": PROBE, "sample": _sample(3)}) as url:
        worker = _runtime(tmp_path, monkeypatch)
        assert worker.capture_source("synth", url).success
        _close(worker)
    with _agent({"probe": PROBE, "sample": b'<?xml version="1.0" encoding="UTF-8"?><a>\xc3\x28</a>'}) as url:
        worker = _runtime(tmp_path, monkeypatch)
        result = worker.capture_source("synth", url)
        _close(worker)
    assert not result.success
    assert len(list((tmp_path / "data").rglob("seq-*.xml.gz"))) == 1
    state = json.loads((tmp_path / "state.json").read_text(encoding="utf-8"))
    assert state["sources"]["synth"]["next_sequence"] == 4


def _legacy(path: Path, *fields: str) -> None:
    """Rewrite ``path`` as a version before M1 wrote it: without ``fields``."""
    payload = json.loads(path.read_text(encoding="utf-8"))
    for field in fields:
        payload.pop(field, None)
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def test_archive_and_pointer_written_before_m1_are_recovered_from_disk(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A crash under the previous version, after its manifest and before its checkpoint.

    That version archived the UTF-8 encoding of text that the HTTP client had decoded
    as ISO-8859-1, and named the archive by it. The upgraded recorder must finish that
    transaction from the archive under the archive's own identity, not fetch it again.
    """
    with _agent({"probe": PROBE, "sample": _sample(3)}) as url:
        worker = _runtime(tmp_path, monkeypatch)
        assert worker.capture_source("synth", url).success
        _close(worker)

    received = _declared(_streams(4, 6, agent_last=6), "UTF-8").encode("utf-8")
    legacy_text = received.decode("latin-1").strip()  # what the previous version archived
    batch = parse_streams(legacy_text, source_name="synth", probe=None, received_at="2026-08-24T00:02:00Z")
    store = DurableRecorderStore(tmp_path / "data")
    pointer = RecorderRecoveryFrontier(store).mark_pending(
        source_name="synth", requested_from=4, xml_text=legacy_text, batch=batch
    )
    stored = store.store_batch(source_name="synth", requested_from=4, xml_text=legacy_text, batch=batch)
    legacy_identity = hashlib.sha256(legacy_text.encode("utf-8")).hexdigest()
    assert stored.raw_sha256 == legacy_identity != hashlib.sha256(received).hexdigest()
    _legacy(pointer, "raw_encoding", "received_at")
    _legacy(stored.raw_path.with_suffix(".manifest.json"), "raw_encoding")

    fetched: list[str] = []

    def sample(query: dict[str, list[str]]) -> bytes:
        fetched.append(query.get("from", ["?"])[0])
        return _sample(9)(query)

    with _agent({"probe": PROBE, "sample": sample}) as url:
        worker = _runtime(tmp_path, monkeypatch)
        assert worker.capture_source("synth", url).success
        _close(worker)

    assert "4" not in fetched, "the archived range is recovered from disk, not fetched again"
    manifests = sorted((tmp_path / "data").rglob("seq-*.xml.manifest.json"))
    assert [m.name.split("-next")[0] for m in manifests] == ["seq-1-3", "seq-4-6", "seq-7-9"]
    recovered = json.loads(next(m for m in manifests if m.name.startswith("seq-4-6")).read_text(encoding="utf-8"))
    assert recovered["raw_sha256"] == legacy_identity, "a pre-M1 archive keeps its identity"
    sequences = sorted(
        json.loads(line)["sequence"]
        for path in (tmp_path / "data").rglob("*.ndjson")
        for line in path.read_text(encoding="utf-8").splitlines()
        if line
    )
    assert sequences == list(range(1, 10))


def test_legacy_pointer_without_manifest_is_fetched_again_as_before(tmp_path: Path) -> None:
    """A pointer from before M1 cannot register an orphaned archive: it lacks the encoding
    and receipt time. It keeps the previous behaviour and fetches the range again."""
    payload, content_type = BODIES["utf8-no-charset"]
    text = decode_xml_payload(payload, content_type)
    batch = parse_streams(text, source_name="synth", probe=None, received_at="2026-08-24T00:01:00Z")
    store = DurableRecorderStore(tmp_path / "data")
    frontier = RecorderRecoveryFrontier(store)
    pointer = frontier.mark_pending(source_name="synth", requested_from=1, xml_text=text, batch=batch)
    stored = store.store_batch(source_name="synth", requested_from=1, xml_text=text, batch=batch)
    stored.raw_path.with_suffix(".manifest.json").unlink()
    assert frontier.lookup(source_name="synth", instance_id=7, expected=1).orphan is not None
    _legacy(pointer, "raw_encoding", "received_at")
    lookup = frontier.lookup(source_name="synth", instance_id=7, expected=1)
    assert lookup.initialized and lookup.ref is None and lookup.orphan is None


def test_an_orphaned_archive_that_does_not_match_its_pointer_is_set_aside(tmp_path: Path) -> None:
    """D4: an uncommitted archive that is torn or altered is kept aside and re-fetched,
    as before M1, instead of failing every capture."""
    payload, content_type = BODIES["utf16-bom"]
    text = decode_xml_payload(payload, content_type)
    batch = parse_streams(text, source_name="synth", probe=None, received_at="2026-08-24T00:01:00Z")
    store = DurableRecorderStore(tmp_path / "data")
    frontier = RecorderRecoveryFrontier(store)
    frontier.mark_pending(source_name="synth", requested_from=1, xml_text=text, batch=batch)
    stored = store.store_batch(source_name="synth", requested_from=1, xml_text=text, batch=batch)
    stored.raw_path.with_suffix(".manifest.json").unlink()
    stored.raw_path.write_bytes(gzip.compress(payload + b"tampered", mtime=0))
    lookup = frontier.lookup(source_name="synth", instance_id=7, expected=1)
    assert lookup.initialized and lookup.ref is None and lookup.orphan is None
    assert not stored.raw_path.exists()
    assert list(stored.raw_path.parent.glob(f".{stored.raw_path.name}.unregistered*"))


#: Modules that hash something other than raw archive content, and what they hash.
OTHER_DIGESTS = {
    "acceptance_observability.py": "operation names",
    "canonical/store.py": "a fingerprint of projected rows",
    "federation_control.py": "control request identifiers",
    "native_trial_agent.py": "software-trial request identifiers",
    "native_update_agent.py": "software-update request identifiers",
    "operational/model.py": "canonical JSON of operational projections",
    "parsing.py": "the probe (device model) document",
    "publication_frontier.py": "publication state snapshots",
    "runtime.py": "normalised endpoint URLs",
}
#: Functions of archive-handling modules that hash something else.
OTHER_DIGEST_FUNCTIONS = {("storage.py", "record_event"): "event-file payload fingerprints"}


def _digest_calls(tree: ast.AST) -> list[str]:
    """Return the enclosing function name of every SHA-256 computation in ``tree``."""
    found: list[str] = []

    def visit(node: ast.AST, function: str) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            function = node.name
        if isinstance(node, ast.Call):
            func = node.func
            name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")
            owner = getattr(func.value, "id", "") if isinstance(func, ast.Attribute) else ""
            if name == "sha256" or (owner == "hashlib" and name in {"new", "file_digest"}):
                found.append(function)
        for child in ast.iter_child_nodes(node):
            visit(child, function)

    visit(tree, "<module>")
    return found


def test_archive_identity_is_computed_in_one_module_only() -> None:
    unexpected = []
    for path in sorted(RECORDER.rglob("*.py")):
        relative = path.relative_to(RECORDER).as_posix()
        if "tests" in path.parts or relative in OTHER_DIGESTS or relative == "archive_identity.py":
            continue
        for function in _digest_calls(ast.parse(path.read_text(encoding="utf-8"))):
            if (relative, function) not in OTHER_DIGEST_FUNCTIONS:
                unexpected.append(f"{relative}:{function}")
    assert not unexpected, f"compute archive identities with archive_identity.archive_payload: {unexpected}"
    assert _digest_calls(ast.parse((RECORDER / "archive_identity.py").read_text(encoding="utf-8")))
