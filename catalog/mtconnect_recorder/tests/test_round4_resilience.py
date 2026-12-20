"""Regression tests for the defects found in the third independent review.

D1 - one byte that is invalid in the response's codec stopped capture of the whole
     source (a regression of the strict M1 decoding). D2 - a loss recorded at the end
     of the Agent's window was fetched and recorded again on every poll, and /current
     warned on every poll. D4 - a torn, uncommitted raw archive failed every capture.
L2 - a malformed first timestamp failed the batch. D6 - an unnamed item's id and
another item's name shared one wide-row column.
"""

from __future__ import annotations

import contextlib
import gzip
import hashlib
import json
import logging
import os
import threading
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest

from catalog.mtconnect_recorder import runtime as recorder_runtime
from catalog.mtconnect_recorder.model import ambiguous_data_item_ids, signal_key
from catalog.mtconnect_recorder.parsing import parse_streams
from catalog.mtconnect_recorder.storage import DurableRecorderStore
from catalog.mtconnect_recorder.xml_text import decode_xml_payload

PROBE = (
    b'<MTConnectDevices xmlns="urn:mtconnect.org:MTConnectDevices:1.7"><Header instanceId="7"/>'
    b'<Devices><Device id="machine" name="machine" uuid="machine-1"/></Devices></MTConnectDevices>'
)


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


def _observation(sequence: int, *, value: str | None = None, timestamp: str | None = None) -> str:
    stamp = timestamp or f"2026-08-24T00:00:{sequence:02d}Z"
    return f'<Program dataItemId="p" sequence="{sequence}" timestamp="{stamp}">{value or f"P{sequence}"}</Program>'


def _streams(observations: list[str], *, last: int, next_sequence: int) -> str:
    return (
        '<?xml version="1.0" encoding="UTF-8"?>\n<MTConnectStreams xmlns="urn:mtconnect.org:MTConnectStreams:1.7">'
        f'<Header instanceId="7" firstSequence="1" lastSequence="{last}" nextSequence="{next_sequence}"/>'
        '<Streams><DeviceStream name="machine" uuid="machine-1"><ComponentStream component="Path" componentId="c">'
        f"<Events>{''.join(observations)}</Events></ComponentStream></DeviceStream></Streams></MTConnectStreams>\n"
    )


@contextlib.contextmanager
def _agent(respond: Callable[[str, dict[str, list[str]]], bytes], requests: list[str]) -> Iterator[str]:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            url = urlsplit(self.path)
            requests.append(self.path)
            payload = PROBE if url.path.endswith("/probe") else respond(url.path, parse_qs(url.query))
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


@contextlib.contextmanager
def _worker(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[recorder_runtime.RecorderRuntime]:
    monkeypatch.setattr(recorder_runtime, "DATA_DIR", tmp_path / "default-data")
    monkeypatch.setattr(recorder_runtime, "STATE_FILE", tmp_path / "state.json")
    monkeypatch.setattr(recorder_runtime, "REQUEST_TIMEOUT", 5)
    worker = recorder_runtime.RecorderRuntime()
    worker.store = DurableRecorderStore(tmp_path / "data")
    worker.load_state()
    try:
        yield worker
    finally:
        worker.executor.shutdown(wait=True, cancel_futures=True)
        recorder_runtime.unregister_stop_target(worker)


def _sequences(tmp_path: Path) -> list[int]:
    return sorted(
        json.loads(line)["sequence"]
        for path in (tmp_path / "data").rglob("*.ndjson")
        for line in path.read_text(encoding="utf-8").splitlines()
        if line
    )


# ---------------------------------------------------------------- D1


def test_an_invalid_byte_is_replaced_and_recorded_not_fatal() -> None:
    payload = _streams([_observation(1, value="CTRLVALUE")], last=1, next_sequence=2).encode("utf-8")
    payload = payload.replace(b"CTRLVALUE", b"Pr\xf8ve")
    text = decode_xml_payload(payload, "text/xml")
    assert text.decode_errors == "replace" and "Pr\ufffdve" in text
    assert text.notes and "U+FFFD" in text.notes[0]
    assert text.archive.raw_bytes == payload and text.archive.sha256 == hashlib.sha256(payload).hexdigest()


@pytest.mark.parametrize(
    ("content_type", "declared", "expected"),
    [
        ("text/xml; charset=x-unknown", "ISO-8859-1", "iso8859-1"),
        ("text/xml", "x-unknown", "utf-8"),
    ],
)
def test_unknown_encoding_labels_fall_back_in_rfc7303_order(content_type: str, declared: str, expected: str) -> None:
    payload = f'<?xml version="1.0" encoding="{declared}"?><a>x</a>'.encode("latin-1")
    text = decode_xml_payload(payload, content_type)
    assert text.encoding == expected
    assert any("unknown" in note for note in text.notes)


def test_capture_continues_through_an_invalid_byte_and_replays_identically(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    last = [3]

    def respond(path: str, query: dict[str, list[str]]) -> bytes:
        start = int(query.get("from", [str(last[0])])[0]) if path.endswith("/sample") else last[0]
        wanted = list(range(start, last[0] + 1)) or [last[0]]
        body = _streams(
            [_observation(s, value="BADVALUE" if s == 2 else None) for s in wanted],
            last=last[0],
            next_sequence=wanted[-1] + 1,
        ).encode("utf-8")
        return body.replace(b"BADVALUE", b"Pr\xf8ve")

    caplog.set_level(logging.WARNING, logger="recorder")
    requests: list[str] = []
    with _agent(respond, requests) as url, _worker(tmp_path, monkeypatch) as worker:
        assert worker.capture_source("synth", url).success
        last[0] = 6
        assert worker.capture_source("synth", url).success
        assert worker.checkpoints["synth"].next_sequence == 7
    assert _sequences(tmp_path) == [1, 2, 3, 4, 5, 6]
    manifests = [json.loads(p.read_text(encoding="utf-8")) for p in (tmp_path / "data").rglob("seq-*.xml.manifest.json")]
    lenient = [m for m in manifests if m.get("raw_decode_errors") == "replace"]
    assert len(lenient) == 1 and lenient[0]["first_observation_sequence"] == 1
    store = DurableRecorderStore(tmp_path / "data")
    for ref in store.iter_raw_batches(source_name="synth", instance_id=7):
        replayed = store.read_raw_batch(ref)
        assert hashlib.sha256(gzip.decompress(ref.raw_path.read_bytes())).hexdigest() == ref.raw_sha256
        assert ("Pr\ufffdve" in replayed) == (ref.first_sequence == 1)
    assert list((tmp_path / "data").rglob("*text_decoding_degraded*")), "the substitution is recorded as an event"
    warned = [r for r in caplog.records if "decoded with substitutions" in r.getMessage()]
    assert len(warned) == 1, "warned once, not on every poll"


# ---------------------------------------------------------------- D2

LAST = 10
MONSTER = LAST  # 54,001 elements: exceeds MAX_XML_ELEMENTS on its own, and is the newest


def _table(sequence: int) -> str:
    cells = "".join(f'<Cell key="{c}">1</Cell>' for c in "ABCDE")
    body = "".join(f'<Entry key="T{k}">{cells}</Entry>' for k in range(9_000))
    return (
        f'<ToolTable dataItemId="tt" sequence="{sequence}" timestamp="2026-08-24T00:00:{sequence:02d}Z" '
        f'count="9000">{body}</ToolTable>'
    )


def _oversized_window(path: str, query: dict[str, list[str]]) -> bytes:
    if path.endswith("/current"):
        wanted = [MONSTER]
    else:
        start = int(query.get("from", ["1"])[0])
        count = int(query.get("count", ["100"])[0])
        wanted = list(range(start, min(LAST, start + count - 1) + 1))
    observations = [_table(s) if s == MONSTER else _observation(s) for s in wanted]
    return _streams(observations, last=LAST, next_sequence=(wanted[-1] + 1) if wanted else LAST + 1).encode("utf-8")


def test_a_loss_at_the_end_of_the_window_is_recorded_once_and_not_fetched_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="recorder")
    requests: list[str] = []
    with _agent(_oversized_window, requests) as url, _worker(tmp_path, monkeypatch) as worker:
        assert worker.capture_source("synth", url).success
        assert worker.checkpoints["synth"].next_sequence == LAST + 1, "the checkpoint moves past the recorded loss"
        first_poll = len(requests)
        assert worker.capture_source("synth", url).success
        second_poll = requests[first_poll:]
        assert worker.gaps_detected == 1
    assert _sequences(tmp_path) == list(range(1, LAST))
    gaps = [json.loads(p.read_text(encoding="utf-8")) for p in (tmp_path / "data").rglob("gap-*.json")]
    assert [(g["missing_from"], g["missing_to"], g["reason"]) for g in gaps] == [(MONSTER, MONSTER, "recorder_ingress_limit")]
    assert not [r for r in second_poll if "/current" in r], "/current is not retried on every poll"
    assert not [r for r in second_poll if "/sample" in r and f"from={MONSTER}" in r], "the lost sequence is not fetched again"
    assert len([r for r in caplog.records if "/current exceeds" in r.getMessage()]) == 1


# ---------------------------------------------------------------- D4


class _Crash(BaseException):
    pass


def test_a_torn_uncommitted_archive_is_set_aside_and_the_range_fetched_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    last = [3]

    def respond(path: str, query: dict[str, list[str]]) -> bytes:
        start = int(query.get("from", [str(last[0])])[0]) if path.endswith("/sample") else last[0]
        wanted = list(range(start, last[0] + 1)) or [last[0]]
        return _streams([_observation(s) for s in wanted], last=last[0], next_sequence=wanted[-1] + 1).encode("utf-8")

    requests: list[str] = []
    with _agent(respond, requests) as url:
        with _worker(tmp_path, monkeypatch) as worker:
            assert worker.capture_source("synth", url).success
        last[0] = 6
        real = os.replace

        def die_after_raw_archive(src, dst, *args, **kwargs):
            real(src, dst, *args, **kwargs)
            if os.fspath(dst).endswith(".xml.gz"):
                raise _Crash

        monkeypatch.setattr(os, "replace", die_after_raw_archive)
        with _worker(tmp_path, monkeypatch) as worker, pytest.raises(_Crash):
            worker.capture_source("synth", url)
        monkeypatch.setattr(os, "replace", real)
        (orphan,) = [p for p in (tmp_path / "data").rglob("seq-4-*.xml.gz")]
        orphan.write_bytes(orphan.read_bytes()[:10])  # torn: what storage corruption leaves
        caplog.set_level(logging.ERROR)
        with _worker(tmp_path, monkeypatch) as worker:
            assert worker.capture_source("synth", url).success
            assert worker.checkpoints["synth"].next_sequence == 7
    assert _sequences(tmp_path) == [1, 2, 3, 4, 5, 6]
    assert list(orphan.parent.glob(f".{orphan.name}.unregistered*")), "the evidence is kept"
    assert [r for r in caplog.records if "kept as" in r.getMessage()]


# ---------------------------------------------------------------- L2


def test_a_malformed_first_timestamp_does_not_fail_the_batch(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def respond(path: str, query: dict[str, list[str]]) -> bytes:
        observations = [_observation(1, timestamp="not-a-time"), _observation(2), _observation(3)]
        if path.endswith("/current"):
            observations = observations[-1:]
        return _streams(observations, last=3, next_sequence=4).encode("utf-8")

    with _agent(respond, []) as url, _worker(tmp_path, monkeypatch) as worker:
        assert worker.capture_source("synth", url).success
    rows = {
        json.loads(line)["sequence"]: json.loads(line)
        for path in (tmp_path / "data").rglob("*.ndjson")
        for line in path.read_text(encoding="utf-8").splitlines()
        if line
    }
    assert sorted(rows) == [1, 2, 3]
    assert rows[1]["timestamp"] == "not-a-time", "the timestamp is stored as the Agent sent it"
    (manifest,) = list((tmp_path / "data").rglob("seq-*.xml.manifest.json"))
    assert manifest.parent.name == rows[1]["received_at"][:10] == datetime.now(UTC).date().isoformat()


# ---------------------------------------------------------------- D6


def test_an_unnamed_items_id_and_another_items_name_get_distinct_columns() -> None:
    probe = SimpleNamespace(
        data_items={
            "x1": {"name": "Xact", "device_uuid": "machine-1"},
            "Xact": {"device_uuid": "machine-1"},
        }
    )
    ambiguous = ambiguous_data_item_ids(probe)
    assert ambiguous == {"Xact"}, "E4: only the unnamed item is qualified"
    named = signal_key({"name": "Xact", "data_item_id": "x1"}, ambiguous=ambiguous)
    unnamed = signal_key({"data_item_id": "Xact"}, ambiguous=ambiguous)
    assert (named, unnamed) == ("Xact", "Xact[Xact]")

    document = _streams(
        ['<Position dataItemId="x1" name="Xact" sequence="1" timestamp="2026-08-24T00:00:01Z">1</Position>',
         '<Position dataItemId="Xact" sequence="2" timestamp="2026-08-24T00:00:02Z">2</Position>'],
        last=2,
        next_sequence=3,
    )
    batch = parse_streams(document, source_name="synth", probe=None, received_at="2026-08-24T00:01:00Z")
    keys = [record["signal_key"] for record in batch.observations]
    assert len(set(keys)) == 2
