"""Regression tests for H1: content beyond the ingress limits never stalls a source,
and anything that cannot be recorded is an explicit, attributed loss."""

from __future__ import annotations

import contextlib
import json
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest

from catalog.mtconnect_recorder import runtime as recorder_runtime
from catalog.mtconnect_recorder.storage import DurableRecorderStore

from .test_recorder_ingress_bounds import PROBE_XML

LAST = 60
TABLES = set(range(5, 51, 5))  # ten 6,001-element tables: fine alone, too many together
MONSTER = 57  # 54,001 elements: exceeds MAX_XML_ELEMENTS on its own


def _table(sequence: int, entries: int) -> str:
    cells = "".join(f'<Cell key="{c}">1</Cell>' for c in "ABCDE")
    body = "".join(f'<Entry key="T{k}">{cells}</Entry>' for k in range(entries))
    return (
        f'<ToolTable dataItemId="tt" sequence="{sequence}" timestamp="2026-12-01T08:00:{sequence % 60:02d}Z" '
        f'count="{entries}">{body}</ToolTable>'
    )


def _observation(sequence: int) -> str:
    if sequence == MONSTER:
        return _table(sequence, 9_000)
    if sequence in TABLES:
        return _table(sequence, 1_000)
    return f'<Program dataItemId="p" sequence="{sequence}" timestamp="2026-12-01T08:00:{sequence % 60:02d}Z">P{sequence}</Program>'


def _document(sequences: list[int]) -> str:
    events = "".join(_observation(s) for s in sequences)
    next_sequence = (sequences[-1] + 1) if sequences else LAST + 1
    return (
        '<MTConnectStreams xmlns="urn:mtconnect.org:MTConnectStreams:1.7">'
        f'<Header instanceId="7" firstSequence="1" lastSequence="{LAST}" nextSequence="{next_sequence}"/>'
        '<Streams><DeviceStream name="machine" uuid="machine-1"><ComponentStream component="Path" componentId="c">'
        f"<Events>{events}</Events></ComponentStream></DeviceStream></Streams></MTConnectStreams>"
    )


@contextlib.contextmanager
def _agent(*, monster_in_current: bool) -> Iterator[str]:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            url = urlsplit(self.path)
            query = parse_qs(url.query)
            if url.path.endswith("/probe"):
                body = PROBE_XML
            elif url.path.endswith("/current"):
                body = _document([MONSTER] if monster_in_current else [])
            else:
                start = int(query.get("from", ["1"])[0])
                count = int(query.get("count", ["100"])[0])
                body = _document([s for s in range(start, min(LAST, start + count - 1) + 1)])
            payload = body.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/xml")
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


def _capture(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, url: str):
    monkeypatch.setattr(recorder_runtime, "DATA_DIR", tmp_path / "default-data")
    monkeypatch.setattr(recorder_runtime, "STATE_FILE", tmp_path / "state.json")
    monkeypatch.setattr(recorder_runtime, "REQUEST_TIMEOUT", 5)
    worker = recorder_runtime.RecorderRuntime()
    worker.store = DurableRecorderStore(tmp_path / "data")
    try:
        result = worker.capture_source("synth", url)
        return result, worker.checkpoints.get("synth")
    finally:
        worker.executor.shutdown(wait=True, cancel_futures=True)
        recorder_runtime.unregister_stop_target(worker)


def _gaps(tmp_path: Path) -> list[dict]:
    return [json.loads(p.read_text(encoding="utf-8")) for p in (tmp_path / "data").rglob("gap-*.json")]


def _committed_sequences(tmp_path: Path) -> set[int]:
    sequences: set[int] = set()
    for path in (tmp_path / "data").rglob("*.ndjson"):
        sequences |= {json.loads(line)["sequence"] for line in path.read_text(encoding="utf-8").splitlines() if line}
    return sequences


@pytest.mark.parametrize("monster_in_current", [False, True])
def test_oversized_content_is_drained_and_only_the_unrecordable_sequence_is_lost(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, monster_in_current: bool
) -> None:
    with _agent(monster_in_current=monster_in_current) as url:
        result, checkpoint = _capture(tmp_path, monkeypatch, url)

    assert result.success, result.error
    assert checkpoint is not None and checkpoint.next_sequence == LAST + 1
    assert _committed_sequences(tmp_path) == set(range(1, LAST + 1)) - {MONSTER}
    gaps = _gaps(tmp_path)
    assert [(g["missing_from"], g["missing_to"], g["reason"]) for g in gaps] == [
        (MONSTER, MONSTER, "recorder_ingress_limit")
    ]
