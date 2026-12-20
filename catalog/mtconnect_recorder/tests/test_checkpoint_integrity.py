"""Regression tests for M2: a lost checkpoint is never silent, and replay keeps committed records."""

from __future__ import annotations

import contextlib
import json
import logging
import threading
import time
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest

from catalog.mtconnect_recorder import model
from catalog.mtconnect_recorder import runtime as recorder_runtime
from catalog.mtconnect_recorder.storage import DurableRecorderStore

from .test_recorder_ingress_bounds import PROBE_XML, _streams_xml

SEQUENCES = [1, 2, 3, 4, 5]


@contextlib.contextmanager
def _agent() -> Iterator[str]:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            url = urlsplit(self.path)
            if url.path.endswith("/probe"):
                body = PROBE_XML
            else:
                start = int(parse_qs(url.query).get("from", ["1"])[0])
                wanted = [s for s in SEQUENCES if s >= start] if url.path.endswith("/sample") else []
                body = _streams_xml(wanted) if wanted else _streams_xml(SEQUENCES).split("<Streams>")[0].replace(
                    'nextSequence="6"/>', 'nextSequence="6"/>') + "<Streams/></MTConnectStreams>"
            payload = body.encode("utf-8")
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


def _runtime(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> recorder_runtime.RecorderRuntime:
    monkeypatch.setattr(recorder_runtime, "DATA_DIR", tmp_path / "default-data")
    monkeypatch.setattr(recorder_runtime, "STATE_FILE", tmp_path / "state.json")
    monkeypatch.setattr(recorder_runtime, "REQUEST_TIMEOUT", 2)
    worker = recorder_runtime.RecorderRuntime()
    worker.store = DurableRecorderStore(tmp_path / "data")
    return worker


def _close(worker: recorder_runtime.RecorderRuntime) -> None:
    worker.executor.shutdown(wait=True, cancel_futures=True)
    recorder_runtime.unregister_stop_target(worker)


def _derived(tmp_path: Path) -> dict[Path, bytes]:
    root = tmp_path / "data"
    return {p: p.read_bytes() for p in sorted(root.rglob("*")) if p.suffix in {".ndjson", ".jsonl"}}


def test_corrupt_checkpoint_is_preserved_and_reported(tmp_path, monkeypatch, caplog) -> None:
    worker = _runtime(tmp_path, monkeypatch)
    (tmp_path / "state.json").write_text('{"schema": ', encoding="utf-8")
    with caplog.at_level(logging.ERROR):
        worker.load_state()
    _close(worker)
    copies = list(tmp_path.glob("state.json.corrupt-*"))
    assert len(copies) == 1 and copies[0].read_text(encoding="utf-8") == '{"schema": '
    assert any("not valid JSON" in message for message in caplog.messages)


def test_transiently_locked_checkpoint_is_retried(tmp_path, monkeypatch) -> None:
    worker = _runtime(tmp_path, monkeypatch)
    state = tmp_path / "state.json"
    state.write_text(json.dumps({"schema": "fcp.mtconnect_recorder.checkpoints.v3", "sources": {}}), encoding="utf-8")
    calls = {"n": 0}
    original = Path.read_text

    def flaky(self: Path, *args, **kwargs):
        if self == state and calls["n"] < 2:
            calls["n"] += 1
            raise PermissionError("locked by another process")
        return original(self, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", flaky)
    monkeypatch.setattr(model.time, "sleep", lambda _seconds: None)
    worker.load_state()
    _close(worker)
    assert calls["n"] == 2


def test_unreadable_checkpoint_fails_instead_of_replaying(tmp_path, monkeypatch) -> None:
    worker = _runtime(tmp_path, monkeypatch)
    state = tmp_path / "state.json"
    state.write_text("{}", encoding="utf-8")
    original = Path.read_text

    def locked(self: Path, *args, **kwargs):
        if self == state:
            raise PermissionError("locked by another process")
        return original(self, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", locked)
    monkeypatch.setattr(model.time, "sleep", lambda _seconds: None)
    with pytest.raises(model.RecorderStateUnavailableError):
        worker.load_state()
    _close(worker)


def test_replay_after_checkpoint_loss_keeps_received_at_and_committed_files(tmp_path, monkeypatch) -> None:
    with _agent() as url:
        first = _runtime(tmp_path, monkeypatch)
        first.capture_source("synth", url)
        _close(first)
        before = _derived(tmp_path)
        assert before, "the first capture must commit derived files"

        time.sleep(1.1)
        (tmp_path / "state.json").write_text("{", encoding="utf-8")
        second = _runtime(tmp_path, monkeypatch)
        second.load_state()
        second.capture_source("synth", url)
        _close(second)

    after = _derived(tmp_path)
    assert {path: after.get(path) for path in before} == before
