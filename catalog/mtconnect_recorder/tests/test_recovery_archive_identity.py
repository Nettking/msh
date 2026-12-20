"""Regression test for the M1 follow-up: crash recovery must find a batch archived from received bytes.

The raw archive is named by the digest of the bytes the Agent sent. The recovery
frontier must use the same digest; otherwise any body that differs from the UTF-8
encoding of its stripped text (a trailing newline, a byte-order mark, a non-UTF-8
charset) is not found after a crash and is fetched and archived a second time.
"""

from __future__ import annotations

import contextlib
import json
import re
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest

from catalog.mtconnect_recorder import runtime as recorder_runtime
from catalog.mtconnect_recorder.storage import DurableRecorderStore

from .test_recorder_ingress_bounds import PROBE_XML, _streams_xml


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


class _Crash(BaseException):
    pass


@contextlib.contextmanager
def _agent(available: list[int]) -> Iterator[str]:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            url = urlsplit(self.path)
            last = available[0]
            if url.path.endswith("/probe"):
                body = PROBE_XML
            else:
                start = int(parse_qs(url.query).get("from", ["1"])[0])
                count = int(parse_qs(url.query).get("count", ["100"])[0])
                wanted = list(range(start, min(last, start + count - 1) + 1))
                if not url.path.endswith("/sample") or not wanted:
                    wanted = [last]
                body = re.sub(r'firstSequence="\d+"', 'firstSequence="1"', _streams_xml(wanted))
                body = body.replace(f'lastSequence="{wanted[-1]}"', f'lastSequence="{last}"')
            payload = (body + "\n").encode("utf-8")  # cppagent-style trailing newline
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


def _worker(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> recorder_runtime.RecorderRuntime:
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


def test_batch_archived_before_a_crash_is_recovered_not_refetched(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    available = [5]
    with _agent(available) as url:
        first = _worker(tmp_path, monkeypatch)
        assert first.capture_source("synth", url).success
        _close(first)

        available[0] = 10
        crashing = _worker(tmp_path, monkeypatch)
        original = recorder_runtime.RecorderRuntime._commit_checkpoint

        def crash(self, **kwargs):
            raise _Crash

        monkeypatch.setattr(recorder_runtime.RecorderRuntime, "_commit_checkpoint", crash)
        with pytest.raises(_Crash):
            crashing.capture_source("synth", url)
        monkeypatch.setattr(recorder_runtime.RecorderRuntime, "_commit_checkpoint", original)
        _close(crashing)

        available[0] = 15
        restarted = _worker(tmp_path, monkeypatch)
        assert restarted.capture_source("synth", url).success
        _close(restarted)

    raw = sorted(p.name.split("-next")[0] for p in (tmp_path / "data").rglob("seq-*.xml.gz"))
    assert raw == ["seq-1-5", "seq-11-15", "seq-6-10"]
    sequences = [
        json.loads(line)["sequence"]
        for path in (tmp_path / "data").rglob("*.ndjson")
        for line in path.read_text(encoding="utf-8").splitlines()
        if line
    ]
    assert sorted(sequences) == list(range(1, 16))
