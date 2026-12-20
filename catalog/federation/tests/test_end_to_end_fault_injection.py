"""End-to-end fault injection across the capture and publication transaction (M1, L1, H4).

A synthetic Agent on 127.0.0.1 serves three body variants: UTF-8 with LF line endings,
UTF-8 with CRLF line endings and non-ASCII values, and UTF-16 with a byte-order mark.
Timestamps mix whole and fractional seconds, and one observation has no timestamp.

A process death is injected at every publication point of the recorder's capture
transaction, in order:

    recovery pointer -> raw archive -> raw manifest -> observations -> wide rows
    -> checkpoint -> recovery pointer cleared

and torn temporary files are left behind as a killed process would leave them. After a
restart the recorder must hold every sequence exactly once, every raw archive must be
byte-identical to a response the Agent sent and named by its SHA-256, and checkpoint and
recovery pointer must agree. The archive is then reconciled into the Federation outbox
and delivered to a telemetry mirror, with crashes and a lost acknowledgement on the
way: every observation must reach the mirror exactly once, under the identity of its raw
archive, and the missing timestamp must stay missing.
"""

from __future__ import annotations

import asyncio
import codecs
import contextlib
import gzip
import hashlib
import json
import os
import threading
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest

from catalog.federation.incremental_recorder_publication import (
    IncrementalRecorderArchiveReconciler,
)
from catalog.federation.models import CommitState
from catalog.federation.outbox import SQLiteOutbox
from catalog.federation.phase_d_client import PhaseDIngestOutcome
from catalog.federation.recorder_delivery import DurableRecorderDeliveryQueue
from catalog.federation.recorder_publication import RecorderPublicationTarget
from catalog.federation.storage_catalog import CommittedBatchReference
from catalog.federation.storage_protocol import BatchIngestRequest
from catalog.federation.telemetry_mirror import FederatedTelemetryMirror
from catalog.mtconnect_recorder import runtime as recorder_runtime
from catalog.mtconnect_recorder.storage import DurableRecorderStore

SESSION = "session-1"
SOURCE = "synth"
MISSING_TIMESTAMP = 8
PROBE = (
    '<?xml version="1.0" encoding="UTF-8"?>'
    '<MTConnectDevices xmlns="urn:mtconnect.org:MTConnectDevices:1.7">'
    '<Header instanceId="7"/>'
    '<Devices><Device id="machine" name="machine" uuid="machine-1"/>'
    "</Devices></MTConnectDevices>"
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


#: codec, byte-order mark, declared encoding, line ending, non-ASCII values
VARIANTS = {
    "utf8-lf": ("utf-8", b"", "UTF-8", "\n", False),
    "utf8-crlf-unicode": ("utf-8", b"", "UTF-8", "\r\n", True),
    "utf16-bom-unicode": ("utf-16-le", codecs.BOM_UTF16_LE, "UTF-16", "\n", True),
}


class _Crash(BaseException):
    """A process death: nothing after the injection point runs."""


def _document(wanted: list[int], last: int, variant: str, first: int = 1) -> bytes:
    codec, bom, declared, newline, unicode = VARIANTS[variant]

    def stamp(sequence: int) -> str:
        if sequence == MISSING_TIMESTAMP:
            return ""
        fraction = "" if sequence % 3 == 0 else f".{sequence % 3}5"
        return f' timestamp="2026-08-24T00:00:{sequence:02d}{fraction}Z"'

    samples = [
        f'<Position dataItemId="x" sequence="{s}"{stamp(s)}>{s}.5</Position>'
        for s in wanted
        if s % 2
    ]
    events = [
        f'<Program dataItemId="p" sequence="{s}"{stamp(s)}>{"Prøve µ" if unicode else "P"}{s}</Program>'
        for s in wanted
        if not s % 2
    ]
    lines = [
        f'<?xml version="1.0" encoding="{declared}"?>',
        '<MTConnectStreams xmlns="urn:mtconnect.org:MTConnectStreams:1.7">',
        f'<Header instanceId="7" firstSequence="{first}" lastSequence="{last}" nextSequence="{wanted[-1] + 1}"/>',
        '<Streams><DeviceStream name="machine" uuid="machine-1">',
        '<ComponentStream component="Path" componentId="c">',
    ]
    if samples:
        lines += ["<Samples>", *samples, "</Samples>"]
    if events:
        lines += ["<Events>", *events, "</Events>"]
    lines += ["</ComponentStream></DeviceStream></Streams></MTConnectStreams>", ""]
    return bom + newline.join(lines).encode(codec)


@contextlib.contextmanager
def _agent(variant: str, available: list[int], sent: list[bytes]) -> Iterator[str]:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            url = urlsplit(self.path)
            last = available[0]
            first = available[1] if len(available) > 1 else 1  # older sequences rolled out
            if url.path.endswith("/probe"):
                payload = PROBE.encode("utf-8")
            else:
                query = parse_qs(url.query)
                start = int(query.get("from", ["1"])[0])
                count = int(query.get("count", ["100"])[0])
                start = max(start, first)
                wanted = list(range(start, min(last, start + count - 1) + 1))
                if not url.path.endswith("/sample") or not wanted:
                    wanted = [last]
                payload = _document(wanted, last, variant, first)
                if url.path.endswith("/sample"):
                    sent.append(payload)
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


def _capture(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, url: str) -> None:
    monkeypatch.setattr(recorder_runtime, "DATA_DIR", tmp_path / "default-data")
    monkeypatch.setattr(recorder_runtime, "STATE_FILE", tmp_path / "state.json")
    monkeypatch.setattr(recorder_runtime, "REQUEST_TIMEOUT", 2)
    worker = recorder_runtime.RecorderRuntime()
    try:
        worker.store = DurableRecorderStore(tmp_path / "data")
        worker.load_state()
        result = worker.capture_source(SOURCE, url)
        assert result.success, result.error
    finally:
        worker.executor.shutdown(wait=True, cancel_futures=True)
        recorder_runtime.unregister_stop_target(worker)


def _is(suffix: str) -> Callable[[Path, str], bool]:
    return lambda _root, target: target.endswith(suffix)


#: Publication points of one capture transaction, in the order the recorder reaches them.
CAPTURE_POINTS: dict[str, tuple[Callable[[Path, str], bool], str]] = {
    "before-recovery-pointer": (_is(".recovery-frontier.json"), "before"),
    "after-recovery-pointer": (_is(".recovery-frontier.json"), "after"),
    "after-raw-archive": (_is(".xml.gz"), "after"),
    "after-raw-manifest": (_is(".xml.manifest.json"), "after"),
    "after-observations": (_is(".ndjson"), "after"),
    "after-wide-rows": (_is(".jsonl"), "after"),
    "after-checkpoint": (lambda root, target: target == str(root / "state.json"), "after"),
}


@contextlib.contextmanager
def _death_at(point: str, root: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    matches, phase = CAPTURE_POINTS[point]
    real = os.replace
    fired: list[str] = []

    def replace(src, dst, *args, **kwargs):
        target = os.fspath(dst)
        if fired or not matches(root, target):
            return real(src, dst, *args, **kwargs)
        fired.append(target)
        if phase == "after":
            real(src, dst, *args, **kwargs)
        raise _Crash(point)

    monkeypatch.setattr(os, "replace", replace)
    try:
        yield
    finally:
        monkeypatch.setattr(os, "replace", real)
    assert fired, f"the capture never reached {point}"


def _leave_torn_temporaries(root: Path) -> None:
    """What a killed process leaves behind: partial temporary files beside their targets."""
    (root / ".state.json.4242.1.tmp").write_bytes(b'{"schema": "fcp.mtconnect_rec')
    first_manifest = next((root / "data").rglob("seq-1-*.xml.manifest.json"))
    (first_manifest.parent / f".seq-6-10-next-11-{'0' * 64}.xml.gz.4242.1.tmp").write_bytes(b"\x1f\x8b\x08")


def _recorder_tree(root: Path, name: str) -> Path:
    return root / "data" / "sources" / "mtconnect_recorder" / name


def _rows(directory: Path, pattern: str) -> list[dict]:
    return [
        json.loads(line)
        for path in sorted(directory.rglob(pattern))
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


def _assert_recorder_consistent(root: Path, sent: list[bytes], last: int) -> dict[str, str]:
    """Return ``{"first-last": raw digest}`` after checking the recorder's durable state."""
    expected = list(range(1, last + 1))
    observations = _rows(_recorder_tree(root, "observations"), "*.ndjson")
    assert sorted(row["sequence"] for row in observations) == expected
    wide = _rows(_recorder_tree(root, "jsonl"), "*.jsonl")
    assert sorted(row["sequence"] for row in wide) == expected

    raw_root = _recorder_tree(root, "raw")
    identities: dict[str, str] = {}
    covered: list[int] = []
    for manifest_path in sorted(raw_root.rglob("seq-*.xml.manifest.json")):
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        first = manifest["first_observation_sequence"]
        last_sequence = manifest["last_observation_sequence"]
        covered.extend(range(first, last_sequence + 1))
        body = gzip.decompress(Path(manifest["raw_file"]).read_bytes())
        assert body in sent, "the archive must hold exactly the bytes the Agent sent"
        digest = hashlib.sha256(body).hexdigest()
        assert manifest["raw_sha256"] == digest
        assert manifest_path.name.endswith(f"-{digest}.xml.manifest.json")
        identities[f"{first}-{last_sequence}"] = digest
    assert sorted(covered) == expected, "raw batches must neither overlap nor leave gaps"
    archives = {p.name for p in raw_root.rglob("seq-*.xml.gz")}
    assert archives == {
        Path(json.loads(m.read_text(encoding="utf-8"))["raw_file"]).name
        for m in raw_root.rglob("seq-*.xml.manifest.json")
    }, "every raw archive has its manifest and no batch is archived twice"

    state = json.loads((root / "state.json").read_text(encoding="utf-8"))
    assert state["sources"][SOURCE]["next_sequence"] == last + 1
    pointer = json.loads(next(raw_root.rglob(".recovery-frontier.json")).read_text(encoding="utf-8"))
    assert (pointer["state"], pointer["next_sequence"]) == ("clear", last + 1)

    missing = next(row for row in observations if row["sequence"] == MISSING_TIMESTAMP)
    assert missing["timestamp"] is None and missing["timestamp_missing"] is True
    assert missing["received_at"], "the receive time is kept separately, never substituted"
    flagged = next(row for row in wide if row["sequence"] == MISSING_TIMESTAMP)
    assert flagged["timestamp"] is None and flagged["timestamp_missing"] is True
    return identities


class _Clock:
    def __init__(self) -> None:
        self.value = datetime(2026, 8, 24, 1, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        return self.value


class _MirrorStorage:
    """Storage that commits into a telemetry mirror; faults are injected by tests."""

    def __init__(self, mirror: FederatedTelemetryMirror) -> None:
        self.mirror = mirror
        self.lost_acknowledgements = 0
        self.calls: list[str] = []

    async def ingest_batch(
        self,
        *,
        group_id: str,
        dataset_id: str,
        batch_id: str,
        idempotency_key: str,
        content: object,
        created_at: datetime,
        dataset_schema_name: str = "fcp.storage.dataset.opaque",
        dataset_schema_version: int = 1,
    ) -> PhaseDIngestOutcome:
        assert isinstance(content, dict)
        self.calls.append(batch_id)
        encoded = json.dumps(
            content, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
        ).encode("utf-8")
        reference = CommittedBatchReference(
            session_id=SESSION,
            group_id=group_id,
            dataset_id=dataset_id,
            batch_id=batch_id,
            idempotency_key=idempotency_key,
            content_hash=BatchIngestRequest.calculate_content_hash(content),
            size_bytes=len(encoded),
            schema_name=dataset_schema_name,
            schema_version=dataset_schema_version,
            source_id=dataset_id,
            first_sequence=int(content["first_sequence"]),
            last_sequence=int(content["last_sequence"]),
            commit_state=CommitState.COMMITTED,
            acknowledged_provider_ids=("provider-1",),
            committed_at=created_at,
            manifest_revision=1,
            manifest_hash="sha256:" + "b" * 64,
        )
        self.mirror.ingest(reference, content)
        if self.lost_acknowledgements:
            self.lost_acknowledgements -= 1
            return PhaseDIngestOutcome(
                committed=False,
                retryable=True,
                error_code="test-acknowledgement-lost",
                message="storage committed the batch but the acknowledgement was lost",
            )
        return PhaseDIngestOutcome(committed=True)


class _Publisher:
    """One recorder node's publication side, rebuilt from disk like a restarted process."""

    def __init__(self, root: Path, *, max_content_bytes: int = 900_000) -> None:
        self.root = root
        self.clock = _Clock()
        self.outbox = SQLiteOutbox(root / "publisher" / "outbox.sqlite3")
        self.storage = _MirrorStorage(FederatedTelemetryMirror(root / "mirror" / "shared"))
        self.queue = DurableRecorderDeliveryQueue(
            outbox=self.outbox, client=self.storage, session_id=SESSION, clock=self.clock
        )
        self.reconciler = IncrementalRecorderArchiveReconciler(
            store=DurableRecorderStore(root / "data"),
            checkpoint_file=root / "state.json",
            queue=self.queue,
            target=RecorderPublicationTarget(
                session_id=SESSION, group_id="telemetry-storage", recorder_node_id="node-recorder-1"
            ),
            max_content_bytes=max_content_bytes,
        )

    def deliver_all(self) -> None:
        for _ in range(20):
            asyncio.run(self.queue.run_once())
            pending = self.outbox.pending()
            if not pending:
                return
            due = [entry.next_attempt_at for entry in pending if entry.next_attempt_at is not None]
            self.clock.value = max([self.clock.value, *due]) + timedelta(seconds=1)
        raise AssertionError("delivery did not complete")


def _assert_mirror_consistent(root: Path, identities: dict[str, str], last: int, calls: list[str]) -> None:
    mirror = FederatedTelemetryMirror(root / "mirror" / "shared")
    with mirror._connect() as connection:
        stored = sorted(
            int(row["sequence"]) for row in connection.execute("SELECT sequence FROM observations")
        )
    assert stored == list(range(1, last + 1)), "each observation reaches the mirror exactly once"
    rows = _rows(root / "mirror", "*.jsonl")
    assert sorted(row["sequence"] for row in rows) == list(range(1, last + 1))
    flagged = next(row for row in rows if row["sequence"] == MISSING_TIMESTAMP)
    assert flagged["timestamp"] is None and flagged["timestamp_missing"] is True
    assert flagged["received_at"]
    published = {call.rsplit(":", 1)[1] for call in calls}
    assert published == set(identities.values()), "publication carries the raw archive identity"


@pytest.mark.parametrize("variant", sorted(VARIANTS))
@pytest.mark.parametrize("point", list(CAPTURE_POINTS))
def test_capture_crash_then_restart_publishes_every_observation_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, point: str, variant: str
) -> None:
    sent: list[bytes] = []
    available = [5]
    with _agent(variant, available, sent) as url:
        _capture(tmp_path, monkeypatch, url)
        available[0] = 10
        with _death_at(point, tmp_path, monkeypatch), pytest.raises(_Crash):
            _capture(tmp_path, monkeypatch, url)
        _leave_torn_temporaries(tmp_path)
        available[0] = 15
        _capture(tmp_path, monkeypatch, url)
    identities = _assert_recorder_consistent(tmp_path, sent, 15)

    publisher = _Publisher(tmp_path)
    first = publisher.reconciler.reconcile()
    assert first.quarantine.total == 0
    assert first.enqueued == len(identities)
    again = publisher.reconciler.reconcile()
    assert (again.enqueued, again.quarantine.total) == (0, 0)
    publisher.storage.lost_acknowledgements = 1
    publisher.deliver_all()
    assert len(publisher.storage.calls) == len(identities) + 1, "only the unacknowledged batch is sent again"
    _assert_mirror_consistent(tmp_path, identities, 15, publisher.storage.calls)


@pytest.mark.parametrize(
    ("first_point", "second_point"),
    [("after-raw-archive", "after-raw-manifest"), ("after-raw-manifest", "after-observations")],
)
def test_a_crash_during_recovery_still_converges(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, first_point: str, second_point: str
) -> None:
    sent: list[bytes] = []
    available = [5]
    with _agent("utf8-crlf-unicode", available, sent) as url:
        _capture(tmp_path, monkeypatch, url)
        available[0] = 10
        with _death_at(first_point, tmp_path, monkeypatch), pytest.raises(_Crash):
            _capture(tmp_path, monkeypatch, url)
        with _death_at(second_point, tmp_path, monkeypatch), pytest.raises(_Crash):
            _capture(tmp_path, monkeypatch, url)
        available[0] = 15
        _capture(tmp_path, monkeypatch, url)
    _assert_recorder_consistent(tmp_path, sent, 15)


def _captured(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, str]:
    sent: list[bytes] = []
    available = [6]
    with _agent("utf8-crlf-unicode", available, sent) as url:
        _capture(tmp_path, monkeypatch, url)
        available[0] = 15
        _capture(tmp_path, monkeypatch, url)
    return _assert_recorder_consistent(tmp_path, sent, 15)


@pytest.mark.parametrize("stage", ["outbox-enqueue", "pending-retirement"])
def test_a_crash_between_outbox_writes_and_pointer_retirement_publishes_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stage: str
) -> None:
    identities = _captured(tmp_path, monkeypatch)
    publisher = _Publisher(tmp_path, max_content_bytes=4_000)
    seen: list[str] = []
    real = IncrementalRecorderArchiveReconciler._observe_stage

    def observe(self, name: str, source_name: str, **progress: int) -> None:
        if name == stage:
            seen.append(name)
            if len(seen) == 2:  # the second chunk, or the second batch's retirement
                raise _Crash(stage)
        real(self, name, source_name, **progress)

    monkeypatch.setattr(IncrementalRecorderArchiveReconciler, "_observe_stage", observe)
    with pytest.raises(_Crash):
        publisher.reconciler.reconcile()
    monkeypatch.setattr(IncrementalRecorderArchiveReconciler, "_observe_stage", real)

    restarted = _Publisher(tmp_path, max_content_bytes=4_000)
    resumed = restarted.reconciler.reconcile()
    assert resumed.quarantine.total == 0
    assert resumed.already_enqueued >= 1, "work done before the crash is recognised, not repeated"
    assert restarted.reconciler.reconcile().enqueued == 0
    restarted.deliver_all()
    _assert_mirror_consistent(tmp_path, identities, 15, restarted.storage.calls)


@pytest.mark.parametrize("where", ["before-mirror-commit", "after-mirror-commit"])
def test_a_crash_during_delivery_is_retried_idempotently(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, where: str
) -> None:
    identities = _captured(tmp_path, monkeypatch)
    publisher = _Publisher(tmp_path)
    assert publisher.reconciler.reconcile().enqueued == len(identities)
    if where == "before-mirror-commit":
        target, real = "ingest", FederatedTelemetryMirror.ingest
    else:
        target, real = "_materialize", FederatedTelemetryMirror._materialize

    def die(*_args, **_kwargs):
        raise _Crash(where)

    monkeypatch.setattr(FederatedTelemetryMirror, target, die)
    with pytest.raises(_Crash):
        publisher.deliver_all()
    monkeypatch.setattr(FederatedTelemetryMirror, target, real)

    restarted = _Publisher(tmp_path)
    assert restarted.reconciler.reconcile().enqueued == 0
    restarted.deliver_all()
    _assert_mirror_consistent(tmp_path, identities, 15, restarted.storage.calls)


def test_bytes_archived_before_a_crash_survive_an_agent_buffer_rollover(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The raw archive reached disk, the manifest did not, and the Agent has since
    dropped those sequences: they must be recovered from disk, not recorded as lost."""
    sent: list[bytes] = []
    available = [5]
    with _agent("utf16-bom-unicode", available, sent) as url:
        _capture(tmp_path, monkeypatch, url)
        available[0] = 10
        with _death_at("after-raw-archive", tmp_path, monkeypatch), pytest.raises(_Crash):
            _capture(tmp_path, monkeypatch, url)
        available[:] = [15, 11]
        _capture(tmp_path, monkeypatch, url)
    assert not list((tmp_path / "data").rglob("gap-*.json")), "no range may be recorded as lost"
    _assert_recorder_consistent(tmp_path, sent, 15)
