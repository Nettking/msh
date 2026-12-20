"""Regression tests for the defects found in the fifth independent review (Federation).

N2 - the recorder storage adapter named a prepared delivery by the text re-encoded as
     UTF-8, a second identity implementation that disagrees with the archive for any
     response that was not UTF-8; such a delivery was never activated.
N3 - the same local integrity fault in every source (an unreadable publication state
     root, say) fenced each source and reported "degraded" instead of a systemic fault.
N4 - the storage contract refused a lower-case "z" (valid RFC 3339), and the unreadable
     timestamp text published in ``timestamp_invalid`` was neither bounded nor printable.
"""

from __future__ import annotations

import ast
import asyncio
import hashlib
import json
import logging
import sqlite3
from datetime import UTC, datetime
from pathlib import Path

import pytest

from catalog.federation.errors import FederationValidationError
from catalog.federation.filesystem_storage import FilesystemRecorderStorageProvider
from catalog.federation.incremental_recorder_publication import (
    IncrementalRecorderArchiveReconciler,
)
from catalog.federation.outbox import SQLiteOutbox
from catalog.federation.recorder_payload import is_storage_timestamp
from catalog.federation.recorder_publication import (
    MAX_INVALID_TIMESTAMP_TEXT,
    RecorderFederationDeliveryWorker,
    _invalid_timestamp_text,
)
from catalog.mtconnect_recorder.parsing import parse_probe, parse_streams
from catalog.mtconnect_recorder.tests.test_archive_identity import _digest_calls
from catalog.mtconnect_recorder.tests.test_round4_resilience import (
    _agent,
    _observation,
    _streams,
    _worker,
)
from catalog.mtconnect_recorder.tests.test_round6_identity import LATIN1, PROBE
from catalog.mtconnect_recorder.xml_text import decode_xml_payload

from .test_end_to_end_fault_injection import _Publisher
from .test_publication_fault_categories import LOGGER_NAME, _Storage
from .test_recorder_publication_quarantine import (
    DATASET,
    _datasets,
    _two_source_recorder,
)

NOW = datetime(2026, 7, 28, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _independent_of_host_free_space(monkeypatch: pytest.MonkeyPatch) -> None:
    """These tests exercise publication logic, not the host's free disk (M8)."""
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


# ---------------------------------------------------------------- N2


def _decoders():
    other_root = pytest.importorskip("mtconnect_recorder.xml_text")
    return {"catalog-root": decode_xml_payload, "other-root": other_root.decode_xml_payload}


@pytest.mark.parametrize("root", ["catalog-root", "other-root"])
def test_the_storage_adapter_names_a_latin1_batch_by_its_received_bytes(tmp_path: Path, root: str) -> None:
    raw = LATIN1.encode("latin-1")
    received = _decoders()[root](raw, "text/xml")
    batch = parse_streams(received, source_name="machine", probe=parse_probe(PROBE))
    adapter = FilesystemRecorderStorageProvider(tmp_path / "data", SQLiteOutbox(tmp_path / "outbox.db"))
    adapter.store_batch(
        source_name="machine", requested_from=1, xml_text=received, batch=batch,
        session_id="s", destination_id="cap", now=NOW,
    )

    (manifest,) = (tmp_path / "data").rglob("*manifest.json")
    assert json.loads(manifest.read_text(encoding="utf-8"))["raw_sha256"] == hashlib.sha256(raw).hexdigest()
    with sqlite3.connect(tmp_path / "outbox.db") as db:  # a crash before activation
        db.execute("UPDATE outbox SET state='prepared'")
    recovered = FilesystemRecorderStorageProvider(tmp_path / "data", SQLiteOutbox(tmp_path / "outbox.db"))
    assert recovered.reconcile(now=NOW) == 1, "the prepared delivery matches its archive"


def test_the_storage_adapter_has_no_identity_implementation_of_its_own() -> None:
    adapter = Path(__file__).resolve().parents[1] / "filesystem_storage.py"
    assert _digest_calls(ast.parse(adapter.read_text(encoding="utf-8"))) == []


# ---------------------------------------------------------------- N3


def test_an_integrity_fault_in_every_source_is_systemic_and_the_outbox_still_drains(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    base, outbox, _stored = _two_source_recorder(tmp_path)
    reconciler = IncrementalRecorderArchiveReconciler(
        store=base.store,
        checkpoint_file=base.checkpoint_file,
        queue=base.queue,
        target=base.target,
        max_content_bytes=base.max_content_bytes,
    )
    retire = reconciler.frontier.retire
    reconciler.frontier.retire = lambda _pending: None  # keep the discovery records of this pass
    assert reconciler.reconcile().enqueued == 2
    reconciler.frontier.retire = retire
    records = sorted((tmp_path / "data").rglob("publication_pending/**/*.json"))
    assert len(records) == 2
    for record in records:
        record.write_text("{", encoding="utf-8")
    storage = reconciler.queue.client = _Storage()

    caplog.set_level(logging.INFO, logger=LOGGER_NAME)
    worker = RecorderFederationDeliveryWorker(
        reconciler=reconciler, queue=reconciler.queue, poll_interval_seconds=0.01
    )
    with pytest.raises(FederationValidationError) as failure:
        asyncio.run(worker.run_cycle(force_reconcile=True))

    assert failure.value.code == "recorder-publication-systemic-error"
    assert worker.last_cycle_stage == "reconcile"
    assert storage.datasets == {DATASET["Mazak"], DATASET["Okuma"]}, "durable rows are delivered anyway"
    assert _datasets(outbox) == set()
    assert any(
        r.levelno == logging.ERROR and "every recorder source failed a local integrity check" in r.getMessage()
        for r in caplog.records
    )


# ---------------------------------------------------------------- N4


@pytest.mark.parametrize(
    ("text", "readable"),
    [
        ("2026-08-24T00:00:05Z", True),
        ("2026-08-24T00:00:05z", True),
        ("2026-08-24t00:00:05z", True),
        ("2026-08-24T00:00:05.5z", True),
        ("2026-08-24t00:00:05.5+01:00", True),
        ("2026-08-24T00:00:05", False),
        ("2026-08-24T00:00:05zz", False),
        ("2026-08-24T00:00:05Zz", False),
        ("2026-08-24T00:00:05+00:00z", False),
        ("z", False),
    ],
)
def test_the_storage_contract_reads_rfc3339_lower_case_designators(text: str, readable: bool) -> None:
    assert is_storage_timestamp(text) is readable


@pytest.mark.parametrize(
    "stem",
    [
        "2026-08-24T00:00:05",
        "2026-08-24T00:00:05.1234567",
        "2026-08-24 00:00:05",
        "2026-08-24T00:00",
        "20260824T000005",
        "2026-13-24T00:00:05",
        "2026-08-24T00:00:05Z",
        "2026-08-24T00:00:05+00:00",
        "2026-08-24",
        "",
    ],
)
def test_a_lower_case_z_is_read_exactly_as_an_upper_case_z(stem: str) -> None:
    """Only the case of the designator changed (N4); nothing else is newly accepted.

    A stem that itself contains a lower-case "z" is outside this rule: a stray "z" before
    an offset is read as Python's fromisoformat reads it, as it was before (a known
    limitation, documented in docs/specs/telemetry_semantics.md).
    """
    assert is_storage_timestamp(stem + "z") is is_storage_timestamp(stem + "Z")


@pytest.mark.parametrize(
    ("timestamp", "expected"),
    [
        ("31/12/2026 25:00", "31/12/2026 25:00"),
        ("a\x00b\nc\x7f", "a\\u0000b\\nc\\u007f"),
        ("x" * 600, "x" * (MAX_INVALID_TIMESTAMP_TEXT - 3) + "..."),
        ("\ud800bad", "\\ud800bad"),
        (12345, "12345"),
        (["2026", None], '["2026", null]'),
        ("", ""),
    ],
)
def test_unreadable_timestamp_text_is_published_bounded_and_printable(timestamp, expected: str) -> None:
    text = _invalid_timestamp_text(timestamp)
    assert text == expected
    assert len(text.encode("utf-8")) <= MAX_INVALID_TIMESTAMP_TEXT
    assert not any(ord(character) < 32 or ord(character) == 127 for character in text)


def test_lower_case_designators_are_published_as_sent_and_unreadable_text_is_bounded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    last = [3]
    sent = {1: "2026-08-24t00:00:01z", 2: "x" * 600, 3: "31/12/2026&#10;25:00", 5: "2026-08-24T00:00:05.5z"}

    def respond(path: str, query: dict[str, list[str]]) -> bytes:
        start = int(query.get("from", [str(last[0])])[0]) if path.endswith("/sample") else last[0]
        wanted = list(range(start, last[0] + 1)) or [last[0]]
        observations = [_observation(s, timestamp=sent.get(s)) for s in wanted]
        return _streams(observations, last=last[0], next_sequence=wanted[-1] + 1).encode("utf-8")

    with _agent(respond, []) as url, _worker(tmp_path, monkeypatch) as worker:
        assert worker.capture_source("synth", url).success
        last[0] = 6
        assert worker.capture_source("synth", url).success
    local = {
        row["sequence"]: row
        for path in (tmp_path / "data").rglob("*.ndjson")
        for row in map(json.loads, path.read_text(encoding="utf-8").splitlines())
    }
    assert local[2]["timestamp"] == "x" * 600 and local[3]["timestamp"] == "31/12/2026\n25:00", (
        "the local files keep what the Agent sent"
    )

    publisher = _Publisher(tmp_path)
    publisher.reconciler.reconcile()
    published = {
        observation["sequence"]: observation
        for entry in publisher.outbox.pending()
        for observation in entry.payload["content"]["observations"]
    }
    publisher.deliver_all()
    with publisher.storage.mirror._connect() as connection:
        stored = sorted(int(row["sequence"]) for row in connection.execute("SELECT sequence FROM observations"))
    assert stored == [1, 2, 3, 4, 5, 6]

    for sequence in (1, 5):
        assert published[sequence]["timestamp"] == sent[sequence], "a readable timestamp is published as sent"
        assert not published[sequence].get("timestamp_missing")
    assert published[2]["timestamp_invalid"] == "x" * (MAX_INVALID_TIMESTAMP_TEXT - 3) + "..."
    assert published[3]["timestamp_invalid"] == "31/12/2026\\n25:00"
    for sequence in (2, 3):
        assert (published[sequence]["timestamp"], published[sequence]["timestamp_missing"]) == (None, True)
