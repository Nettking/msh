"""Regression tests for the defects found in the fourth independent review (Federation).

E2 - a reconcile failure ended the cycle before delivery, so rows already durable in the
     outbox stayed pending even after storage recovered; and two sources with the same
     input-dependent data defect (RecursionError) were treated as one systemic fault.
E3 - a batch with an Agent timestamp that the storage contract cannot read was enqueued
     as captured; storage rejected it on every retry and the source's later batches
     queued behind it.
R1 - one source's corrupt publication frontier record stopped publication for every
     source.
"""

from __future__ import annotations

import asyncio
import json
import logging
from pathlib import Path

import pytest

from catalog.federation.errors import FederationValidationError
from catalog.federation.incremental_recorder_publication import (
    IncrementalRecorderArchiveReconciler,
)
from catalog.federation.recorder_publication import (
    LOCAL_INTEGRITY_ERROR,
    RecorderFederationDeliveryWorker,
)
from catalog.mtconnect_recorder.tests.test_round4_resilience import (
    _agent,
    _observation,
    _streams,
    _worker,
)

from .test_end_to_end_fault_injection import _Publisher
from .test_publication_fault_categories import LOGGER_NAME, _Storage
from .test_recorder_publication_quarantine import (
    DATASET,
    _datasets,
    _two_source_recorder,
)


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


def _delivery_worker(reconciler) -> RecorderFederationDeliveryWorker:
    return RecorderFederationDeliveryWorker(
        reconciler=reconciler, queue=reconciler.queue, poll_interval_seconds=0.01
    )


def _enqueued_but_not_delivered(tmp_path: Path):
    """Two sources whose batches reached the outbox while storage was unreachable."""

    reconciler, outbox, stored = _two_source_recorder(tmp_path)
    reconciler.reconcile()
    assert _datasets(outbox) == {DATASET["Mazak"], DATASET["Okuma"]}
    storage = reconciler.queue.client = _Storage()
    return reconciler, outbox, stored, storage


# ---------------------------------------------------------------- E2


def test_the_same_input_dependent_defect_in_every_source_is_quarantined_and_the_outbox_delivered(
    tmp_path: Path,
) -> None:
    reconciler, outbox, stored, storage = _enqueued_but_not_delivered(tmp_path)
    depth = 100_000  # deeper than the JSON decoder recurses: a data defect, not a code defect
    for name in ("Mazak", "Okuma"):
        Path(stored[name].observation_path).write_text(
            '{"sequence": 10, "value": ' + "[" * depth + "]" * depth + "}\n", encoding="utf-8"
        )

    result = asyncio.run(_delivery_worker(reconciler).run_cycle(force_reconcile=True))

    assert result.reconcile.quarantine.total == 2
    assert {s.error_code for s in result.reconcile.quarantine.sources} == {"recorder-publication-unexpected-error"}
    assert result.delivery.committed == 2
    assert storage.datasets == {DATASET["Mazak"], DATASET["Okuma"]}
    assert _datasets(outbox) == set()


def test_a_failed_reconcile_still_delivers_the_rows_already_in_the_outbox(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    reconciler, outbox, _stored, storage = _enqueued_but_not_delivered(tmp_path)

    def code_defect(self, **kwargs):
        raise TypeError("synthetic code defect")

    monkeypatch.setattr(type(reconciler), "_content", code_defect)
    worker = _delivery_worker(reconciler)
    with pytest.raises(FederationValidationError) as failure:
        asyncio.run(worker.run_cycle(force_reconcile=True))
    assert failure.value.code == "recorder-publication-systemic-error"
    assert worker.last_cycle_stage == "reconcile", "the failure is attributed to the stage that failed"
    assert storage.datasets == {DATASET["Mazak"], DATASET["Okuma"]}, "durable rows are delivered anyway"
    assert _datasets(outbox) == set()


def test_unreadable_recorder_state_fails_the_cycle_but_the_outbox_drains(tmp_path: Path) -> None:
    reconciler, outbox, _stored, storage = _enqueued_but_not_delivered(tmp_path)
    reconciler.checkpoint_file.write_text("{", encoding="utf-8")

    with pytest.raises(FederationValidationError) as failure:
        asyncio.run(_delivery_worker(reconciler).run_cycle(force_reconcile=True))

    assert failure.value.code == "malformed-recorder-state", "a contract-level code still fails the cycle"
    assert storage.datasets == {DATASET["Mazak"], DATASET["Okuma"]}
    assert _datasets(outbox) == set()


# ---------------------------------------------------------------- R1


def test_a_corrupt_publication_frontier_record_fences_only_its_source(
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
    (mazak,) = [r for r in records if "mazak" in str(r).lower()]
    mazak.write_text("{", encoding="utf-8")

    caplog.set_level(logging.INFO, logger=LOGGER_NAME)
    result = reconciler.reconcile()

    assert result.quarantine.total == 1
    (fenced,) = result.quarantine.sources
    assert (fenced.source_name, fenced.error_code) == ("Mazak", LOCAL_INTEGRITY_ERROR)
    assert [r for r in records if r.exists()] == [mazak], "the healthy source's record was processed"
    errors = [r for r in caplog.records if r.levelno == logging.ERROR and "Mazak" in r.getMessage()]
    assert errors and LOCAL_INTEGRITY_ERROR in errors[0].getMessage()
    assert _datasets(outbox) == {DATASET["Mazak"], DATASET["Okuma"]}


# ---------------------------------------------------------------- E3


def test_unreadable_agent_timestamps_are_published_as_missing_and_the_source_continues(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    last = [3]
    sent = {1: "not-a-time", 5: "2026-08-24T00:00:05"}  # malformed first; one without an offset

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
    assert {s: local[s]["timestamp"] for s in sent} == sent, "the local files keep what the Agent sent"

    publisher = _Publisher(tmp_path)
    publisher.reconciler.reconcile()
    published = {
        observation["sequence"]: observation
        for entry in publisher.outbox.pending()
        for observation in entry.payload["content"]["observations"]
    }

    publisher.deliver_all()  # storage used to reject the first batch forever, and the rest behind it
    with publisher.storage.mirror._connect() as connection:
        stored = sorted(int(row["sequence"]) for row in connection.execute("SELECT sequence FROM observations"))
    assert stored == [1, 2, 3, 4, 5, 6]
    for sequence, text in sent.items():
        observation = published[sequence]
        assert (observation["timestamp"], observation["timestamp_missing"], observation["timestamp_invalid"]) == (
            None,
            True,
            text,
        )
    assert all("timestamp_invalid" not in published[s] for s in (2, 3, 4, 6))
