"""Regression tests for the defects found in the final cumulative review (Federation).

Q1 - a quarantined source was reported as "degraded" only in cycles that reconciled; a
     cycle reconciles only when capture commits or the quarantine retry is due, so on an
     idle recorder the health surface read "publishing" while the source stayed fenced.
RB2 - a mirror that an older version wrote keeps that version's rules (values carried
     across gaps, no missing-timestamp flag) until it is rebuilt. Not a code defect: the
     test shows that the documented remedy, rebuilding from the verified index, restores
     the current rules whatever the views held.
"""

from __future__ import annotations

import asyncio
import time
from pathlib import Path

import pytest

from catalog.federation.incremental_recorder_publication import (
    IncrementalRecorderArchiveReconciler,
)
from catalog.federation.recorder_publication import (
    LOCAL_INTEGRITY_ERROR,
    RecorderFederationDeliveryWorker,
    RecorderPublicationCycleReport,
)
from catalog.mtconnect_recorder.tests.test_round4_resilience import (
    _agent,
    _observation,
    _streams,
    _worker,
)

from .test_end_to_end_fault_injection import _Publisher
from .test_publication_fault_categories import _Storage
from .test_recorder_publication_quarantine import _two_source_recorder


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


def _with_a_torn_frontier_record(tmp_path: Path):
    """Two sources; Mazak's publication frontier record is torn, Okuma's is sound."""

    base, _outbox, _stored = _two_source_recorder(tmp_path)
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
    (mazak,) = [r for r in (tmp_path / "data").rglob("publication_pending/**/*.json") if "mazak" in str(r).lower()]
    original = mazak.read_bytes()
    mazak.write_text("{", encoding="utf-8")
    reconciler.queue.client = _Storage()
    return reconciler, mazak, original


def test_a_quarantined_source_stays_visible_in_cycles_that_do_not_reconcile(tmp_path: Path) -> None:
    reconciler, mazak, original = _with_a_torn_frontier_record(tmp_path)
    worker = RecorderFederationDeliveryWorker(
        reconciler=reconciler, queue=reconciler.queue, poll_interval_seconds=0.01
    )
    worker.quarantine_retry_seconds = 3600.0  # no retry within the test: only idle cycles

    first = asyncio.run(worker.run_cycle(force_reconcile=True))
    assert first.reconcile is not None and first.reconcile.quarantine.total == 1

    idle = [asyncio.run(worker.run_cycle()) for _ in range(5)]
    assert all(result.reconcile is None for result in idle), "no capture, no retry due: no reconcile"
    for result in idle:
        report = RecorderPublicationCycleReport(result=result)
        assert (report.state, report.quarantined_sources) == ("degraded", 1)
        (fenced,) = result.quarantine.sources
        assert (fenced.source_name, fenced.error_code) == ("Mazak", LOCAL_INTEGRITY_ERROR)

    mazak.write_bytes(original)  # the operator repairs the record
    worker._quarantine_retry_at = time.monotonic() - 1  # the retry is due
    repaired = asyncio.run(worker.run_cycle())
    assert repaired.reconcile is not None and repaired.reconcile.quarantine.total == 0
    assert RecorderPublicationCycleReport(result=repaired).state == "publishing"
    after = asyncio.run(worker.run_cycle())
    assert (RecorderPublicationCycleReport(result=after).state, after.quarantine.total) == ("publishing", 0)


def test_a_mirror_rebuild_rewrites_views_an_older_version_wrote(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def respond(path: str, query: dict[str, list[str]]) -> bytes:
        observations = [_observation(1), _observation(2, timestamp="31/12/2026 25:00"), _observation(3)]
        return _streams(observations, last=3, next_sequence=4).encode("utf-8")

    with _agent(respond, []) as url, _worker(tmp_path, monkeypatch) as worker:
        assert worker.capture_source("synth", url).success
    publisher = _Publisher(tmp_path)
    publisher.reconciler.reconcile()
    publisher.deliver_all()
    views = sorted(path for path in (tmp_path / "mirror").rglob("*.jsonl") if path.is_file())
    assert views
    current = {path: path.read_bytes() for path in views}
    assert any(b'"timestamp_missing":true' in content.replace(b" ", b"") for content in current.values())

    for path in views:  # what a rolled-back mirror leaves behind: other rules, other rows
        path.write_text('{"sequence": 2, "timestamp": null, "p": "carried"}\n', encoding="utf-8")

    assert publisher.storage.mirror.rebuild_materializations() >= 1
    assert {path: path.read_bytes() for path in views} == current
