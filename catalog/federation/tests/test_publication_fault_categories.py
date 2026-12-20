"""H4: source-specific and systemic faults are told apart, reported, logged and recovered from.

Both categories are driven through the publication worker's required loop, so the tests
see what operators see: the cycle report handed to the health sink and the log.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from pathlib import Path

import pytest

from catalog.federation.errors import FederationValidationError
from catalog.federation.phase_d_client import PhaseDIngestOutcome
from catalog.federation.recorder_publication import (
    RecorderFederationDeliveryWorker,
    RecorderPublicationCycleReport,
)

from .test_recorder_publication_quarantine import (
    DATASET,
    _datasets,
    _two_source_recorder,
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


LOGGER_NAME = "catalog.federation.recorder_publication"


class _Storage:
    """Committing storage that records which datasets reached it."""

    def __init__(self) -> None:
        self.datasets: set[str] = set()

    async def ingest_batch(self, **kwargs) -> PhaseDIngestOutcome:
        self.datasets.add(str(kwargs["dataset_id"]))
        return PhaseDIngestOutcome(committed=True)


def _run_cycles(
    worker: RecorderFederationDeliveryWorker,
    cycles: int,
    between: Callable[[int], None],
) -> list[RecorderPublicationCycleReport]:
    reports: list[RecorderPublicationCycleReport] = []

    async def main() -> None:
        stop = asyncio.Event()

        def observe(report: RecorderPublicationCycleReport) -> None:
            reports.append(report)
            between(len(reports))
            if len(reports) >= cycles:
                stop.set()

        worker.cycle_observer = observe
        await asyncio.wait_for(worker.run_forever(stop), timeout=30)

    asyncio.run(main())
    return reports


def test_a_systemic_fault_fails_the_cycle_visibly_and_publishing_resumes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    reconciler, outbox, _stored = _two_source_recorder(tmp_path)
    storage = reconciler.queue.client = _Storage()
    working_enqueue = reconciler.queue.enqueue

    def broken_enqueue(**_kwargs):
        raise FederationValidationError("outbox-backing-resource-changed", "outbox", "synthetic fault")

    monkeypatch.setattr(reconciler.queue, "enqueue", broken_enqueue)
    worker = RecorderFederationDeliveryWorker(
        reconciler=reconciler, queue=reconciler.queue, poll_interval_seconds=0.01
    )

    def between(count: int) -> None:
        if count == 2:  # the fault persists for two cycles, then clears
            monkeypatch.setattr(reconciler.queue, "enqueue", working_enqueue)

    caplog.set_level(logging.INFO, logger=LOGGER_NAME)
    reports = _run_cycles(worker, 3, between)

    assert [r.state for r in reports] == ["failing", "failing", "publishing"]
    assert [r.error_code for r in reports[:2]] == ["outbox-backing-resource-changed"] * 2
    assert [r.consecutive_failures for r in reports[:2]] == [1, 2]
    assert all(r.quarantined_sources == 0 for r in reports), "a systemic fault is not a source fault"
    assert storage.datasets == {DATASET["Mazak"], DATASET["Okuma"]}
    assert _datasets(outbox) == set(), "everything enqueued was delivered"
    records = [r for r in caplog.records if r.name == LOGGER_NAME]
    errors = [r for r in records if r.levelno == logging.ERROR]
    assert len(errors) == 1 and "outbox-backing-resource-changed" in errors[0].getMessage()
    assert any("recovered after 2 failed cycle" in r.getMessage() for r in records)
    assert not [r for r in records if "quarantined" in r.getMessage()]


def test_a_source_fault_degrades_only_that_source_and_it_resumes_after_repair(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    reconciler, outbox, _stored = _two_source_recorder(tmp_path)
    storage = reconciler.queue.client = _Storage()
    original = type(reconciler)._content
    broken = {"Mazak": True}

    def content(self, **kwargs):
        if broken.get(kwargs["source_name"]):
            raise KeyError("synthetic archive defect")
        return original(self, **kwargs)

    monkeypatch.setattr(type(reconciler), "_content", content)
    worker = RecorderFederationDeliveryWorker(
        reconciler=reconciler, queue=reconciler.queue, poll_interval_seconds=0.01
    )
    worker.quarantine_retry_seconds = 0.05

    def between(count: int) -> None:
        if count == 1:
            assert storage.datasets == {DATASET["Okuma"]}, "the healthy source is not held back"
            broken["Mazak"] = False  # an operator repairs the archive; no new capture arrives

    caplog.set_level(logging.INFO, logger=LOGGER_NAME)
    reports = _run_cycles(worker, 12, between)

    first = reports[0]
    assert (first.state, first.error_code, first.quarantined_sources) == ("degraded", None, 1)
    (quarantined,) = first.result.reconcile.quarantine.sources
    assert (quarantined.source_name, quarantined.error_code) == (
        "Mazak",
        "recorder-publication-unexpected-error",
    )
    warnings = [
        r for r in caplog.records
        if r.name == LOGGER_NAME and r.levelno == logging.WARNING and "Mazak" in r.getMessage()
    ]
    assert warnings and "recorder-publication-unexpected-error" in warnings[0].getMessage()
    assert reports[-1].state == "publishing", "the repaired source resumes without new capture"
    assert storage.datasets == {DATASET["Mazak"], DATASET["Okuma"]}
    assert _datasets(outbox) == set()
    assert not [r for r in caplog.records if r.name == LOGGER_NAME and r.levelno >= logging.ERROR]


def test_the_same_unexpected_error_in_every_source_fails_the_cycle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """D8: a code or environment fault that hits every source is systemic, not two
    source quarantines; the cycle fails with a code operators can alert on."""
    reconciler, _outbox, _stored = _two_source_recorder(tmp_path)
    reconciler.queue.client = _Storage()

    def broken(self, **kwargs):
        raise TypeError("synthetic code defect")

    monkeypatch.setattr(type(reconciler), "_content", broken)
    worker = RecorderFederationDeliveryWorker(
        reconciler=reconciler, queue=reconciler.queue, poll_interval_seconds=0.01
    )
    caplog.set_level(logging.INFO, logger=LOGGER_NAME)
    (report,) = _run_cycles(worker, 1, lambda _count: None)
    assert (report.state, report.error_code, report.quarantined_sources) == (
        "failing",
        "recorder-publication-systemic-error",
        0,
    )
    assert any("treating it as a systemic fault" in r.getMessage() for r in caplog.records)
