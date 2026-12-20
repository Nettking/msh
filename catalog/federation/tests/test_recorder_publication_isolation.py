"""Regression tests for H4: one source's data can never halt publication for every source."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from catalog.federation.errors import FederationValidationError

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


def _rewrite_lines(path: Path, change) -> None:
    lines = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    path.write_text("".join(change(json.dumps(record, sort_keys=True)) + "\n" for record in lines), encoding="utf-8")


def test_bare_nan_in_an_existing_archive_is_published_as_text(tmp_path: Path) -> None:
    reconciler, outbox, stored = _two_source_recorder(tmp_path)
    path = Path(stored["Mazak"].observation_path)
    # Files written before M4 hold bare NaN tokens, which strict JSON forbids.
    records = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    records[0]["value"] = float("nan")
    path.write_text("".join(json.dumps(record) + "\n" for record in records), encoding="utf-8")
    assert "NaN" in path.read_text(encoding="utf-8")

    result = reconciler.reconcile()

    assert result.quarantine.total == 0
    assert _datasets(outbox) == {DATASET["Mazak"], DATASET["Okuma"]}


def test_an_unlisted_validation_code_fences_only_its_source(tmp_path: Path, monkeypatch) -> None:
    reconciler, outbox, _stored = _two_source_recorder(tmp_path)
    original = type(reconciler)._content

    def failing_content(self, **kwargs):
        if kwargs["source_name"] == "Mazak":
            raise FederationValidationError("invalid-recorder-publication", "content", "synthetic fault")
        return original(self, **kwargs)

    monkeypatch.setattr(type(reconciler), "_content", failing_content)
    result = reconciler.reconcile()

    assert result.quarantine.total == 1
    assert result.quarantine.sources[0].source_name == "Mazak"
    assert result.quarantine.sources[0].error_code == "invalid-recorder-publication"
    assert _datasets(outbox) == {DATASET["Okuma"]}


def test_an_unexpected_data_error_fences_only_its_source(tmp_path: Path, monkeypatch) -> None:
    reconciler, outbox, _stored = _two_source_recorder(tmp_path)
    original = type(reconciler)._content

    def broken_content(self, **kwargs):
        if kwargs["source_name"] == "Mazak":
            raise KeyError("synthetic")
        return original(self, **kwargs)

    monkeypatch.setattr(type(reconciler), "_content", broken_content)
    result = reconciler.reconcile()

    assert result.quarantine.sources[0].error_code == "recorder-publication-unexpected-error"
    assert _datasets(outbox) == {DATASET["Okuma"]}


def test_a_rebuilt_batch_with_divergent_content_does_not_stop_reconciliation(tmp_path: Path) -> None:
    reconciler, outbox, stored = _two_source_recorder(tmp_path)
    first = reconciler.reconcile()
    assert first.enqueued >= 2

    # A rebuild re-derives the same raw batch with different derived fields.
    _rewrite_lines(Path(stored["Mazak"].observation_path), lambda line: line.replace('"unit"', '"unit_rebuilt"'))
    second = reconciler.reconcile()

    assert second.quarantine.total == 0
    assert second.divergent_existing >= 1
    assert _datasets(outbox) == {DATASET["Mazak"], DATASET["Okuma"]}


def test_a_systemic_outbox_fault_still_ends_the_cycle(tmp_path: Path, monkeypatch) -> None:
    reconciler, _outbox, _stored = _two_source_recorder(tmp_path)

    def broken_enqueue(**_kwargs):
        raise FederationValidationError("outbox-backing-resource-changed", "outbox", "synthetic fault")

    monkeypatch.setattr(reconciler.queue, "enqueue", broken_enqueue)
    with pytest.raises(FederationValidationError) as raised:
        reconciler.reconcile()
    assert raised.value.code == "outbox-backing-resource-changed"


def test_deeply_nested_data_fences_only_its_source(tmp_path: Path, monkeypatch) -> None:
    reconciler, outbox, _stored = _two_source_recorder(tmp_path)
    original = type(reconciler)._content

    def recursive_content(self, **kwargs):
        if kwargs["source_name"] == "Mazak":
            raise RecursionError("synthetic")
        return original(self, **kwargs)

    monkeypatch.setattr(type(reconciler), "_content", recursive_content)
    result = reconciler.reconcile()
    assert result.quarantine.sources[0].error_code == "recorder-publication-unexpected-error"
    assert _datasets(outbox) == {DATASET["Okuma"]}
