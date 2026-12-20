"""The admission planner reserves at least what a recorder transaction writes.

The remediation added fields to the raw manifest (``raw_decode_errors``,
``decoded_sha256``) and to the recovery pointer (``raw_encoding``, ``raw_decode_errors``,
``received_at``, ``decoded_sha256``), but the planner's size estimates still described
the files as they were before.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from catalog.mtconnect_recorder._resource_pressure_impl import (
    _frontier_sizes,
    _raw_manifest_size,
)
from catalog.mtconnect_recorder.parsing import parse_streams
from catalog.mtconnect_recorder.recovery_frontier import RecorderRecoveryFrontier
from catalog.mtconnect_recorder.storage import DurableRecorderStore
from catalog.mtconnect_recorder.xml_text import decode_xml_payload

from .test_round4_resilience import _observation, _streams


@pytest.fixture(autouse=True)
def _independent_of_host_free_space(monkeypatch: pytest.MonkeyPatch) -> None:
    """These tests exercise size planning, not the host's free disk (M8)."""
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


@pytest.mark.parametrize("lenient", [False, True], ids=["strict", "lenient"])
def test_the_manifest_and_the_recovery_pointer_fit_their_reservations(tmp_path: Path, lenient: bool) -> None:
    payload = _streams([_observation(1, value="BADVALUE"), _observation(2)], last=2, next_sequence=3).encode("utf-8")
    if lenient:
        payload = payload.replace(b"BADVALUE", b"Pr\xf8ve")
    text = decode_xml_payload(payload, "text/xml")
    assert (text.decode_errors == "replace") is lenient
    batch = parse_streams(text, source_name="synth", probe=None, received_at="2026-08-24T00:01:00.123456Z")
    store = DurableRecorderStore(tmp_path / "data")
    digest = text.archive.sha256

    manifest_estimate = _raw_manifest_size(store, source_name="synth", requested_from=1, batch=batch, raw_sha256=digest)
    pointer_estimate, _clear = _frontier_sizes(
        store, source_name="synth", requested_from=1, batch=batch, raw_sha256=digest
    )
    pointer = RecorderRecoveryFrontier(store).mark_pending(source_name="synth", requested_from=1, xml_text=text, batch=batch)
    pointer_size = pointer.stat().st_size
    stored = store.store_batch(source_name="synth", requested_from=1, xml_text=text, batch=batch)
    manifest_size = stored.raw_path.with_suffix(".manifest.json").stat().st_size

    assert manifest_size <= manifest_estimate
    assert pointer_size <= pointer_estimate
