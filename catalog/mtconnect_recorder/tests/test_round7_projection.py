"""Regression tests for PJ1, found in the final cumulative review (canonical projection).

PJ1 - one Agent timestamp the projection could not read rejected the whole batch, its
      valid observations (FOVR included) too; and the projection refused a final
      lower-case "z", which the storage contract accepts and publication sends as is.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from catalog.federation.recorder_payload import is_storage_timestamp
from catalog.mtconnect_recorder.canonical.observation import (
    TIMESTAMP_INVALID_ATTRIBUTE,
    CanonicalObservationError,
    parse_timestamp,
    source_key,
)
from catalog.mtconnect_recorder.canonical.projection import (
    CanonicalObservationProjection,
)
from catalog.mtconnect_recorder.canonical.store import CanonicalObservationStore
from catalog.mtconnect_recorder.storage import DurableRecorderStore

from .test_round4_resilience import _agent, _observation, _streams, _worker
from .test_round6_identity import (
    _independent_of_host_free_space,  # noqa: F401 - autouse fixture
)

UNREADABLE = "31/12/2026 25:00"
LOWER_Z = "2026-08-24T00:00:03.5z"


def _project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    def respond(path: str, query: dict[str, list[str]]) -> bytes:
        observations = [
            _observation(1),
            _observation(2, timestamp=UNREADABLE),
            _observation(3, timestamp=LOWER_Z),
            '<Program dataItemId="p" sequence="4">P4</Program>',  # no timestamp at all
            _observation(5),
        ]
        return _streams(observations, last=5, next_sequence=6).encode("utf-8")

    with _agent(respond, []) as url, _worker(tmp_path, monkeypatch) as worker:
        assert worker.capture_source("synth", url).success
    store = DurableRecorderStore(tmp_path / "data")
    database = CanonicalObservationStore(tmp_path / "canonical.sqlite3")
    report = CanonicalObservationProjection(store=store, database=database).project_instance(
        source_name="synth", agent_instance_id=7
    )
    rows = database.observations_for_agent_instance(source_key=source_key("synth"), agent_instance_id=7)
    return report, {row.sequence: row for row in rows}


def test_one_unreadable_timestamp_no_longer_rejects_its_batch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    report, rows = _project(tmp_path, monkeypatch)

    assert (report.projected_batches, report.rejected_batches) == (1, 0)
    assert sorted(rows) == [1, 2, 3, 4, 5], "every observation of the batch is projected"
    for sequence in (1, 3, 5):
        assert rows[sequence].timestamp_source == "observation"
        assert TIMESTAMP_INVALID_ATTRIBUTE not in rows[sequence].attributes
    assert rows[3].observed_at.startswith("2026-08-24T00:00:03.5"), "a lower-case z is read as UTC"
    unreadable, missing = rows[2], rows[4]
    assert (unreadable.timestamp_source, unreadable.attributes[TIMESTAMP_INVALID_ATTRIBUTE]) == ("batch", UNREADABLE)
    assert missing.timestamp_source == "batch" and TIMESTAMP_INVALID_ATTRIBUTE not in missing.attributes
    assert unreadable.observed_at == missing.observed_at, "both carry the batch's receive time (R3)"
    assert (rows[2].native_value, rows[5].native_value) == ("P2", "P5"), "values are kept exactly"


@pytest.mark.parametrize(
    "text",
    [
        "2026-08-24T00:00:05Z",
        "2026-08-24T00:00:05z",
        "2026-08-24t00:00:05.5z",
        "2026-08-24T00:00:05+01:00",
        "2026-08-24T00:00:05zz",
        "2026-08-24T00:00:05+00:00z",
        "31/12/2026 25:00",
    ],
)
def test_the_projection_and_the_storage_contract_read_a_timestamp_with_an_offset_alike(text: str) -> None:
    try:
        parse_timestamp(text)
    except CanonicalObservationError:
        projected = False
    else:
        projected = True
    assert projected is is_storage_timestamp(text)


def test_a_timestamp_without_an_offset_is_read_as_utc_by_the_projection_only() -> None:
    """A documented difference: storage publishes it as missing (E3), the projection as UTC."""
    assert not is_storage_timestamp("2026-08-24T00:00:05")
    assert parse_timestamp("2026-08-24T00:00:05").isoformat() == "2026-08-24T00:00:05+00:00"
