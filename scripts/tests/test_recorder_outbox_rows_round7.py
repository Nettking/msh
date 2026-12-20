"""Tests for the final cumulative review's findings about the outbox operator tool.

N5-a - ``retire`` accepted any row whose last error ended in a code, including a failure
       raised on the way to storage (routing, authority), which clears by itself.
N5-b - below the recorder's free-space floor, ``retire`` and ``reinstate`` failed with a
       traceback, dry runs included.
RB1  - rolling back storage and mirror nodes while recorder outboxes still held rows that
       the old storage contract rejects (null timestamps, a final lower-case "z") blocked
       those datasets for good; nothing found such rows before the rollback.
"""

from __future__ import annotations

import gc
import re
from pathlib import Path

import pytest

import scripts.recorder_outbox_rows as tool
from catalog.federation.errors import FederationValidationError
from catalog.federation.outbox import OutboxState
from catalog.mtconnect_recorder.tests.test_round4_resilience import (
    _agent,
    _observation,
    _streams,
    _worker,
)
from scripts.tests.test_recorder_outbox_rows import (
    _database,
    _independent_of_host_free_space,  # noqa: F401 - autouse fixture
    _mirror_sequences,
    _Publisher,
    _retry,
)

UNREADABLE = "31/12/2026 25:00"
LOWER_Z = "2026-08-24T00:00:05.5z"


def _captured(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Publisher:
    """Six observations: an unreadable timestamp in the first batch, a lower-case "z" in the second."""

    last = [3]
    sent = {2: UNREADABLE, 5: LOWER_Z}

    def respond(path: str, query: dict[str, list[str]]) -> bytes:
        start = int(query.get("from", [str(last[0])])[0]) if path.endswith("/sample") else last[0]
        wanted = list(range(start, last[0] + 1)) or [last[0]]
        observations = [_observation(s, timestamp=sent.get(s)) for s in wanted]
        return _streams(observations, last=last[0], next_sequence=wanted[-1] + 1).encode("utf-8")

    with _agent(respond, []) as url, _worker(tmp_path, monkeypatch) as worker:
        assert worker.capture_source("synth", url).success
        last[0] = 6
        assert worker.capture_source("synth", url).success
    publisher = _Publisher(tmp_path)
    assert publisher.reconciler.reconcile().enqueued == 2
    return publisher


def _contents(database: Path) -> tuple[bytes, bytes]:
    """The database and its write-ahead log, after the harness's own connections closed.

    A connection that a reference cycle keeps alive closes, and checkpoints the log into
    the database, whenever the garbage collector runs; an absent log and an empty one hold
    the same (no) frames.
    """

    gc.collect()
    wal = database.with_name(database.name + "-wal")
    return database.read_bytes(), wal.read_bytes() if wal.exists() else b""


class _Raising:
    """A storage client whose every attempt fails with one error raised on the client side."""

    def __init__(self, code: str, field: str) -> None:
        self.error = FederationValidationError(code, field, "synthetic failure")

    async def ingest_batch(self, **_kwargs):
        raise self.error


# ---------------------------------------------------------------- RB1


def test_the_rollback_check_finds_rows_the_old_storage_contract_rejects(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    publisher = _captured(tmp_path, monkeypatch)  # storage is down: nothing delivered yet
    database = _database(publisher)
    before = _contents(database)

    assert tool.main(["rollback-check", "--outbox", str(database)]) == 3
    output = capsys.readouterr().out
    rows = [line for line in output.splitlines() if line.startswith("outbox_id=")]
    assert len(rows) == 2, "a null timestamp in the first batch, a lower-case z in the second"
    assert all("timestamps_refused_before_remediation=1" in line for line in rows)
    assert "do not roll back storage or mirror nodes" in output
    assert UNREADABLE not in output and LOWER_Z not in output, "no observation content"
    assert _contents(database) == before, "read-only"

    publisher.deliver_all()  # storage on the new version delivers them
    assert _mirror_sequences(publisher) == [1, 2, 3, 4, 5, 6]
    assert tool.main(["rollback-check", "--outbox", str(database)]) == 0
    assert capsys.readouterr().out.startswith("0 undelivered recorder rows")


@pytest.mark.parametrize(
    ("value", "readable"),
    [
        ("2026-08-24T00:00:05Z", True),
        ("2026-08-24T00:00:05+01:00", True),
        (" 2026-08-24T00:00:05Z ", True),
        (None, False),
        ("", False),
        ("2026-08-24T00:00:05z", False),
        ("2026-08-24T00:00:05", False),
        ("2026-08-24T00:00:05Z\n", False),
        ("x" * 513, False),
    ],
)
def test_the_rollback_check_applies_the_baseline_storage_contract(value, readable: bool) -> None:
    assert tool.readable_before_the_remediation(value) is readable


# ---------------------------------------------------------------- N5-a


@pytest.mark.parametrize(
    ("code", "field", "withdrawable"),
    [
        ("manifest-primary-mismatch", "provider_id", False),  # routing, raised by the client
        ("invalid-request", "session_id", False),  # an envelope, not the payload
        ("unknown-grant", "storage", False),
        ("idempotency-conflict", "idempotency_key", True),  # R2
        ("invalid-request", "content.observations[1].timestamp", True),  # E3 in production
    ],
)
def test_retire_withdraws_only_a_storage_rejection_of_the_payload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, code: str, field: str, withdrawable: bool
) -> None:
    publisher = _captured(tmp_path, monkeypatch)
    publisher.queue.client = _Raising(code, field)
    _retry(publisher)
    database = _database(publisher)
    (row,) = tool.list_rows(database)
    assert (row["error"], row["field"]) == (code, field)

    argv = ["retire", "--outbox", str(database), "--outbox-id", str(row["outbox_id"]), "--expect-error", code]
    if withdrawable:
        assert tool.main(argv) == 0
    else:
        with pytest.raises(SystemExit, match="not a storage rejection of the payload"):
            tool.main(argv)
        with pytest.raises(SystemExit, match="not a storage rejection of the payload"):
            tool.main([*argv, "--yes"])
        assert publisher.outbox.get(row["outbox_id"]).state is OutboxState.PENDING


# ---------------------------------------------------------------- N5-b


def test_below_the_free_space_floor_dry_runs_work_and_writes_are_refused_with_a_message(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    publisher = _captured(tmp_path, monkeypatch)
    publisher.queue.client = _Raising("invalid-request", "content.observations[1].timestamp")
    _retry(publisher)
    database = _database(publisher)
    (row,) = tool.list_rows(database)

    from catalog.federation import process_resource_admission
    from catalog.federation.host_resources import PressureThresholds

    petabyte = 10**15
    monkeypatch.setattr(
        process_resource_admission.PROCESS_RESOURCE_ADMISSION,
        "thresholds",
        PressureThresholds(
            critical_free_bytes=petabyte, pressure_free_bytes=2 * petabyte, warning_free_bytes=3 * petabyte
        ),
    )
    retire = ["retire", "--outbox", str(database), "--outbox-id", str(row["outbox_id"]), "--expect-error", "invalid-request"]
    assert tool.main(retire) == 0, "a dry run only reads"
    assert "would_retire=True" in capsys.readouterr().out
    with pytest.raises(SystemExit, match=re.escape("refused: the host is below the free-space floor")):
        tool.main([*retire, "--yes"])
    assert publisher.outbox.get(row["outbox_id"]).state is OutboxState.PENDING
    with pytest.raises(SystemExit, match="not retired"):
        tool.main(["reinstate", "--outbox", str(database), "--outbox-id", str(row["outbox_id"])])
    assert tool.main(["list", "--outbox", str(database)]) == 0
