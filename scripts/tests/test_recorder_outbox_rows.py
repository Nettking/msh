"""Tests for the operator tool for recorder outbox rows that storage keeps rejecting (N5).

The fifth independent review found that a batch an older version enqueued with an Agent
timestamp storage cannot read still blocks its dataset after the upgrade, and that the
specification left it to "an operator" without a tool or a procedure.
"""

from __future__ import annotations

import asyncio
import gc
import re
from datetime import timedelta
from pathlib import Path

import pytest

import scripts.recorder_outbox_rows as tool
from catalog.federation import recorder_publication
from catalog.federation.outbox import OutboxState
from catalog.federation.recorder_delivery import RECORDER_STORAGE_SCHEMA
from catalog.federation.tests.test_end_to_end_fault_injection import _Publisher
from catalog.mtconnect_recorder.tests.test_round4_resilience import (
    _agent,
    _observation,
    _streams,
    _worker,
)

BAD = "31/12/2026 25:00"


@pytest.fixture(autouse=True)
def _independent_of_host_free_space(monkeypatch: pytest.MonkeyPatch) -> None:
    """These tests exercise outbox handling, not the host's free disk (M8)."""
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


def _retry(publisher: _Publisher, times: int = 3) -> None:
    for _ in range(times):
        asyncio.run(publisher.queue.run_once())
        due = [entry.next_attempt_at for entry in publisher.outbox.pending()]
        publisher.clock.value = max([publisher.clock.value, *due]) + timedelta(seconds=1)


def _mirror_sequences(publisher: _Publisher) -> list[int]:
    with publisher.storage.mirror._connect() as connection:
        return sorted(int(row["sequence"]) for row in connection.execute("SELECT sequence FROM observations"))


def _stuck_before_the_upgrade(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Publisher:
    """A batch an older version enqueued as captured, with a timestamp storage cannot read.

    Every version before E3 published an Agent timestamp as captured. Storage rejects the
    batch on every attempt after the upgrade too, and the source's later batch waits
    behind it.
    """
    last = [3]

    def respond(path: str, query: dict[str, list[str]]) -> bytes:
        start = int(query.get("from", [str(last[0])])[0]) if path.endswith("/sample") else last[0]
        wanted = list(range(start, last[0] + 1)) or [last[0]]
        observations = [_observation(s, timestamp=BAD if s == 2 else None) for s in wanted]
        return _streams(observations, last=last[0], next_sequence=wanted[-1] + 1).encode("utf-8")

    with _agent(respond, []) as url, _worker(tmp_path, monkeypatch) as worker:
        assert worker.capture_source("synth", url).success
        last[0] = 6
        assert worker.capture_source("synth", url).success
    publisher = _Publisher(tmp_path)
    with monkeypatch.context() as older_version:
        older_version.setattr(recorder_publication, "_publishable_timestamp", lambda value: value)
        assert publisher.reconciler.reconcile().enqueued == 2
    _retry(publisher)  # from here on, the upgraded version
    assert len(publisher.outbox.pending()) == 2, "the later batch waits behind the stuck one"
    assert _mirror_sequences(publisher) == []
    return publisher


def _database(publisher: _Publisher) -> Path:
    return Path(publisher.outbox.database)


def test_list_names_the_stuck_row_by_code_and_field_and_changes_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    publisher = _stuck_before_the_upgrade(tmp_path, monkeypatch)
    database = _database(publisher)
    # Close the harness's own SQLite connections first: one that a reference cycle keeps
    # alive closes, and checkpoints the WAL, whenever the garbage collector runs.
    gc.collect()
    wal = database.with_name(database.name + "-wal")

    def contents() -> tuple[bytes, bytes]:
        # An absent write-ahead log and an empty one hold the same (no) frames; a
        # read-only connection may create the empty file.
        return database.read_bytes(), wal.read_bytes() if wal.exists() else b""

    before = contents()

    assert tool.main(["list", "--outbox", str(database)]) == 0

    output = capsys.readouterr().out
    rows = [line for line in output.splitlines() if line.startswith("outbox_id=")]
    assert len(rows) == 1, "only the row storage has rejected; the one behind it was never attempted"
    assert "error=invalid-telemetry-timestamp" in rows[0]
    assert re.search(r"field=content\.observations\[\d+\]\.timestamp ", rows[0])
    assert "sequences=1-3" in rows[0] and "attempts=" in rows[0] and "created=" in rows[0]
    assert BAD not in output and "must be" not in output, "no observation content and no error text"
    assert output.rstrip().endswith("1 pending recorder row(s) with at least 1 failed attempt(s)")
    assert contents() == before, "list writes neither the database nor its write-ahead log"


def test_retiring_the_stuck_row_releases_the_later_batch_and_stays_visible(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    publisher = _stuck_before_the_upgrade(tmp_path, monkeypatch)
    database = _database(publisher)
    (row,) = tool.list_rows(database)
    retire = ["retire", "--outbox", str(database), "--outbox-id", str(row["outbox_id"])]

    assert tool.main([*retire, "--expect-error", row["error"]]) == 0
    assert "would_retire=True" in capsys.readouterr().out
    assert publisher.outbox.get(row["outbox_id"]).state is OutboxState.PENDING, "a dry run changes nothing"

    assert tool.main([*retire, "--expect-error", row["error"], "--yes"]) == 0
    assert "retired=True" in capsys.readouterr().out
    withdrawn = publisher.outbox.get(row["outbox_id"])
    assert (withdrawn.state, withdrawn.retirement_reason) == (OutboxState.RETIRED, "operator-storage-rejected")

    publisher.deliver_all()
    assert _mirror_sequences(publisher) == [4, 5, 6], "the later batch is delivered; the withdrawn one is not"
    assert publisher.outbox.retired_summary(schema_id=RECORDER_STORAGE_SCHEMA).total == 1, "health reports it"
    assert publisher.reconciler.reconcile().enqueued == 0, "the withdrawn batch is not enqueued again"
    assert any(path.name.endswith(".xml.gz") for path in (tmp_path / "data").rglob("*")), "the archive is kept"

    reinstate = ["reinstate", "--outbox", str(database), "--outbox-id", str(row["outbox_id"])]
    assert tool.main(reinstate) == 0
    assert "would_reinstate=True" in capsys.readouterr().out
    assert tool.main([*reinstate, "--yes"]) == 0
    assert publisher.outbox.get(row["outbox_id"]).state is OutboxState.PENDING
    assert publisher.outbox.retired_summary(schema_id=RECORDER_STORAGE_SCHEMA).total == 0


def test_retire_refuses_a_row_whose_last_error_is_not_the_expected_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    publisher = _stuck_before_the_upgrade(tmp_path, monkeypatch)
    database = _database(publisher)
    (row,) = tool.list_rows(database)
    behind = next(entry for entry in publisher.outbox.pending() if entry.outbox_id != row["outbox_id"])

    # a different code than the row carries; a row storage never rejected (it waits)
    for outbox_id, code in ((row["outbox_id"], "invalid-request"), (behind.outbox_id, "none")):
        with pytest.raises(SystemExit, match="refused"):
            tool.main(["retire", "--outbox", str(database), "--outbox-id", str(outbox_id),
                       "--expect-error", code, "--yes"])
    with pytest.raises(SystemExit, match="error code"):
        tool.main(["retire", "--outbox", str(database), "--outbox-id", str(row["outbox_id"]),
                   "--expect-error", "Invalid Request", "--yes"])
    assert {entry.state for entry in publisher.outbox.pending()} == {OutboxState.PENDING}
    assert len(publisher.outbox.pending()) == 2


def test_the_created_before_filter_selects_rows_enqueued_before_the_upgrade(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    publisher = _stuck_before_the_upgrade(tmp_path, monkeypatch)
    database = _database(publisher)
    entries = sorted(publisher.outbox.pending(), key=lambda entry: entry.created_at)
    assert tool.list_rows(database, min_attempts=0, created_before=entries[0].created_at) == []
    latest = entries[-1].created_at + timedelta(seconds=1)
    assert len(tool.list_rows(database, min_attempts=0, created_before=latest)) == 2
    with pytest.raises(SystemExit, match="UTC offset"):
        tool.main(["list", "--outbox", str(database), "--created-before", "2026-12-20T09:00:00"])


def test_a_mistyped_outbox_path_is_never_created(tmp_path: Path) -> None:
    missing = tmp_path / "no-such-directory" / "outbox.sqlite3"
    for argv in (
        ["list", "--outbox", str(missing)],
        ["retire", "--outbox", str(missing), "--outbox-id", "1", "--expect-error", "invalid-request", "--yes"],
        ["reinstate", "--outbox", str(missing), "--outbox-id", "1", "--yes"],
    ):
        with pytest.raises(SystemExit, match="no outbox database"):
            tool.main(argv)
    assert not missing.parent.exists()


@pytest.mark.parametrize(
    ("last_error", "code", "field"),
    [
        ("content.observations[3].timestamp: must be an RFC 3339 timestamp (invalid-request)",
         "invalid-request", "content.observations[3].timestamp"),
        ("storage acknowledgement is pending", "acknowledgement-pending", "?"),
        ("synthetic outage", "unclassified", "?"),
        (None, "none", "?"),
        ("free text with spaces: anything (x)", "x", "?"),
    ],
)
def test_error_codes_and_fields_never_carry_error_text(last_error: str | None, code: str, field: str) -> None:
    assert (tool.error_code(last_error), tool.error_field(last_error)) == (code, field)
