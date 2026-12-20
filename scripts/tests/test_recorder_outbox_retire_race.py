"""Operator withdrawal racing a simulated retry in the real recorder queue."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime

import pytest

import scripts.recorder_outbox_rows as tool
from catalog.federation import outbox
from catalog.federation.errors import FederationValidationError
from catalog.federation.outbox import OutboxState, SQLiteOutbox
from catalog.federation.phase_d_client import PhaseDIngestOutcome
from catalog.federation.recorder_delivery import DurableRecorderDeliveryQueue
from catalog.federation.tests.test_outbox_resource_admission import _admission

NOW = datetime(2026, 1, 1, tzinfo=UTC)


def _retry(database, client, monkeypatch):
    monkeypatch.setattr(outbox, "PROCESS_RESOURCE_ADMISSION", _admission(100_000_000))
    box = SQLiteOutbox(database)
    queue = DurableRecorderDeliveryQueue(
        outbox=box,
        client=client,
        session_id="session",
        destination_id="storage",
        clock=lambda: NOW,
    )
    row, _ = queue.enqueue(
        session_id="session",
        group_id="storage",
        dataset_id="synthetic",
        batch_id="batch",
        idempotency_key="batch",
        content={"first_sequence": 1, "last_sequence": 1},
        created_at=NOW,
    )
    box.record_failure(
        row.outbox_id, error="content.value: rejected (invalid-request)", now=NOW
    )
    return queue, row.outbox_id


def _retire(database, key):
    return tool.retire_row(
        database, key, expect_error="invalid-request", reason="synthetic", confirm=True
    )


@pytest.mark.parametrize("reply", ["committed", "pending", "timeout"])
def test_operator_withdrawal_during_ingest_preserves_tombstone(
    tmp_path, monkeypatch, reply
):
    database = tmp_path / "outbox.sqlite3"
    requests = []
    progress = []

    async def exercise():
        started, release = asyncio.Event(), asyncio.Event()

        class Ingest:
            async def ingest_batch(self, **request):
                requests.append(request["idempotency_key"])
                started.set()
                await release.wait()
                if reply == "timeout":
                    raise TimeoutError
                return PhaseDIngestOutcome(committed=reply == "committed")

        queue, key = _retry(database, Ingest(), monkeypatch)
        task = asyncio.create_task(queue.run_once(progress_observer=progress.append))
        try:
            await asyncio.wait_for(started.wait(), timeout=5)
            assert _retire(database, key)["retired"]
        finally:
            release.set()
        # A withdrawal cannot recall a request already sent. A late response
        # must not overwrite the tombstone or signal a local acknowledgement.
        with pytest.raises(FederationValidationError, match="outbox-retired"):
            await task
        assert (await queue.run_once()).attempted == 0
        return key

    key = asyncio.run(exercise())
    assert requests == ["batch"]
    assert progress == []
    box = SQLiteOutbox(database)
    assert box.pending() == ()
    row = box.get(key)
    assert row.state is OutboxState.RETIRED
    assert row.attempt_count == 1
    assert row.retirement_reason == "synthetic"
    assert row.retirement_dataset_id == "synthetic"


def test_delivery_commits_after_operator_read_before_retire(tmp_path, monkeypatch):
    database = tmp_path / "outbox.sqlite3"

    class Ingest:
        async def ingest_batch(self, **request):
            return PhaseDIngestOutcome(committed=True)

    queue, key = _retry(database, Ingest(), monkeypatch)
    original = tool._writable_outbox

    def deliver_first(path):
        # The operator has checked a pending snapshot. Commit on a separate
        # connection before the operator acquires SQLite's writer reservation.
        assert asyncio.run(queue.run_once()).committed == 1
        return original(path)

    monkeypatch.setattr(tool, "_writable_outbox", deliver_first)
    with pytest.raises(FederationValidationError, match="outbox-not-pending"):
        _retire(database, key)
    assert SQLiteOutbox(database).get(key).state is OutboxState.COMPLETED
