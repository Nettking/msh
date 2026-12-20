"""OBX-1. Pin connections so garbage collection cannot hide a missing close."""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime

import pytest

from catalog.federation import outbox
from catalog.federation.errors import FederationValidationError
from catalog.federation.outbox import OutboxState, SQLiteOutbox
from catalog.federation.tests.test_outbox_resource_admission import _admission

NOW = datetime(2026, 1, 1, tzinfo=UTC)
ROUTE = {"session_id": "session", "destination_id": "storage", "schema_id": "test"}


@pytest.fixture
def connections(monkeypatch):
    monkeypatch.setattr(outbox, "PROCESS_RESOURCE_ADMISSION", _admission(100_000_000))
    connect = sqlite3.connect
    opened = []

    def track(*args, **kwargs):
        db = connect(*args, factory=_TrackedConnection, **kwargs)
        opened.append(db)
        return db

    monkeypatch.setattr(sqlite3, "connect", track)
    try:
        yield opened
    finally:
        for db in opened:
            sqlite3.Connection.close(db)


class _TrackedConnection(sqlite3.Connection):
    fail_after = None
    transaction_at_close = None

    def execute(self, sql, *args, **kwargs):
        cursor = super().execute(sql, *args, **kwargs)
        if self.fail_after and sql.startswith(self.fail_after):
            raise sqlite3.OperationalError("injected failure")
        return cursor

    def close(self):
        self.transaction_at_close = self.in_transaction
        super().close()


def _assert_closed(connections):
    assert connections
    for db in connections:
        with pytest.raises(sqlite3.ProgrammingError):
            db.execute("SELECT 1")
        assert db.transaction_at_close is not None


def _prepare(box):
    return box.prepare(
        **ROUTE,
        payload={"dataset_id": "synthetic"},
        idempotency_key="batch",
        content_hash="sha256:batch",
        now=NOW,
    )[0]


def test_all_outbox_paths_close_and_persist(tmp_path, connections):
    database = tmp_path / "outbox.sqlite3"
    box = SQLiteOutbox(database)
    row = _prepare(box)
    assert box.prepared() == (row,)
    key = row.outbox_id
    active = box.activate(key, now=NOW)
    assert box.pending() == (active,)
    assert box.has_pending()
    assert box.pending_summary(**ROUTE) == (1, False)
    assert box.pending_for_delivery(**ROUTE, limit=1) == (active,)
    assert box.record_failure(key, error="synthetic", now=NOW).attempt_count == 1
    retired = box.retire(key, reason="invalid", now=NOW)
    assert box.retired() == (retired,)
    assert box.retired_summary().total == 1
    box.reinstate(key, now=NOW)
    completed = box.acknowledge(key, now=NOW)
    assert completed.state is OutboxState.COMPLETED
    assert box.compact_completed() == 0
    assert SQLiteOutbox(database).get(key) == completed
    _assert_closed(connections)


@pytest.mark.parametrize("large", [False, True])
def test_setup_failure_closes_writer_and_any_guard(
    tmp_path, connections, monkeypatch, large
):
    box = SQLiteOutbox(tmp_path / "outbox.sqlite3")
    previous = len(connections)
    if large:
        monkeypatch.setattr(outbox, "_OUTBOX_MAX_MIGRATION_BYTES", 1)
    monkeypatch.setattr(_TrackedConnection, "fail_after", "PRAGMA synchronous")
    with pytest.raises(sqlite3.OperationalError, match="injected failure"):
        box.initialize()
    attempt = connections[previous:]
    assert len(attempt) == (2 if large else 1)
    _assert_closed(attempt)


def test_post_write_failure_rolls_back_before_close(tmp_path, connections, monkeypatch):
    box = SQLiteOutbox(tmp_path / "outbox.sqlite3")
    row = _prepare(box)
    with monkeypatch.context() as patch:
        patch.setattr(_TrackedConnection, "fail_after", "UPDATE outbox SET state=")
        with pytest.raises(sqlite3.OperationalError, match="injected failure"):
            box.activate(row.outbox_id, now=NOW)
    # A bare close could also roll back. Require the existing transaction
    # context to resolve the write *before* releasing the handle.
    assert connections[-1].transaction_at_close is False
    assert box.get(row.outbox_id) == row
    assert box.activate(row.outbox_id, now=NOW).state is OutboxState.PENDING
    _assert_closed(connections)


def test_repeated_reads_and_refused_writes_leave_no_open_handles(tmp_path, connections):
    box = SQLiteOutbox(tmp_path / "outbox.sqlite3")
    for _ in range(64):
        before = len(connections)
        assert box.pending() == ()
        with pytest.raises(FederationValidationError, match="outbox-not-found"):
            box.record_failure(1, error="synthetic", now=NOW)
        assert len(connections) == before + 2
        _assert_closed(connections[before:])
