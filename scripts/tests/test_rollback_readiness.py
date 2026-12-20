"""RB1-b: a compatibility check on the outbox cannot see unqueued archives."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from contextlib import closing

import pytest

from catalog.federation.incremental_recorder_publication import (
    IncrementalRecorderArchiveReconciler,
)
from catalog.federation.recorder_publication import RecorderFederationDeliveryWorker
from catalog.federation.tests.test_recorder_publication import (
    RecordingClient,
    _build_reconciler,
)
from catalog.mtconnect_recorder import SourceCheckpoint, parse_streams
from catalog.mtconnect_recorder.schema_compat import CHECKPOINT_SCHEMA
from scripts import recorder_outbox_rows as tool
from scripts.tests.test_recorder_outbox_rows import (
    _independent_of_host_free_space,  # noqa: F401
)


def _fixture(tmp_path, count=1, last_stamp="bad text"):
    client = RecordingClient()
    store, ck, box, queue, existing = _build_reconciler(tmp_path, client=client)
    rec = IncrementalRecorderArchiveReconciler(
        store=store,
        checkpoint_file=ck,
        queue=queue,
        target=existing.target,
    )
    for n in range(1, count + 1):
        stamp = last_stamp if n == count else "2020-01-01T01:02:03Z"
        attr = "" if stamp is None else f' timestamp="{stamp}"'
        xml = (
            f'<MTConnectStreams><Header instanceId="1" firstSequence="{n}" '
            f'lastSequence="{n}" nextSequence="{n + 1}"/><Streams>'
            '<DeviceStream name="fixture" uuid="fixture"><ComponentStream '
            'component="Controller" componentId="c"><Events>'
            f'<Program sequence="{n}" dataItemId="p"{attr}>TEST</Program>'
            "</Events></ComponentStream></DeviceStream></Streams></MTConnectStreams>"
        )
        batch = parse_streams(
            xml, source_name="fixture", probe=None, received_at="2020-01-02T01:23:45Z"
        )
        store.store_batch(
            source_name="fixture", requested_from=n, xml_text=xml, batch=batch
        )
    checkpoint = SourceCheckpoint(
        "fixture", "http://127.0.0.1", "fixture", 1, count + 1, "1" * 64
    )
    ck.parent.mkdir(parents=True, exist_ok=True)
    ck.write_text(
        json.dumps(
            {"schema": CHECKPOINT_SCHEMA, "sources": {"fixture": checkpoint.to_dict()}}
        )
    )
    worker = RecorderFederationDeliveryWorker(reconciler=rec, queue=queue)
    args = [
        "rollback-ready",
        "--quiesced",
        "--outbox",
        str(box.database_path),
        "--data-dir",
        str(store.data_dir),
        "--checkpoint",
        str(ck),
        "--session-id",
        existing.target.session_id,
        "--group-id",
        existing.target.group_id,
        "--recorder-node-id",
        existing.target.recorder_node_id,
    ]
    return worker, args, client


def _cycle(worker):
    return asyncio.run(worker.run_cycle())


def test_idle_checkpoint_drains_more_than_one_page(tmp_path):
    worker, args, client = _fixture(tmp_path, 65)
    assert _cycle(worker).reconcile.scanned_batches == 64
    rec = worker.reconciler
    assert len(rec.frontier.pending(source_name="fixture", instance_id=1)) == 1
    for _ in range(3):
        _cycle(worker)
    assert not worker.queue.outbox.pending()
    assert not tool.rollback_rows(worker.queue.outbox.database_path)
    assert not rec.frontier.pending(source_name="fixture", instance_id=1)
    assert len(client.calls) == 65
    sent = client.calls[-1]["content"]["observations"][0]
    assert sent["timestamp"] is None and sent["timestamp_missing"] is True
    assert sent["timestamp_invalid"] == "bad text"
    assert tool.main(args) == 0


@pytest.mark.parametrize(
    "stamp", [None, "bad text", "2020-01-01T01:02:03z", "2020-01-01T01:02:03Z"]
)
def test_gate_requires_all_receipts_even_when_compatibility_check_is_clear(
    tmp_path, stamp
):
    worker, args, _ = _fixture(tmp_path, last_stamp=stamp)
    assert not tool.rollback_rows(worker.queue.outbox.database_path)
    assert tool.main(args) == 3  # never reconciled
    assert worker.reconciler.reconcile().enqueued == 1
    assert tool.main(args) == 3  # queued, not delivered
    _cycle(worker)
    assert tool.main(args) == 0
    assert tool.main([*args, "--group-id", "other"]) == 3
    with closing(sqlite3.connect(worker.queue.outbox.database_path)) as db, db:
        db.execute(
            "DELETE FROM outbox"
        )  # synthetic loss of receipts, frontier already empty
    assert tool.main(args) == 3


@pytest.mark.parametrize(
    "fault",
    ["marker", "migration", "checkpoint", "orphan", "mismatch", "missing", "retired"],
)
def test_gate_refuses_unprovable_state_without_payload_output(tmp_path, fault, capsys):
    worker, args, _ = _fixture(tmp_path)
    _cycle(worker)
    rec = worker.reconciler
    db = worker.queue.outbox.database_path
    if fault == "marker":
        other = rec.frontier.pending_root / "other" / "99"
        other.mkdir(parents=True)
        (other / "seq-1.json").write_text("private-test")
    if fault == "migration":
        next(rec.frontier.state_root.rglob(".initialized.json")).write_text("{}")
    if fault == "checkpoint":
        rec.checkpoint_file.write_text("{}")
    if fault == "orphan":
        next(rec.store.raw_root.rglob("*.manifest.json")).unlink()
    if fault == "mismatch":
        with closing(sqlite3.connect(db)) as conn, conn:
            conn.execute("UPDATE outbox SET idempotency_key='unrelated'")
    if fault == "missing":
        args[args.index("--outbox") + 1] = str(tmp_path / "absent.db")
    if fault == "retired":
        with closing(sqlite3.connect(db)) as conn, conn:
            conn.execute(
                "UPDATE outbox SET state='retired',retired_at=updated_at,retirement_reason='withdrawn'"
            )
    assert tool.main(args) == 3
    assert not (tmp_path / "absent.db").exists()
    output = capsys.readouterr().out
    assert "private-test" not in output and "fixture" not in output


def test_reconciliation_restores_missing_flag_in_legacy_record(tmp_path):
    worker, args, client = _fixture(tmp_path, last_stamp=None)
    file = next(worker.reconciler.store.observation_root.rglob("*.ndjson"))
    row = json.loads(file.read_text())
    assert row.pop("timestamp_missing") is True and row["timestamp"] is None
    file.write_text(json.dumps(row) + "\n")
    _cycle(worker)
    sent = client.calls[0]["content"]["observations"][0]
    assert sent["timestamp"] is None and sent["timestamp_missing"] is True
    assert "timestamp_invalid" not in sent
    assert tool.main(args) == 0


def test_gate_requires_contiguous_chunks_and_quiescent_state(tmp_path, monkeypatch):
    from scripts import recorder_rollback as gate

    worker, args, _ = _fixture(tmp_path)
    _cycle(worker)
    db = worker.queue.outbox.database_path
    with closing(sqlite3.connect(db)) as conn:
        conn.row_factory = sqlite3.Row
        (key,) = conn.execute("SELECT idempotency_key FROM outbox").fetchone()
        digest = key.rsplit(":", 1)[1]
        target = worker.reconciler.target
        with pytest.raises(gate.RollbackBlocked):
            gate._require_receipts(conn, target, "fixture", 1, 1, 2, digest)
        conn.execute("CREATE TEMP TABLE outbox AS SELECT * FROM main.outbox")
        conn.execute("INSERT INTO temp.outbox SELECT * FROM main.outbox")
        conn.execute(
            "UPDATE temp.outbox SET idempotency_key=? WHERE rowid=2",
            (key.rsplit(":", 3)[0] + ":2:2:" + digest,),
        )
        from catalog.federation.outbox import SQLiteOutbox

        receipt = SQLiteOutbox._receipt_for_row(
            conn.execute("SELECT * FROM temp.outbox WHERE rowid=2").fetchone()
        )
        conn.execute("UPDATE temp.outbox SET payload_json=? WHERE rowid=2", (receipt,))
        gate._require_receipts(conn, target, "fixture", 1, 1, 2, digest)

    check = gate._verify_archive

    def concurrent_change(*a, **kw):
        total = check(*a, **kw)
        worker.reconciler.checkpoint_file.write_text("{}")
        return total

    monkeypatch.setattr(gate, "_verify_archive", concurrent_change)
    assert tool.main(args) == 3


@pytest.mark.parametrize(
    "defect", ["tail", "hole", "schema", "receipt", "stale-block", "values"]
)
def test_gate_refuses_incomplete_evidence(tmp_path, defect):
    worker, args, _ = _fixture(tmp_path, count=3)
    _cycle(worker)
    _cycle(worker)
    assert tool.main(args) == 0
    rec = worker.reconciler
    if defect == "hole":
        for path in rec.store.raw_root.rglob("seq-2-2-*"):
            path.unlink()
    if defect in {"tail", "values"}:
        state = json.loads(rec.checkpoint_file.read_text())
        state["sources"]["fixture"][
            "next_sequence" if defect == "tail" else "latest_values"
        ] = 66
        rec.checkpoint_file.write_text(json.dumps(state))
    if defect == "stale-block":
        rec.frontier.mark_blocked(
            source_name="fixture", instance_id=2, issue_count=1, issue_sample="test"
        )
    if defect in {"schema", "receipt"}:
        with closing(sqlite3.connect(worker.queue.outbox.database_path)) as conn, conn:
            if defect == "schema":
                conn.execute("UPDATE outbox_schema SET version=2")
            else:
                conn.execute("UPDATE outbox SET payload_json='{}'")
    assert tool.main(args) == 3


def test_real_recorder_clear_frontier_and_pending_raw(tmp_path, monkeypatch):
    from catalog.federation.tests.test_end_to_end_fault_injection import _Publisher
    from catalog.mtconnect_recorder.recovery_frontier import RECOVERY_FRONTIER_FILENAME
    from catalog.mtconnect_recorder.tests.test_round4_resilience import (
        _agent,
        _observation,
        _streams,
        _worker,
    )

    def respond(path, query):
        return _streams(
            [_observation(1, timestamp="bad")], last=1, next_sequence=2
        ).encode()

    with _agent(respond, []) as url, _worker(tmp_path, monkeypatch) as worker:
        assert worker.capture_source("synth", url).success
    pub = _Publisher(tmp_path)
    rec = pub.reconciler
    assert rec.reconcile().enqueued == 1
    pub.deliver_all()
    args = [
        "rollback-ready",
        "--quiesced",
        "--outbox",
        str(pub.outbox.database_path),
        "--data-dir",
        str(rec.store.data_dir),
        "--checkpoint",
        str(rec.checkpoint_file),
        "--session-id",
        rec.target.session_id,
        "--group-id",
        rec.target.group_id,
        "--recorder-node-id",
        rec.target.recorder_node_id,
    ]
    marker = next(rec.store.raw_root.rglob(RECOVERY_FRONTIER_FILENAME))
    assert tool.main(args) == 0
    state = json.loads(marker.read_text())
    state["state"] = "pending"
    marker.write_text(json.dumps(state))
    assert tool.main(args) == 3


def test_documented_gap_can_complete_coverage_but_never_replace_a_receipt(tmp_path):
    worker, args, _ = _fixture(tmp_path)
    _cycle(worker)
    rec = worker.reconciler
    state = json.loads(rec.checkpoint_file.read_text())
    state["sources"]["fixture"]["next_sequence"] = 4
    rec.checkpoint_file.write_text(json.dumps(state))
    assert tool.main(args) == 3
    rec.store.record_gap(
        source_name="fixture",
        instance_id=1,
        missing_from=2,
        missing_to=3,
        reason="recorder_ingress_limit",
        agent_first_sequence=1,
        agent_last_sequence=3,
    )
    assert tool.main(args) == 0
    with closing(sqlite3.connect(worker.queue.outbox.database_path)) as db, db:
        db.execute("DELETE FROM outbox")
    assert tool.main(args) == 3


def test_repaired_migration_receipt_preserved_and_verified(tmp_path):
    from hashlib import sha256

    worker, args, _ = _fixture(tmp_path)
    _cycle(worker)
    frontier = worker.reconciler.frontier
    marker = frontier.mark_blocked(
        source_name="fixture", instance_id=1, issue_count=1, issue_sample="synthetic"
    )
    assert tool.main(args) == 3
    digest = sha256(marker.read_bytes()).hexdigest()
    receipt = frontier.retry_blocked_migration(
        source_name="fixture", instance_id=1, expected_state_sha256=digest
    )
    assert tool.main(args) == 3
    worker.reconciler.reconcile()
    assert tool.main(args) == 0
    assert sha256(receipt.read_bytes()).hexdigest() == digest
    receipt.write_bytes(b"{}")
    assert tool.main(args) == 3


@pytest.mark.parametrize(
    "field,value", [("next_sequence", 2.0), ("observation_count", True)]
)
def test_manifest_counts_must_be_json_integers(tmp_path, field, value):
    worker, args, _ = _fixture(tmp_path)
    _cycle(worker)
    manifest = next(worker.reconciler.store.raw_root.rglob("*.manifest.json"))
    info = json.loads(manifest.read_bytes())
    info[field] = value
    manifest.write_text(json.dumps(info))
    assert tool.main(args) == 3


def test_gap_without_a_reason_cannot_cover_missing_evidence(tmp_path):
    worker, args, _ = _fixture(tmp_path)
    _cycle(worker)
    rec = worker.reconciler
    state = json.loads(rec.checkpoint_file.read_text())
    state["sources"]["fixture"]["next_sequence"] = 3
    rec.checkpoint_file.write_text(json.dumps(state))
    rec.store.record_gap(
        source_name="fixture",
        instance_id=1,
        missing_from=2,
        missing_to=2,
        reason=" ",
        agent_first_sequence=1,
        agent_last_sequence=2,
    )
    assert tool.main(args) == 3
