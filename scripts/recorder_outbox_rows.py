"""Find and resolve recorder outbox rows that storage keeps rejecting (operator tool, N5).

Storage can refuse a recorder batch on every attempt: a batch enqueued before the upgrade
with an Agent timestamp storage cannot read (E3), or a re-derived chunk whose content
differs from what storage already holds (R2). The delivery queue never withdraws such a
row by itself, because a rejection can also come from a storage node that has not been
upgraded yet (D7); meanwhile the row holds back its dataset. This tool shows those rows
and withdraws one when an operator decides to. Before storage or mirror nodes are rolled
back, it also finds rows that storage from before the remediation would reject (RB1).

    python -m scripts.recorder_outbox_rows list --outbox <outbox.sqlite3> [--created-before <ISO time>]
    python -m scripts.recorder_outbox_rows retire --outbox <outbox.sqlite3> --outbox-id 17 \\
        --expect-error invalid-request --yes
    python -m scripts.recorder_outbox_rows reinstate --outbox <outbox.sqlite3> --outbox-id 17 --yes
    python -m scripts.recorder_outbox_rows rollback-ready --help  # before recorder rollback
    python -m scripts.recorder_outbox_rows rollback-check --outbox <outbox.sqlite3>

``list`` and ``rollback-check`` open the database read-only and print identifiers,
sequence ranges, attempt counts, when each row was enqueued, and the code and payload field
of its last error: never observation content or error text. Production storage reports a
payload it cannot accept as ``invalid-request``; the field
(``content.observations[3].timestamp``, say) tells a timestamp rejection from other ones.

``retire`` withdraws one row through the outbox's own retirement transaction, and only a
row that storage rejected for its payload: ``invalid-request`` or a storage-contract code
for a field of the content, or ``idempotency-conflict`` for its identity (R2). A failure
storage reported as retryable, one raised on the way to storage (routing, authority,
capacity), a pending acknowledgement and a row never attempted all wait instead. The row
must still be pending with the expected code, field and content when the transaction
runs. Nothing is deleted: the local archive keeps the batch, the row keeps its identity so
it is not enqueued again, and publication health reports the withdrawal (``degraded``)
until it is reinstated. ``reinstate`` returns a withdrawn row to delivery.

Before confirming either change, pause all publishers for this outbox and let
in-flight delivery attempts finish. A withdrawal cannot cancel a request already
sent. Storage may commit while the local row stays retired and the delivery cycle
fails with ``outbox-retired``. If the outcome is uncertain, verify the batch's
identity and content hash at storage before changing the row or resuming delivery.

Without ``--yes``, ``retire`` and ``reinstate`` only show what they would do, read-only.
With ``--yes`` they write to the outbox, which the recorder's free-space admission guards:
below its floor they are refused with a message. Keep the output local.
"""

from __future__ import annotations

import argparse
import contextlib
import re
import sqlite3
import sys
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from catalog.federation.host_resources import HostResourceRefused
from catalog.federation.outbox import OutboxEntry, OutboxState, SQLiteOutbox
from catalog.federation.recorder_delivery import RECORDER_STORAGE_SCHEMA

_CODE = re.compile(r"\(([a-z][a-z0-9-]{0,63})\)\s*\Z")
#: ``FederationValidationError`` text is "<field>: <message> (<code>)"; only a field made of
#: these characters is shown, so error text never reaches the output.
_FIELD = re.compile(r"\A([A-Za-z0-9_.\[\]-]{1,128}): ")
_CODE_ARGUMENT = re.compile(r"\A[a-z][a-z0-9-]{0,63}\Z")
_PENDING_ACKNOWLEDGEMENT = "storage acknowledgement is pending"
#: Storage rejections of a field of the payload's content (N5-a): production storage's
#: ``invalid-request``, the storage contract's own codes from a local mirror, and the
#: mirror's sequence conflict.
_CONTENT_REJECTIONS = frozenset(
    {
        "invalid-request",
        "invalid-telemetry-field",
        "invalid-telemetry-json",
        "invalid-telemetry-observations",
        "invalid-telemetry-timestamp",
        "telemetry-mirror-sequence-conflict",
    }
)
#: Storage already holds other content under this row's idempotency key (R2).
_IDENTITY_CONFLICT = "idempotency-conflict"
#: Where the rollback check reads a row's observations, a bounded batch at a time.
_ROLLBACK_FETCH = 64


def error_code(last_error: str | None) -> str:
    """A bounded category for a row's last error; the error text itself is never shown."""

    if not last_error:
        return "none"
    match = _CODE.search(last_error)
    if match:
        return match.group(1)
    if last_error.strip() == _PENDING_ACKNOWLEDGEMENT:
        return "acknowledgement-pending"
    return "unclassified"


def error_field(last_error: str | None) -> str:
    """The payload field a row's last error names, or "?"; never the error text."""

    match = _FIELD.match(last_error or "")
    return match.group(1) if match else "?"


def withdrawable(code: str, field: str) -> bool:
    """Whether storage rejected the row for its payload, the only case retired here (N5-a)."""

    if code in _CONTENT_REJECTIONS:
        return field.startswith("content.")
    return code == _IDENTITY_CONFLICT and field == "idempotency_key"


def readable_before_the_remediation(value: Any) -> bool:
    """Whether the storage contract of the audited baseline ``cfb78bd0`` reads a timestamp (RB1).

    That contract needs non-empty printable text of at most 512 bytes that
    ``datetime.fromisoformat`` reads, with an offset, after every "Z" becomes "+00:00". The
    remediated recorder also publishes ``null`` (a missing or unreadable Agent timestamp,
    L1 and E3) and a final lower-case "z" (N4), which that contract rejects.
    """

    if not isinstance(value, str) or not value.strip():
        return False
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError:
        return False
    if len(encoded) > 512 or any(ord(character) < 32 or ord(character) == 127 for character in value):
        return False
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return False
    return parsed.tzinfo is not None and parsed.utcoffset() is not None


def _describe(entry: OutboxEntry) -> dict[str, Any]:
    payload = entry.payload if isinstance(entry.payload, dict) else {}
    content = payload.get("content") if isinstance(payload.get("content"), dict) else {}
    return {
        "outbox_id": entry.outbox_id,
        "state": entry.state.value,
        "dataset": str(payload.get("dataset_id", "?")),
        "sequences": f"{content.get('first_sequence', '?')}-{content.get('last_sequence', '?')}",
        "attempts": entry.attempt_count,
        "error": error_code(entry.last_error),
        "field": error_field(entry.last_error),
        "created": entry.created_at.isoformat(timespec="seconds"),
        "next_attempt": entry.next_attempt_at.isoformat(timespec="seconds"),
    }


def _line(described: dict[str, Any]) -> str:
    return " ".join(f"{key}={value}" for key, value in described.items())


def _require_database(outbox_path: Path) -> None:
    # SQLiteOutbox creates a database that does not exist; a mistyped path must not.
    if not outbox_path.is_file():
        raise SystemExit(f"no outbox database at {outbox_path}")


@contextlib.contextmanager
def _read_only(outbox_path: Path) -> Iterator[sqlite3.Connection]:
    _require_database(outbox_path)
    connection = sqlite3.connect(outbox_path.resolve().as_uri() + "?mode=ro", uri=True)
    connection.row_factory = sqlite3.Row
    try:
        yield connection
    finally:
        connection.close()


def _read_entry(outbox_path: Path, outbox_id: int) -> OutboxEntry:
    with _read_only(outbox_path) as connection:
        row = connection.execute("SELECT * FROM outbox WHERE outbox_id = ?", (outbox_id,)).fetchone()
    entry = None if row is None else SQLiteOutbox._decode(row)
    if entry is None or entry.schema_id != RECORDER_STORAGE_SCHEMA:
        raise SystemExit(f"no recorder outbox row {outbox_id}")
    return entry


def _refused_by_admission(exc: HostResourceRefused) -> SystemExit:
    return SystemExit(
        f"refused: the host is below the free-space floor that guards recorder writes ({exc.code}); "
        "free disk space first (FCP_FREE_SPACE_* in docs/specs/telemetry_semantics.md set the floor)"
    )


def _writable_outbox(outbox_path: Path) -> SQLiteOutbox:
    _require_database(outbox_path)
    try:
        return SQLiteOutbox(outbox_path)
    except HostResourceRefused as exc:
        raise _refused_by_admission(exc) from None


def list_rows(
    outbox_path: Path, *, min_attempts: int = 1, created_before: datetime | None = None
) -> list[dict[str, Any]]:
    """Pending recorder rows with at least ``min_attempts`` failed attempts, read-only.

    ``created_before`` keeps only rows enqueued before that time: the rows an older
    version enqueued, when it is the time of the upgrade.
    """

    with _read_only(outbox_path) as connection:
        rows = connection.execute(
            "SELECT * FROM outbox WHERE state = ? AND schema_id = ? AND attempt_count >= ? ORDER BY outbox_id",
            (OutboxState.PENDING.value, RECORDER_STORAGE_SCHEMA, min_attempts),
        ).fetchall()
        entries = (SQLiteOutbox._decode(row) for row in rows)
        return [
            _describe(entry)
            for entry in entries
            if created_before is None or entry.created_at < created_before
        ]


def rollback_rows(outbox_path: Path) -> list[dict[str, Any]]:
    """Undelivered recorder rows that storage from before the remediation rejects (RB1), read-only."""

    found: list[dict[str, Any]] = []
    with _read_only(outbox_path) as connection:
        cursor = connection.execute(
            "SELECT * FROM outbox WHERE schema_id = ? AND state IN (?, ?) ORDER BY outbox_id",
            (RECORDER_STORAGE_SCHEMA, OutboxState.PREPARED.value, OutboxState.PENDING.value),
        )
        while rows := cursor.fetchmany(_ROLLBACK_FETCH):
            for row in rows:
                entry = SQLiteOutbox._decode(row)
                payload = entry.payload if isinstance(entry.payload, dict) else {}
                content = payload.get("content") if isinstance(payload.get("content"), dict) else {}
                observations = content.get("observations")
                if not isinstance(observations, list):
                    observations = []
                refused = sum(
                    1
                    for observation in observations
                    if isinstance(observation, dict)
                    and not readable_before_the_remediation(observation.get("timestamp"))
                )
                if refused:
                    found.append({**_describe(entry), "timestamps_refused_before_remediation": refused})
    return found


def retire_row(outbox_path: Path, outbox_id: int, *, expect_error: str, reason: str, confirm: bool) -> dict[str, Any]:
    entry = _read_entry(outbox_path, outbox_id)
    described = _describe(entry)
    if entry.state is not OutboxState.PENDING or described["error"] != expect_error:
        raise SystemExit(f"refused: row is {described['state']} with error {described['error']}, not pending with {expect_error}")
    if entry.attempt_count < 1 or not withdrawable(described["error"], described["field"]):
        # Never attempted, waiting for an acknowledgement, failed on the way to storage
        # or reported retryable by it: the row waits for its cause to clear (N5-a).
        raise SystemExit(
            f"refused: error {described['error']} for field {described['field']} is not a storage rejection "
            "of the payload; the row waits for its cause to clear"
        )
    if not confirm:
        return {"would_retire": True, **described}

    def still_the_same(current: OutboxEntry) -> bool:
        return (
            current.state is OutboxState.PENDING
            and error_code(current.last_error) == expect_error
            and error_field(current.last_error) == described["field"]
            and current.content_hash == entry.content_hash
        )

    outbox = _writable_outbox(outbox_path)
    try:
        retired = outbox.retire(
            outbox_id,
            reason=reason,
            now=datetime.now(UTC),
            dataset_id=described["dataset"] if described["dataset"] != "?" else None,
            verify=still_the_same,
        )
    except HostResourceRefused as exc:
        raise _refused_by_admission(exc) from None
    return {"retired": True, **_describe(retired)}


def reinstate_row(outbox_path: Path, outbox_id: int, *, confirm: bool) -> dict[str, Any]:
    entry = _read_entry(outbox_path, outbox_id)
    if entry.state is not OutboxState.RETIRED:
        raise SystemExit(f"refused: row is {entry.state.value}, not retired")
    if not confirm:
        return {"would_reinstate": True, **_describe(entry)}
    outbox = _writable_outbox(outbox_path)
    try:
        reinstated = outbox.reinstate(outbox_id, now=datetime.now(UTC))
    except HostResourceRefused as exc:
        raise _refused_by_admission(exc) from None
    return {"reinstated": True, **_describe(reinstated)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    listing = commands.add_parser("list", help="pending rows that failed at least --min-attempts times")
    listing.add_argument("--outbox", type=Path, required=True)
    listing.add_argument("--min-attempts", type=int, default=1)
    listing.add_argument(
        "--created-before",
        type=datetime.fromisoformat,
        help="only rows enqueued before this time, with its UTC offset (the time of the upgrade)",
    )
    retire = commands.add_parser("retire", help="withdraw one row that storage keeps rejecting")
    retire.add_argument("--outbox", type=Path, required=True)
    retire.add_argument("--outbox-id", type=int, required=True)
    retire.add_argument("--expect-error", required=True, help="the error code the row must still carry")
    retire.add_argument("--reason", default="operator-storage-rejected")
    retire.add_argument("--yes", action="store_true", help="do it; without this only show what would happen")
    reinstate = commands.add_parser("reinstate", help="return a withdrawn row to delivery")
    reinstate.add_argument("--outbox", type=Path, required=True)
    reinstate.add_argument("--outbox-id", type=int, required=True)
    reinstate.add_argument("--yes", action="store_true")
    rollback = commands.add_parser(
        "rollback-check",
        help="storage compatibility only. Run rollback-ready before any recorder downgrade",
    )
    rollback.add_argument("--outbox", type=Path, required=True)
    ready = commands.add_parser(
        "rollback-ready", help="offline pre-recorder rollback gate, exit 3 unless delivery is proven",
    )
    ready.add_argument("--quiesced", action="store_true", required=True,
                       help="confirm capture and publishers have stopped and writes have finished")
    for option in ("outbox", "data-dir", "checkpoint"):
        ready.add_argument("--" + option, type=Path, required=True)
    for option in ("session-id", "group-id", "recorder-node-id"):
        ready.add_argument("--" + option, required=True)
    args = parser.parse_args(argv)

    if args.command == "rollback-ready":
        from catalog.federation.recorder_publication import RecorderPublicationTarget
        from catalog.mtconnect_recorder.publication_frontier import _is_reparse_point
        from scripts.recorder_rollback import RollbackBlocked, verify_quiescent

        try:
            if _is_reparse_point(args.outbox) or not args.outbox.is_file():
                raise RollbackBlocked("missing or linked outbox")
            target = RecorderPublicationTarget(args.session_id, args.group_id, args.recorder_node_id)
            with _read_only(args.outbox) as db:
                count = verify_quiescent(db, args.checkpoint, args.data_dir, target)
        except RollbackBlocked as exc:
            print(f"rollback blocked: {exc}")
            return 3
        except (OSError, sqlite3.Error, KeyError, TypeError, ValueError, RuntimeError, OverflowError):
            print("rollback blocked: unreadable or inconsistent recorder state")
            return 3
        print(f"verified delivery receipts for {count} captured batches while quiesced")
        return 0

    if args.command == "list":
        if args.created_before is not None and args.created_before.utcoffset() is None:
            raise SystemExit("--created-before needs a UTC offset, such as 2026-12-20T09:00:00+00:00")
        rows = list_rows(args.outbox, min_attempts=args.min_attempts, created_before=args.created_before)
        for row in rows:
            print(_line(row))
        print(f"{len(rows)} pending recorder row(s) with at least {args.min_attempts} failed attempt(s)")
        return 0
    if args.command == "rollback-check":
        rows = rollback_rows(args.outbox)
        for row in rows:
            print(_line(row))
        if rows:
            print(
                f"{len(rows)} undelivered recorder row(s) carry timestamps that storage from before the remediation "
                "rejects: do not roll back storage or mirror nodes until they are delivered"
            )
            return 3
        print("0 undelivered recorder rows that storage from before the remediation rejects")
        return 0
    if args.command == "retire":
        if not _CODE_ARGUMENT.fullmatch(args.expect_error):
            raise SystemExit("--expect-error must be an error code such as invalid-request")
        if not _CODE_ARGUMENT.fullmatch(args.reason):
            raise SystemExit("--reason must be lower-case letters, digits and hyphens, such as operator-storage-rejected")
        print(_line(retire_row(args.outbox, args.outbox_id, expect_error=args.expect_error, reason=args.reason, confirm=args.yes)))
        return 0
    print(_line(reinstate_row(args.outbox, args.outbox_id, confirm=args.yes)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
