"""Find and resolve recorder outbox rows that storage keeps rejecting (operator tool, N5).

Storage can refuse a recorder batch on every attempt: a batch enqueued before the upgrade
with an Agent timestamp storage cannot read (E3), or a re-derived chunk whose content
differs from what storage already holds (R2). The delivery queue never withdraws such a
row by itself, because a rejection can also come from a storage node that has not been
upgraded yet (D7); meanwhile the row holds back its dataset. This tool shows those rows
and withdraws one when an operator decides to.

    python scripts/recorder_outbox_rows.py list --outbox <outbox.sqlite3> [--created-before <ISO time>]
    python scripts/recorder_outbox_rows.py retire --outbox <outbox.sqlite3> --outbox-id 17 \\
        --expect-error invalid-telemetry-timestamp --yes
    python scripts/recorder_outbox_rows.py reinstate --outbox <outbox.sqlite3> --outbox-id 17 --yes

``list`` opens the database read-only and prints identifiers, sequence ranges, attempt
counts, when each row was enqueued, and the code and payload field of its last error:
never observation content or error text. Production storage reports a payload it cannot
accept as ``invalid-request``; the field (``content.observations[3].timestamp``, say)
tells a timestamp rejection from other ones. ``retire`` withdraws one row through the
outbox's own retirement transaction, and only while the row is still pending and its last
error still carries the expected code and field. Nothing is deleted: the local
archive keeps the batch, the row keeps its identity so it is not enqueued again, and
publication health reports the withdrawal (``degraded``) until it is reinstated.
``reinstate`` returns a withdrawn row to delivery. Without ``--yes`` both only show what
they would do. Keep the output local.
"""

from __future__ import annotations

import argparse
import re
import sqlite3
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from catalog.federation.outbox import OutboxEntry, OutboxState, SQLiteOutbox
from catalog.federation.recorder_delivery import RECORDER_STORAGE_SCHEMA

_CODE = re.compile(r"\(([a-z][a-z0-9-]{0,63})\)\s*\Z")
#: ``FederationValidationError`` text is "<field>: <message> (<code>)"; only a field made of
#: these characters is shown, so error text never reaches the output.
_FIELD = re.compile(r"\A([A-Za-z0-9_.\[\]-]{1,128}): ")
_CODE_ARGUMENT = re.compile(r"\A[a-z][a-z0-9-]{0,63}\Z")
_PENDING_ACKNOWLEDGEMENT = "storage acknowledgement is pending"
#: Error categories that are not a storage rejection; such rows are never retired here.
_NOT_A_REJECTION = frozenset({"none", "acknowledgement-pending", "unclassified"})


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


def list_rows(
    outbox_path: Path, *, min_attempts: int = 1, created_before: datetime | None = None
) -> list[dict[str, Any]]:
    """Pending recorder rows with at least ``min_attempts`` failed attempts, read-only.

    ``created_before`` keeps only rows enqueued before that time: the rows an older
    version enqueued, when it is the time of the upgrade.
    """

    uri = outbox_path.resolve().as_uri() + "?mode=ro"
    connection = sqlite3.connect(uri, uri=True)
    connection.row_factory = sqlite3.Row
    try:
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
    finally:
        connection.close()


def _existing_outbox(outbox_path: Path) -> SQLiteOutbox:
    # SQLiteOutbox creates a database that does not exist; a mistyped path must not.
    if not outbox_path.is_file():
        raise SystemExit(f"no outbox database at {outbox_path}")
    return SQLiteOutbox(outbox_path)


def retire_row(outbox_path: Path, outbox_id: int, *, expect_error: str, reason: str, confirm: bool) -> dict[str, Any]:
    outbox = _existing_outbox(outbox_path)
    entry = outbox.get(outbox_id)
    if entry is None or entry.schema_id != RECORDER_STORAGE_SCHEMA:
        raise SystemExit(f"no recorder outbox row {outbox_id}")
    described = _describe(entry)
    if entry.attempt_count < 1 or described["error"] in _NOT_A_REJECTION:
        # A row that was never attempted, whose acknowledgement is pending, or whose
        # failure storage reported as retryable is not one storage rejects: it waits.
        raise SystemExit(f"refused: row has error {described['error']}; only a row storage rejected with a code is retired")
    if entry.state is not OutboxState.PENDING or described["error"] != expect_error:
        raise SystemExit(f"refused: row is {described['state']} with error {described['error']}, not pending with {expect_error}")
    if not confirm:
        return {"would_retire": True, **described}

    def still_the_same(current: OutboxEntry) -> bool:
        return (
            current.state is OutboxState.PENDING
            and error_code(current.last_error) == expect_error
            and error_field(current.last_error) == described["field"]
            and current.content_hash == entry.content_hash
        )

    retired = outbox.retire(
        outbox_id,
        reason=reason,
        now=datetime.now(UTC),
        dataset_id=described["dataset"] if described["dataset"] != "?" else None,
        verify=still_the_same,
    )
    return {"retired": True, **_describe(retired)}


def reinstate_row(outbox_path: Path, outbox_id: int, *, confirm: bool) -> dict[str, Any]:
    outbox = _existing_outbox(outbox_path)
    entry = outbox.get(outbox_id)
    if entry is None or entry.schema_id != RECORDER_STORAGE_SCHEMA:
        raise SystemExit(f"no recorder outbox row {outbox_id}")
    if entry.state is not OutboxState.RETIRED:
        raise SystemExit(f"refused: row is {entry.state.value}, not retired")
    if not confirm:
        return {"would_reinstate": True, **_describe(entry)}
    return {"reinstated": True, **_describe(outbox.reinstate(outbox_id, now=datetime.now(UTC)))}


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
    args = parser.parse_args(argv)

    if args.command == "list":
        if not args.outbox.is_file():
            raise SystemExit(f"no outbox database at {args.outbox}")
        if args.created_before is not None and args.created_before.utcoffset() is None:
            raise SystemExit("--created-before needs a UTC offset, such as 2026-12-20T09:00:00+00:00")
        rows = list_rows(args.outbox, min_attempts=args.min_attempts, created_before=args.created_before)
        for row in rows:
            print(_line(row))
        print(f"{len(rows)} pending recorder row(s) with at least {args.min_attempts} failed attempt(s)")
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
