"""Offline, read-only recorder rollback gate (RB1-b).

Run with capture and all publishers quiescent. Check discovery and manifest
identities against compacted delivery receipts. Never read observation values,
open raw captures or stage writes. This is a point-in-time check, not a lock.
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
from collections.abc import Iterator
from hashlib import sha256
from pathlib import Path

from catalog.federation.outbox import (
    MAX_COMPLETED_RECEIPT_BYTES,
    SCHEMA_VERSION,
    OutboxState,
    SQLiteOutbox,
)
from catalog.federation.recorder_delivery import RECORDER_STORAGE_SCHEMA
from catalog.federation.recorder_publication import RecorderPublicationTarget
from catalog.mtconnect_recorder.model import SourceCheckpoint, _slug
from catalog.mtconnect_recorder.publication_frontier import (
    PUBLICATION_FRONTIER_STATE_MAX_BYTES,
    PUBLICATION_FRONTIER_STATE_SCHEMA,
    RecorderPublicationFrontier,
    _is_reparse_point,
)
from catalog.mtconnect_recorder.recovery_frontier import (
    RECOVERY_FRONTIER_FILENAME,
    RECOVERY_FRONTIER_SCHEMA,
)
from catalog.mtconnect_recorder.schema_compat import (
    is_supported_checkpoint_schema,
    is_supported_raw_batch_manifest_schema,
)
from catalog.mtconnect_recorder.storage import DurableRecorderStore


class RollbackBlocked(Exception):
    """Only constant, non-identifying messages may be shown to operators."""


def _require(condition: object, reason: str) -> None:
    if not condition:
        raise RollbackBlocked(reason)


def _files(root: Path, depth: int) -> Iterator[Path]:
    """Unlike rglob, fail on unreadable directories. Do not follow links."""
    _require(not _is_reparse_point(root), "linked directory")
    with os.scandir(root) as entries:
        for entry in entries:
            path = Path(entry.path)
            _require(not _is_reparse_point(path), "linked archive entry")
            if entry.is_dir(follow_symlinks=False):
                _require(depth > 0, "unexpected archive layout")
                yield from _files(path, depth - 1)
            else:
                _require(entry.is_file(follow_symlinks=False), "unexpected file type")
                yield path


def _no_discovery(frontier: RecorderPublicationFrontier) -> None:
    try:
        frontier.pending_root.lstat()
    except FileNotFoundError:
        return
    _require(
        next(_files(frontier.pending_root, 2), None) is None,
        "unreconciled discovery records",
    )


def _require_receipts(
    db: sqlite3.Connection,
    target: RecorderPublicationTarget,
    name: str,
    instance: int,
    first: int,
    last: int,
    digest: str,
) -> None:
    # The durable idempotency key survives compaction. Walk adjacent chunks
    # rather than assuming one row per raw batch or today's chunk size.
    prefix = f"{target.session_id}:{target.dataset_id(name)}:{_slug(name)}:{instance}:"
    while first <= last:
        start = f"{prefix}{first}:"
        # Use the unique (session, destination, key) index. ';' follows ':'
        # in SQLite BINARY collation. Skip other raw variants at this start.
        ends = db.execute(
            "SELECT * FROM outbox WHERE session_id=? AND destination_id=? "
            "AND idempotency_key>=? AND idempotency_key<? AND schema_id=? AND state=? "
            "AND payload_compacted=1 AND length(payload_json)<=?",
            (
                target.session_id,
                target.group_id,
                start,
                start[:-1] + ";",
                RECORDER_STORAGE_SCHEMA,
                OutboxState.COMPLETED.value,
                MAX_COMPLETED_RECEIPT_BYTES,
            ),
        )
        end = None
        for row in ends:
            key = row["idempotency_key"]
            stop, sep, raw = key[len(start) :].partition(":")
            if sep and raw == digest:
                _require(
                    stop.isascii() and stop.isdecimal() and end is None,
                    "ambiguous receipt",
                )
                SQLiteOutbox._decode(
                    row
                )  # verify compact receipt against immutable identity
                end = int(stop)
        _require(
            end is not None and first <= end <= last,
            "missing or inconsistent delivery receipt",
        )
        first = end + 1


def _sources(
    checkpoint: bytes, frontier: RecorderPublicationFrontier
) -> dict[str, SourceCheckpoint]:
    state = json.loads(checkpoint)
    _require(
        isinstance(state, dict) and is_supported_checkpoint_schema(state.get("schema")),
        "unsupported checkpoint",
    )
    sources = state.get("sources")
    _require(isinstance(sources, dict) and sources, "missing checkpoint sources")
    names: dict[str, SourceCheckpoint] = {}
    for name, values in sources.items():
        _require(isinstance(values, dict) and name.strip(), "invalid source")
        _require(
            all(
                type(values.get(k)) is int and values[k] >= 0
                for k in ("agent_instance_id", "next_sequence")
            ),
            "invalid checkpoint position",
        )
        aliases = values.get("storage_aliases", [])
        _require(
            isinstance(aliases, list)
            and all(isinstance(a, str) and a.strip() for a in aliases),
            "invalid aliases",
        )
        _require(
            isinstance(values.get("latest_values", {}), dict), "malformed checkpoint"
        )
        cp = SourceCheckpoint(
            name,
            "",
            "",
            values["agent_instance_id"],
            values["next_sequence"],
            "",
            storage_aliases=aliases,
        )
        for archive in dict.fromkeys([name, *cp.storage_aliases]):
            _require(archive not in names, "ambiguous archive owner")
            names[archive] = cp
            _require(
                frontier.initialized(
                    source_name=archive, instance_id=cp.agent_instance_id
                ),
                "unresolved migration or archive identity",
            )
    for path in _files(frontier.state_root, 2):
        _require(
            path.stat().st_size <= PUBLICATION_FRONTIER_STATE_MAX_BYTES,
            "oversized migration state",
        )
        contents = path.read_bytes()
        marker = json.loads(contents)
        _require(
            isinstance(marker, dict)
            and marker.get("schema") == PUBLICATION_FRONTIER_STATE_SCHEMA,
            "invalid migration marker",
        )
        source, instance = marker["source_name"], marker["agent_instance_id"]
        _require(
            source in names
            and type(instance) is int
            and path.parent == frontier.state_root / _slug(source) / str(instance)
            and frontier.initialized(source_name=source, instance_id=instance),
            "blocked or malformed migration",
        )
        if path.name != ".initialized.json":
            # A successful explicit retry preserves the exact former refusal.
            # It is historical evidence only alongside a current, valid marker.
            _require(
                path.name == f".blocked-{sha256(contents).hexdigest()}.json"
                and marker.get("state") == "blocked"
                and type(marker.get("issue_count")) is int
                and marker["issue_count"] > 0
                and isinstance(marker.get("issue_sample"), str)
                and marker["issue_sample"].strip(),
                "invalid migration retry receipt",
            )
    return names


class _Coverage:
    """Coalesce adjacent intervals in arbitrary directory order with bounded memory."""

    def __init__(self):
        self.starts: dict[int, int] = {}
        self.ends: dict[int, int] = {}

    def add(self, first: int, last: int) -> None:
        _require(
            0 <= first <= last and first not in self.starts and last not in self.ends,
            "overlapping archive or gap ranges",
        )
        left = self.ends.pop(first - 1, None)
        if left is not None:
            del self.starts[left]
            first = left
        right = self.starts.pop(last + 1, None)
        if right is not None:
            del self.ends[right]
            last = right
        self.starts[first] = last
        self.ends[last] = first
        _require(len(self.starts) <= 65536, "too many disjoint archive ranges")


def _verify_archive(
    db: sqlite3.Connection,
    root: Path,
    sources: dict[str, SourceCheckpoint],
    target: RecorderPublicationTarget,
) -> int:
    seen = set()
    coverage = {cp.source_name: _Coverage() for cp in sources.values()}
    gaps = root.parent / "gaps"
    if gaps.exists():
        for path in _files(gaps, 2):
            _require(path.stat().st_size <= 65536, "invalid gap record")
            gap = json.loads(path.read_bytes())
            _require(
                isinstance(gap, dict) and gap.get("schema") == "fcp.mtconnect.gap.v1",
                "unsupported gap",
            )
            name = gap["source_name"]
            cp = sources[name]
            first, last = gap["missing_from"], gap["missing_to"]
            instance = gap["agent_instance_id"]
            _require(
                all(type(x) is int and x >= 0 for x in (first, last, instance))
                and path.relative_to(gaps).parts
                == (_slug(name), str(instance), f"gap-{first}-{last}.json")
                and type(gap["missing_count"]) is int
                and isinstance(gap.get("reason"), str)
                and gap["reason"].strip()
                and gap["missing_count"] == last - first + 1,
                "inconsistent gap",
            )
            if instance == cp.agent_instance_id:
                coverage[cp.source_name].add(first, last)
    count = 0
    for path in _files(root, 3):
        parts = path.relative_to(root).parts
        if len(parts) == 3 and path.name == RECOVERY_FRONTIER_FILENAME:
            _require(path.stat().st_size <= 65536, "invalid recovery marker")
            item = json.loads(path.read_bytes())
            _require(
                isinstance(item, dict)
                and item.get("schema") == RECOVERY_FRONTIER_SCHEMA
                and item.get("state") == "clear",
                "recovery incomplete",
            )
            name, instance, next_seq = (
                item["source_name"],
                item["agent_instance_id"],
                item["next_sequence"],
            )
            cp = sources[name]
            _require(
                type(instance) is int
                and instance >= 0
                and type(next_seq) is int
                and next_seq >= 0
                and parts[:2] == (_slug(name), str(instance))
                and (instance != cp.agent_instance_id or next_seq <= cp.next_sequence),
                "recovery position inconsistent",
            )
            continue
        _require(len(parts) == 4, "unexpected archive layout")
        if path.name.endswith(".xml.gz"):
            _require(path.with_suffix(".manifest.json").is_file(), "orphaned capture")
            continue
        _require(
            path.name.endswith(".xml.manifest.json")
            and path.stat().st_size <= 1_048_576,
            "unexpected archive entry",
        )
        raw = path.with_name(path.name.removesuffix(".manifest.json") + ".gz")
        _require(raw.is_file() and not _is_reparse_point(raw), "missing raw capture")
        meta = json.loads(path.read_bytes())
        _require(
            isinstance(meta, dict)
            and is_supported_raw_batch_manifest_schema(meta.get("schema")),
            "unsupported raw manifest",
        )
        name = meta["source_name"]
        _require(name in sources and _slug(name) == parts[0], "unmapped source")
        cp = sources[name]
        first, last, instance = (
            meta[k]
            for k in (
                "first_observation_sequence",
                "last_observation_sequence",
                "agent_instance_id",
            )
        )
        digest = meta["raw_sha256"]
        _require(
            all(type(n) is int and n >= 0 for n in (first, last, instance))
            and first <= last
            and type(meta["next_sequence"]) is int
            and type(meta["observation_count"]) is int
            and meta["next_sequence"] == last + 1
            and meta["observation_count"] == last - first + 1
            and parts[1] == str(instance)
            and re.fullmatch("[0-9a-f]{64}", digest)
            and raw.name == f"seq-{first}-{last}-next-{last + 1}-{digest}.xml.gz",
            "manifest identity mismatch",
        )
        if instance == cp.agent_instance_id:
            _require(last < cp.next_sequence, "capture ahead of checkpoint")
            seen.add(cp.source_name)
            coverage[cp.source_name].add(first, last)
        _require_receipts(db, target, cp.source_name, instance, first, last, digest)
        count += 1
    _require(
        seen == {cp.source_name for cp in sources.values()},
        "missing active source evidence",
    )
    for cp in sources.values():
        ranges = coverage[cp.source_name].starts
        _require(
            len(ranges) == 1 and next(iter(ranges.values())) == cp.next_sequence - 1,
            "unexplained gap or incomplete final checkpoint",
        )
    return count


def verify_quiescent(
    db: sqlite3.Connection,
    checkpoint: Path,
    data_dir: Path,
    target: RecorderPublicationTarget,
) -> int:
    store = DurableRecorderStore(data_dir)
    frontier = RecorderPublicationFrontier(store)
    _require(
        all(
            not _is_reparse_point(p) and p.is_dir()
            for p in (data_dir, store.root.parent, store.root)
        ),
        "invalid recorder root",
    )
    _require(
        checkpoint.is_file() and not _is_reparse_point(checkpoint), "invalid checkpoint"
    )
    before = checkpoint.read_bytes()
    schema = db.execute(
        "SELECT version FROM outbox_schema WHERE singleton=1"
    ).fetchone()
    _require(schema is not None and schema[0] == SCHEMA_VERSION, "unsupported outbox")
    version = db.execute("PRAGMA data_version").fetchone()
    _no_discovery(frontier)
    sources = _sources(before, frontier)
    _require(
        db.execute(
            "SELECT 1 FROM outbox WHERE schema_id=? AND state IS NOT ? LIMIT 1",
            (RECORDER_STORAGE_SCHEMA, OutboxState.COMPLETED.value),
        ).fetchone()
        is None,
        "prepared, pending or withdrawn recorder rows",
    )
    count = _verify_archive(db, store.raw_root, sources, target)
    _no_discovery(frontier)
    _require(
        checkpoint.read_bytes() == before
        and db.execute("PRAGMA data_version").fetchone() == version,
        "state changed during check",
    )
    return count
