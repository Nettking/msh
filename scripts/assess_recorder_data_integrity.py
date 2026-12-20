"""Assess how the audited recorder defects affected existing data (Phase 5 of the remediation).

Run this locally, read-only, on a recorder data directory (the folder that contains
``sources/mtconnect_recorder``). It writes aggregate counts to ``--out`` and prints only
the paths it wrote. It never prints or copies observation values, names of programs,
messages or any other content; the reports hold counts, proportions and durations.

    python scripts/assess_recorder_data_integrity.py --data-dir D:/example/data --out C:/research/assessment \
        --channels Fovr Srpm Sload

What it measures, per source and Agent instance:

* H5  timestamps with and without fractional seconds: a parser that infers one format from
      the first row of a series drops every row of the other kind;
* L1  records whose timestamp equals their receive time, and records flagged as missing it;
* M2  raw batches whose derived records carry a different receive time than the manifest
      (a replay rewrote them);
* M1  values with typical UTF-8-read-as-Latin-1 sequences;
* M4  numeric-looking values with leading zeros or exponents, NaN/INF tokens, and lines
      that strict JSON parsers reject;
* M3  probe names shared by several data items of one device, and whether the
      ``--channels`` are among them;
* H1/H3/M5  gap records by reason, missing sequences, and for each channel how long after
      a gap it was first observed again (the period a wide view has no value for it);
* batch files in one directory whose sequence ranges overlap, so that the same
      observations are stored more than once (counted once per extra file).

The data are read one directory at a time. Memory grows with the number of gap records and
with one directory's batch files, not with the size of the archive, and the time grows
linearly with the number of observations. Progress goes to stderr and to
``<out>/progress.json`` every 30 seconds. After each directory the state is saved to
``<out>/checkpoint.json``; run the same command with ``--resume`` to continue an
interrupted assessment. ``--out`` must lie outside ``--data-dir``.
"""

from __future__ import annotations

import argparse
import bisect
import gzip
import json
import os
import re
import statistics
import sys
import time
from collections import Counter
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, TextIO
from xml.etree import ElementTree as ET

SCHEMA = "fcp.remediation.data_integrity_assessment.v2"
CHECKPOINT_SCHEMA = "fcp.remediation.data_integrity_assessment.checkpoint.v1"
PROGRESS_SECONDS = 30.0

MOJIBAKE = re.compile("[\u00c3\u00c2][\u0080-\u00bf]")
LEADING_ZERO = re.compile(r"^[+-]?0\d+(\.\d+)?$")
EXPONENT = re.compile(r"^[+-]?(\d+\.?\d*|\.\d+)[eE][+-]?\d+$")
NON_FINITE = {"nan", "+nan", "-nan", "inf", "+inf", "-inf", "infinity", "+infinity", "-infinity"}
FRACTION = re.compile(r"T\d{2}:\d{2}:\d{2}\.\d+")
BATCH_NAME = re.compile(r"^seq-(\d+)-(\d+)-")

COUNTERS = (
    "observations",
    "ndjson_files",
    "unreadable_files",
    "malformed_lines",
    "raw_batches",
    "unreadable_manifests",
    "unreadable_gap_records",
    "timestamps_not_iso8601",
    "H5_timestamps_with_fraction",
    "H5_timestamps_without_fraction",
    "L1_records_flagged_missing_timestamp",
    "L1_records_timestamp_equals_received_at",
    "M1_values_with_mojibake_sequences",
    "M2_batches_with_rewritten_received_at",
    "M4_values_with_leading_zeros",
    "M4_values_in_exponent_form",
    "M4_non_finite_tokens",
    "M4_lines_rejected_by_strict_json",
    "batch_files_with_overlapping_sequences",
)


def _parse_time(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        return datetime.fromisoformat(value.strip().replace("Z", "+00:00").replace("z", "+00:00"))
    except ValueError:
        return None


class _Constants:
    """``parse_constant`` hook: notes NaN and Infinity, which strict JSON parsers reject."""

    __slots__ = ("seen",)

    def __init__(self) -> None:
        self.seen = False

    def __call__(self, token: str) -> float:
        self.seen = True
        return float(token)


def _summary(values: list[float]) -> dict[str, float | int | None]:
    if not values:
        return {"count": 0, "median_s": None, "p90_s": None, "max_s": None}
    ordered = sorted(values)
    return {
        "count": len(ordered),
        "median_s": round(statistics.median(ordered), 3),
        "p90_s": round(ordered[min(len(ordered) - 1, int(0.9 * len(ordered)))], 3),
        "max_s": round(ordered[-1], 3),
    }


def _ambiguous_names(probe_dir: Path, channels: set[str]) -> dict[str, Any]:
    shared, flagged = 0, set()
    for path in sorted(probe_dir.rglob("probe-*.xml.gz")):
        root = ET.fromstring(gzip.decompress(path.read_bytes()))
        for device in (e for e in root.iter() if e.tag.rsplit("}", 1)[-1] == "Device"):
            names = Counter(
                e.attrib.get("name") for e in device.iter() if e.tag.rsplit("}", 1)[-1] == "DataItem" and e.attrib.get("name")
            )
            for name, count in names.items():
                if count > 1:
                    shared += 1
                    if name in channels:
                        flagged.add(name)
            reserved = {"timestamp", "sequence", "machine_id", "received_at", "source_name"} & set(names)
            if reserved:
                flagged |= {f"reserved:{name}" for name in reserved}
    return {"probes_checked": len(list(probe_dir.rglob("probe-*.xml.gz"))), "shared_names": shared,
            "affected_channels_or_reserved_names": sorted(flagged)}


def _load_gaps(gap_dir: Path, counters: dict[str, int]) -> list[dict[str, Any]]:
    gaps: list[dict[str, Any]] = []
    if not gap_dir.is_dir():
        return gaps
    for path in sorted(gap_dir.glob("gap-*.json")):
        try:
            gap = json.loads(path.read_text(encoding="utf-8"))
            gap["_missing_to"] = int(gap.get("missing_to", 0))
        except (OSError, ValueError, TypeError, AttributeError):
            counters["unreadable_gap_records"] += 1
            continue
        gaps.append(gap)
    return gaps


def _units(instance_dir: Path) -> list[tuple[str, bool]]:
    """The directories read one at a time: top-level files, then each day directory."""

    top_level = False
    children: list[str] = []
    with os.scandir(instance_dir) as entries:
        for entry in entries:
            if entry.is_dir(follow_symlinks=False):
                children.append(entry.name)
            elif entry.name.endswith(".ndjson"):
                top_level = True
    return ([(".", False)] if top_level else []) + [(name, True) for name in sorted(children)]


def _files(directory: Path, suffix: str, recursive: bool) -> Iterator[Path]:
    if not directory.is_dir():
        return
    if not recursive:
        names = sorted(entry.name for entry in os.scandir(directory) if entry.is_file() and entry.name.endswith(suffix))
        yield from (directory / name for name in names)
        return
    for folder, subfolders, names in os.walk(directory):
        subfolders.sort()
        for name in sorted(names):
            if name.endswith(suffix):
                yield Path(folder) / name


def _overlapping(ranges: list[tuple[int, int]]) -> int:
    count = 0
    high: int | None = None
    for first, last in sorted(ranges):
        if high is not None and first <= high:
            count += 1
        high = last if high is None else max(high, last)
    return count


def _suffix_first(slots: list[list[Any] | None]) -> list[list[Any] | None]:
    """For each gap, the first observation after it, which may lie beyond later gaps."""

    best: list[Any] | None = None
    result: list[list[Any] | None] = [None] * len(slots)
    for index in range(len(slots) - 1, -1, -1):
        slot = slots[index]
        if slot is not None and (best is None or slot[0] < best[0]):
            best = slot
        result[index] = best
    return result


class _InstanceScan:
    """Counters plus, for every gap, the first observation after it, overall and per channel."""

    def __init__(self, ends: list[int], channels: list[str]) -> None:
        self.ends = ends
        self.counters = dict.fromkeys(COUNTERS, 0)
        self.first_after: list[list[Any] | None] = [None] * len(ends)
        self.first_after_channel: dict[str, list[list[Any] | None]] = {c: [None] * len(ends) for c in channels}
        self.units_done: list[str] = []

    def note(self, sequence: int, name: Any, timestamp: Any) -> None:
        index = bisect.bisect_left(self.ends, sequence) - 1
        if index < 0:
            return
        stamp = timestamp if isinstance(timestamp, str) else None
        current = self.first_after[index]
        if current is None or sequence < current[0]:
            self.first_after[index] = [sequence, stamp]
        slots = self.first_after_channel.get(name) if isinstance(name, str) else None
        if slots is not None:
            current = slots[index]
            if current is None or sequence < current[0]:
                slots[index] = [sequence, stamp]

    def state(self) -> dict[str, Any]:
        return {
            "ends": self.ends,
            "counters": self.counters,
            "first_after": self.first_after,
            "first_after_channel": self.first_after_channel,
            "units_done": self.units_done,
        }

    @classmethod
    def restore(cls, state: dict[str, Any], channels: list[str]) -> _InstanceScan:
        scan = cls(list(state["ends"]), channels)
        scan.counters.update(state["counters"])
        scan.first_after = state["first_after"]
        scan.first_after_channel = state["first_after_channel"]
        scan.units_done = list(state["units_done"])
        return scan

    def result(self, gaps: list[dict[str, Any]]) -> dict[str, Any]:
        out: dict[str, Any] = dict(self.counters)
        out["gap_records_by_reason"] = dict(Counter(str(gap.get("reason")) for gap in gaps))
        out["missing_sequences"] = sum(int(gap.get("missing_count") or 0) for gap in gaps)
        starts = _suffix_first(self.first_after)
        reestablish: dict[str, list[float]] = {}
        never_seen: Counter[str] = Counter()
        for channel, slots in sorted(self.first_after_channel.items()):
            hits = _suffix_first(slots)
            reestablish[channel] = []
            for start, hit in zip(starts, hits, strict=True):
                if start is None:
                    continue
                start_time = _parse_time(start[1])
                hit_time = _parse_time(hit[1]) if hit is not None else None
                try:
                    delay = (hit_time - start_time).total_seconds() if hit_time and start_time else None
                except TypeError:
                    delay = None
                if delay is None:
                    never_seen[channel] += 1
                else:
                    reestablish[channel].append(delay)
        out["channel_reestablishment_after_gaps"] = {c: _summary(v) for c, v in reestablish.items()}
        out["channel_not_seen_again_after_gap"] = dict(never_seen)
        return out


def _manifest_receipts(raw_dir: Path, recursive: bool, counters: dict[str, int]) -> dict[tuple[Any, Any], Any]:
    receipts: dict[tuple[Any, Any], Any] = {}
    for manifest in _files(raw_dir, ".manifest.json", recursive):
        try:
            data = json.loads(manifest.read_text(encoding="utf-8"))
            key = (data.get("first_observation_sequence"), data.get("last_observation_sequence"))
        except (OSError, ValueError, AttributeError):
            counters["unreadable_manifests"] += 1
            continue
        receipts[key] = data.get("received_at")
    counters["raw_batches"] += len(receipts)
    return receipts


def _scan_file(scan: _InstanceScan, path: Path, receipts: dict[tuple[Any, Any], Any]) -> None:
    counters = scan.counters
    constants = _Constants()
    first_received: Any = None
    seen_record = False
    low: int | None = None
    high: int | None = None
    try:
        with path.open(encoding="utf-8", errors="replace") as handle:
            for line in handle:
                if not line.strip():
                    continue
                constants.seen = False
                try:
                    record = json.loads(line, parse_constant=constants)
                except ValueError:
                    counters["malformed_lines"] += 1
                    counters["M4_lines_rejected_by_strict_json"] += 1
                    continue
                if constants.seen:
                    counters["M4_lines_rejected_by_strict_json"] += 1
                if not isinstance(record, dict):
                    counters["malformed_lines"] += 1
                    continue
                if not seen_record:
                    seen_record = True
                    first_received = record.get("received_at")
                counters["observations"] += 1
                timestamp = record.get("timestamp")
                if record.get("timestamp_missing"):
                    counters["L1_records_flagged_missing_timestamp"] += 1
                elif timestamp is not None and timestamp == record.get("received_at"):
                    counters["L1_records_timestamp_equals_received_at"] += 1
                if timestamp is not None and _parse_time(timestamp) is None:
                    counters["timestamps_not_iso8601"] += 1
                if isinstance(timestamp, str):
                    key = "H5_timestamps_with_fraction" if FRACTION.search(timestamp) else "H5_timestamps_without_fraction"
                    counters[key] += 1
                native = record.get("native_value")
                if isinstance(native, str):
                    counters["M1_values_with_mojibake_sequences"] += bool(MOJIBAKE.search(native))
                    stripped = native.strip()
                    counters["M4_values_with_leading_zeros"] += bool(LEADING_ZERO.match(stripped))
                    counters["M4_values_in_exponent_form"] += bool(EXPONENT.match(stripped))
                    counters["M4_non_finite_tokens"] += stripped.casefold() in NON_FINITE
                sequence = record.get("sequence")
                if isinstance(sequence, int) and not isinstance(sequence, bool):
                    low = sequence if low is None else min(low, sequence)
                    high = sequence if high is None else max(high, sequence)
                    scan.note(sequence, record.get("name"), timestamp)
    except OSError:
        counters["unreadable_files"] += 1
        return
    if seen_record and low is not None:
        received = receipts.get((low, high))
        if received is not None and first_received != received:
            counters["M2_batches_with_rewritten_received_at"] += 1


def _scan_unit(scan: _InstanceScan, unit_dir: Path, raw_unit_dir: Path, recursive: bool) -> None:
    receipts = _manifest_receipts(raw_unit_dir, recursive, scan.counters)
    ranges: list[tuple[int, int]] = []
    for path in _files(unit_dir, ".ndjson", recursive):
        scan.counters["ndjson_files"] += 1
        match = BATCH_NAME.match(path.name)
        if match:
            ranges.append((int(match.group(1)), int(match.group(2))))
        _scan_file(scan, path, receipts)
    scan.counters["batch_files_with_overlapping_sequences"] += _overlapping(ranges)


def _write_json_atomic(path: Path, payload: dict[str, Any]) -> None:
    temporary = path.with_name(f".{path.name}.tmp")
    temporary.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
    os.replace(temporary, path)


def _inside(child: Path, parent: Path) -> bool:
    try:
        child.resolve().relative_to(parent.resolve())
    except ValueError:
        return False
    return True


class _Progress:
    """Heartbeat with counts, rate and a remaining-time range; never values."""

    def __init__(self, out_dir: Path | None, units_total: int, stream: TextIO | None, every: float,
                 clock: Callable[[], float]) -> None:
        self.out_dir = out_dir
        self.units_total = units_total
        self.stream = stream
        self.every = every
        self.clock = clock
        self.started = clock()
        self.last = self.started
        self.unit_seconds: list[float] = []
        self.units_done = 0

    def unit_finished(self, seconds: float) -> None:
        self.unit_seconds.append(seconds)
        self.units_done += 1

    def maybe_report(self, where: dict[str, Any], counters: dict[str, int], force: bool = False) -> None:
        now = self.clock()
        if not force and now - self.last < self.every:
            return
        self.last = now
        elapsed = now - self.started
        remaining = max(0, self.units_total - self.units_done)
        eta: dict[str, float] | None = None
        if len(self.unit_seconds) >= 4:
            quartiles = statistics.quantiles(self.unit_seconds, n=4)
            eta = {
                "low_s": round(remaining * quartiles[0], 1),
                "median_s": round(remaining * statistics.median(self.unit_seconds), 1),
                "high_s": round(remaining * quartiles[2], 1),
            }
        report = {
            "heartbeat_utc": datetime.now(UTC).isoformat(timespec="seconds"),
            **where,
            "directories_done": self.units_done,
            "directories_total": self.units_total,
            "files_in_instance": counters.get("ndjson_files", 0),
            "observations_in_instance": counters.get("observations", 0),
            "elapsed_s": round(elapsed, 1),
            "directories_per_hour": round(3600 * self.units_done / elapsed, 1) if elapsed > 0 else None,
            "remaining_time": eta,
        }
        if self.out_dir is not None:
            _write_json_atomic(self.out_dir / "progress.json", report)
        if self.stream is not None:
            eta_text = "unknown" if eta is None else f"{eta['low_s']:.0f}-{eta['high_s']:.0f} s"
            print(
                f"[assess] {report['stage']} {self.units_done}/{self.units_total} directories, "
                f"{report['files_in_instance']} files and {report['observations_in_instance']} observations "
                f"in the current instance, elapsed {elapsed:.0f} s, remaining {eta_text}",
                file=self.stream,
                flush=True,
            )


class Assessment:
    """One assessment run; resumable from ``<out>/checkpoint.json``."""

    def __init__(self, data_dir: Path, channels: set[str], out_dir: Path | None = None, *, resume: bool = False,
                 stream: TextIO | None = None, every: float = PROGRESS_SECONDS,
                 clock: Callable[[], float] = time.monotonic) -> None:
        self.data_dir = data_dir
        self.root = data_dir / "sources" / "mtconnect_recorder"
        self.channels = sorted(channels)
        self.out_dir = out_dir
        self.resume = resume
        self.stream = stream
        self.every = every
        self.clock = clock

    def _checkpoint_path(self) -> Path | None:
        return None if self.out_dir is None else self.out_dir / "checkpoint.json"

    def _load_checkpoint(self) -> dict[str, Any]:
        fresh = {
            "schema": CHECKPOINT_SCHEMA,
            "report_schema": SCHEMA,
            "data_dir": str(self.data_dir.resolve()),
            "channels": self.channels,
            "sources": {},
            "current": None,
        }
        path = self._checkpoint_path()
        if not self.resume or path is None or not path.is_file():
            return fresh
        saved = json.loads(path.read_text(encoding="utf-8"))
        for key in ("schema", "report_schema", "data_dir", "channels"):
            if saved.get(key) != fresh[key]:
                raise SystemExit(f"checkpoint {path} belongs to another run ({key} differs); start without --resume")
        return saved

    def _save(self, checkpoint: dict[str, Any]) -> None:
        path = self._checkpoint_path()
        if path is not None:
            _write_json_atomic(path, checkpoint)

    def run(self) -> dict[str, Any]:
        if not self.root.is_dir():
            raise SystemExit(f"no recorder data under {self.root}")
        checkpoint = self._load_checkpoint()
        observation_root = self.root / "observations"
        plan = [
            (source.name, instance.name, _units(instance))
            for source in sorted(p for p in observation_root.iterdir() if p.is_dir())
            for instance in sorted(p for p in source.iterdir() if p.is_dir())
        ]
        progress = _Progress(self.out_dir, sum(len(units) for _, _, units in plan), self.stream, self.every, self.clock)
        sources: dict[str, Any] = checkpoint["sources"]
        for source, instance, units in plan:
            entry = sources.setdefault(source, {"M3": None, "instances": {}})
            if entry["M3"] is None:
                entry["M3"] = _ambiguous_names(self.root / "probe" / source, set(self.channels))
            if instance in entry["instances"]:
                progress.units_done += len(units)
                continue
            gap_counters = dict.fromkeys(COUNTERS, 0)
            gaps = _load_gaps(self.root / "gaps" / source / instance, gap_counters)
            ends = sorted(gap["_missing_to"] for gap in gaps)
            current = checkpoint.get("current")
            if current and current.get("source") == source and current.get("instance") == instance:
                if current["scan"]["ends"] != ends:
                    raise SystemExit("gap records changed since the checkpoint; start without --resume")
                scan = _InstanceScan.restore(current["scan"], self.channels)
            else:
                scan = _InstanceScan(ends, self.channels)
                scan.counters["unreadable_gap_records"] = gap_counters["unreadable_gap_records"]
            progress.units_done += len(scan.units_done)
            for unit, recursive in units:
                if unit in scan.units_done:
                    continue
                started = self.clock()
                where = {"stage": "scanning", "source": source, "instance": instance, "directory": unit}
                progress.maybe_report(where, scan.counters)
                _scan_unit(
                    scan,
                    self.root / "observations" / source / instance / unit,
                    self.root / "raw" / source / instance / unit,
                    recursive,
                )
                scan.units_done.append(unit)
                progress.unit_finished(self.clock() - started)
                checkpoint["current"] = {"source": source, "instance": instance, "scan": scan.state()}
                self._save(checkpoint)
                progress.maybe_report(where, scan.counters)
            for gap in gaps:
                gap.pop("_missing_to", None)
            entry["instances"][instance] = scan.result(gaps)
            checkpoint["current"] = None
            self._save(checkpoint)
        progress.maybe_report({"stage": "finished", "source": None, "instance": None, "directory": None}, {}, True)
        return {"schema": SCHEMA, "channels": self.channels, "sources": sources}


def assess(data_dir: Path, channels: set[str]) -> dict[str, Any]:
    """Assess without checkpoints or progress output (small directories and tests)."""

    return Assessment(data_dir, channels).run()


def _markdown(report: dict[str, Any]) -> str:
    lines = ["# Recorder data integrity assessment", "", "Counts only; no values. Channels: " + ", ".join(report["channels"]), ""]
    for source, entry in report["sources"].items():
        lines += [f"## Source {source}", "", f"- M3 probe check: `{json.dumps(entry['M3'])}`"]
        for instance, data in entry["instances"].items():
            lines.append(f"- Instance {instance}:")
            lines += [f"  - {key}: `{json.dumps(value)}`" for key, value in sorted(data.items())]
        lines.append("")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--channels", nargs="*", default=["Fovr", "Srpm", "Sload"])
    parser.add_argument("--resume", action="store_true", help="continue from <out>/checkpoint.json")
    args = parser.parse_args(argv)
    if _inside(args.out, args.data_dir):
        raise SystemExit("--out must lie outside --data-dir; the assessment never writes into the data")
    args.out.mkdir(parents=True, exist_ok=True)
    report = Assessment(args.data_dir, set(args.channels), args.out, resume=args.resume, stream=sys.stderr).run()
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    json_path = args.out / f"data-integrity-{stamp}.json"
    md_path = args.out / f"data-integrity-{stamp}.md"
    json_path.write_text(json.dumps(report, indent=2, sort_keys=True), encoding="utf-8")
    md_path.write_text(_markdown(report), encoding="utf-8")
    print(f"Wrote {json_path}\nWrote {md_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
