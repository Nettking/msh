"""Assess how the audited recorder defects affected existing data (Phase 5 of the remediation).

Run this locally, read-only, on a recorder data directory (the folder that contains
``sources/mtconnect_recorder``). It writes aggregate counts to ``--out`` and prints only
the paths it wrote. It never prints or copies observation values, names of programs,
messages or any other content; the reports hold counts, proportions and durations.

    python scripts/assess_recorder_data_integrity.py --data-dir D:/msh/data --out C:/research/assessment \
        --channels Fovr Srpm Sload

What it measures, per source and Agent instance:

* H5  rows a first-row-inferred pandas timestamp parser would drop (mixed precision);
* L1  records whose timestamp equals their receive time, and records flagged as missing it;
* M2  raw batches whose derived records carry a different receive time than the manifest
      (a replay rewrote them);
* M1  values with typical UTF-8-read-as-Latin-1 sequences;
* M4  numeric-looking values with leading zeros or exponents, NaN/INF tokens, and lines
      that strict JSON parsers reject;
* M3  probe names shared by several data items of one device, and whether the
      ``--channels`` are among them;
* H1/H3/M5  gap records by reason, missing sequences, and for each channel how long after
      a gap it was first observed again (the period a wide view has no value for it).
"""

from __future__ import annotations

import argparse
import gzip
import json
import re
import statistics
import sys
from collections import Counter, defaultdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from xml.etree import ElementTree as ET

MOJIBAKE = re.compile("[\u00c3\u00c2][\u0080-\u00bf]")
LEADING_ZERO = re.compile(r"^[+-]?0\d+(\.\d+)?$")
EXPONENT = re.compile(r"^[+-]?(\d+\.?\d*|\.\d+)[eE][+-]?\d+$")
NON_FINITE = {"nan", "+nan", "-nan", "inf", "+inf", "-inf", "infinity", "+infinity", "-infinity"}
FRACTION = re.compile(r"T\d{2}:\d{2}:\d{2}\.\d+")


def _parse_time(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        return datetime.fromisoformat(value.strip().replace("Z", "+00:00").replace("z", "+00:00"))
    except ValueError:
        return None


def _strict_json(line: str) -> bool:
    def reject(_constant: str) -> None:
        raise ValueError

    try:
        json.loads(line, parse_constant=reject)
    except ValueError:
        return False
    return True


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


def assess_instance(observation_dir: Path, raw_dir: Path, gap_dir: Path, channels: set[str]) -> dict[str, Any]:
    out: dict[str, Any] = defaultdict(int)
    for key in (
        "observations", "malformed_lines", "unreadable_manifests", "unreadable_gap_records", "timestamps_not_iso8601",
        "H5_rows_dropped_by_first_row_inference", "L1_records_flagged_missing_timestamp",
        "L1_records_timestamp_equals_received_at", "M1_values_with_mojibake_sequences",
        "M2_batches_with_rewritten_received_at", "M4_values_with_leading_zeros", "M4_values_in_exponent_form",
        "M4_non_finite_tokens", "M4_lines_rejected_by_strict_json",
    ):
        out[key] = 0
    manifests = {}
    for manifest in raw_dir.rglob("*.manifest.json"):
        try:
            data = json.loads(manifest.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            out["unreadable_manifests"] += 1
            continue
        manifests[(data.get("first_observation_sequence"), data.get("last_observation_sequence"))] = data.get("received_at")
    out["raw_batches"] = len(manifests)

    by_sequence: dict[int, tuple[datetime | None, str | None]] = {}
    for path in sorted(observation_dir.rglob("*.ndjson")):
        lines = [line for line in path.read_text(encoding="utf-8", errors="replace").splitlines() if line.strip()]
        records = []
        for line in lines:
            if not _strict_json(line):
                out["M4_lines_rejected_by_strict_json"] += 1
            try:
                records.append(json.loads(line))
            except ValueError:
                out["malformed_lines"] += 1
        stamps = [r.get("timestamp") for r in records if isinstance(r.get("timestamp"), str)]
        if stamps:
            first_has_fraction = bool(FRACTION.search(stamps[0]))
            out["H5_rows_dropped_by_first_row_inference"] += sum(bool(FRACTION.search(s)) != first_has_fraction for s in stamps)
        out["observations"] += len(records)
        seqs = [r.get("sequence") for r in records if isinstance(r.get("sequence"), int)]
        if records and seqs:
            batch_received = manifests.get((min(seqs), max(seqs)))
            if batch_received is not None and records[0].get("received_at") != batch_received:
                out["M2_batches_with_rewritten_received_at"] += 1
        for record in records:
            native = record.get("native_value")
            if record.get("timestamp_missing"):
                out["L1_records_flagged_missing_timestamp"] += 1
            elif record.get("timestamp") is not None and record.get("timestamp") == record.get("received_at"):
                out["L1_records_timestamp_equals_received_at"] += 1
            if record.get("timestamp") is not None and _parse_time(record.get("timestamp")) is None:
                out["timestamps_not_iso8601"] += 1
            if isinstance(native, str):
                out["M1_values_with_mojibake_sequences"] += bool(MOJIBAKE.search(native))
                stripped = native.strip()
                out["M4_values_with_leading_zeros"] += bool(LEADING_ZERO.match(stripped))
                out["M4_values_in_exponent_form"] += bool(EXPONENT.match(stripped))
                out["M4_non_finite_tokens"] += stripped.casefold() in NON_FINITE
            if isinstance(record.get("sequence"), int):
                by_sequence[record["sequence"]] = (_parse_time(record.get("timestamp")), record.get("name"))

    gaps = []
    for path in sorted(gap_dir.glob("gap-*.json")):
        try:
            gaps.append(json.loads(path.read_text(encoding="utf-8")))
        except (OSError, ValueError):
            out["unreadable_gap_records"] += 1
    out["gap_records_by_reason"] = dict(Counter(str(g.get("reason")) for g in gaps))
    out["missing_sequences"] = sum(int(g.get("missing_count") or 0) for g in gaps)

    ordered = sorted(by_sequence)
    reestablish: dict[str, list[float]] = {channel: [] for channel in sorted(channels)}
    never_seen: Counter[str] = Counter()
    for gap in gaps:
        after = [s for s in ordered if s > int(gap.get("missing_to", 0))]
        if not after:
            continue
        start_time = by_sequence[after[0]][0]
        for channel in channels:
            hit = next((s for s in after if by_sequence[s][1] == channel), None)
            if hit is None or start_time is None or by_sequence[hit][0] is None:
                never_seen[channel] += 1
            else:
                reestablish[channel].append((by_sequence[hit][0] - start_time).total_seconds())
    out["channel_reestablishment_after_gaps"] = {c: _summary(v) for c, v in reestablish.items()}
    out["channel_not_seen_again_after_gap"] = dict(never_seen)
    return dict(out)


def assess(data_dir: Path, channels: set[str]) -> dict[str, Any]:
    root = data_dir / "sources" / "mtconnect_recorder"
    if not root.is_dir():
        raise SystemExit(f"no recorder data under {root}")
    report: dict[str, Any] = {"schema": "fcp.remediation.data_integrity_assessment.v1", "channels": sorted(channels), "sources": {}}
    for source_dir in sorted(p for p in (root / "observations").iterdir() if p.is_dir()):
        source = source_dir.name
        entry: dict[str, Any] = {"M3": _ambiguous_names(root / "probe" / source, channels), "instances": {}}
        for instance_dir in sorted(p for p in source_dir.iterdir() if p.is_dir()):
            instance = instance_dir.name
            entry["instances"][instance] = assess_instance(
                instance_dir, root / "raw" / source / instance, root / "gaps" / source / instance, channels
            )
        report["sources"][source] = entry
    return report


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
    args = parser.parse_args(argv)
    report = assess(args.data_dir, set(args.channels))
    args.out.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    json_path = args.out / f"data-integrity-{stamp}.json"
    md_path = args.out / f"data-integrity-{stamp}.md"
    json_path.write_text(json.dumps(report, indent=2, sort_keys=True), encoding="utf-8")
    md_path.write_text(_markdown(report), encoding="utf-8")
    print(f"Wrote {json_path}\nWrote {md_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
