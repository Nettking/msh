from __future__ import annotations

import gzip
import hashlib
import io
import json
import random
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

import scripts.assess_recorder_data_integrity as assessment
from scripts.assess_recorder_data_integrity import Assessment, assess, main

PROBE = (
    '<MTConnectDevices xmlns="urn:mtconnect.org:MTConnectDevices:2.0"><Devices><Device id="d" uuid="U1">'
    '<DataItem id="f1" name="Fovr"/><DataItem id="f2" name="Fovr"/><DataItem id="t" name="timestamp"/>'
    "</Device></Devices></MTConnectDevices>"
)
CHANNELS = {"Fovr", "Srpm", "Sload"}


def _record(seq: int, ts: str, name: str, native: str, received: str) -> dict:
    return {"sequence": seq, "timestamp": ts, "received_at": received, "name": name, "native_value": native}


def _synthetic(tmp_path: Path) -> Path:
    root = tmp_path / "data" / "sources" / "mtconnect_recorder"
    for sub in ("observations", "raw", "gaps", "probe"):
        (root / sub / "synth" / "7").mkdir(parents=True)
    (root / "probe" / "synth" / "7" / "probe-x.xml.gz").write_bytes(gzip.compress(PROBE.encode()))
    first = [
        _record(1, "2026-12-01T08:00:00Z", "Program", "00123456789", "2026-12-01T08:00:05Z"),
        _record(2, "2026-12-01T08:00:00.5Z", "Fovr", "100", "2026-12-01T08:00:05Z"),
        _record(3, "2026-12-01T08:00:01Z", "Program", "7E5", "2026-12-01T08:00:05Z"),
        _record(4, "2026-12-01T08:00:05Z", "Message", "XYZZY\u00c3\u0098", "2026-12-01T08:00:05Z"),
    ]
    lines = [json.dumps(r) for r in first]
    lines.append('{"sequence": 5, "timestamp": "2026-12-01T08:00:02Z", "received_at": "2026-12-01T08:00:05Z", '
                 '"name": "Load", "native_value": "NaN", "value": NaN}')
    (root / "observations" / "synth" / "7" / "a.ndjson").write_text("\n".join(lines) + "\n")
    second = [
        _record(10, "2026-12-01T08:10:00Z", "Program", "P1", "2026-12-01T09:00:00Z"),
        _record(11, "2026-12-01T08:10:01Z", "Srpm", "1200", "2026-12-01T09:00:00Z"),
        _record(12, "2026-12-01T08:10:02Z", "Fovr", "90", "2026-12-01T09:00:00Z"),
    ]
    (root / "observations" / "synth" / "7" / "b.ndjson").write_text("".join(json.dumps(r) + "\n" for r in second))
    for first_seq, last_seq, received in ((1, 5, "2026-12-01T08:00:05Z"), (10, 12, "2026-12-01T08:10:05Z")):
        (root / "raw" / "synth" / "7" / f"seq-{first_seq}.manifest.json").write_text(json.dumps(
            {"first_observation_sequence": first_seq, "last_observation_sequence": last_seq, "received_at": received}))
    (root / "gaps" / "synth" / "7" / "gap-6-9.json").write_text(json.dumps(
        {"missing_from": 6, "missing_to": 9, "missing_count": 4, "reason": "agent_buffer_overflow"}))
    return tmp_path / "data"


def _tree_digest(root: Path) -> dict[str, str]:
    return {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(root.rglob("*")) if p.is_file()}


def test_counts_each_defect_signature_without_values(tmp_path: Path) -> None:
    report = assess(_synthetic(tmp_path), CHANNELS)
    source = report["sources"]["synth"]
    data = source["instances"]["7"]
    assert report["schema"] == "fcp.remediation.data_integrity_assessment.v2"
    assert source["M3"]["affected_channels_or_reserved_names"] == ["Fovr", "reserved:timestamp"]
    assert (data["H5_timestamps_with_fraction"], data["H5_timestamps_without_fraction"]) == (1, 7)
    assert data["observations"] == 8 and data["ndjson_files"] == 2
    assert data["L1_records_timestamp_equals_received_at"] == 1
    assert data["M2_batches_with_rewritten_received_at"] == 1
    assert data["M1_values_with_mojibake_sequences"] == 1
    assert (data["M4_values_with_leading_zeros"], data["M4_values_in_exponent_form"], data["M4_non_finite_tokens"]) == (1, 1, 1)
    assert data["M4_lines_rejected_by_strict_json"] == 1
    assert data["gap_records_by_reason"] == {"agent_buffer_overflow": 1}
    assert data["missing_sequences"] == 4
    assert data["channel_reestablishment_after_gaps"]["Fovr"]["median_s"] == 2.0
    assert data["channel_not_seen_again_after_gap"] == {"Sload": 1}
    text = json.dumps(report)
    assert "123456789" not in text and "XYZZY" not in text and "7E5" not in text


def test_cli_writes_reports_prints_only_paths_and_leaves_the_data_untouched(tmp_path: Path, capsys) -> None:
    data = _synthetic(tmp_path)
    before = _tree_digest(data)
    assert main(["--data-dir", str(data), "--out", str(tmp_path / "out")]) == 0
    printed = capsys.readouterr().out.strip().splitlines()
    assert len(printed) == 2 and all(line.startswith("Wrote ") for line in printed)
    assert len(list((tmp_path / "out").glob("data-integrity-*.json"))) == 1
    assert _tree_digest(data) == before


def test_an_output_folder_inside_the_data_is_refused(tmp_path: Path) -> None:
    data = _synthetic(tmp_path)
    before = _tree_digest(data)
    with pytest.raises(SystemExit, match="outside"):
        main(["--data-dir", str(data), "--out", str(data / "sources" / "assessment")])
    assert _tree_digest(data) == before


def _random_layout(tmp_path: Path, seed: int) -> tuple[Path, list[dict], list[dict]]:
    """Day directories, gaps (adjacent, repeated, before and after all data) and random channels."""

    rng = random.Random(seed)
    root = tmp_path / f"data-{seed}" / "sources" / "mtconnect_recorder"
    obs = root / "observations" / "src" / "inst"
    gaps_dir = root / "gaps" / "src" / "inst"
    gaps_dir.mkdir(parents=True)
    names = ["Fovr", "Srpm", "Sload", "Xact", "Yact", "Program"]
    weights = [1, 4, 2, 20, 20, 1]
    t0 = datetime(2026, 3, 1, tzinfo=UTC)
    records: list[dict] = []
    gaps: list[dict] = [{"missing_from": 0, "missing_to": 0, "missing_count": 0, "reason": "start"}]
    sequence = 1
    for day in range(5):
        folder = obs / (t0 + timedelta(days=day)).date().isoformat()
        folder.mkdir(parents=True)
        for batch in range(rng.randint(3, 8)):
            rows = []
            for _ in range(rng.randint(1, 30)):
                if rng.random() < 0.03:
                    width = rng.randint(1, 50)
                    gaps.append({"missing_from": sequence, "missing_to": sequence + width - 1,
                                 "missing_count": width, "reason": rng.choice(["agent_buffer_overflow", "recorder_ingress_limit"])})
                    if rng.random() < 0.3:  # an adjacent gap with nothing observed in between
                        gaps.append({"missing_from": sequence + width, "missing_to": sequence + 2 * width,
                                     "missing_count": width + 1, "reason": "agent_buffer_overflow"})
                        width = 2 * width + 1
                    if rng.random() < 0.2:  # a repeated gap record for the same range
                        gaps.append(dict(gaps[-1]))
                    sequence += width
                stamp = (t0 + timedelta(days=day, seconds=sequence)).isoformat().replace("+00:00", "Z")
                record = {"sequence": sequence, "timestamp": stamp, "received_at": stamp,
                          "name": rng.choices(names, weights)[0], "native_value": "1"}
                rows.append(record)
                records.append(record)
                sequence += 1
            first, last = rows[0]["sequence"], rows[-1]["sequence"]
            (folder / f"seq-{first}-{last}-next-{last + 1}-{batch:064x}.ndjson").write_text(
                "".join(json.dumps(r) + "\n" for r in rows))
    gaps.append({"missing_from": sequence + 5, "missing_to": sequence + 9, "missing_count": 5, "reason": "tail"})
    for index, gap in enumerate(gaps):
        (gaps_dir / f"gap-{index:04d}.json").write_text(json.dumps(gap))
    return root.parent.parent, records, gaps


def _direct(records: list[dict], gaps: list[dict], channels: set[str]) -> tuple[dict, dict]:
    """The first assessment's algorithm: every gap scans every later observation."""

    by_sequence = {r["sequence"]: (datetime.fromisoformat(r["timestamp"].replace("Z", "+00:00")), r["name"]) for r in records}
    ordered = sorted(by_sequence)
    reestablish: dict[str, list[float]] = {c: [] for c in sorted(channels)}
    never_seen: Counter[str] = Counter()
    for gap in gaps:
        after = [s for s in ordered if s > int(gap.get("missing_to", 0))]
        if not after:
            continue
        start_time = by_sequence[after[0]][0]
        for channel in channels:
            hit = next((s for s in after if by_sequence[s][1] == channel), None)
            if hit is None:
                never_seen[channel] += 1
            else:
                reestablish[channel].append((by_sequence[hit][0] - start_time).total_seconds())
    return {c: assessment._summary(v) for c, v in reestablish.items()}, dict(never_seen)


@pytest.mark.parametrize("seed", range(6))
def test_gap_follow_up_matches_a_direct_scan(tmp_path: Path, seed: int) -> None:
    data, records, gaps = _random_layout(tmp_path, seed)
    channels = {"Fovr", "Srpm", "Sload", "Absent"}
    result = assess(data, channels)["sources"]["src"]["instances"]["inst"]
    expected_reestablishment, expected_never_seen = _direct(records, gaps, channels)
    assert result["channel_reestablishment_after_gaps"] == expected_reestablishment
    assert result["channel_not_seen_again_after_gap"] == expected_never_seen
    assert result["observations"] == len(records)
    assert result["missing_sequences"] == sum(g["missing_count"] for g in gaps)


def test_overlapping_batch_files_are_counted_once_per_extra_file(tmp_path: Path) -> None:
    day = tmp_path / "data" / "sources" / "mtconnect_recorder" / "observations" / "s" / "1" / "2026-03-01"
    day.mkdir(parents=True)
    for first, last, tag in ((1, 10, "a"), (1, 10, "b"), (5, 12, "c"), (20, 30, "d")):
        rows = [{"sequence": s, "timestamp": "2026-03-01T00:00:00Z", "received_at": "2026-03-01T00:00:01Z",
                 "name": "Srpm", "native_value": "1"} for s in range(first, last + 1)]
        (day / f"seq-{first}-{last}-next-{last + 1}-{tag * 64}.ndjson").write_text(
            "".join(json.dumps(r) + "\n" for r in rows))
    result = assess(tmp_path / "data", CHANNELS)["sources"]["s"]["instances"]["1"]
    assert result["batch_files_with_overlapping_sequences"] == 2


def _two_source_layout(tmp_path: Path) -> Path:
    data = tmp_path / "data"
    for source, instance in (("alpha", "1"), ("alpha", "2"), ("beta", "9")):
        layout, _, _gaps = _random_layout(tmp_path / f"{source}-{instance}", seed=len(source) + int(instance))
        src = layout / "sources" / "mtconnect_recorder"
        for sub in ("observations", "gaps"):
            target = data / "sources" / "mtconnect_recorder" / sub / source / instance
            target.parent.mkdir(parents=True, exist_ok=True)
            (src / sub / "src" / "inst").rename(target)
    return data


def _report(out: Path) -> dict:
    [path] = out.glob("data-integrity-*.json")
    return json.loads(path.read_text(encoding="utf-8"))


def test_an_interrupted_assessment_resumes_where_it_stopped(tmp_path: Path, monkeypatch) -> None:
    data = _two_source_layout(tmp_path)
    assert main(["--data-dir", str(data), "--out", str(tmp_path / "full")]) == 0
    original = assessment._scan_unit
    calls = {"n": 0}

    def failing(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 8:
            raise RuntimeError("simulated interruption")
        return original(*args, **kwargs)

    monkeypatch.setattr(assessment, "_scan_unit", failing)
    with pytest.raises(RuntimeError, match="simulated"):
        main(["--data-dir", str(data), "--out", str(tmp_path / "resumed")])
    checkpoint = json.loads((tmp_path / "resumed" / "checkpoint.json").read_text(encoding="utf-8"))
    assert checkpoint["current"] is not None or checkpoint["sources"]

    resumed_calls = {"n": 0}

    def counting(*args, **kwargs):
        resumed_calls["n"] += 1
        return original(*args, **kwargs)

    monkeypatch.setattr(assessment, "_scan_unit", counting)
    assert main(["--data-dir", str(data), "--out", str(tmp_path / "resumed"), "--resume"]) == 0
    assert _report(tmp_path / "resumed") == _report(tmp_path / "full")
    assert resumed_calls["n"] == 15 - 7  # three instances of five day directories; seven were finished


def test_resume_refuses_another_run_or_changed_gap_records(tmp_path: Path, monkeypatch) -> None:
    data = _two_source_layout(tmp_path)
    original = assessment._scan_unit
    calls = {"n": 0}

    def failing(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 2:
            raise RuntimeError("simulated interruption")
        return original(*args, **kwargs)

    monkeypatch.setattr(assessment, "_scan_unit", failing)
    with pytest.raises(RuntimeError):
        main(["--data-dir", str(data), "--out", str(tmp_path / "out")])
    monkeypatch.setattr(assessment, "_scan_unit", original)
    with pytest.raises(SystemExit, match="another run"):
        main(["--data-dir", str(data), "--out", str(tmp_path / "out"), "--resume", "--channels", "Fovr"])
    gap_dir = data / "sources" / "mtconnect_recorder" / "gaps" / "alpha" / "1"
    (gap_dir / "gap-9999.json").write_text(json.dumps({"missing_from": 3, "missing_to": 4, "missing_count": 2}))
    with pytest.raises(SystemExit, match="gap records changed"):
        main(["--data-dir", str(data), "--out", str(tmp_path / "out"), "--resume"])


def test_progress_reports_counts_and_remaining_time_only(tmp_path: Path) -> None:
    data = _two_source_layout(tmp_path)
    stream = io.StringIO()
    out = tmp_path / "out"
    out.mkdir()
    ticks = iter(range(1_000_000))
    Assessment(data, CHANNELS, out, stream=stream, every=0.0, clock=lambda: float(next(ticks))).run()
    progress = json.loads((out / "progress.json").read_text(encoding="utf-8"))
    assert progress["stage"] == "finished"
    assert progress["directories_done"] == progress["directories_total"] == 15
    assert progress["remaining_time"] == {"low_s": 0.0, "median_s": 0.0, "high_s": 0.0}
    lines = stream.getvalue().splitlines()
    assert lines and all(line.startswith("[assess] ") for line in lines)
    assert any("remaining" in line and "unknown" not in line for line in lines)
    assert "native_value" not in stream.getvalue() and "Program" not in json.dumps(progress)
