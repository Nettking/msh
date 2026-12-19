from __future__ import annotations

import gzip
import json
from pathlib import Path

from scripts.assess_recorder_data_integrity import assess, main

PROBE = (
    '<MTConnectDevices xmlns="urn:mtconnect.org:MTConnectDevices:2.0"><Devices><Device id="d" uuid="U1">'
    '<DataItem id="f1" name="Fovr"/><DataItem id="f2" name="Fovr"/><DataItem id="t" name="timestamp"/>'
    "</Device></Devices></MTConnectDevices>"
)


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


def test_counts_each_defect_signature_without_values(tmp_path: Path) -> None:
    report = assess(_synthetic(tmp_path), {"Fovr", "Srpm", "Sload"})
    source = report["sources"]["synth"]
    data = source["instances"]["7"]
    assert source["M3"]["affected_channels_or_reserved_names"] == ["Fovr", "reserved:timestamp"]
    assert data["H5_rows_dropped_by_first_row_inference"] == 1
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


def test_cli_writes_reports_and_prints_only_paths(tmp_path: Path, capsys) -> None:
    assert main(["--data-dir", str(_synthetic(tmp_path)), "--out", str(tmp_path / "out")]) == 0
    printed = capsys.readouterr().out.strip().splitlines()
    assert len(printed) == 2 and all(line.startswith("Wrote ") for line in printed)
    assert len(list((tmp_path / "out").glob("data-integrity-*.json"))) == 1
