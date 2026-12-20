from __future__ import annotations

import json
import logging
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from catalog.common.state_inference import (
    extract_intervention_candidates,
    infer_states_for_machine,
)
from catalog.common.telemetry_cache import (
    CacheStatus,
    TelemetryCache,
    cached_cache_status,
)
from catalog.common.timestamps import coerce_timestamp_column

from .catalog_service import ArtifactCatalog

DEFAULT_MACHINES: tuple[str, ...] = ()
TIMESTAMP_FIELDS = ("timestamp", "source_timestamp")
LIVE_COLUMNS = (
    "execution",
    "mode",
    "program",
    "Tool_number",
    "Tool_group",
    "Srpm",
    "Sload",
    "Sovr",
    "Fovr",
    "Frapidovr",
    "Xabs",
    "Yabs",
    "Zabs",
)
NUMERIC_HINT_COLUMNS = ("Srpm", "Sload", "Sovr", "Fovr", "Frapidovr", "Xabs", "Yabs", "Zabs")
LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class LiveSnapshot:
    generated_at_iso: str
    stale_after_seconds: int
    context_note: str
    machines: list[dict[str, Any]]
    candidate_events: list[dict[str, Any]]


@dataclass
class _CacheEntry:
    value: LiveSnapshot
    built_at_mono: float
    signature: tuple[Any, ...]


class LiveTelemetryService:
    def __init__(
        self,
        *,
        refresh_ttl_seconds: float = 2.0,
        stale_after_seconds: int = 15,
        rows_per_machine: int = 300,
        max_recent_artifacts: int = 12,
    ) -> None:
        self.refresh_ttl_seconds = float(refresh_ttl_seconds)
        self.stale_after_seconds = int(stale_after_seconds)
        self.rows_per_machine = int(rows_per_machine)
        self.max_recent_artifacts = int(max_recent_artifacts)
        self._lock = threading.Lock()
        self._cache: _CacheEntry | None = None

    def snapshot(self, catalog: ArtifactCatalog) -> LiveSnapshot:
        scan = catalog.cached_snapshot() if hasattr(catalog, "cached_snapshot") else catalog.ensure_scanned()
        source_artifacts = [
            item
            for item in scan.artifacts
            if item.get("category") == "source_data"
            and item.get("status") == "ready"
            and str(item.get("path", "")).lower().endswith(".jsonl")
        ]
        data_dir = _data_dir_from_source_artifacts(source_artifacts)
        status = cached_cache_status(data_dir)
        signature = (
            float(scan.scanned_at_epoch),
            tuple((item.get("path"), item.get("signature")) for item in source_artifacts),
            status.exists,
            status.fresh,
            status.latest_cache_mtime,
            status.manifest_row_count,
            self.stale_after_seconds,
            self.rows_per_machine,
            self.max_recent_artifacts,
        )
        now_mono = time.monotonic()
        with self._lock:
            cached = self._cache
            if cached and cached.signature == signature and (now_mono - cached.built_at_mono) <= self.refresh_ttl_seconds:
                return cached.value

        rebuilt = self._build_snapshot(source_artifacts, data_dir=data_dir, status=status)
        with self._lock:
            self._cache = _CacheEntry(value=rebuilt, built_at_mono=time.monotonic(), signature=signature)
        return rebuilt

    def _build_snapshot(self, source_artifacts: list[dict[str, Any]], *, data_dir: Path, status: CacheStatus) -> LiveSnapshot:
        now = datetime.now(timezone.utc)
        recent_rows_by_machine = _recent_rows_by_machine_from_cache(data_dir, status=status, rows_per_machine=self.rows_per_machine)
        if recent_rows_by_machine is None:
            LOGGER.info("live telemetry using JSONL fallback source=jsonl_tail")
            recent_rows_by_machine = _recent_rows_by_machine(
                source_artifacts,
                rows_per_machine=self.rows_per_machine,
                max_recent_artifacts=self.max_recent_artifacts,
            )
        else:
            LOGGER.info("live telemetry using DuckDB/Parquet cache source=telemetry_cache data_dir=%s", data_dir)

        known_machines = sorted(set(DEFAULT_MACHINES) | set(_path_machine_hints(source_artifacts)) | set(recent_rows_by_machine.keys()))
        machine_cards: list[dict[str, Any]] = []
        candidate_events: list[dict[str, Any]] = []

        for machine_name in known_machines:
            rows = recent_rows_by_machine.get(machine_name, [])
            if not rows:
                machine_cards.append(
                    {
                        "machine": machine_name,
                        "freshness": "no data",
                        "last_seen_iso": "-",
                        "last_seen_clock": "-",
                        "age_seconds": None,
                        "inferred_state": "unknown",
                        "values": {"machine": machine_name, **{col: "-" for col in LIVE_COLUMNS}},
                    }
                )
                continue

            prepared = _prepare_machine_frame(rows, machine_name=machine_name)
            latest_row = prepared.iloc[-1]
            timestamp = latest_row.get("timestamp")
            age_seconds = None if pd.isna(timestamp) else max((now - timestamp.to_pydatetime()).total_seconds(), 0.0)
            freshness = "fresh"
            if age_seconds is None or age_seconds > self.stale_after_seconds:
                freshness = "stale"

            inferred = infer_states_for_machine(prepared)
            inferred_latest = inferred.iloc[-1] if not inferred.empty else latest_row
            inferred_state = _normalized_live_state(inferred_latest)

            values = {"machine": machine_name}
            for col in LIVE_COLUMNS:
                values[col] = _safe_value(latest_row.get(col))

            machine_cards.append(
                {
                    "machine": machine_name,
                    "freshness": freshness,
                    "last_seen_iso": timestamp.isoformat() if pd.notna(timestamp) else "-",
                    "last_seen_clock": timestamp.strftime("%H:%M:%S") if pd.notna(timestamp) else "-",
                    "age_seconds": None if age_seconds is None else int(age_seconds),
                    "inferred_state": inferred_state,
                    "values": values,
                }
            )

            candidates = extract_intervention_candidates(inferred)
            if not candidates.empty:
                for _, event_row in candidates.tail(8).iterrows():
                    candidate_events.append(
                        {
                            "timestamp": event_row.get("timestamp"),
                            "machine": machine_name,
                            "event_score": int(event_row.get("event_score") or 0),
                            "fired_rules": _safe_value(event_row.get("fired_rules")),
                            "execution": _safe_value(event_row.get("execution")),
                            "mode": _safe_value(event_row.get("mode")),
                            "program": _safe_value(event_row.get("program")),
                            "Srpm": _safe_value(event_row.get("Srpm")),
                            "Sload": _safe_value(event_row.get("Sload")),
                            "Sovr": _safe_value(event_row.get("Sovr")),
                            "Fovr": _safe_value(event_row.get("Fovr")),
                        }
                    )

        candidate_events = sorted(
            candidate_events,
            key=lambda item: item.get("timestamp") if isinstance(item.get("timestamp"), pd.Timestamp) else pd.Timestamp.min,
            reverse=True,
        )[:40]
        for item in candidate_events:
            ts = item.get("timestamp")
            item["timestamp"] = ts.isoformat() if isinstance(ts, pd.Timestamp) else "-"

        return LiveSnapshot(
            generated_at_iso=now.isoformat(),
            stale_after_seconds=self.stale_after_seconds,
            context_note=(
                "Latest recorded telemetry and live inference from recent recorded-stream tails. "
                "This reflects recorder freshness, not a direct machine connection check."
            ),
            machines=machine_cards,
            candidate_events=candidate_events,
        )


def _normalized_live_state(row: pd.Series) -> str:
    raw_state = str(row.get("state") or "").strip().lower()
    execution = str(row.get("execution") or "").strip().upper()

    if raw_state == "intervention_candidate":
        return "intervention_candidate"
    if raw_state == "active":
        return "running/active"
    if "STOP" in execution:
        return "stopped"
    if raw_state in {"dense_idle", "idle"}:
        return "idle"
    return "unknown"


def _prepare_machine_frame(rows: list[dict[str, Any]], *, machine_name: str) -> pd.DataFrame:
    frame = pd.DataFrame(rows)
    if "timestamp" not in frame.columns and "source_timestamp" in frame.columns:
        frame["timestamp"] = frame["source_timestamp"]
    frame = coerce_timestamp_column(frame, "timestamp", context=f"live view {machine_name}").sort_values("timestamp")

    for col in NUMERIC_HINT_COLUMNS:
        if col in frame.columns:
            frame[col] = pd.to_numeric(frame[col], errors="coerce")

    for col in ("execution", "mode", "program"):
        if col not in frame.columns:
            frame[col] = ""
        frame[col] = frame[col].astype("string").fillna("").astype(str)

    frame["machine_id"] = machine_name
    frame["date"] = frame["timestamp"].dt.strftime("%Y-%m-%d")
    return frame


def _path_machine_hints(source_artifacts: list[dict[str, Any]]) -> set[str]:
    hints: set[str] = set()
    for artifact in source_artifacts:
        path = Path(str(artifact.get("path") or ""))
        hint = _machine_from_path(path)
        if hint:
            hints.add(hint)
    return {item for item in hints if item}


def _data_dir_from_source_artifacts(source_artifacts: list[dict[str, Any]]) -> Path:
    for artifact in source_artifacts:
        path = Path(str(artifact.get("path") or ""))
        parts = path.parts
        for idx in range(len(parts) - 1, -1, -1):
            if parts[idx].lower() == "data":
                return Path(*parts[: idx + 1])
    return Path("data")


def _recent_rows_by_machine_from_cache(data_dir: Path, *, status: CacheStatus, rows_per_machine: int) -> dict[str, list[dict[str, Any]]] | None:
    if not status.exists or not status.fresh:
        LOGGER.info(
            "live telemetry cache unavailable; using JSONL fallback exists=%s fresh=%s data_dir=%s",
            status.exists,
            status.fresh,
            data_dir,
        )
        return None
    try:
        rows = TelemetryCache(status.cache_path).recent_samples_per_machine(rows_per_machine=rows_per_machine)
    except Exception as exc:  # noqa: BLE001
        LOGGER.warning("live telemetry cache query failed; using JSONL fallback data_dir=%s error=%s", data_dir, exc)
        return None
    by_machine: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        machine_name = str(row.get("machine_id") or row.get("machine") or "").strip()
        if not machine_name:
            continue
        by_machine.setdefault(machine_name, []).append(row)
    return by_machine


def _recent_rows_by_machine(
    source_artifacts: list[dict[str, Any]],
    *,
    rows_per_machine: int,
    max_recent_artifacts: int,
) -> dict[str, list[dict[str, Any]]]:
    by_machine: dict[str, list[dict[str, Any]]] = {}
    sorted_artifacts = sorted(
        source_artifacts,
        key=lambda item: (str(item.get("modified_at") or ""), str(item.get("path") or "")),
        reverse=True,
    )
    # Apply the bound per source rather than globally. A busy recorder can
    # otherwise occupy every one of the newest slots and hide quieter machines
    # from the Federation view indefinitely.
    selected_artifacts: list[dict[str, Any]] = []
    selected_per_source: dict[str, int] = {}
    total_limit = max(max_recent_artifacts, max_recent_artifacts * 64)
    for artifact in sorted_artifacts:
        path = Path(str(artifact.get("path") or ""))
        source_key = _artifact_source_key(path)
        used = selected_per_source.get(source_key, 0)
        if used >= max_recent_artifacts:
            continue
        selected_artifacts.append(artifact)
        selected_per_source[source_key] = used + 1
        if len(selected_artifacts) >= total_limit:
            break

    for artifact in selected_artifacts:
        path = Path(str(artifact.get("path") or ""))
        if not path.exists():
            continue
        for record in _tail_jsonl_records(path, max_records=1200):
            machine_name = str(record.get("machine") or record.get("machine_id") or "").strip()
            if not machine_name:
                machine_name = _machine_from_path(path)
            if not machine_name:
                continue
            bucket = by_machine.setdefault(machine_name, [])
            if len(bucket) >= rows_per_machine:
                continue
            bucket.append(record)
    return {machine: list(reversed(rows)) for machine, rows in by_machine.items()}


def _machine_from_path(path: Path) -> str:
    lowered = tuple(part.lower() for part in path.parts)
    recorder_prefix = ("sources", "mtconnect_recorder", "jsonl")
    for index in range(len(lowered) - len(recorder_prefix) + 1):
        if lowered[index : index + 3] == recorder_prefix:
            source_index = index + 3
            if source_index < len(path.parts):
                return path.parts[source_index]
    for index, part in enumerate(lowered[:-2]):
        if part == "data":
            candidate = path.parts[index + 1]
            if candidate.lower() not in {"federation", "sources"}:
                return candidate
    return ""


def _artifact_source_key(path: Path) -> str:
    hint = _machine_from_path(path)
    if hint:
        return f"machine:{hint.casefold()}"
    lowered = tuple(part.lower() for part in path.parts)
    for index in range(len(lowered) - 2):
        if lowered[index : index + 3] == (
            "federation",
            "shared",
            "telemetry",
        ):
            # Mirror files are immutable, locally generated projections with one
            # dataset per hashed filename. Treat each as a fairness bucket
            # without exposing the remote dataset identity in a path.
            return f"federated:{path.stem.casefold()}"
    return f"directory:{path.parent.as_posix().casefold()}"


def _tail_jsonl_records(path: Path, *, max_records: int) -> list[dict[str, Any]]:
    if max_records <= 0:
        return []
    records: list[dict[str, Any]] = []
    with path.open("rb") as handle:
        handle.seek(0, 2)
        position = handle.tell()
        buffer = b""
        while position > 0 and len(records) < max_records:
            read_size = min(16 * 1024, position)
            position -= read_size
            handle.seek(position)
            chunk = handle.read(read_size)
            buffer = chunk + buffer
            lines = buffer.split(b"\n")
            buffer = lines[0]
            for raw in reversed(lines[1:]):
                raw = raw.strip()
                if not raw:
                    continue
                try:
                    parsed = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                if isinstance(parsed, dict):
                    records.append(parsed)
                    if len(records) >= max_records:
                        break
        if buffer.strip() and len(records) < max_records:
            try:
                parsed = json.loads(buffer)
            except json.JSONDecodeError:
                parsed = None
            if isinstance(parsed, dict):
                records.append(parsed)
    return records


def _safe_value(value: Any) -> Any:
    if value is None:
        return "-"
    if isinstance(value, str) and not value.strip():
        return "-"
    if isinstance(value, str) and value.strip().upper() == "UNAVAILABLE":
        return "-"
    if pd.isna(value):
        return "-"
    return value


_LIVE_TELEMETRY_SERVICE: LiveTelemetryService | None = None


def get_live_telemetry_service() -> LiveTelemetryService:
    global _LIVE_TELEMETRY_SERVICE
    if _LIVE_TELEMETRY_SERVICE is None:
        _LIVE_TELEMETRY_SERVICE = LiveTelemetryService()
    return _LIVE_TELEMETRY_SERVICE
