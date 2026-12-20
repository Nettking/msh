"""Date discovery, cache index, and session-filtered data creation.

The runner treats source JSONL as immutable enough for a size/mtime cache during
index refresh, then materializes per-session filtered copies. Filtering prefers
record timestamps but retains a filename-date fallback for older telemetry dumps
that had no timestamp field.
"""

from __future__ import annotations

import hashlib
import io
import json
import logging
import os
import re
import shutil
from collections.abc import Iterable
from datetime import date, datetime
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parents[2]

from catalog.common.data_loading import iter_jsonl_files, iter_jsonl_records
from catalog.common.managed_temporary import (
    ManagedTemporaryFile,
    ManagedTemporaryRoot,
    scavenge_managed_temporary_root,
)
from catalog.common.time_utils import (
    date_from_filename,
    parse_iso_timestamp,
    parse_timestamp_to_date,
)
from catalog.runner.session_store import filter_signature, write_session_metadata

LOGGER = logging.getLogger(__name__)

# Versioned JSON cache used for date discovery and conservative file pruning.
DATA_INDEX_VERSION = 2
DATA_INDEX_FILE = ROOT_DIR / "results" / "runner" / "data_index.json"
FILTER_PROGRESS_FILE_INTERVAL = 25
FILTER_PROGRESS_RECORD_INTERVAL = 100_000
MAX_FILTERED_DATA_BYTES = 512 * 1024 * 1024
MAX_FILTERED_DATA_INODES = 4096
MAX_DATA_INDEX_BYTES = 16 * 1024 * 1024
_FILTER_TEMP_NAMESPACE = "analysis-filter-output"
_FILTER_TEMP_TRAVERSAL_LIMIT = MAX_FILTERED_DATA_INODES
_INDEX_TEMP_NAMESPACE = "runner-data-index"


def _fsync_directory(path: Path) -> None:
    if os.name == "nt":
        return
    descriptor = os.open(str(path), os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _reserve(requirements, *, resource_admission, admission_held):
    if admission_held:
        from contextlib import nullcontext

        return nullcontext()
    from catalog.capabilities.analysis.resource_admission import (
        reserve_analysis_requirements,
    )
    from catalog.federation.process_resource_admission import PROCESS_RESOURCE_ADMISSION

    return reserve_analysis_requirements(
        resource_admission or PROCESS_RESOURCE_ADMISSION,
        requirements,
    )


def source_date_signatures(
    data_dir: Path,
    *,
    resource_admission=None,
    admission_held: bool = False,
) -> dict[str, str]:
    """Return stable source identities grouped by represented telemetry date.

    The data index already owns the repository's conservative size/mtime freshness
    contract. Reuse that contract to invalidate filtered sessions when a newly
    published upload changes the source set for a date processed previously.
    """
    with _reserve(
        [(DATA_INDEX_FILE.parent, MAX_DATA_INDEX_BYTES, 4)],
        resource_admission=resource_admission,
        admission_held=admission_held,
    ):
        index_data, root_entries, _stats = _refresh_data_index_for_root(data_dir)
        _write_data_index(
            index_data,
            resource_admission=resource_admission,
            admission_held=True,
        )
    digests: dict[str, Any] = {}
    for relative_path, entry in sorted(root_entries.items()):
        identity = (
            f"{relative_path}\0{entry.get('file_size')}\0{entry.get('mtime_ns')}\n"
        ).encode()
        for represented_date in sorted(
            _deserialize_dates(entry.get("dates", []))
        ):
            key = represented_date.isoformat()
            digest = digests.setdefault(key, hashlib.sha256())
            digest.update(identity)
    return {key: digest.hexdigest() for key, digest in digests.items()}


def date_range_source_signature(
    signatures: dict[str, str], start_date: date, end_date: date
) -> str:
    """Combine per-day source identities for one session filter range."""
    digest = hashlib.sha256()
    for key in sorted(signatures):
        try:
            represented_date = date.fromisoformat(key)
        except ValueError:
            continue
        if start_date <= represented_date <= end_date:
            digest.update(key.encode("utf-8"))
            digest.update(b"\0")
            digest.update(signatures[key].encode("ascii"))
            digest.update(b"\n")
    return digest.hexdigest()


def discover_available_dates(
    data_dir: Path,
    *,
    resource_admission=None,
    admission_held: bool = False,
) -> list[date]:
    """Discover all source dates, reusing indexed metadata when size/mtime match.

    The returned dates drive bootstrap and catch-up scheduling, so this function
    is conservative: changed files are reparsed, unchanged files reuse cached
    timestamp-derived or filename-fallback dates.
    """
    with _reserve(
        [(DATA_INDEX_FILE.parent, MAX_DATA_INDEX_BYTES, 4)],
        resource_admission=resource_admission,
        admission_held=admission_held,
    ):
        return _discover_available_dates_unadmitted(
            data_dir,
            resource_admission=resource_admission,
        )


def _discover_available_dates_unadmitted(
    data_dir: Path,
    *,
    resource_admission=None,
) -> list[date]:
    print(f"[runner] Loaded data index from {DATA_INDEX_FILE}", flush=True)
    index_data, root_entries, stats = _refresh_data_index_for_root(data_dir)

    dates: set[date] = set()
    for entry in root_entries.values():
        dates.update(_deserialize_dates(entry.get("dates", [])))

    print(
        f"[runner] Found {stats['total_files']} JSONL files for date discovery",
        flush=True,
    )
    print(
        f"[runner] Date discovery reused {stats['reused_files']} cached files and reparsed {stats['reparsed_files']} files",
        flush=True,
    )
    print(f"[runner] Total indexed files: {len(root_entries)}", flush=True)
    print(f"[runner] Writing data index to {DATA_INDEX_FILE}", flush=True)
    _write_data_index(
        index_data,
        resource_admission=resource_admission,
        admission_held=True,
    )

    return sorted(dates)


def source_files_for_dates(
    data_dir: Path,
    dates: Iterable[date | str],
    *,
    resource_admission=None,
    admission_held: bool = False,
) -> tuple[Path, ...]:
    """Return the source JSONL files that represent the requested dates.

    The data index already knows which dates each file contains, so a caller that
    needs to pack one slice of the source data (for example to publish it as a
    job input artifact) can select exactly the relevant files instead of copying
    the whole data directory.
    """
    wanted: set[date] = set()
    for item in dates:
        wanted.add(item if isinstance(item, date) else date.fromisoformat(str(item)))
    with _reserve(
        [(DATA_INDEX_FILE.parent, MAX_DATA_INDEX_BYTES, 4)],
        resource_admission=resource_admission,
        admission_held=admission_held,
    ):
        index_data, root_entries, _stats = _refresh_data_index_for_root(data_dir)
        _write_data_index(
            index_data,
            resource_admission=resource_admission,
            admission_held=True,
        )
    selected: list[Path] = []
    for relative_path, entry in sorted(root_entries.items()):
        if not _deserialize_dates(entry.get("dates", [])) & wanted:
            continue
        candidate = data_dir / relative_path
        if candidate.is_file():
            selected.append(candidate)
    return tuple(selected)


def filter_data_by_date_range(
    source_data_dir: Path,
    destination_data_dir: Path,
    start_date: date,
    end_date: date,
    *,
    start_hour: int | None = None,
    end_hour: int | None = None,
    active_slice: date | str | None = None,
    remaining_slices: int | None = None,
    resource_admission=None,
    admission_held: bool = False,
) -> tuple[int, int]:
    """Filter JSONL records into a destination directory based on date or hour range.

    Timestamp-bearing records are validated against their own timestamp. For
    legacy files with no parseable timestamps at all, filename-date fallback is
    allowed for date ranges. Hour filtering never uses filename fallback because
    an hour cannot be inferred safely from the path.
    """
    with _reserve(
        [
            (destination_data_dir, MAX_FILTERED_DATA_BYTES, MAX_FILTERED_DATA_INODES),
            (DATA_INDEX_FILE.parent, MAX_DATA_INDEX_BYTES, 4),
        ],
        resource_admission=resource_admission,
        admission_held=admission_held,
    ):
        return _filter_data_by_date_range_unadmitted(
            source_data_dir,
            destination_data_dir,
            start_date,
            end_date,
            start_hour=start_hour,
            end_hour=end_hour,
            active_slice=active_slice,
            remaining_slices=remaining_slices,
            resource_admission=resource_admission,
        )


def _filter_data_by_date_range_unadmitted(
    source_data_dir: Path,
    destination_data_dir: Path,
    start_date: date,
    end_date: date,
    *,
    start_hour: int | None = None,
    end_hour: int | None = None,
    active_slice: date | str | None = None,
    remaining_slices: int | None = None,
    resource_admission=None,
) -> tuple[int, int]:
    destination_data_dir.mkdir(parents=True, exist_ok=True)
    temporary_root = ManagedTemporaryRoot(
        destination_data_dir / ".fcp-filter-tmp",
        namespace=_FILTER_TEMP_NAMESPACE,
    )
    scavenge_managed_temporary_root(
        temporary_root.root,
        namespace=_FILTER_TEMP_NAMESPACE,
        max_entries=_FILTER_TEMP_TRAVERSAL_LIMIT,
    )
    source_root = source_data_dir.resolve()
    use_hour_filter = (
        start_date == end_date and start_hour is not None and end_hour is not None
    )

    index_data, root_entries, _stats = _refresh_data_index_for_root(source_data_dir)
    _write_data_index(
        index_data,
        resource_admission=resource_admission,
        admission_held=True,
    )

    candidate_entries = _select_candidate_entries(root_entries, start_date, end_date)
    print(
        f"[runner] Filtering {len(root_entries)} indexed files for {start_date.isoformat()}..{end_date.isoformat()}",
        flush=True,
    )
    print(
        f"[runner] Index pruning selected {len(candidate_entries)} candidate files",
        flush=True,
    )

    matched_records = 0
    invalid_timestamp_records = 0
    written_files = 0
    opened_files = 0
    processed_files = 0
    progress = _FilterProgressReporter(
        total_indexed_files=len(root_entries),
        candidate_files=len(candidate_entries),
        active_slice=active_slice,
        remaining_slices=remaining_slices,
    )
    progress.report(
        phase="started",
        opened_files=opened_files,
        processed_files=processed_files,
        matched_files=written_files,
        matched_records=matched_records,
        force=True,
    )

    for relative_path, entry in candidate_entries:
        source_file = source_root / relative_path
        if not source_file.is_file():
            continue
        destination_file = destination_data_dir / relative_path
        destination_file.parent.mkdir(parents=True, exist_ok=True)

        file_matched = 0
        fallback_file_date = date_from_filename(source_file)
        file_in_fallback_window = (
            fallback_file_date is not None
            and start_date <= fallback_file_date <= end_date
        )

        # The index already made the whole-file fallback decision while scanning
        # the source once.  Reusing it here avoids both a second full-file pass and
        # the former ``list[dict]`` allocation, which grew to the size of a
        # multi-day input file.
        file_has_timestamp = bool(entry.get("has_timestamp_date"))
        opened_files += 1
        progress.report(
            phase="opening candidate",
            opened_files=opened_files,
            processed_files=processed_files,
            matched_files=written_files,
            matched_records=matched_records,
        )
        temporary: ManagedTemporaryFile | None = None
        text_handle: io.TextIOWrapper | None = None
        output_bytes = 0
        try:
            temporary = temporary_root.allocate(prefix="fcp-filter-", suffix=".partial")
            text_handle = io.TextIOWrapper(
                temporary.handle,
                encoding="utf-8",
                newline="",
            )

            def emit(record: dict[str, Any], handle=text_handle) -> None:
                nonlocal output_bytes
                encoded = (json.dumps(record, ensure_ascii=False) + "\n").encode(
                    "utf-8"
                )
                output_bytes += len(encoded)
                if output_bytes > MAX_FILTERED_DATA_BYTES:
                    raise ValueError("filtered session output exceeded its bounded envelope")
                handle.write(encoded.decode("utf-8"))

            records_processed = 0
            for record in iter_jsonl_records(source_file):
                records_processed += 1
                if use_hour_filter:
                    record_dt = _parse_timestamp_to_datetime(
                        str(record.get("timestamp", ""))
                    )
                    if record_dt is None:
                        invalid_timestamp_records += 1
                        continue
                    if record_dt.date() != start_date:
                        continue
                    if start_hour <= record_dt.hour <= end_hour:
                        emit(record)
                        matched_records += 1
                        file_matched += 1
                    continue

                record_date = parse_timestamp_to_date(str(record.get("timestamp", "")))
                if record_date is None:
                    if not file_has_timestamp and file_in_fallback_window:
                        emit(record)
                        matched_records += 1
                        file_matched += 1
                    else:
                        invalid_timestamp_records += 1
                    continue

                if start_date <= record_date <= end_date:
                    emit(record)
                    matched_records += 1
                    file_matched += 1

                if records_processed % FILTER_PROGRESS_RECORD_INTERVAL == 0:
                    progress.report(
                        phase="processing candidate",
                        opened_files=opened_files,
                        processed_files=processed_files,
                        matched_files=written_files,
                        matched_records=matched_records,
                        current_file=relative_path,
                        file_records=records_processed,
                        force=True,
                    )
            text_handle.flush()
            os.fsync(text_handle.buffer.fileno())
            text_handle.close()
            text_handle = None

            if file_matched > 0:
                temporary.prepare_for_replace()
                temporary.path.replace(destination_file)
                _fsync_directory(destination_file.parent)
                written_files += 1
        finally:
            if text_handle is not None and not text_handle.closed:
                text_handle.close()
            if temporary is not None:
                temporary.close()
        processed_files += 1

        progress.report(
            phase="processed candidate",
            opened_files=opened_files,
            processed_files=processed_files,
            matched_files=written_files,
            matched_records=matched_records,
            force=opened_files == len(candidate_entries),
        )

    progress.report(
        phase="complete",
        opened_files=opened_files,
        processed_files=processed_files,
        matched_files=written_files,
        matched_records=matched_records,
        force=True,
    )

    if invalid_timestamp_records:
        # H5: records left out because their timestamp is missing or unreadable are
        # counted; they are not part of any date window.
        LOGGER.warning(
            "left out %d record(s) without a valid timestamp while filtering %s to %s",
            invalid_timestamp_records,
            start_date,
            end_date,
        )
    return matched_records, written_files


def ensure_session_filtered_data(
    *,
    source_data_dir: Path,
    session_dir: Path,
    metadata: dict,
    active_slice: date | str | None = None,
    remaining_slices: int | None = None,
    resource_admission=None,
    admission_held: bool = False,
) -> tuple[int, int, str]:
    """Ensure the session-scoped filtered dataset exists for current metadata.

    This is the cache boundary between raw telemetry and session artifacts. If
    the filter signature and filtered output directory look valid, data is reused;
    otherwise the old filtered copy is removed and regenerated from source JSONL.
    """
    with _reserve(
        [
            (session_dir, MAX_FILTERED_DATA_BYTES + (2 * 1024 * 1024), MAX_FILTERED_DATA_INODES + 8),
            (DATA_INDEX_FILE.parent, MAX_DATA_INDEX_BYTES, 4),
        ],
        resource_admission=resource_admission,
        admission_held=admission_held,
    ):
        return _ensure_session_filtered_data_unadmitted(
            source_data_dir=source_data_dir,
            session_dir=session_dir,
            metadata=metadata,
            active_slice=active_slice,
            remaining_slices=remaining_slices,
            resource_admission=resource_admission,
        )


def _ensure_session_filtered_data_unadmitted(
    *,
    source_data_dir: Path,
    session_dir: Path,
    metadata: dict,
    active_slice: date | str | None = None,
    remaining_slices: int | None = None,
    resource_admission=None,
) -> tuple[int, int, str]:
    filtered_data_dir = session_dir / str(metadata["paths"]["filtered_data_dir"])
    filter_result = metadata.setdefault("filter_result", {})
    filter_config = metadata["filter"]
    filter_start_date = date.fromisoformat(str(filter_config["start_date"]))
    filter_end_date = date.fromisoformat(str(filter_config["end_date"]))
    source_signature = date_range_source_signature(
        source_date_signatures(
            source_data_dir,
            resource_admission=resource_admission,
            admission_held=True,
        ),
        filter_start_date,
        filter_end_date,
    )
    if _session_filter_cache_is_valid(
        session_dir, metadata, source_signature=source_signature
    ):
        return (
            int(filter_result["matched_records"]),
            int(filter_result["matched_files"]),
            "cached",
        )

    if filtered_data_dir.exists():
        shutil.rmtree(filtered_data_dir)

    matched_records, matched_files = filter_data_by_date_range(
        source_data_dir,
        filtered_data_dir,
        date.fromisoformat(str(filter_config["start_date"])),
        date.fromisoformat(str(filter_config["end_date"])),
        start_hour=(
            int(filter_config["start_hour"])
            if filter_config.get("start_hour") is not None
            else None
        ),
        end_hour=(
            int(filter_config["end_hour"])
            if filter_config.get("end_hour") is not None
            else None
        ),
        active_slice=active_slice,
        remaining_slices=remaining_slices,
        resource_admission=resource_admission,
        admission_held=True,
    )
    filter_result["matched_records"] = matched_records
    filter_result["matched_files"] = matched_files
    filter_result["source_signature"] = source_signature
    filter_result["filtered_data_path"] = metadata["paths"]["filtered_data_dir"]
    filter_result["generated_at"] = (
        datetime.utcnow().replace(microsecond=0).isoformat() + "Z"
    )
    write_session_metadata(
        session_dir,
        metadata,
        resource_admission=resource_admission,
        admission_held=True,
    )
    return matched_records, matched_files, "created"


class _FilterProgressReporter:
    """Emit operator-readable filtering progress without per-record log spam."""

    def __init__(
        self,
        *,
        total_indexed_files: int,
        candidate_files: int,
        active_slice: date | str | None,
        remaining_slices: int | None,
    ) -> None:
        self.total_indexed_files = total_indexed_files
        self.candidate_files = candidate_files
        self.active_slice = _format_progress_value(active_slice)
        self.remaining_slices = _format_progress_value(remaining_slices)
        self._last_file_progress_opened = -1

    def report(
        self,
        *,
        phase: str,
        opened_files: int,
        processed_files: int,
        matched_files: int,
        matched_records: int,
        current_file: str | None = None,
        file_records: int | None = None,
        force: bool = False,
    ) -> None:
        if not force and not self._should_report_file_progress(opened_files):
            return
        self._last_file_progress_opened = opened_files

        details = [
            f"phase={phase}",
            f"total_indexed_files={self.total_indexed_files}",
            f"candidate_files={self.candidate_files}",
            f"candidate_files_opened={opened_files}/{self.candidate_files}",
            f"candidate_files_processed={processed_files}/{self.candidate_files}",
            f"matched_files={matched_files}",
            f"matched_records={matched_records}",
            f"active_slice={self.active_slice}",
            f"remaining_slices={self.remaining_slices}",
        ]
        if current_file is not None:
            details.append(f"current_file={current_file}")
        if file_records is not None:
            details.append(f"file_records_processed={file_records}")

        print("[runner] Filter progress: " + ", ".join(details), flush=True)

    def _should_report_file_progress(self, opened_files: int) -> bool:
        if opened_files == self._last_file_progress_opened:
            return False
        return opened_files == 1 or opened_files % FILTER_PROGRESS_FILE_INTERVAL == 0


def _format_progress_value(value: object) -> str:
    if value is None:
        return "n/a"
    if isinstance(value, date):
        return value.isoformat()
    return str(value)


def _parse_timestamp_to_datetime(timestamp: str | None) -> datetime | None:
    """Parse a timestamp string into a datetime for hour-level filtering."""
    parsed = parse_iso_timestamp(timestamp, allow_z_suffix=True)
    if parsed is not None:
        return parsed

    value = str(timestamp).strip() if timestamp is not None else ""
    match = re.search(r"(\d{4}-\d{2}-\d{2})[T ](\d{2}):(\d{2}):(\d{2})", value)
    if not match:
        return None

    try:
        return datetime(
            year=int(match.group(1)[0:4]),
            month=int(match.group(1)[5:7]),
            day=int(match.group(1)[8:10]),
            hour=int(match.group(2)),
            minute=int(match.group(3)),
            second=int(match.group(4)),
        )
    except ValueError:
        return None


def _filtered_data_looks_usable(filtered_data_dir: Path, *, expect_files: bool) -> bool:
    """Perform a lightweight sanity check that cached filtered data is usable."""
    if not filtered_data_dir.exists() or not filtered_data_dir.is_dir():
        return False
    if not expect_files:
        return True
    return any(filtered_data_dir.rglob("*.jsonl"))


def _session_filter_cache_is_valid(
    session_dir: Path,
    metadata: dict,
    *,
    source_signature: str | None = None,
) -> bool:
    """Return whether filtered data can be reused for the current filter signature."""
    filtered_data_dir = session_dir / str(
        metadata.get("paths", {}).get("filtered_data_dir", "data")
    )
    filter_result = metadata.get("filter_result", {})
    if not filtered_data_dir.exists():
        return False
    if (
        filter_result.get("matched_records") is None
        or filter_result.get("matched_files") is None
    ):
        return False
    matched_files = int(filter_result.get("matched_files", 0))
    if not _filtered_data_looks_usable(
        filtered_data_dir, expect_files=matched_files > 0
    ):
        return False
    if (
        source_signature is not None
        and str(filter_result.get("source_signature") or "") != source_signature
    ):
        return False
    filter_payload = metadata.get("filter", {})
    expected_signature = filter_signature(
        {
            "start_date": filter_payload.get("start_date"),
            "end_date": filter_payload.get("end_date"),
            "start_hour": filter_payload.get("start_hour"),
            "end_hour": filter_payload.get("end_hour"),
        }
    )
    return str(metadata.get("session_config_signature", "")) == expected_signature


def _refresh_data_index_for_root(
    data_dir: Path,
) -> tuple[dict, dict[str, dict], dict[str, int]]:
    """Load, incrementally refresh, and return index entries for one data root."""
    data_root = data_dir.resolve()
    index_data = _load_data_index()
    cached_root_entries = _load_cached_root_entries(index_data, data_root)
    updated_root_entries: dict[str, dict] = {}
    reused_files = 0
    reparsed_files = 0

    jsonl_files = list(iter_jsonl_files(data_dir, recursive=True))
    print(
        f"[runner] Data index refresh: discovered {len(jsonl_files)} JSONL files under {data_root}",
        flush=True,
    )
    for file_index, file_path in enumerate(jsonl_files, start=1):
        relative_path = file_path.resolve().relative_to(data_root).as_posix()
        stat_result = file_path.stat()
        cache_entry = cached_root_entries.get(relative_path)

        if _cache_entry_matches_file(cache_entry, file_path, stat_result):
            updated_root_entries[relative_path] = dict(cache_entry)
            reused_files += 1
            _report_index_refresh_progress(
                file_index=file_index,
                total_files=len(jsonl_files),
                reused_files=reused_files,
                reparsed_files=reparsed_files,
            )
            continue

        updated_root_entries[relative_path] = _index_jsonl_file(
            file_path, data_root, stat_result
        )
        reparsed_files += 1
        _report_index_refresh_progress(
            file_index=file_index,
            total_files=len(jsonl_files),
            reused_files=reused_files,
            reparsed_files=reparsed_files,
        )

    _store_cached_root_entries(index_data, data_root, updated_root_entries)
    return (
        index_data,
        updated_root_entries,
        {
            "total_files": len(jsonl_files),
            "reused_files": reused_files,
            "reparsed_files": reparsed_files,
            "deleted_files": max(
                0, len(cached_root_entries) - len(updated_root_entries)
            ),
        },
    )


def _report_index_refresh_progress(
    *,
    file_index: int,
    total_files: int,
    reused_files: int,
    reparsed_files: int,
) -> None:
    if (
        file_index != 1
        and file_index % FILTER_PROGRESS_FILE_INTERVAL != 0
        and file_index != total_files
    ):
        return
    print(
        "[runner] Data index progress: "
        f"indexed_files={file_index}/{total_files}, "
        f"reused_files={reused_files}, "
        f"reparsed_files={reparsed_files}",
        flush=True,
    )


def _cache_entry_matches_file(
    cache_entry: object, file_path: Path, stat_result: Any
) -> bool:
    """Return whether an index entry is valid for the current file stat."""
    if not isinstance(cache_entry, dict):
        return False
    path_matches = cache_entry.get("file_path") in {
        str(file_path),
        file_path.as_posix(),
        file_path.resolve().as_posix(),
    }
    return (
        path_matches
        and cache_entry.get("file_size") == stat_result.st_size
        and cache_entry.get("mtime_ns") == stat_result.st_mtime_ns
    )


def _index_jsonl_file(
    file_path: Path, data_root: Path, stat_result: Any | None = None
) -> dict:
    """Parse one JSONL file into conservative filtering metadata."""
    stat_result = file_path.stat() if stat_result is None else stat_result
    relative_path = file_path.resolve().relative_to(data_root).as_posix()
    filename_date = date_from_filename(file_path)
    timestamp_dates: set[date] = set()
    min_dt: datetime | None = None
    max_dt: datetime | None = None
    record_count = 0
    machine_ids: set[str] = set()

    for record in iter_jsonl_records(file_path):
        record_count += 1
        for key in ("machine_id", "machine", "machineId"):
            machine_id = record.get(key)
            if machine_id not in (None, ""):
                machine_ids.add(str(machine_id))
                break

        record_dt = _parse_timestamp_to_datetime(str(record.get("timestamp", "")))
        if record_dt is not None:
            index_dt = _normalize_datetime_for_index(record_dt)
            min_dt = index_dt if min_dt is None or index_dt < min_dt else min_dt
            max_dt = index_dt if max_dt is None or index_dt > max_dt else max_dt
            timestamp_dates.add(record_dt.date())
            continue

        record_date = parse_timestamp_to_date(str(record.get("timestamp", "")))
        if record_date is not None:
            timestamp_dates.add(record_date)

    if timestamp_dates:
        dates = timestamp_dates
        date_source = "timestamp"
        has_timestamp_date = True
    elif filename_date is not None:
        dates = {filename_date}
        date_source = "filename_fallback"
        has_timestamp_date = False
    else:
        dates = set()
        date_source = "none"
        has_timestamp_date = False

    return {
        "file_path": file_path.resolve().as_posix(),
        "relative_path": relative_path,
        "file_size": stat_result.st_size,
        "size": stat_result.st_size,
        "modified_time": datetime.utcfromtimestamp(stat_result.st_mtime)
        .replace(microsecond=0)
        .isoformat()
        + "Z",
        "mtime": stat_result.st_mtime,
        "mtime_ns": stat_result.st_mtime_ns,
        "filename_date": (
            filename_date.isoformat() if filename_date is not None else None
        ),
        "min_timestamp": min_dt.isoformat() if min_dt is not None else None,
        "max_timestamp": max_dt.isoformat() if max_dt is not None else None,
        "record_count": record_count,
        "machine_ids": sorted(machine_ids),
        "dates": _serialize_dates(dates),
        "date_source": date_source,
        "has_timestamp_date": has_timestamp_date,
    }


def _normalize_datetime_for_index(value: datetime) -> datetime:
    """Return a timezone-naive datetime so mixed timestamp formats remain sortable."""
    return value.replace(tzinfo=None)


def _select_candidate_entries(
    root_entries: dict[str, dict], start_date: date, end_date: date
) -> list[tuple[str, dict]]:
    """Return files that may contain records in the requested date range."""
    candidates: list[tuple[str, dict]] = []
    for relative_path, entry in sorted(root_entries.items()):
        if _entry_can_be_pruned(entry, start_date, end_date):
            continue
        candidates.append((relative_path, entry))
    return candidates


def _entry_can_be_pruned(entry: dict, start_date: date, end_date: date) -> bool:
    """Conservatively decide whether indexed metadata excludes a file."""
    min_timestamp_date = _date_from_index_timestamp(entry.get("min_timestamp"))
    max_timestamp_date = _date_from_index_timestamp(entry.get("max_timestamp"))
    if min_timestamp_date is not None and max_timestamp_date is not None:
        return max_timestamp_date < start_date or min_timestamp_date > end_date

    filename_date = _date_from_index_value(entry.get("filename_date"))
    if filename_date is not None:
        return filename_date < start_date or filename_date > end_date

    # Unknown metadata must be opened to preserve compatibility/correctness.
    return False


def _date_from_index_timestamp(value: object) -> date | None:
    if not isinstance(value, str) or not value:
        return None
    parsed = _parse_timestamp_to_datetime(value)
    if parsed is not None:
        return parsed.date()
    return parse_timestamp_to_date(value)


def _date_from_index_value(value: object) -> date | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        return date.fromisoformat(value)
    except ValueError:
        return None


def _discover_dates_for_file(file_path: Path) -> tuple[set[date], str, bool]:
    """Discover dates represented by one JSONL file.

    Record timestamps win over filename dates. Filename fallback is retained for
    historical raw dumps where the file path encoded the date but records did not.
    """
    entry = _index_jsonl_file(file_path, file_path.parent)
    return (
        _deserialize_dates(entry.get("dates", [])),
        str(entry.get("date_source", "none")),
        bool(entry.get("has_timestamp_date", False)),
    )


def _serialize_dates(dates: set[date]) -> list[str]:
    """Convert a set of dates into sorted ISO strings for JSON cache storage."""
    return sorted(day.isoformat() for day in dates)


def _deserialize_dates(serialized_dates: object) -> set[date]:
    """Convert cached ISO date strings back into ``date`` objects."""
    parsed_dates: set[date] = set()
    if not isinstance(serialized_dates, list):
        return parsed_dates

    for value in serialized_dates:
        if not isinstance(value, str):
            continue
        try:
            parsed_dates.add(date.fromisoformat(value))
        except ValueError:
            continue

    return parsed_dates


def _load_data_index() -> dict:
    """Load the runner data index from disk."""
    if not DATA_INDEX_FILE.exists():
        return {"version": DATA_INDEX_VERSION, "roots": {}}

    try:
        parsed = json.loads(DATA_INDEX_FILE.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {"version": DATA_INDEX_VERSION, "roots": {}}

    if not isinstance(parsed, dict):
        return {"version": DATA_INDEX_VERSION, "roots": {}}
    if parsed.get("version") != DATA_INDEX_VERSION:
        return {"version": DATA_INDEX_VERSION, "roots": {}}
    if not isinstance(parsed.get("roots"), dict):
        return {"version": DATA_INDEX_VERSION, "roots": {}}

    return parsed


def _load_cached_root_entries(index_data: dict, data_root: Path) -> dict[str, dict]:
    """Extract cached file entries for one data root."""
    roots = index_data.get("roots")
    if not isinstance(roots, dict):
        return {}

    root_entry = roots.get(str(data_root))
    if not isinstance(root_entry, dict):
        return {}

    files = root_entry.get("files")
    if not isinstance(files, dict):
        return {}

    return {
        key: value
        for key, value in files.items()
        if isinstance(key, str) and isinstance(value, dict)
    }


def _store_cached_root_entries(
    index_data: dict, data_root: Path, file_entries: dict[str, dict]
) -> None:
    """Store updated cached file entries for one data root."""
    roots = index_data.setdefault("roots", {})
    if not isinstance(roots, dict):
        index_data["roots"] = {}
        roots = index_data["roots"]

    roots[str(data_root)] = {"files": file_entries}


def _write_data_index(
    index_data: dict,
    *,
    resource_admission=None,
    admission_held: bool = False,
) -> None:
    """Write the runner data index atomically under shared admission."""

    if not admission_held:
        with _reserve(
            [(DATA_INDEX_FILE.parent, MAX_DATA_INDEX_BYTES, 4)],
            resource_admission=resource_admission,
            admission_held=False,
        ):
            return _write_data_index(
                index_data,
                resource_admission=resource_admission,
                admission_held=True,
            )

    DATA_INDEX_FILE.parent.mkdir(parents=True, exist_ok=True)
    temporary_root = ManagedTemporaryRoot(
        DATA_INDEX_FILE.parent / ".fcp-runner-index-tmp",
        namespace=_INDEX_TEMP_NAMESPACE,
    )
    scavenge_managed_temporary_root(
        temporary_root.root,
        namespace=_INDEX_TEMP_NAMESPACE,
        max_entries=32,
    )
    temporary: ManagedTemporaryFile | None = None
    try:
        temporary = temporary_root.allocate(prefix="fcp-data-index-", suffix=".partial")
        payload = (
            json.dumps(index_data, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
        ).encode("utf-8")
        if len(payload) > MAX_DATA_INDEX_BYTES:
            raise ValueError("runner data index exceeded its bounded envelope")
        temporary.write(payload)
        temporary.flush()
        os.fsync(temporary.fileno())
        temporary.prepare_for_replace()
        temporary.path.replace(DATA_INDEX_FILE)
        _fsync_directory(DATA_INDEX_FILE.parent)
    finally:
        if temporary is not None:
            temporary.close()
