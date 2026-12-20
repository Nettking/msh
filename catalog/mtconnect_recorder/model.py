"""Shared models and durable helper functions for the MTConnect recorder."""
from __future__ import annotations

import json
import math
import os
import re
import shutil
import threading
import time
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit
from xml.etree import ElementTree as ET

DEFAULT_SOURCES: dict[str, str] = {}


class MtconnectProtocolError(RuntimeError):
    """Raised when an MTConnect Agent returns an invalid or error document."""


class RecorderIngressLimitError(MtconnectProtocolError):
    """A response exceeds one of the recorder's finite ingress limits (H1).

    The limits themselves stay fixed. The capture loop reacts by requesting fewer
    sequences, and records a sequence that exceeds the limits on its own as an
    explicit, attributed loss instead of retrying the same request forever.
    """

    #: Size limits a single large observation can exceed; the capture loop adapts.
    SIZE_KINDS = frozenset({"bytes", "elements", "depth", "attributes", "text"})

    def __init__(self, message: str, *, kind: str = "unspecified") -> None:
        super().__init__(message)
        #: ``bytes``, ``elements``, ``depth``, ``attributes``, ``text``,
        #: ``observations`` or ``sequence_span``. Exceeding the last two means the
        #: Agent returned more sequences than requested -- a protocol violation.
        self.kind = kind


@dataclass(frozen=True)
class StreamHeader:
    instance_id: int
    first_sequence: int
    last_sequence: int
    next_sequence: int
    creation_time: str | None = None
    sender: str | None = None
    buffer_size: int | None = None


@dataclass(frozen=True)
class ProbeModel:
    sha256: str
    devices: dict[str, dict[str, Any]]
    data_items: dict[str, dict[str, Any]]


@dataclass(frozen=True)
class ParsedBatch:
    header: StreamHeader
    observations: list[dict[str, Any]]
    first_observation_sequence: int | None
    last_observation_sequence: int | None


@dataclass
class SourceCheckpoint:
    source_name: str
    base_url: str
    machine_id: str
    agent_instance_id: int
    next_sequence: int
    probe_sha256: str
    storage_aliases: list[str] = field(default_factory=list)
    last_raw_file: str | None = None
    last_observation_file: str | None = None
    last_normalized_file: str | None = None
    latest_values: dict[str, dict[str, Any]] = field(default_factory=dict)
    updated_at: str = field(default_factory=lambda: _utc_now())

    @classmethod
    def from_dict(cls, source_name: str, payload: Mapping[str, Any]) -> SourceCheckpoint:
        aliases = payload.get("storage_aliases")
        storage_aliases = (
            [
                alias.strip()
                for alias in aliases
                if isinstance(alias, str)
                and alias.strip()
                and alias.strip() != source_name
            ]
            if isinstance(aliases, list)
            else []
        )
        return cls(
            source_name=source_name,
            base_url=str(payload.get("base_url") or ""),
            machine_id=str(payload.get("machine_id") or source_name),
            agent_instance_id=int(payload["agent_instance_id"]),
            next_sequence=int(payload["next_sequence"]),
            probe_sha256=str(payload.get("probe_sha256") or ""),
            storage_aliases=list(dict.fromkeys(storage_aliases)),
            last_raw_file=(str(payload["last_raw_file"]) if payload.get("last_raw_file") else None),
            last_observation_file=(
                str(payload["last_observation_file"])
                if payload.get("last_observation_file")
                else None
            ),
            last_normalized_file=(
                str(payload["last_normalized_file"])
                if payload.get("last_normalized_file")
                else None
            ),
            latest_values={
                str(machine): dict(values)
                for machine, values in (payload.get("latest_values") or {}).items()
                if isinstance(values, Mapping)
            },
            updated_at=str(payload.get("updated_at") or _utc_now()),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "base_url": self.base_url,
            "machine_id": self.machine_id,
            "agent_instance_id": self.agent_instance_id,
            "next_sequence": self.next_sequence,
            "probe_sha256": self.probe_sha256,
            "storage_aliases": self.storage_aliases,
            "last_raw_file": self.last_raw_file,
            "last_observation_file": self.last_observation_file,
            "last_normalized_file": self.last_normalized_file,
            "latest_values": self.latest_values,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class RawBatchRef:
    raw_path: Path
    manifest_path: Path
    raw_sha256: str
    requested_from: int
    first_sequence: int
    last_sequence: int
    next_sequence: int
    observation_count: int
    #: Schema declared by the manifest this reference was read from. Batches
    #: written by this installation always carry the current schema; a capture
    #: recorded before the product rename carries a supported legacy name. The
    #: value is retained so a consumer can report which historical form it read
    #: without reopening the manifest.
    manifest_schema: str = "fcp.mtconnect.raw_batch_manifest.v1"
    #: ``received_at`` recorded in the manifest, when the recorder captured it.
    #: Used as the deterministic fallback for observations whose XML carries no
    #: timestamp; never substituted with a wall-clock read at projection time.
    received_at: str | None = None
    #: ``source_name`` exactly as the recorder wrote it. The directory this
    #: batch lives in is ``_slug(source_name)``, which is lossy: a name
    #: containing characters the slug rewrites cannot be recovered from the
    #: path. Keeping the recorded name means a consumer that discovered this
    #: batch by walking directories still reports the original identity.
    #:
    #: Required in every supported manifest, so ``scan_raw_batches`` never
    #: produces a reference without it — a manifest missing or blanking the
    #: field is reported as malformed instead. The ``None`` default exists only
    #: so the dataclass signature stays compatible for direct construction.
    source_name: str | None = None


@dataclass(frozen=True)
class RawBatchIssue:
    """One manifest that could not become a :class:`RawBatchRef`.

    ``reason`` separates the two failures that must never be conflated: a
    manifest that parses but declares a schema this build does not support, and
    a manifest that is missing, unreadable, or structurally invalid.
    """

    manifest_path: Path
    reason: str
    detail: str
    schema: str | None = None


#: A manifest whose JSON parses and whose ``schema`` is a string this build does
#: not implement. The batch is intact as far as the reader can tell; the reader
#: simply does not know the format.
RAW_BATCH_ISSUE_UNSUPPORTED_SCHEMA = "unsupported-manifest-schema"

#: A manifest that could not be read, is not JSON, is not an object, or is
#: missing or invalid in a field the supported schema requires. This is corruption
#: or truncation, not a version difference.
RAW_BATCH_ISSUE_MALFORMED = "malformed-manifest"

#: A supported, structurally valid manifest whose compressed payload is absent.
RAW_BATCH_ISSUE_RAW_MISSING = "raw-payload-missing"


@dataclass(frozen=True)
class RawBatchScan:
    """Everything one raw-batch directory scan found, including what it skipped.

    ``iter_raw_batches`` returns only ``refs``. Callers that must not silently
    lose data — the canonical projection in particular — read ``issues`` so a
    skipped batch is reported rather than disappearing.
    """

    refs: tuple[RawBatchRef, ...]
    issues: tuple[RawBatchIssue, ...] = ()


@dataclass(frozen=True)
class StoredBatch:
    raw_path: Path
    observation_path: Path
    normalized_path: Path
    raw_sha256: str
    observation_count: int
    latest_values: dict[str, dict[str, Any]]


@dataclass(frozen=True)
class SequencePlan:
    requested_from: int
    gap_from: int | None = None
    gap_to: int | None = None
    reason: str | None = None


# ---------------------------------------------------------------------------
# Environment and filesystem helpers
# ---------------------------------------------------------------------------


def _bool_from_env(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _float_from_env(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def _int_from_env(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _read_json(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    return payload if isinstance(payload, dict) else {}


class RecorderStateUnavailableError(MtconnectProtocolError):
    """The recorder checkpoint exists but cannot be read (M2).

    Starting without it would trigger a full archive replay, so the caller must
    fail and retry instead of treating the file as absent.
    """


def read_state_file(
    path: Path,
    *,
    attempts: int = 4,
    delay_seconds: float = 0.25,
) -> tuple[str, dict[str, Any]]:
    """Read a JSON state file and say why it is empty (M2).

    Returns ``("ok", payload)``, ``("missing", {})`` or ``("corrupt", {})``. A file
    that exists but cannot be read -- for example while antivirus or backup
    software holds a lock on Windows -- is retried with exponential backoff and
    then raises :class:`RecorderStateUnavailableError`.
    """
    last_error: OSError | None = None
    for attempt in range(max(1, attempts)):
        try:
            text = path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return "missing", {}
        except OSError as exc:
            last_error = exc
            if attempt + 1 < attempts:
                time.sleep(delay_seconds * (2**attempt))
            continue
        try:
            payload = json.loads(text)
        except json.JSONDecodeError:
            return "corrupt", {}
        return ("ok", payload) if isinstance(payload, dict) else ("corrupt", {})
    raise RecorderStateUnavailableError(f"Recorder state {path} could not be read: {last_error}")


def preserve_corrupt_state(path: Path) -> Path | None:
    """Copy an unreadable-as-JSON state file aside before anything overwrites it."""
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    target = path.with_name(f"{path.name}.corrupt-{stamp}")
    try:
        shutil.copy2(path, target)
    except OSError:
        return None
    return target


def _fsync_directory(path: Path) -> None:
    """Best-effort directory fsync; unavailable on some platforms."""

    try:
        descriptor = os.open(str(path), os.O_RDONLY)
    except (AttributeError, OSError):
        return
    try:
        os.fsync(descriptor)
    except OSError:
        pass
    finally:
        os.close(descriptor)


def _write_bytes_atomic(path: Path, payload: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    try:
        with temporary.open("wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        _fsync_directory(path.parent)
    finally:
        if temporary.exists():
            temporary.unlink(missing_ok=True)


def _write_text_atomic(path: Path, payload: str) -> None:
    _write_bytes_atomic(path, payload.encode("utf-8"))


def _write_json_atomic(path: Path, payload: Mapping[str, Any]) -> None:
    _write_text_atomic(
        path,
        json.dumps(json_safe(payload), ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False)
        + "\n",
    )


def _slug(value: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "-", value.strip()).strip("-._")
    return cleaned or "unknown"


def _validate_source_storage_names(sources: Mapping[str, str]) -> None:
    """Reject source names that would share a recorder directory on Windows."""

    names_by_directory: dict[str, str] = {}
    for source_name in sources:
        directory_key = _slug(source_name).casefold()
        existing_name = names_by_directory.get(directory_key)
        if existing_name is not None and existing_name != source_name:
            raise ValueError(
                "Recorder source names map to the same storage directory: "
                f"{existing_name!r} and {source_name!r}. "
                "Use distinct MTConnect UUIDs or serial numbers."
            )
        names_by_directory[directory_key] = source_name


def _local_name(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _find_first(root: ET.Element, local_name: str) -> ET.Element | None:
    return next((element for element in root.iter() if _local_name(element.tag) == local_name), None)


_DECIMAL = re.compile(r"[+-]?(?:(?:0|[1-9][0-9]*)(?:\.[0-9]*)?|\.[0-9]+)")
_EXPONENT = re.compile(r"[+-]?(?:(?:0|[1-9][0-9]*)(?:\.[0-9]*)?|\.[0-9]+)[eE][+-]?[0-9]+")
_PADDED_DECIMAL = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)")
_PADDED_EXPONENT = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)[eE][+-]?[0-9]+")
_NON_FINITE = frozenset(
    {"nan", "+nan", "-nan", "inf", "+inf", "-inf", "infinity", "+infinity", "-infinity"}
)
_MAX_EXACT_JSON_INTEGER = 2**53


def _try_number(
    value: str | None,
    *,
    allow_exponent: bool = True,
    allow_leading_zeros: bool = False,
) -> Any:
    """Type an observation value without losing its identity (M4).

    By default only canonical decimal text becomes a number. Text with leading zeros,
    such as the program ``0012``, stays text, because ``0012`` and ``12`` are different
    identifiers. Exponent notation becomes a number only when ``allow_exponent`` is
    true, so an event value such as ``1E5`` keeps its identity. The parser sets both
    flags for SAMPLE observations only: a sample is a measurement, so ``0012.500`` is
    the number 12.5 and ``1.5E-3`` is 0.0015. ``NaN`` and infinities stay text, which keeps every
    representation valid JSON. Integers beyond 2**53 stay text, because JSON
    consumers cannot represent them exactly. The lexical form is always kept
    separately as ``native_value``.
    """
    if value is None:
        return None
    stripped = value.strip()
    if stripped == "":
        return ""
    if stripped.casefold() in _NON_FINITE:
        return stripped
    decimal, exponent = (_PADDED_DECIMAL, _PADDED_EXPONENT) if allow_leading_zeros else (_DECIMAL, _EXPONENT)
    if decimal.fullmatch(stripped):
        if "." not in stripped:
            number = int(stripped)
            return number if abs(number) <= _MAX_EXACT_JSON_INTEGER else stripped
        return float(stripped)
    if allow_exponent and exponent.fullmatch(stripped):
        number = float(stripped)
        return number if math.isfinite(number) else stripped
    return stripped


#: Wide-row fields that a signal column must never overwrite (M3). Shared with the
#: Federation telemetry mirror, which escapes the same names the same way.
WIDE_RESERVED_KEYS = frozenset(
    {
        "schema",
        "source",
        "source_name",
        "source_record_id",
        "machine",
        "machine_name",
        "machine_id",
        "agent_instance_id",
        "sequence",
        "timestamp",
        "timestamp_missing",
        "received_at",
        "changed_data_item_id",
        "changed_name",
        "changed_category",
    }
)
SIGNAL_ESCAPE_PREFIX = "__fcp_signal__"


def ambiguous_data_item_ids(probe: Any) -> frozenset[str]:
    """Data items whose column name another data item of the same device also uses (M3).

    Named items collide when they share a name. An unnamed item is keyed by its id, so
    it collides when its id equals a name of the same device (D6). The named item then
    keeps the bare name, which analyses select, and only the unnamed item is qualified
    (E4).
    """
    if probe is None:
        return frozenset()
    return _colliding_items(
        (
            str(item.get("device_uuid") or item.get("device_id") or item.get("device_name") or ""),
            item.get("name"),
            str(data_item_id),
        )
        for data_item_id, item in getattr(probe, "data_items", {}).items()
    )


def _colliding_items(items: Iterable[tuple[str, Any, str]]) -> frozenset[str]:
    """Ids of ``(device, name, id)`` items whose wide-view column is not unique (M3, E4)."""

    named: dict[tuple[str, str], set[str]] = {}
    unnamed: set[tuple[str, str]] = set()
    for device, name, data_item_id in items:
        if name:
            named.setdefault((device, str(name)), set()).add(data_item_id)
        else:
            unnamed.add((device, data_item_id))
    colliding = {item for ids in named.values() if len(ids) > 1 for item in ids}
    colliding |= {item for device, item in unnamed if (device, item) in named}
    return frozenset(colliding)


def signal_key(record: Mapping[str, Any], *, ambiguous: frozenset[str] = frozenset()) -> str:
    """Column name of an observation in the wide views (M3).

    The data item's name when it identifies one data item of the device, otherwise
    ``name[data_item_id]``; an unnamed item whose id equals a name of the device is
    ``id[id]`` (E4). Names that would overwrite a wide-row field are escaped with
    :data:`SIGNAL_ESCAPE_PREFIX`.
    """
    name = record.get("name")
    data_item_id = record.get("data_item_id")
    base = str(name or data_item_id or record.get("observation_type") or "unknown")
    if data_item_id and str(data_item_id) in ambiguous:
        base = f"{name or data_item_id}[{data_item_id}]"
    if base in WIDE_RESERVED_KEYS or base.startswith(("federation_", SIGNAL_ESCAPE_PREFIX)):
        return f"{SIGNAL_ESCAPE_PREFIX}{base}"
    return base


def json_safe(value: Any) -> Any:
    """Return ``value`` with non-finite floats replaced by their JSON-safe names.

    Values carried over from checkpoints written before M4 may hold ``float('nan')``.
    """
    if isinstance(value, float) and not math.isfinite(value):
        return "NaN" if math.isnan(value) else ("Infinity" if value > 0 else "-Infinity")
    if isinstance(value, Mapping):
        return {key: json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_safe(item) for item in value]
    return value


def normalize_agent_base_url(url: str) -> str:
    """Return an MTConnect Agent base URL from base/current/sample/probe input."""

    candidate = url.strip()
    if not candidate:
        raise ValueError("MTConnect source URL cannot be empty.")
    parts = urlsplit(candidate)
    if not parts.scheme or not parts.netloc:
        raise ValueError(f"MTConnect source must be an absolute HTTP URL: {url!r}")
    path_parts = [part for part in parts.path.split("/") if part]
    if path_parts and path_parts[-1].lower() in {"current", "sample", "probe"}:
        path_parts.pop()
    normalized_path = "/" + "/".join(path_parts) if path_parts else ""
    return urlunsplit((parts.scheme, parts.netloc, normalized_path.rstrip("/"), "", ""))


def _parse_sources_text(value: str) -> dict[str, str]:
    sources: dict[str, str] = {}
    for item in value.split(";"):
        item = item.strip()
        if not item:
            continue
        if "=" not in item:
            raise ValueError(
                "Recorder source entries must use MachineName=http://host:port format."
            )
        name, url = item.split("=", 1)
        name = name.strip()
        url = normalize_agent_base_url(url)
        if name:
            if name in sources:
                raise ValueError(
                    f"Recorder source name is duplicated: {name}. "
                    "Use the MTConnect machine UUID or another unique identity."
                )
            sources[name] = url
    _validate_source_storage_names(sources)
    return sources


def _sources_from_environment() -> dict[str, str]:
    json_text = os.getenv("FCP_RECORDER_SOURCES_JSON", "").strip()
    if json_text:
        payload = json.loads(json_text)
        if not isinstance(payload, dict):
            raise ValueError("FCP_RECORDER_SOURCES_JSON must be an object.")
        sources = {
            str(name).strip(): normalize_agent_base_url(str(url))
            for name, url in payload.items()
            if str(name).strip() and str(url).strip()
        }
        if not sources:
            raise ValueError("FCP_RECORDER_SOURCES_JSON contains no valid sources.")
        _validate_source_storage_names(sources)
        return sources

    list_text = os.getenv("FCP_RECORDER_SOURCES", "").strip()
    if list_text:
        sources = _parse_sources_text(list_text)
        if not sources:
            raise ValueError("FCP_RECORDER_SOURCES contains no valid sources.")
        return sources

    return dict(DEFAULT_SOURCES)
