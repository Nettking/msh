"""Durable raw, detailed observation, compatibility snapshot, probe, gap, and event storage."""
from __future__ import annotations

import gzip
import json
import re
from collections.abc import Mapping
from datetime import date
from hashlib import sha256
from pathlib import Path
from typing import Any

from .archive_identity import (
    RawArchiveDecodeError,
    RawArchiveDigestMismatch,
    archive_digest,
    archive_payload,
    decoded_text_digest,
)
from .model import (
    RAW_BATCH_ISSUE_MALFORMED,
    RAW_BATCH_ISSUE_RAW_MISSING,
    RAW_BATCH_ISSUE_UNSUPPORTED_SCHEMA,
    MtconnectProtocolError,
    ParsedBatch,
    ProbeModel,
    RawBatchIssue,
    RawBatchRef,
    RawBatchScan,
    StoredBatch,
    _slug,
    _utc_now,
    _write_bytes_atomic,
    _write_json_atomic,
    _write_text_atomic,
    json_safe,
    signal_key,
)
from .parsing import parse_probe
from .schema_compat import (
    PROBE_MANIFEST_SCHEMA,
    RAW_BATCH_MANIFEST_SCHEMA,
    SCHEMA_UNSUPPORTED,
    SUPPORTED_RAW_BATCH_MANIFEST_SCHEMAS,
    classify_raw_batch_manifest_schema,
)
from .xml_text import ReceivedXml

_STORAGE_DAY_PATTERN = re.compile(r"\A[0-9]{4}-[0-9]{2}-[0-9]{2}\Z")
_EVENT_TYPE_PATTERN = re.compile(r"\A[a-z0-9_]{1,64}\Z")
_RECORDER_EVENT_SCHEMA = "fcp.mtconnect.recorder_event.v2"


def _observation_storage_day(batch: ParsedBatch) -> str:
    """Return one validated calendar-day path component for ``batch``."""

    # A missing Agent timestamp (L1) falls back to the batch's receive time, which is
    # the same for every call on one batch, never to the current clock.
    # L2: a malformed first timestamp falls back the same way, so one bad timestamp
    # can no longer fail the batch and stall the source; the observation keeps it.
    first = batch.observations[0]
    for candidate in (first.get("timestamp"), first.get("received_at"), _utc_now()):
        day = _calendar_day(candidate)
        if day is not None:
            return day
    raise MtconnectProtocolError(  # pragma: no cover - _utc_now() always has a date
        "MTConnect batch has no valid ISO-8601 calendar date."
    )


def _calendar_day(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    day = value.strip()[:10]
    if not _STORAGE_DAY_PATTERN.fullmatch(day):
        return None
    try:
        return date.fromisoformat(day).isoformat()
    except ValueError:
        return None


def _confined_storage_path(root: Path, *components: str) -> Path:
    """Join a recorder path and prove that it remains below its durable root."""

    candidate = root.joinpath(*components)
    try:
        candidate.resolve(strict=False).relative_to(root.resolve(strict=False))
    except ValueError as exc:
        raise MtconnectProtocolError(
            "Recorder storage path escaped its configured durable root."
        ) from exc
    return candidate


class DurableRecorderStore:
    def __init__(self, data_dir: Path) -> None:
        self.data_dir = data_dir
        self.root = data_dir / "sources" / "mtconnect_recorder"
        self.raw_root = self.root / "raw"
        self.probe_root = self.root / "probe"
        self.observation_root = self.root / "observations"
        self.normalized_root = self.root / "jsonl"
        self.gap_root = self.root / "gaps"
        self.event_root = self.root / "events"

    def store_probe(
        self,
        *,
        source_name: str,
        instance_id: int,
        xml_text: str,
        probe: ProbeModel,
    ) -> Path:
        path = (
            self.probe_root
            / _slug(source_name)
            / str(instance_id)
            / f"probe-{probe.sha256}.xml.gz"
        )
        _write_bytes_atomic(path, gzip.compress(xml_text.encode("utf-8"), mtime=0))
        manifest = {
            "schema": PROBE_MANIFEST_SCHEMA,
            "source_name": source_name,
            "agent_instance_id": instance_id,
            "probe_sha256": probe.sha256,
            "stored_at": _utc_now(),
            "raw_file": str(path),
            "device_count": len(probe.devices),
            "data_item_count": len(probe.data_items),
        }
        _write_json_atomic(path.with_suffix(".manifest.json"), manifest)
        return path

    def store_raw_batch(
        self,
        *,
        source_name: str,
        requested_from: int,
        xml_text: str,
        batch: ParsedBatch,
    ) -> RawBatchRef:
        if not batch.observations:
            raise ValueError("Cannot store an empty MTConnect observation batch.")
        first = batch.first_observation_sequence
        last = batch.last_observation_sequence
        if first is None or last is None:
            raise ValueError("Observation batch does not contain sequence numbers.")

        archive = archive_payload(xml_text)  # M1: the one identity of this batch
        raw_bytes = archive.raw_bytes
        raw_encoding = archive.encoding
        raw_digest = archive.sha256
        day = _observation_storage_day(batch)
        source_slug = _slug(source_name)
        instance = str(batch.header.instance_id)
        base_name = f"seq-{first}-{last}-next-{batch.header.next_sequence}"
        raw_path = _confined_storage_path(
            self.raw_root,
            source_slug,
            instance,
            day,
            f"{base_name}-{raw_digest}.xml.gz",
        )
        _write_bytes_atomic(raw_path, gzip.compress(raw_bytes, mtime=0))

        manifest_path = raw_path.with_suffix(".manifest.json")
        raw_manifest = {
            "schema": RAW_BATCH_MANIFEST_SCHEMA,
            "source_name": source_name,
            "agent_instance_id": batch.header.instance_id,
            "requested_from": requested_from,
            "first_observation_sequence": first,
            "last_observation_sequence": last,
            "next_sequence": batch.header.next_sequence,
            "agent_first_sequence": batch.header.first_sequence,
            "agent_last_sequence": batch.header.last_sequence,
            "observation_count": len(batch.observations),
            "received_at": batch.observations[0].get("received_at"),
            "raw_sha256": raw_digest,
            "raw_file": str(raw_path),
            "raw_encoding": raw_encoding,
            # E7: replay must reproduce this text; a changed raw_encoding or
            # raw_decode_errors no longer replays silently as different text.
            "decoded_sha256": decoded_text_digest(xml_text),
        }
        if archive.decode_errors != "strict":
            raw_manifest["raw_decode_errors"] = archive.decode_errors  # D1
        _write_json_atomic(manifest_path, raw_manifest)
        received_at = raw_manifest["received_at"]
        return RawBatchRef(
            raw_path=raw_path,
            manifest_path=manifest_path,
            raw_sha256=raw_digest,
            requested_from=requested_from,
            first_sequence=first,
            last_sequence=last,
            next_sequence=batch.header.next_sequence,
            observation_count=len(batch.observations),
            manifest_schema=RAW_BATCH_MANIFEST_SCHEMA,
            received_at=str(received_at) if isinstance(received_at, str) else None,
            source_name=source_name,
        )

    def _batch_location(
        self,
        *,
        source_name: str,
        batch: ParsedBatch,
        raw_sha256: str | None = None,
    ) -> tuple[str, str]:
        if not batch.observations:
            raise ValueError("Cannot store an empty MTConnect observation batch.")
        first = batch.first_observation_sequence
        last = batch.last_observation_sequence
        if first is None or last is None:
            raise ValueError("Observation batch does not contain sequence numbers.")
        day = _observation_storage_day(batch)
        base_name = f"seq-{first}-{last}-next-{batch.header.next_sequence}"
        if raw_sha256 is not None:
            if len(raw_sha256) != 64 or any(
                character not in "0123456789abcdef" for character in raw_sha256
            ):
                raise ValueError("raw_sha256 must be 64 lowercase hexadecimal characters")
            base_name = f"{base_name}-{raw_sha256}"
        return day, base_name

    def store_observation_batch(
        self,
        *,
        source_name: str,
        batch: ParsedBatch,
        raw_sha256: str | None = None,
    ) -> Path:
        """Store complete normalized observations outside FCP's wide JSONL scan."""

        day, base_name = self._batch_location(
            source_name=source_name,
            batch=batch,
            raw_sha256=raw_sha256,
        )
        path = _confined_storage_path(
            self.observation_root,
            _slug(source_name),
            str(batch.header.instance_id),
            day,
            f"{base_name}.ndjson",
        )
        text = "".join(
            json.dumps(json_safe(record), ensure_ascii=False, sort_keys=True, allow_nan=False) + "\n"
            for record in batch.observations
        )
        _write_text_atomic(path, text)
        return path

    @staticmethod
    def _signal_key(record: Mapping[str, Any]) -> str:
        # M3: the parser assigns a collision-free key; records parsed before M3 get
        # the same rules without probe-based disambiguation.
        return str(record.get("signal_key") or signal_key(record))

    @staticmethod
    def _signal_value(record: Mapping[str, Any]) -> Any:
        if record.get("category") == "CONDITION":
            return record.get("condition_level") or record.get("native_value")
        return record.get("value")

    def store_normalized_batch(
        self,
        *,
        source_name: str,
        batch: ParsedBatch,
        initial_values: Mapping[str, Mapping[str, Any]] | None = None,
        raw_sha256: str | None = None,
    ) -> tuple[Path, dict[str, dict[str, Any]]]:
        """Write FCP-compatible wide snapshots while retaining every sequence.

        The detailed observation representation is stored separately as NDJSON.
        This JSONL view carries forward each machine's latest known signal values,
        so existing FCP live, playback, cache, and analysis paths continue to see
        columns such as ``Srpm``, ``execution``, and ``Xabs``.
        """

        day, base_name = self._batch_location(
            source_name=source_name,
            batch=batch,
            raw_sha256=raw_sha256,
        )
        normalized_path = _confined_storage_path(
            self.normalized_root,
            _slug(source_name),
            str(batch.header.instance_id),
            day,
            f"{base_name}.jsonl",
        )
        states: dict[str, dict[str, Any]] = {
            str(machine): dict(values)
            for machine, values in (initial_values or {}).items()
        }
        snapshots: list[dict[str, Any]] = []
        for record in batch.observations:
            machine_id = str(record.get("machine_id") or source_name)
            state = states.setdefault(machine_id, {})
            state[self._signal_key(record)] = self._signal_value(record)
            snapshots.append(
                {
                    "schema": "fcp.mtconnect.snapshot.v2",
                    "source": "mtconnect_recorder",
                    "source_name": source_name,
                    "source_record_id": f"snapshot:{record.get('source_record_id')}",
                    "machine": record.get("machine") or source_name,
                    "machine_name": (
                        record.get("machine_name")
                        or record.get("machine")
                        or source_name
                    ),
                    "machine_id": machine_id,
                    "agent_instance_id": batch.header.instance_id,
                    "sequence": record.get("sequence"),
                    "timestamp": record.get("timestamp"),
                    "received_at": record.get("received_at"),
                    # L1: the Agent sent no timestamp; received_at is not a substitute.
                    **({"timestamp_missing": True} if record.get("timestamp") is None else {}),
                    "changed_data_item_id": record.get("data_item_id"),
                    "changed_name": record.get("name"),
                    "changed_category": record.get("category"),
                    **state,
                }
            )
        normalized_text = "".join(
            json.dumps(json_safe(record), ensure_ascii=False, sort_keys=True, allow_nan=False) + "\n"
            for record in snapshots
        )
        _write_text_atomic(normalized_path, normalized_text)
        return normalized_path, states

    def store_batch(
        self,
        *,
        source_name: str,
        requested_from: int,
        xml_text: str,
        batch: ParsedBatch,
        initial_values: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> StoredBatch:
        # The write order is intentional: immutable raw -> detailed normalized
        # observations -> FCP-compatible snapshots -> caller commits checkpoint.
        raw = self.store_raw_batch(
            source_name=source_name,
            requested_from=requested_from,
            xml_text=xml_text,
            batch=batch,
        )
        observation_path = self.store_observation_batch(
            source_name=source_name,
            batch=batch,
            raw_sha256=raw.raw_sha256,
        )
        normalized_path, latest_values = self.store_normalized_batch(
            source_name=source_name,
            batch=batch,
            initial_values=initial_values,
            raw_sha256=raw.raw_sha256,
        )
        return StoredBatch(
            raw_path=raw.raw_path,
            observation_path=observation_path,
            normalized_path=normalized_path,
            raw_sha256=raw.raw_sha256,
            observation_count=raw.observation_count,
            latest_values=latest_values,
        )

    @staticmethod
    def _local_raw_candidates(manifest_path: Path) -> tuple[Path, ...]:
        """Return the sibling payload names a manifest may describe.

        ``store_raw_batch`` derives the manifest name with
        ``Path.with_suffix('.manifest.json')``, which replaces only the final
        ``.gz``. ``seq-...-<digest>.xml.gz`` therefore has the manifest
        ``seq-...-<digest>.xml.manifest.json``, and stripping the manifest
        suffix yields ``seq-...-<digest>.xml`` — a file that does not exist.

        This matters whenever the recorded absolute ``raw_file`` path does not
        resolve, which is exactly what happens when a capture is copied off the
        machine that recorded it. Offer the compressed sibling first so a
        relocated capture stays readable, and keep the uncompressed name for any
        archive that genuinely stored one.
        """

        stem = manifest_path.name.removesuffix(".manifest.json")
        return (
            manifest_path.with_name(f"{stem}.gz"),
            manifest_path.with_name(stem),
        )

    def _read_manifest_payload(
        self, manifest_path: Path
    ) -> tuple[dict[str, Any] | None, RawBatchIssue | None]:
        """Parse one manifest, separating "cannot read" from "do not support"."""

        try:
            text = manifest_path.read_text(encoding="utf-8")
        except OSError as exc:
            return None, RawBatchIssue(
                manifest_path=manifest_path,
                reason=RAW_BATCH_ISSUE_MALFORMED,
                detail=f"manifest could not be read: {exc.strerror or exc}",
            )
        try:
            payload = json.loads(text)
        except json.JSONDecodeError as exc:
            return None, RawBatchIssue(
                manifest_path=manifest_path,
                reason=RAW_BATCH_ISSUE_MALFORMED,
                detail=f"manifest is not valid JSON: {exc.msg}",
            )
        if not isinstance(payload, dict):
            return None, RawBatchIssue(
                manifest_path=manifest_path,
                reason=RAW_BATCH_ISSUE_MALFORMED,
                detail="manifest is not a JSON object",
            )

        declared = payload.get("schema")
        if classify_raw_batch_manifest_schema(declared) == SCHEMA_UNSUPPORTED:
            return None, RawBatchIssue(
                manifest_path=manifest_path,
                reason=RAW_BATCH_ISSUE_UNSUPPORTED_SCHEMA,
                detail=(
                    "manifest declares an unsupported schema; supported schemas are "
                    + ", ".join(sorted(SUPPORTED_RAW_BATCH_MANIFEST_SCHEMAS))
                ),
                schema=declared if isinstance(declared, str) else None,
            )
        return payload, None

    def scan_raw_batches(
        self,
        *,
        source_name: str,
        instance_id: int,
    ) -> RawBatchScan:
        """Return every readable raw batch plus a reason for each skipped one.

        Current and pre-rename manifests both resolve here, and both go through
        the same structural validation; only the declared schema string differs.
        Nothing is rewritten — the capture on disk stays exactly as recorded.
        """

        root = self.raw_root / _slug(source_name) / str(instance_id)
        refs: list[RawBatchRef] = []
        issues: list[RawBatchIssue] = []
        if not root.exists():
            return RawBatchScan(refs=(), issues=())
        for manifest_path in sorted(root.rglob("*.manifest.json")):
            payload, issue = self._read_manifest_payload(manifest_path)
            if payload is None:
                if issue is not None:
                    issues.append(issue)
                continue
            try:
                declared_raw_file = str(payload["raw_file"])
                raw_sha256 = str(payload["raw_sha256"])
                requested_from = int(payload["requested_from"])
                first_sequence = int(payload["first_observation_sequence"])
                last_sequence = int(payload["last_observation_sequence"])
                next_sequence = int(payload["next_sequence"])
                observation_count = int(payload["observation_count"])
                # Required, not optional. Every supported version of this
                # manifest is v1 and every writer of it records the source
                # name; the canonical projection depends on it as the only
                # surviving evidence of the original identity, because the
                # directory is a lossy slug of it. Accepting a blank here would
                # silently reintroduce slug-derived identities.
                declared_source = payload["source_name"]
                if not isinstance(declared_source, str) or not declared_source.strip():
                    raise ValueError("source_name must be non-empty text")
                source_name = declared_source
            except (KeyError, TypeError, ValueError) as exc:
                issues.append(
                    RawBatchIssue(
                        manifest_path=manifest_path,
                        reason=RAW_BATCH_ISSUE_MALFORMED,
                        detail=f"manifest is missing or has an invalid field: {exc}",
                        schema=str(payload.get("schema") or "") or None,
                    )
                )
                continue

            raw_path = Path(declared_raw_file)
            if not raw_path.exists():
                raw_path = next(
                    (
                        candidate
                        for candidate in self._local_raw_candidates(manifest_path)
                        if candidate.exists()
                    ),
                    raw_path,
                )
            if not raw_path.exists():
                issues.append(
                    RawBatchIssue(
                        manifest_path=manifest_path,
                        reason=RAW_BATCH_ISSUE_RAW_MISSING,
                        detail=(
                            "no compressed payload beside the manifest and "
                            f"{declared_raw_file!r} does not exist"
                        ),
                        schema=str(payload.get("schema") or "") or None,
                    )
                )
                continue

            received_at = payload.get("received_at")
            refs.append(
                RawBatchRef(
                    raw_path=raw_path,
                    manifest_path=manifest_path,
                    raw_sha256=raw_sha256,
                    requested_from=requested_from,
                    first_sequence=first_sequence,
                    last_sequence=last_sequence,
                    next_sequence=next_sequence,
                    observation_count=observation_count,
                    manifest_schema=str(payload["schema"]),
                    received_at=(
                        str(received_at) if isinstance(received_at, str) else None
                    ),
                    source_name=source_name,
                )
            )
        refs.sort(key=lambda ref: (ref.first_sequence, ref.last_sequence, ref.raw_sha256))
        return RawBatchScan(refs=tuple(refs), issues=tuple(issues))

    def iter_raw_batches(
        self,
        *,
        source_name: str,
        instance_id: int,
    ) -> list[RawBatchRef]:
        return list(
            self.scan_raw_batches(
                source_name=source_name,
                instance_id=instance_id,
            ).refs
        )

    def read_raw_batch(self, ref: RawBatchRef) -> str:
        compressed = ref.raw_path.read_bytes()
        xml_bytes = gzip.decompress(compressed)
        if archive_digest(xml_bytes) != ref.raw_sha256:
            raise RawArchiveDigestMismatch(
                f"Raw MTConnect batch checksum mismatch: {ref.raw_path}"
            )
        return _decode_archived_xml(xml_bytes, ref.manifest_path)

    def load_archived_probe(
        self,
        *,
        source_name: str,
        instance_id: int,
        probe_sha256: str | None = None,
    ) -> ProbeModel | None:
        root = self.probe_root / _slug(source_name) / str(instance_id)
        if not root.exists():
            return None
        pattern = f"probe-{probe_sha256}.xml.gz" if probe_sha256 else "probe-*.xml.gz"
        candidates = sorted(root.glob(pattern))
        if not candidates:
            return None
        xml_text = gzip.decompress(candidates[-1].read_bytes()).decode("utf-8")
        probe = parse_probe(xml_text)
        if probe_sha256 and probe.sha256 != probe_sha256:
            raise MtconnectProtocolError(
                f"Archived probe checksum mismatch: {candidates[-1]}"
            )
        return probe

    def record_gap(
        self,
        *,
        source_name: str,
        instance_id: int,
        missing_from: int,
        missing_to: int,
        reason: str,
        agent_first_sequence: int,
        agent_last_sequence: int,
    ) -> Path:
        path = (
            self.gap_root
            / _slug(source_name)
            / str(instance_id)
            / f"gap-{missing_from}-{missing_to}.json"
        )
        payload = {
            "schema": "fcp.mtconnect.gap.v1",
            "source": "mtconnect_recorder",
            "source_name": source_name,
            "agent_instance_id": instance_id,
            "missing_from": missing_from,
            "missing_to": missing_to,
            "missing_count": max(0, missing_to - missing_from + 1),
            "reason": reason,
            "agent_first_sequence": agent_first_sequence,
            "agent_last_sequence": agent_last_sequence,
            "detected_at": _utc_now(),
        }
        _write_json_atomic(path, payload)
        return path

    def record_event(
        self,
        *,
        source_name: str,
        event_type: str,
        payload: Mapping[str, Any],
    ) -> Path:
        """Coalesce recorder pathology evidence into one bounded hourly summary.

        Raw MTConnect capture remains the evidence authority. These event files are
        operational summaries, so a broken source must not create one inode per poll.
        One source/event-type can create at most one file per UTC hour; repeated or
        changing payloads inside that hour update counters and retain only the first
        and latest bounded samples.
        """

        if not _EVENT_TYPE_PATTERN.fullmatch(event_type):
            raise ValueError("Recorder event_type must be lowercase identifier text.")
        detected_at = _utc_now()
        hour_bucket = detected_at[:13]
        event_data = dict(payload)
        fingerprint = sha256(
            json.dumps(
                event_data,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest()
        path = _confined_storage_path(
            self.event_root,
            _slug(source_name),
            _slug(event_type),
            f"{hour_bucket}.json",
        )

        occurrence_count = 1
        coalesced_occurrence_count = 0
        payload_change_count = 0
        first_seen_at = detected_at
        first_payload = event_data
        previous_fingerprint: str | None = None
        if path.exists():
            try:
                previous = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, UnicodeError, json.JSONDecodeError) as exc:
                raise MtconnectProtocolError(
                    f"Recorder event summary is unreadable: {path}"
                ) from exc
            if (
                not isinstance(previous, dict)
                or previous.get("schema") != _RECORDER_EVENT_SCHEMA
                or previous.get("source_name") != source_name
                or previous.get("event_type") != event_type
                or previous.get("hour_bucket") != hour_bucket
            ):
                raise MtconnectProtocolError(
                    f"Recorder event summary identity mismatch: {path}"
                )
            try:
                occurrence_count = int(previous["occurrence_count"]) + 1
                coalesced_occurrence_count = (
                    int(previous["coalesced_occurrence_count"]) + 1
                )
                payload_change_count = int(previous["payload_change_count"])
            except (KeyError, TypeError, ValueError) as exc:
                raise MtconnectProtocolError(
                    f"Recorder event summary counters are invalid: {path}"
                ) from exc
            first_seen_at = str(previous.get("first_seen_at") or detected_at)
            prior_first_payload = previous.get("first_payload")
            if isinstance(prior_first_payload, dict):
                first_payload = prior_first_payload
            previous_fingerprint = str(previous.get("latest_payload_sha256") or "")
            if previous_fingerprint != fingerprint:
                payload_change_count += 1

        event_payload = {
            "schema": _RECORDER_EVENT_SCHEMA,
            "source": "mtconnect_recorder",
            "source_name": source_name,
            "event_type": event_type,
            "hour_bucket": hour_bucket,
            "timestamp": detected_at,
            "first_seen_at": first_seen_at,
            "last_seen_at": detected_at,
            "occurrence_count": occurrence_count,
            "coalesced_occurrence_count": coalesced_occurrence_count,
            "payload_change_count": payload_change_count,
            "first_payload": first_payload,
            "latest_payload": event_data,
            "latest_payload_sha256": fingerprint,
        }
        _write_json_atomic(path, event_payload)
        return path


def decode_archive_bytes(
    xml_bytes: bytes,
    encoding: str,
    *,
    origin: str,
    location: Path,
    errors: str = "strict",
) -> ReceivedXml:
    """Decode archived bytes as they were decoded at capture, keeping the bytes (M1, D1).

    Archives decoded strictly at capture must decode strictly again, so a wrong or
    tampered encoding is an error. Archives captured with invalid bytes replaced by
    U+FFFD (``errors="replace"`` in the manifest) are replayed the same way.
    """
    try:
        text = xml_bytes.decode(encoding, errors="strict")
        used = "strict"
    except UnicodeDecodeError as exc:
        if errors != "replace":
            raise RawArchiveDecodeError(
                f"Raw MTConnect batch cannot be decoded as {encoding!r}: {location}"
            ) from exc
        text = xml_bytes.decode(encoding, errors="replace")
        used = "replace"
    except LookupError as exc:
        raise RawArchiveDecodeError(
            f"Raw MTConnect batch cannot be decoded as {encoding!r}: {location}"
        ) from exc
    return ReceivedXml(
        text.lstrip("\ufeff").strip(),
        raw_bytes=xml_bytes,
        encoding=encoding,
        encoding_source=origin,
        decode_errors=used,
    )


def _decode_archived_xml(xml_bytes: bytes, manifest_path: Path) -> ReceivedXml:
    """Decode an archived batch with the encoding its manifest records (M1).

    The result keeps the archived bytes, so its archive identity is the manifest's
    ``raw_sha256`` whatever its encoding. Manifests written before ``raw_encoding``
    existed describe UTF-8 re-encodings.
    """
    encoding = "utf-8"
    origin = "archive-legacy-utf-8"
    errors = "strict"
    expected_text: object = None
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        if manifest.get("raw_encoding"):
            encoding = str(manifest["raw_encoding"])
            origin = "archive-manifest"
        if manifest.get("raw_decode_errors") == "replace":
            errors = "replace"
        expected_text = manifest.get("decoded_sha256")
    except (OSError, ValueError, AttributeError):
        pass
    text = decode_archive_bytes(xml_bytes, encoding, origin=origin, location=manifest_path, errors=errors)
    verify_decoded_text(text, expected_text, location=manifest_path)
    return text


def verify_decoded_text(text: str, expected: object, *, location: Path) -> None:
    """Fail when archived bytes no longer decode to the text captured from them (E7).

    Manifests and recovery pointers written before ``decoded_sha256`` existed carry no
    digest and are accepted as before.
    """
    if expected is None:
        return
    if decoded_text_digest(text) != expected:
        raise RawArchiveDecodeError(
            f"Raw MTConnect batch decodes to different text than at capture: {location}"
        )