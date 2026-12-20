"""HTTP client and runtime loop for the sequence-based MTConnect recorder."""
from __future__ import annotations

import gzip
import hashlib
import json
import logging
import math
import os
import signal
import threading
import time
import uuid
from collections.abc import Iterator, Mapping
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, replace
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any
from urllib.parse import urljoin
from xml.etree import ElementTree as ET

import requests
from urllib3 import exceptions as urllib3_exceptions
from urllib3.util import Timeout as Urllib3Timeout

from .acceptance_observability import observe_operation, source_alias
from .acceptance_observability import snapshot as acceptance_observability_snapshot
from .limits import (
    MAX_CURRENT_RESPONSE_BYTES,
    MAX_OBSERVATIONS_PER_BATCH,
    MAX_PROBE_RESPONSE_BYTES,
    MAX_REQUEST_DEADLINE_SECONDS,
    MAX_SAMPLE_RESPONSE_BYTES,
    MAX_SEQUENCE_SPAN,
)
from .model import (
    MtconnectProtocolError,
    ProbeModel,
    RecorderIngressLimitError,
    SourceCheckpoint,
    StoredBatch,
    StreamHeader,
    _bool_from_env,
    _float_from_env,
    _int_from_env,
    _local_name,
    _parse_sources_text,
    _read_json,
    _sources_from_environment,
    _utc_now,
    _write_json_atomic,
    normalize_agent_base_url,
    preserve_corrupt_state,
    read_state_file,
)
from .native_identity import runtime_identity
from .parsing import (
    parse_probe,
    parse_stream_header,
    parse_stream_header_prefix,
    parse_streams,
    plan_sequence,
    validate_batch_continuity,
)
from .recovery_frontier import RecorderRecoveryFrontier
from .schema_compat import CHECKPOINT_SCHEMA, LEGACY_CHECKPOINT_SCHEMAS
from .storage import DurableRecorderStore, decode_archive_bytes
from .xml_text import decode_xml_payload

RESPONSE_BYTE_LIMITS = {
    "current": MAX_CURRENT_RESPONSE_BYTES,
    "probe": MAX_PROBE_RESPONSE_BYTES,
    "sample": MAX_SAMPLE_RESPONSE_BYTES,
}
_RESPONSE_READ_CHUNK_BYTES = 64 * 1024
_MAX_HTTP_REDIRECTS = 3


@dataclass(frozen=True)
class CaptureResult:
    """Return worker status separately from proof that capture work completed."""

    source_name: str
    success: bool
    error: str
    transaction_complete: bool

    def __iter__(self) -> Iterator[str | bool]:
        # Keep the existing three-value unpacking surface for internal callers.
        yield self.source_name
        yield self.success
        yield self.error


def _remaining_request_seconds(*, deadline: float, endpoint: str) -> float:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise MtconnectProtocolError(
            f"MTConnect /{endpoint} exceeded its total request deadline."
        )
    return remaining


def _response_transport_socket(response: requests.Response) -> Any | None:
    """Return urllib3's live transport socket while a streamed body is open."""

    raw = response.raw
    connection = getattr(raw, "_connection", None)
    sock = getattr(connection, "sock", None)
    if sock is not None:
        return sock
    # CPython's HTTPResponse keeps the socket under its buffered reader. The
    # fallback is needed after a server has sent response headers, when urllib3
    # may already have cleared ``connection.sock`` while the body remains open.
    response_fp = getattr(raw, "_fp", None)
    buffered = getattr(response_fp, "fp", None)
    transport = getattr(buffered, "raw", None)
    return getattr(transport, "_sock", None)


def _set_response_read_deadline(
    response: requests.Response,
    *,
    remaining: float,
    endpoint: str,
) -> None:
    sock = _response_transport_socket(response)
    if sock is None:
        if getattr(response.raw, "closed", False):
            return
        raise MtconnectProtocolError(
            f"MTConnect /{endpoint} transport cannot enforce the total request deadline."
        )
    if getattr(sock, "_closed", False):
        # A closed peer cannot slow-trickle more network bytes; any remaining
        # bytes are already held in the bounded local response buffer.
        return
    sock.settimeout(remaining)


class MtconnectClient:
    def __init__(self, base_url: str, *, timeout: float) -> None:
        self.base_url = normalize_agent_base_url(base_url)
        if (
            not math.isfinite(timeout)
            or not 0 < timeout <= MAX_REQUEST_DEADLINE_SECONDS
        ):
            raise ValueError(
                "MTConnect request deadline must be finite, positive, and at most "
                f"{MAX_REQUEST_DEADLINE_SECONDS:g} seconds."
            )
        self.timeout = float(timeout)
        self.session = requests.Session()

    def _get(self, endpoint: str, *, params: Mapping[str, Any] | None = None) -> str:
        limit = RESPONSE_BYTE_LIMITS[endpoint]
        deadline = time.monotonic() + self.timeout
        url = f"{self.base_url}/{endpoint}"
        request_params: Mapping[str, Any] | None = dict(params or {})
        response: requests.Response | None = None
        try:
            for redirect_count in range(_MAX_HTTP_REDIRECTS + 1):
                remaining = _remaining_request_seconds(
                    deadline=deadline,
                    endpoint=endpoint,
                )
                response = self.session.get(
                    url,
                    params=request_params,
                    timeout=Urllib3Timeout(
                        total=remaining,
                        connect=remaining,
                        read=remaining,
                    ),
                    stream=True,
                    allow_redirects=False,
                    headers={"Accept-Encoding": "identity"},
                )
                if not response.is_redirect:
                    break
                if redirect_count >= _MAX_HTTP_REDIRECTS:
                    raise MtconnectProtocolError(
                        f"MTConnect /{endpoint} exceeded {_MAX_HTTP_REDIRECTS} redirects."
                    )
                location = response.headers.get("Location")
                if not location:
                    raise MtconnectProtocolError(
                        f"MTConnect /{endpoint} returned a redirect without Location."
                    )
                redirected = urljoin(response.url, location)
                redirected_parts = requests.utils.urlparse(redirected)
                if redirected_parts.scheme not in {"http", "https"}:
                    raise MtconnectProtocolError(
                        f"MTConnect /{endpoint} redirected to a non-HTTP URL."
                    )
                response.close()
                response = None
                url = redirected
                request_params = None

            if response is None:
                raise MtconnectProtocolError(
                    f"MTConnect /{endpoint} did not return a response."
                )
            status_code = response.status_code
            # MTConnect Agents report an expired sample cursor with HTTP 404
            # and an MTConnectError body (errorCode=OUT_OF_RANGE). Read only
            # that bounded response before raising the normal HTTP error so
            # fetch_sample can distinguish the specified rolling-window race.
            if status_code >= 400 and not (
                endpoint == "sample" and status_code == 404
            ):
                response.raise_for_status()
            declared_length = response.headers.get("Content-Length")
            if declared_length is not None:
                try:
                    declared_bytes = int(declared_length)
                except ValueError:
                    declared_bytes = -1
                if declared_bytes > limit:
                    raise RecorderIngressLimitError(
                        f"MTConnect /{endpoint} response exceeds maximum {limit} bytes "
                        f"(declared {declared_bytes}).",
                        kind="bytes",
                    )

            payload = bytearray()
            read1 = getattr(response.raw, "read1", None)
            if not callable(read1):
                raise MtconnectProtocolError(
                    f"MTConnect /{endpoint} transport cannot perform bounded reads."
                )
            while True:
                remaining = _remaining_request_seconds(
                    deadline=deadline,
                    endpoint=endpoint,
                )
                _set_response_read_deadline(
                    response,
                    remaining=remaining,
                    endpoint=endpoint,
                )
                chunk = read1(
                    min(_RESPONSE_READ_CHUNK_BYTES, limit - len(payload) + 1),
                    decode_content=True,
                )
                _remaining_request_seconds(deadline=deadline, endpoint=endpoint)
                if not chunk:
                    break
                payload.extend(chunk)
                if len(payload) > limit:
                    raise RecorderIngressLimitError(
                        f"MTConnect /{endpoint} response exceeds maximum {limit} bytes.",
                        kind="bytes",
                    )
            try:
                body = decode_xml_payload(
                    bytes(payload), response.headers.get("Content-Type")
                )
            except (LookupError, UnicodeDecodeError) as exc:
                raise MtconnectProtocolError(
                    f"MTConnect /{endpoint} response was not valid text."
                ) from exc
            if endpoint == "sample" and status_code == 404:
                try:
                    error_root = ET.fromstring(body)
                except ET.ParseError:
                    error_root = None
                if error_root is not None and _local_name(error_root.tag) == "MTConnectError":
                    try:
                        parse_stream_header(body)
                    except MtconnectProtocolError as exc:
                        if str(exc).startswith("OUT_OF_RANGE:"):
                            raise
                response.raise_for_status()
        except (
            requests.Timeout,
            TimeoutError,
            urllib3_exceptions.TimeoutError,
        ) as exc:
            raise MtconnectProtocolError(
                f"MTConnect /{endpoint} exceeded its total request deadline."
            ) from exc
        finally:
            if response is not None:
                response.close()
        if not body:
            raise MtconnectProtocolError(f"MTConnect /{endpoint} returned an empty body.")
        if _local_name(ET.fromstring(body).tag) == "MTConnectError":
            parse_stream_header(body)
        return body

    def fetch_current(self) -> str:
        return self._get("current")

    def fetch_probe(self) -> str:
        return self._get("probe")

    def fetch_sample(self, *, from_sequence: int, count: int) -> str:
        try:
            return self._get(
                "sample",
                params={"from": int(from_sequence), "count": int(count)},
            )
        except MtconnectProtocolError as exc:
            if not str(exc).startswith("OUT_OF_RANGE:"):
                raise
            # The rolling buffer can advance between /current and /sample.
            # Retry once without the expired cursor; capture_source validates
            # the returned header and records any missing sequence range before
            # it commits the available observations.
            return self._get("sample", params={"count": int(count)})


DATA_DIR = Path(os.getenv("FCP_RECORDER_DATA_DIR", "data"))
STATE_FILE = Path(
    os.getenv(
        "FCP_RECORDER_STATE_FILE",
        "data/source_state/mtconnect_recorder_state.json",
    )
)
MANAGED_MODE = _bool_from_env("FCP_RECORDER_MANAGED", False)
CONTROL_FILE = Path(
    os.getenv(
        "FCP_RECORDER_CONTROL_FILE",
        "data/source_state/mtconnect_recorder_control.json",
    )
)
CONFIG_FILE = Path(
    os.getenv(
        "FCP_RECORDER_CONFIG_FILE",
        os.getenv(
            "FCP_RECORDER_SETTINGS_FILE",
            "data/capabilities/config.json",
        ),
    )
)
STATUS_FILE = Path(
    os.getenv(
        "FCP_RECORDER_STATUS_FILE",
        "data/source_state/mtconnect_recorder_status.json",
    )
)
LOG_FILE = Path(
    os.getenv(
        "FCP_RECORDER_LOG_FILE",
        "data/source_state/mtconnect_recorder.log",
    )
)
_configured_request_timeout = _float_from_env("FCP_RECORDER_REQUEST_TIMEOUT", 10.0)
REQUEST_TIMEOUT = (
    min(_configured_request_timeout, MAX_REQUEST_DEADLINE_SECONDS)
    if math.isfinite(_configured_request_timeout) and _configured_request_timeout > 0
    else 10.0
)
BATCH_SIZE = min(
    MAX_OBSERVATIONS_PER_BATCH,
    max(1, _int_from_env("FCP_RECORDER_BATCH_SIZE", 1000)),
)
MAX_BATCHES_PER_CYCLE = max(1, _int_from_env("FCP_RECORDER_MAX_BATCHES_PER_CYCLE", 20))
CONFIG_REFRESH_INTERVAL = _float_from_env("FCP_RECORDER_CONFIG_REFRESH_INTERVAL", 1.0)
STATUS_INTERVAL = _float_from_env("FCP_RECORDER_STATUS_INTERVAL", 1.0)

#: The published heartbeat is rewritten in place rather than appended to, but a
#: bound keeps one unusually verbose OS message from dominating the file an
#: operator reads under exactly the disk pressure that produced it.
_MAX_STATUS_ERROR_CHARS = 200
BACKOFF_INITIAL = _float_from_env("FCP_RECORDER_BACKOFF_INITIAL", 0.5)
BACKOFF_MAX = _float_from_env("FCP_RECORDER_BACKOFF_MAX", 8.0)
RUN_ONCE = _bool_from_env("FCP_RECORDER_ONCE", False)

_CAPABILITY_CONFIG_SCHEMA = "fcp.capability_config.v1"
_LEGACY_SETUP_SCHEMA = "fcp.server_setup.v3"
_CHECKPOINT_SCHEMA = CHECKPOINT_SCHEMA
_LEGACY_CHECKPOINT_SCHEMAS = LEGACY_CHECKPOINT_SCHEMAS


def _managed_configuration(payload: Mapping[str, Any]) -> tuple[dict[str, str], float]:
    """Read recorder parameters without deriving authority from a device role.

    ``fcp.server_setup.v3`` is accepted only as an explicit backward-compatible
    technical input when an older deployment still points the recorder at that
    file. Legacy role and AI-enable fields are deliberately ignored.
    """

    if not payload:
        return {}, 0.2
    schema = str(payload.get("schema") or "")
    if schema not in {_CAPABILITY_CONFIG_SCHEMA, _LEGACY_SETUP_SCHEMA}:
        raise ValueError("Unsupported managed recorder configuration schema.")
    sources_text = str(payload.get("recorder_sources") or "").strip()
    sources = _parse_sources_text(sources_text) if sources_text else {}
    poll_interval = float(payload.get("recorder_poll_interval") or 0.2)
    return sources, poll_interval


LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
log = logging.getLogger("recorder")
#: How long /current is skipped after it exceeded an ingress limit (D2).
CURRENT_OVERSIZED_RETRY_SECONDS = 300
log.setLevel(logging.INFO)
log.handlers.clear()
formatter = logging.Formatter(
    "%(asctime)s.%(msecs)03dZ [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
console_handler = logging.StreamHandler()
console_handler.setFormatter(formatter)
file_handler = RotatingFileHandler(
    LOG_FILE,
    maxBytes=2_000_000,
    backupCount=3,
    encoding="utf-8",
)
file_handler.setFormatter(formatter)
log.addHandler(console_handler)
log.addHandler(file_handler)


SIGNAL_STOP_REASON = "signal"
EXTERNAL_STOP_REASON = "external-activation"

_STOP_REGISTRY_LOCK = threading.Lock()
_STOP_TARGETS: list[RecorderRuntime] = []
_STOP_REASON: str | None = None


def register_stop_target(runtime: RecorderRuntime) -> None:
    """Let an in-process supervisor stop capture without a signal or a kill.

    A native update must end the current capture the same way Ctrl+C does --
    at a commit boundary, with every worker shut down -- but it must remain
    distinguishable from Ctrl+C so an operator stop can never be mistaken for
    an approved update restart.
    """

    with _STOP_REGISTRY_LOCK:
        if all(target is not runtime for target in _STOP_TARGETS):
            _STOP_TARGETS.append(runtime)


def unregister_stop_target(runtime: RecorderRuntime) -> None:
    with _STOP_REGISTRY_LOCK:
        _STOP_TARGETS[:] = [
            target for target in _STOP_TARGETS if target is not runtime
        ]


def request_external_stop() -> bool:
    """Ask every live capture runtime to finish its current cycle and exit."""

    with _STOP_REGISTRY_LOCK:
        targets = list(_STOP_TARGETS)
    if not targets:
        # Capture has not started yet. Reporting failure lets the caller retry
        # rather than record a stop nothing received, which would otherwise let
        # an ordinary later exit look like an approved update restart.
        return False
    # Recorded here rather than left to each target: the reason is what tells a
    # supervisor that an approved update, and not the operator, ended capture.
    _record_stop_reason(EXTERNAL_STOP_REASON)
    for target in targets:
        target.request_stop(external=True)
    return True


_FEDERATION_STATUS_LOCK = threading.Lock()
_FEDERATION_STATUS_PROVIDER: Any = None
_WORKER_HEALTH_PROVIDER: Any = None

#: Bound on the published worker-health map. The launcher owns a small fixed
#: set of required loops; the ceiling exists so a heartbeat can never be grown
#: by whatever a provider happens to return.
MAX_PUBLISHED_WORKERS = 16


def set_federation_status_provider(provider: Any) -> None:
    """Publish Federation health in the same heartbeat as capture health.

    A host updater must decide from *one* consistent observation whether the
    replacement recorder is both alive and rejoined. Two files written at
    different moments cannot answer that, so the launcher hands capture a
    read-only view of its Federation snapshot instead.
    """

    global _FEDERATION_STATUS_PROVIDER
    with _FEDERATION_STATUS_LOCK:
        _FEDERATION_STATUS_PROVIDER = provider


def set_worker_health_provider(provider: Any) -> None:
    """Publish the required background loops' health in the same heartbeat.

    The recorder's Federation update, host update, activation and control loops
    each catch every failure and retry from durable state, which is the right
    lifecycle. Discarding the failure was not: a loop that has failed on every
    pass for a day looked exactly like a loop with nothing to do, and a
    headless recorder has no other operator surface on which to notice.

    Capture stays unaware of those loops. The launcher hands it a read-only
    view, exactly as it does for Federation status.
    """

    global _WORKER_HEALTH_PROVIDER
    with _FEDERATION_STATUS_LOCK:
        _WORKER_HEALTH_PROVIDER = provider


def _federation_status() -> dict[str, Any]:
    with _FEDERATION_STATUS_LOCK:
        provider = _FEDERATION_STATUS_PROVIDER
    if provider is None:
        return {"status": "not-started"}
    try:
        value = provider()
    except Exception:  # noqa: BLE001 - status must never break the heartbeat
        return {"status": "unavailable"}
    return value if isinstance(value, dict) else {"status": "unavailable"}


def _worker_health() -> dict[str, Any]:
    with _FEDERATION_STATUS_LOCK:
        provider = _WORKER_HEALTH_PROVIDER
    if provider is None:
        return {}
    try:
        value = provider()
    except Exception:  # noqa: BLE001 - status must never break the heartbeat
        return {"status": "unavailable"}
    if not isinstance(value, dict):
        return {"status": "unavailable"}
    return {
        str(name): entry
        for name, entry in list(value.items())[:MAX_PUBLISHED_WORKERS]
        if isinstance(entry, dict)
    }


def last_stop_reason() -> str | None:
    """Report why capture stopped, or ``None`` when it was never asked to."""

    with _STOP_REGISTRY_LOCK:
        return _STOP_REASON


def _record_stop_reason(reason: str) -> None:
    global _STOP_REASON
    with _STOP_REGISTRY_LOCK:
        # An operator stop always wins. If Ctrl+C already ended this process,
        # a later activation must not be able to relabel it as an approved
        # update restart and have the supervisor relaunch behind the operator.
        if _STOP_REASON is None or (
            _STOP_REASON == EXTERNAL_STOP_REASON and reason == SIGNAL_STOP_REASON
        ):
            _STOP_REASON = reason


def _recovery_observation_context(_runtime: Any, **values: Any) -> dict[str, object]:
    federation = _federation_status()
    return {
        "source_alias": source_alias(values["source_name"]),
        "agent_instance_id": values["instance_id"],
        "next_sequence_before": values["expected"],
        "session_id": federation.get("session_id"),
        "node_id": federation.get("node_id"),
    }


class RecorderRuntime:
    """Durable MTConnect worker controlled by environment or desired-state files."""

    def __init__(self) -> None:
        self.stop_event = threading.Event()
        self.lock = threading.RLock()
        self.sources: dict[str, str] = {}
        self.checkpoints: dict[str, SourceCheckpoint] = {}
        self.probes: dict[str, ProbeModel] = {}
        self.source_status: dict[str, dict[str, Any]] = {}
        self.next_attempt_at: dict[str, float] = {}
        self.backoff: dict[str, float] = {}
        self.enabled = not MANAGED_MODE
        self.configuration_ready = not MANAGED_MODE
        self.poll_interval = _float_from_env("FCP_RECORDER_POLL_INTERVAL", 0.2)
        self.observations_written = 0
        self.raw_batches_written = 0
        self.gaps_detected = 0
        # D1/D2: rate limits for repeated operator warnings, per source (monotonic time).
        self._decoding_warned_until: dict[str, float] = {}
        self._current_oversized_until: dict[str, float] = {}
        self.capture_schedule_count = 0
        self.last_capture_scheduled_at: str | None = None
        self.recording_started_at: str | None = None
        self.last_commit_at: str | None = None
        self.control_operation_id: str | None = None
        self.control_initialized = False
        self.pause_request_predates_runtime_id: str | None = None
        self.restart_pause_recovery_required = False
        self.restart_pause_recovery_sources: set[tuple[str, str]] = set()
        self.restart_pause_recovery_sources_initialized = False
        self.pause_acknowledged_operation_id: str | None = None
        self.pause_acknowledged_at: str | None = None
        self.capture_drain_error_operation_id: str | None = None
        self.capture_drain_failures: list[dict[str, Any]] = []
        self.last_error = ""
        self.message = "Recorder service is starting."
        self.state = "starting"
        self.last_config_refresh = 0.0
        self.last_status_write = 0.0
        # Carried into the next heartbeat that actually reaches disk and then
        # cleared, the same way a recovered source clears its own last error.
        self.status_publication_error = ""
        self.store = DurableRecorderStore(DATA_DIR)
        self.executor = ThreadPoolExecutor(max_workers=8, thread_name_prefix="mtconnect")
        self._capture_futures: dict[
            str, tuple[str, Future[CaptureResult]]
        ] = {}
        self._capture_outcomes: dict[str, bool] = {}
        register_stop_target(self)

    def load_state(self) -> None:
        # M2: a missing, a corrupt and an unreadable checkpoint are different
        # situations. An unreadable one raises RecorderStateUnavailableError
        # rather than silently triggering a full archive replay.
        status, payload = read_state_file(STATE_FILE)
        if status == "corrupt":
            preserved = preserve_corrupt_state(STATE_FILE)
            log.error(
                "Recorder checkpoint %s is not valid JSON; preserved a copy as %s and "
                "recovering from the durable archive.",
                STATE_FILE,
                preserved or "(copy failed)",
            )
            return
        if status == "missing":
            log.info("No recorder checkpoint at %s; starting from the durable archive.", STATE_FILE)
            return
        schema = payload.get("schema")
        if schema != _CHECKPOINT_SCHEMA and schema not in _LEGACY_CHECKPOINT_SCHEMAS:
            if payload:
                log.warning(
                    "Ignoring unsupported recorder state; the loss-aware recorder will "
                    "start from the earliest sequence still retained by each Agent."
                )
            return
        failures = payload.get("capture_drain_failures")
        if isinstance(failures, list):
            self.capture_drain_failures = [
                dict(item)
                for item in failures
                if isinstance(item, dict)
                and isinstance(item.get("incident_id"), str)
                and isinstance(item.get("source_name"), str)
                and item.get("state") in {"unresolved", "recovered"}
            ]
            self._refresh_capture_drain_error_operation_id()
        sources = payload.get("sources")
        if not isinstance(sources, dict):
            return
        for name, item in sources.items():
            if not isinstance(item, dict):
                continue
            try:
                self.checkpoints[str(name)] = SourceCheckpoint.from_dict(str(name), item)
            except (KeyError, TypeError, ValueError):
                log.warning("Ignoring invalid checkpoint for source %s", name)
        if schema in _LEGACY_CHECKPOINT_SCHEMAS:
            log.warning(
                "Restored a pre-FCP recorder checkpoint without rewriting it; "
                "the schema will advance only after the next successful checkpoint commit."
            )
        log.info("Restored durable checkpoints for %s source(s)", len(self.checkpoints))

    def save_state(self) -> None:
        with self.lock:
            payload = {
                "schema": _CHECKPOINT_SCHEMA,
                "updated_at": _utc_now(),
                "sources": {
                    name: checkpoint.to_dict()
                    for name, checkpoint in sorted(self.checkpoints.items())
                },
                "capture_drain_failures": list(self.capture_drain_failures),
            }
            _write_json_atomic(STATE_FILE, payload)

    def _refresh_capture_drain_error_operation_id(self) -> None:
        unresolved = next(
            (
                item
                for item in self.capture_drain_failures
                if item.get("state") == "unresolved"
            ),
            None,
        )
        operation_id = unresolved.get("pause_operation_id") if unresolved else None
        self.capture_drain_error_operation_id = (
            operation_id if isinstance(operation_id, str) else None
        )

    def _has_unresolved_capture_drain_failures(self) -> bool:
        return any(
            item.get("state") == "unresolved"
            for item in self.capture_drain_failures
        )

    @staticmethod
    def _capture_endpoint_identity(base_url: str | None) -> str | None:
        """Return a non-secret identity for the normalized capture endpoint."""

        if not base_url:
            return None
        try:
            normalized = normalize_agent_base_url(base_url)
        except (TypeError, ValueError):
            return None
        return hashlib.sha256(normalized.encode("utf-8")).hexdigest()

    def _capture_alias_owner(
        self,
        source_name: str,
        endpoint: str,
    ) -> str | None:
        """Find one checkpoint alias owner for an old in-flight endpoint."""

        matches = [
            name
            for name, checkpoint in self.checkpoints.items()
            if source_name in checkpoint.storage_aliases
            and (
                (name, endpoint) in self.restart_pause_recovery_sources
                or self._capture_endpoint_identity(checkpoint.base_url) == self._capture_endpoint_identity(endpoint)
                or self._capture_endpoint_identity(self.sources.get(name)) == self._capture_endpoint_identity(endpoint)
            )
        ]
        return matches[0] if len(matches) == 1 else None

    def _record_capture_drain_failure(
        self,
        source_name: str,
        error: BaseException,
        *,
        scheduled_base_url: str | None = None,
    ) -> None:
        with self.lock:
            canonical_source_name = source_name
            endpoint_identity = self._capture_endpoint_identity(scheduled_base_url)
            if scheduled_base_url:
                try:
                    scheduled_url = normalize_agent_base_url(scheduled_base_url)
                except ValueError:
                    scheduled_url = ""
                current_url = self.sources.get(source_name)
                if not current_url or self._capture_endpoint_identity(current_url) != endpoint_identity:
                    alias_owner = self._capture_alias_owner(source_name, scheduled_url)
                    if alias_owner:
                        canonical_source_name = alias_owner
            self.capture_drain_failures.append(
                {
                    "incident_id": uuid.uuid4().hex,
                    "source_name": canonical_source_name,
                    **(
                        {"endpoint_sha256": endpoint_identity}
                        if endpoint_identity
                        else {}
                    ),
                    **(
                        {"original_source_name": source_name}
                        if canonical_source_name != source_name
                        else {}
                    ),
                    "pause_operation_id": self.control_operation_id,
                    "state": "unresolved",
                    "error_type": type(error).__name__,
                    "occurred_at": _utc_now(),
                }
            )
            self._refresh_capture_drain_error_operation_id()
            try:
                self.save_state()
            except Exception as persist_exc:  # noqa: BLE001
                # Every ordinary writer failure is fail-closed here: keep the
                # in-memory pause refusal so the host guard resumes capture.
                self.last_error = (
                    "Capture drain failure evidence could not be persisted: "
                    f"{type(persist_exc).__name__}"
                )
                log.error(self.last_error)

    def _clear_capture_drain_failures_after_recovery(
        self,
        source_name: str,
        *,
        base_url: str | None = None,
    ) -> None:
        with self.lock:
            endpoint_identity = self._capture_endpoint_identity(base_url)
            if endpoint_identity is None:
                # Old incidents without endpoint identity, and callers without
                # the endpoint they actually recovered, must remain unresolved.
                return
            previous_failures = [dict(item) for item in self.capture_drain_failures]
            previous_error_operation_id = self.capture_drain_error_operation_id
            recovered_at = _utc_now()
            changed = False
            for item in self.capture_drain_failures:
                source_matches = item.get("source_name") == source_name
                if not source_matches:
                    checkpoint = self.checkpoints.get(source_name)
                    aliases = set(getattr(checkpoint, "storage_aliases", ()))
                    source_matches = bool(
                        aliases
                        & {
                            str(item.get("source_name", "")),
                            str(item.get("original_source_name", "")),
                        }
                    )
                if (
                    source_matches
                    and item.get("endpoint_sha256") == endpoint_identity
                    and item.get("state") == "unresolved"
                ):
                    item.update(
                        {
                            "state": "recovered",
                            "recovered_at": recovered_at,
                            "recovered_by_operation_id": self.control_operation_id,
                        }
                    )
                    changed = True
            if changed:
                self._refresh_capture_drain_error_operation_id()
                try:
                    self.save_state()
                except BaseException:
                    # The pause remains unproven until its recovered incident
                    # state is durable too. This also rolls back the resource
                    # guard's internal BaseException pause signal. Keep the
                    # in-memory refusal aligned with the checkpoint on disk.
                    self.capture_drain_failures = previous_failures
                    self.capture_drain_error_operation_id = previous_error_operation_id
                    raise

    def reconcile_checkpoint_aliases(self, sources: Mapping[str, str]) -> bool:
        """Keep sequence continuity when a source adopts its MTConnect UUID.

        Older manual setup commonly used a generic alias such as ``Mazak``.
        Network discovery replaces that alias with a stable identity from
        ``/probe``. A checkpoint is safe to move when exactly one inactive
        checkpoint has the same normalized Agent URL.
        """

        changed = False
        active_names = set(sources)
        with self.lock:
            for source_name, base_url in sources.items():
                if source_name in self.checkpoints:
                    continue
                candidates: list[tuple[str, SourceCheckpoint]] = []
                for old_name, checkpoint in self.checkpoints.items():
                    if old_name in active_names:
                        continue
                    try:
                        checkpoint_url = normalize_agent_base_url(checkpoint.base_url)
                    except ValueError:
                        checkpoint_url = checkpoint.base_url.strip().rstrip("/")
                    if checkpoint_url == normalize_agent_base_url(base_url):
                        candidates.append((old_name, checkpoint))
                if len(candidates) != 1:
                    continue
                old_name, checkpoint = candidates[0]
                storage_aliases = list(
                    dict.fromkeys([*checkpoint.storage_aliases, old_name])
                )
                self.checkpoints[source_name] = replace(
                    checkpoint,
                    source_name=source_name,
                    base_url=normalize_agent_base_url(base_url),
                    storage_aliases=storage_aliases,
                )
                for incident in self.capture_drain_failures:
                    if incident.get("source_name") == old_name:
                        incident.setdefault("original_source_name", old_name)
                        incident["source_name"] = source_name
                del self.checkpoints[old_name]
                changed = True
                log.info(
                    "Moved recorder checkpoint alias %s -> %s for %s",
                    old_name,
                    source_name,
                    base_url,
                )
        return changed

    def refresh_configuration(self, *, force: bool = False) -> None:
        now = time.monotonic()
        if not force and now - self.last_config_refresh < CONFIG_REFRESH_INTERVAL:
            return
        self.last_config_refresh = now

        try:
            if MANAGED_MODE:
                control = _read_json(CONTROL_FILE)
                config = _read_json(CONFIG_FILE)
                enabled = control.get("enabled") is True
                raw_operation_id = control.get("operation_id")
                operation_id = (
                    raw_operation_id.strip()
                    if isinstance(raw_operation_id, str) and raw_operation_id.strip()
                    else None
                )
                sources, poll_interval = _managed_configuration(config)
                configuration_ready = bool(sources)
            else:
                enabled = True
                operation_id = None
                sources = _sources_from_environment()
                configuration_ready = bool(sources)
                poll_interval = _float_from_env("FCP_RECORDER_POLL_INTERVAL", 0.2)
        except (ValueError, TypeError, json.JSONDecodeError) as exc:
            with self.lock:
                self.configuration_ready = False
                self.last_error = f"Invalid recorder configuration: {exc}"
                self.state = "error"
                self.message = self.last_error
            log.error(self.last_error)
            return

        poll_interval = max(0.05, min(float(poll_interval), 60.0))
        checkpoint_aliases_changed = self.reconcile_checkpoint_aliases(sources)
        with self.lock:
            previous_enabled = self.enabled
            previous_operation_id = self.control_operation_id
            previous_sources = dict(self.sources)
            if not self.control_initialized:
                self.control_initialized = True
                if not enabled and operation_id:
                    # A disabled request present at process startup may belong
                    # to a prior incarnation whose final capture failure could
                    # not be persisted. It cannot be acknowledged as a fresh
                    # durable boundary by this process.
                    self.pause_request_predates_runtime_id = operation_id
                    self.restart_pause_recovery_required = True
            if self.restart_pause_recovery_required:
                remapped_requirements: set[tuple[str, str]] = set()
                for old_name, old_url in self.restart_pause_recovery_sources:
                    if (
                        old_name in sources
                        and normalize_agent_base_url(sources[old_name]) == old_url
                    ):
                        remapped_requirements.add((old_name, old_url))
                        continue
                    alias_matches = [
                        new_name
                        for new_name, new_url in sources.items()
                        if normalize_agent_base_url(new_url) == old_url
                        and old_name
                        in getattr(
                            self.checkpoints.get(new_name),
                            "storage_aliases",
                            (),
                        )
                    ]
                    if checkpoint_aliases_changed and len(alias_matches) == 1:
                        remapped_requirements.add((alias_matches[0], old_url))
                    else:
                        remapped_requirements.add((old_name, old_url))
                self.restart_pause_recovery_sources = remapped_requirements
                # This set is the recovery frontier inherited from the prior
                # runtime. Do not replace an old endpoint with a newly
                # configured one, and do not re-add a source whose successful
                # recovery was already observed. A changed endpoint cannot
                # prove completion of the old transaction frontier.
                if not self.restart_pause_recovery_sources_initialized and sources:
                    self.restart_pause_recovery_sources.update(
                        (name, normalize_agent_base_url(source_url))
                        for name, source_url in sources.items()
                    )
                    self.restart_pause_recovery_sources_initialized = True
            self.enabled = enabled
            self.control_operation_id = operation_id
            if operation_id != previous_operation_id:
                self.pause_acknowledged_operation_id = None
                self.pause_acknowledged_at = None
            self.configuration_ready = configuration_ready
            self.poll_interval = poll_interval
            self.sources = sources

            for name, base_url in sources.items():
                if previous_sources.get(name) != base_url:
                    self._capture_outcomes.pop(name, None)
                self.backoff.setdefault(name, BACKOFF_INITIAL)
                self.next_attempt_at.setdefault(name, 0.0)
                source = self.source_status.setdefault(name, {})
                source.setdefault("last_success_at", None)
                source.setdefault("last_error", "")
                source.update({"base_url": base_url})

            for removed in set(self.source_status) - set(sources):
                self.source_status.pop(removed, None)
                self.backoff.pop(removed, None)
                self.next_attempt_at.pop(removed, None)
                self.probes.pop(removed, None)
                self._capture_outcomes.pop(removed, None)

            active = self.enabled and self.configuration_ready
            if active and not previous_enabled:
                self.recording_started_at = _utc_now()
                self.last_error = ""
                log.info("Recording enabled from web control")
            elif not active and previous_enabled:
                log.info("Recording disabled; recorder remains on standby")

            if previous_sources != sources:
                log.info("Recorder sources updated: %s", ", ".join(sorted(sources)) or "none")

            if not self.enabled:
                self.state = "draining"
                if self.pause_request_predates_runtime_id == operation_id:
                    self.message = (
                        "The disabled control request predates this Recorder process; "
                        "a new Start/Stop operation is required to prove a boundary."
                    )
                elif self.restart_pause_recovery_required:
                    self.message = (
                        "A prior-runtime pause requires successful source capture/recovery "
                        "before a new durable boundary can be acknowledged."
                    )
                else:
                    self.message = "Recording is disabled; waiting for capture work to drain."
            elif not self.configuration_ready:
                self.state = "error"
                self.message = "Recording is enabled, but recorder sources are not configured."
                self.last_error = self.message
            else:
                self.state = "recording"
                self.message = f"Recording {len(self.sources)} MTConnect source(s) by sequence."
        if checkpoint_aliases_changed:
            self.save_state()

    def _load_probe(
        self,
        *,
        source_name: str,
        client: MtconnectClient,
        instance_id: int,
        force: bool = False,
    ) -> ProbeModel:
        existing = self.probes.get(source_name)
        checkpoint = self.checkpoints.get(source_name)
        if existing is not None and not force:
            return existing
        xml_text = client.fetch_probe()
        probe = parse_probe(xml_text)
        self.store.store_probe(
            source_name=source_name,
            instance_id=instance_id,
            xml_text=xml_text,
            probe=probe,
        )
        self.probes[source_name] = probe
        if checkpoint and checkpoint.probe_sha256 and checkpoint.probe_sha256 != probe.sha256:
            self.store.record_event(
                source_name=source_name,
                event_type="probe_changed",
                payload={
                    "agent_instance_id": instance_id,
                    "previous_probe_sha256": checkpoint.probe_sha256,
                    "probe_sha256": probe.sha256,
                },
            )
        return probe

    def _commit_checkpoint(
        self,
        *,
        source_name: str,
        base_url: str,
        machine_id: str,
        instance_id: int,
        next_sequence: int,
        probe_sha256: str,
        stored: StoredBatch,
        count_raw_batch: bool = True,
    ) -> None:
        with self.lock:
            previous_checkpoint = self.checkpoints.get(source_name)
            checkpoint = SourceCheckpoint(
                source_name=source_name,
                base_url=base_url,
                machine_id=machine_id,
                agent_instance_id=instance_id,
                next_sequence=next_sequence,
                probe_sha256=probe_sha256,
                storage_aliases=(
                    list(previous_checkpoint.storage_aliases)
                    if previous_checkpoint is not None
                    else []
                ),
                last_raw_file=str(stored.raw_path),
                last_observation_file=str(stored.observation_path),
                last_normalized_file=str(stored.normalized_path),
                latest_values=stored.latest_values,
                updated_at=_utc_now(),
            )
            self.checkpoints[source_name] = checkpoint
            self.save_state()
            self.observations_written += stored.observation_count
            if count_raw_batch:
                self.raw_batches_written += 1
            self.last_commit_at = checkpoint.updated_at

    @observe_operation(
        "recorder-recovery",
        context=_recovery_observation_context,
        progress=lambda result, context: {
            "next_sequence_after": result,
            "advanced_sequences": result - int(context["next_sequence_before"]),
        },
    )
    def _recover_archived_batches(
        self,
        *,
        source_name: str,
        base_url: str,
        instance_id: int,
        expected: int,
        probe: ProbeModel,
        archive_source_names: tuple[str, ...] | None = None,
    ) -> int:
        """Finish raw batches that were archived before a crash.

        Normal capture consults one fixed recovery frontier per source/instance.
        An installation that predates the frontier performs one legacy archive
        scan and writes a clear frontier afterwards.  Complete state loss keeps
        the explicit full-scan rebuild path because no durable checkpoint exists
        from which a bounded next-batch lookup could start.
        """

        lookup_names = archive_source_names or (source_name,)
        frontier = RecorderRecoveryFrontier(self.store)
        full_rebuild = self.checkpoints.get(source_name) is None
        refs: list[tuple[str, Any]] = []
        legacy_names: set[str] = set()
        seen_manifests: set[Path] = set()

        for archive_source_name in lookup_names:
            if full_rebuild:
                archive_refs = self.store.iter_raw_batches(
                    source_name=archive_source_name,
                    instance_id=instance_id,
                )
                legacy_names.add(archive_source_name)
            else:
                lookup = frontier.lookup(
                    source_name=archive_source_name,
                    instance_id=instance_id,
                    expected=expected,
                )
                if lookup.initialized:
                    ref = lookup.ref
                    if ref is None and lookup.orphan is not None:
                        ref = self._register_orphan_archive(
                            lookup.orphan,
                            source_name=source_name,
                            archive_source_name=archive_source_name,
                            probe=probe,
                        )
                    archive_refs = [ref] if ref is not None else []
                else:
                    # Upgrade compatibility: pay the lifetime scan once, then
                    # persist a fixed clear frontier for all later healthy polls.
                    archive_refs = self.store.iter_raw_batches(
                        source_name=archive_source_name,
                        instance_id=instance_id,
                    )
                    legacy_names.add(archive_source_name)
            for ref in archive_refs:
                if ref.manifest_path in seen_manifests:
                    continue
                seen_manifests.add(ref.manifest_path)
                refs.append((archive_source_name, ref))

        while True:
            candidates = [
                (archive_source_name, ref)
                for archive_source_name, ref in refs
                if ref.first_sequence == expected
            ]
            if not candidates:
                for archive_source_name in legacy_names:
                    frontier.mark_clear(
                        source_name=archive_source_name,
                        instance_id=instance_id,
                        next_sequence=expected,
                    )
                return expected
            archive_source_name, ref = max(
                candidates,
                key=lambda item: (item[1].last_sequence, item[1].raw_sha256),
            )
            xml_text = self.store.read_raw_batch(ref)
            batch = parse_streams(
                xml_text,
                source_name=source_name,
                probe=probe,
                # M2: replay keeps the original receipt time from the manifest.
                received_at=ref.received_at,
                max_observations=MAX_OBSERVATIONS_PER_BATCH,
                max_sequence_span=MAX_SEQUENCE_SPAN,
            )
            if batch.header.instance_id != instance_id:
                raise MtconnectProtocolError(
                    f"Archived batch instance mismatch in {ref.raw_path}."
                )
            validate_batch_continuity(batch, expected)
            active_checkpoint = self.checkpoints.get(source_name)
            initial_values = (
                active_checkpoint.latest_values
                if active_checkpoint
                and active_checkpoint.agent_instance_id == instance_id
                and active_checkpoint.next_sequence == expected
                else {}
            )
            observation_kwargs = {
                "source_name": source_name,
                "batch": batch,
                "raw_sha256": ref.raw_sha256,
            }
            if getattr(self.store, "_publication_frontier_runtime_store", False):
                observation_kwargs.update(
                    {
                        "archive_source_name": archive_source_name,
                        "raw_path": ref.raw_path,
                        "manifest_path": ref.manifest_path,
                        "requested_from": ref.requested_from,
                        "received_at": ref.received_at,
                    }
                )
            observation_path = self.store.store_observation_batch(
                **observation_kwargs
            )
            normalized_path, latest_values = self.store.store_normalized_batch(
                source_name=source_name,
                batch=batch,
                initial_values=initial_values,
                raw_sha256=ref.raw_sha256,
            )
            machine_id = str(batch.observations[0].get("machine_id") or source_name)
            stored = StoredBatch(
                raw_path=ref.raw_path,
                observation_path=observation_path,
                normalized_path=normalized_path,
                raw_sha256=ref.raw_sha256,
                observation_count=ref.observation_count,
                latest_values=latest_values,
            )
            self._commit_checkpoint(
                source_name=source_name,
                base_url=base_url,
                machine_id=machine_id,
                instance_id=instance_id,
                next_sequence=batch.header.next_sequence,
                probe_sha256=probe.sha256,
                stored=stored,
                count_raw_batch=False,
            )
            expected = batch.header.next_sequence
            frontier.mark_clear(
                source_name=archive_source_name,
                instance_id=instance_id,
                next_sequence=expected,
            )
            log.warning(
                "[%s] recovered archived sequences %s-%s after an incomplete commit",
                source_name,
                batch.first_observation_sequence,
                batch.last_observation_sequence,
            )

    def _register_orphan_archive(self, orphan, *, source_name: str, archive_source_name: str, probe):
        """Write the manifest a crash prevented, from the archived bytes themselves (M1).

        The recovery pointer verified the bytes against its identity. They are parsed
        again with the original receipt time, checked against the pointer's bounds and
        registered under the same name, so the range is neither archived twice nor
        lost when the Agent no longer holds it.
        """
        archived = gzip.decompress(orphan.raw_path.read_bytes())
        xml_text = decode_archive_bytes(
            archived,
            orphan.raw_encoding,
            origin="archive-recovery",
            location=orphan.raw_path,
            errors=orphan.raw_decode_errors,
        )
        batch = parse_streams(
            xml_text,
            source_name=source_name,
            probe=probe,
            received_at=orphan.received_at,
            max_observations=MAX_OBSERVATIONS_PER_BATCH,
            max_sequence_span=MAX_SEQUENCE_SPAN,
        )
        if (
            batch.first_observation_sequence,
            batch.last_observation_sequence,
            batch.header.next_sequence,
            len(batch.observations),
        ) != (
            orphan.first_sequence,
            orphan.last_sequence,
            orphan.next_sequence,
            orphan.observation_count,
        ):
            raise MtconnectProtocolError(
                f"Archived batch does not match its recovery pointer: {orphan.raw_path}"
            )
        ref = self.store.store_raw_batch(
            source_name=archive_source_name,
            requested_from=orphan.requested_from,
            xml_text=xml_text,
            batch=batch,
        )
        if ref.raw_sha256 != orphan.raw_sha256:
            raise MtconnectProtocolError(
                f"Archived batch identity changed while it was registered: {orphan.raw_path}"
            )
        log.warning(
            "[%s] registered archived sequences %s-%s whose manifest a crash prevented",
            source_name,
            orphan.first_sequence,
            orphan.last_sequence,
        )
        return ref

    def _report_text_decoding(self, source_name: str, xml_text: str) -> None:
        """Record and (at most every 5 minutes) log a response decoded with substitutions (D1)."""
        notes = tuple(getattr(xml_text, "notes", ()))
        if not notes:
            return
        self.store.record_event(
            source_name=source_name,
            event_type="text_decoding_degraded",
            payload={
                "encoding": getattr(xml_text, "encoding", None),
                "encoding_source": getattr(xml_text, "encoding_source", None),
                "notes": list(notes),
            },
        )
        now = time.monotonic()
        if self._decoding_warned_until.get(source_name, 0.0) <= now:
            log.warning(
                "[%s] MTConnect response text decoded with substitutions (%s); the exact bytes are archived",
                source_name,
                "; ".join(notes),
            )
            self._decoding_warned_until[source_name] = now + 300.0

    def _advance_past_recorded_loss(
        self,
        *,
        source_name: str,
        base_url: str,
        machine_id: str,
        instance_id: int,
        next_sequence: int,
        probe_sha256: str,
    ) -> None:
        """Move the checkpoint past sequences already recorded as lost (D2).

        Without this, a loss at the end of the Agent's window was detected, fetched and
        recorded again on every poll until newer data arrived. The loss is a
        discontinuity, so the carried signal state is cleared as at every gap (E1): the
        next batch must not carry values from before the loss. A source without a
        checkpoint for this Agent instance -- a first capture, or an Agent restart whose
        first observation was lost -- gets one, so it stops refetching the loss (E6).
        """
        with self.lock:
            previous = self.checkpoints.get(source_name)
            if previous is not None and previous.agent_instance_id == instance_id:
                if previous.next_sequence >= next_sequence:
                    return
                checkpoint = replace(
                    previous,
                    next_sequence=next_sequence,
                    latest_values={},
                    updated_at=_utc_now(),
                )
            else:
                checkpoint = SourceCheckpoint(
                    source_name=source_name,
                    base_url=base_url,
                    machine_id=previous.machine_id if previous is not None else machine_id,
                    agent_instance_id=instance_id,
                    next_sequence=next_sequence,
                    probe_sha256=probe_sha256,
                    storage_aliases=list(previous.storage_aliases) if previous is not None else [],
                )
            self.checkpoints[source_name] = checkpoint
            self.save_state()
        RecorderRecoveryFrontier(self.store).mark_clear(
            source_name=source_name, instance_id=instance_id, next_sequence=next_sequence
        )

    def _current_header(self, client, *, source_name: str, checkpoint) -> StreamHeader:
        """Return the Agent's stream header, even when /current exceeds the limits (H1).

        /current is only used for its header. A very large current state -- one big
        table, say -- used to fail every poll before any sample was requested. The
        fallback reads just the Header of a one-sequence sample.
        """
        now = time.monotonic()
        if self._current_oversized_until.get(source_name, 0.0) <= now:
            try:
                header = parse_stream_header(client.fetch_current())
            except RecorderIngressLimitError as exc:
                # D2: warn once per episode and skip /current for a while, instead of
                # one failing request and one warning on every poll.
                if source_name not in self._current_oversized_until:
                    log.warning(
                        "[%s] /current exceeds a recorder ingress limit (%s); reading headers from "
                        "one-sequence samples, retrying /current every %d s",
                        source_name,
                        exc,
                        CURRENT_OVERSIZED_RETRY_SECONDS,
                    )
                self._current_oversized_until[source_name] = now + CURRENT_OVERSIZED_RETRY_SECONDS
            else:
                if self._current_oversized_until.pop(source_name, None) is not None:
                    log.info("[%s] /current is within the recorder ingress limits again", source_name)
                return header
        start = checkpoint.next_sequence if checkpoint is not None else 1
        return parse_stream_header_prefix(client.fetch_sample(from_sequence=max(1, start), count=1))

    def _fetch_within_limits(self, client, *, source_name: str, expected: int, probe, count: int = 0):
        """Fetch and parse from ``expected``, halving the count on ingress limits (H1).

        Returns ``(sample_xml, batch, count_used)``, or ``None`` when sequence
        ``expected`` alone exceeds the limits. The limits are never raised or bypassed.
        """
        count = max(1, min(count or BATCH_SIZE, BATCH_SIZE))
        while True:
            try:
                sample_xml = client.fetch_sample(from_sequence=expected, count=count)
                batch = parse_streams(
                    sample_xml,
                    source_name=source_name,
                    probe=probe,
                    max_observations=MAX_OBSERVATIONS_PER_BATCH,
                    max_sequence_span=MAX_SEQUENCE_SPAN,
                )
                return sample_xml, batch, count
            except RecorderIngressLimitError as exc:
                if exc.kind not in RecorderIngressLimitError.SIZE_KINDS:
                    # More observations or sequences than requested: the Agent
                    # ignored ``count``. That is a protocol violation, not a large
                    # observation, so nothing is skipped or recorded as lost.
                    raise
                if count == 1:
                    log.warning(
                        "[%s] sequence %s alone exceeds a recorder ingress limit (%s); recording it as lost",
                        source_name,
                        expected,
                        exc,
                    )
                    return None
                count = max(1, count // 2)
                log.info(
                    "[%s] /sample from %s exceeds a recorder ingress limit; retrying with count=%s",
                    source_name,
                    expected,
                    count,
                )

    def capture_source(self, source_name: str, base_url: str) -> CaptureResult:
        try:
            client = MtconnectClient(base_url, timeout=REQUEST_TIMEOUT)
            checkpoint = self.checkpoints.get(source_name)
            current_header = self._current_header(client, source_name=source_name, checkpoint=checkpoint)

            # Recover any raw batch that reached disk before a previous crash.
            if checkpoint is not None:
                archive_source_names = tuple(
                    dict.fromkeys([source_name, *checkpoint.storage_aliases])
                )
                archived_probe = None
                for archive_source_name in archive_source_names:
                    archived_probe = self.store.load_archived_probe(
                        source_name=archive_source_name,
                        instance_id=checkpoint.agent_instance_id,
                        probe_sha256=checkpoint.probe_sha256 or None,
                    )
                    if archived_probe is not None:
                        break
                if archived_probe is not None:
                    self._recover_archived_batches(
                        source_name=source_name,
                        base_url=base_url,
                        instance_id=checkpoint.agent_instance_id,
                        expected=checkpoint.next_sequence,
                        probe=archived_probe,
                        archive_source_names=archive_source_names,
                    )
                    self._clear_capture_drain_failures_after_recovery(
                        source_name,
                        base_url=base_url,
                    )
                    checkpoint = self.checkpoints.get(source_name)
                    if checkpoint and checkpoint.agent_instance_id == current_header.instance_id:
                        self.probes[source_name] = archived_probe

            # Fetch and archive the current model. This is also required when a
            # state file was lost but raw batches survived.
            current_probe = self._load_probe(
                source_name=source_name,
                client=client,
                instance_id=current_header.instance_id,
                force=(
                    checkpoint is None
                    or checkpoint.agent_instance_id != current_header.instance_id
                ),
            )

            if checkpoint is None:
                archived = self.store.iter_raw_batches(
                    source_name=source_name,
                    instance_id=current_header.instance_id,
                )
                if archived or any(
                    item.get("source_name") == source_name
                    and item.get("state") == "unresolved"
                    for item in self.capture_drain_failures
                ):
                    earliest = (
                        min(ref.first_sequence for ref in archived)
                        if archived
                        else current_header.first_sequence
                    )
                    self._recover_archived_batches(
                        source_name=source_name,
                        base_url=base_url,
                        instance_id=current_header.instance_id,
                        expected=earliest,
                        probe=current_probe,
                    )
                    self._clear_capture_drain_failures_after_recovery(
                        source_name,
                        base_url=base_url,
                    )
                    checkpoint = self.checkpoints.get(source_name)

            plan = plan_sequence(checkpoint, current_header)

            if plan.reason in {"agent_instance_changed", "sequence_regression"}:
                self.store.record_event(
                    source_name=source_name,
                    event_type=plan.reason,
                    payload={
                        "previous_instance_id": (
                            checkpoint.agent_instance_id if checkpoint else None
                        ),
                        "previous_next_sequence": (
                            checkpoint.next_sequence if checkpoint else None
                        ),
                        "agent_instance_id": current_header.instance_id,
                        "agent_first_sequence": current_header.first_sequence,
                        "agent_last_sequence": current_header.last_sequence,
                    },
                )
                checkpoint = None
                current_probe = self._load_probe(
                    source_name=source_name,
                    client=client,
                    instance_id=current_header.instance_id,
                    force=True,
                )

            if plan.gap_from is not None and plan.gap_to is not None:
                self.store.record_gap(
                    source_name=source_name,
                    instance_id=current_header.instance_id,
                    missing_from=plan.gap_from,
                    missing_to=plan.gap_to,
                    reason=plan.reason or "unknown",
                    agent_first_sequence=current_header.first_sequence,
                    agent_last_sequence=current_header.last_sequence,
                )
                with self.lock:
                    self.gaps_detected += 1
                log.error(
                    "[%s] unavoidable MTConnect gap: %s-%s (%s)",
                    source_name,
                    plan.gap_from,
                    plan.gap_to,
                    plan.reason,
                )

            expected = plan.requested_from
            batches = 0
            last_machine_id = source_name
            compatibility_values = (
                checkpoint.latest_values
                if checkpoint is not None
                and checkpoint.agent_instance_id == current_header.instance_id
                and plan.gap_from is None
                else {}
            )

            count_hint = BATCH_SIZE
            loss_recorded_through: int | None = None
            while batches < MAX_BATCHES_PER_CYCLE and not self.stop_event.is_set():
                if expected > current_header.last_sequence:
                    break

                fetched = self._fetch_within_limits(
                    client,
                    source_name=source_name,
                    expected=expected,
                    probe=current_probe,
                    count=count_hint,
                )
                if fetched is None:
                    # H1: this one sequence exceeds the finite ingress limits even
                    # when requested alone. Record it as an attributed loss and move
                    # on instead of retrying until the Agent buffer rolls over.
                    self.store.record_gap(
                        source_name=source_name,
                        instance_id=current_header.instance_id,
                        missing_from=expected,
                        missing_to=expected,
                        reason="recorder_ingress_limit",
                        agent_first_sequence=current_header.first_sequence,
                        agent_last_sequence=current_header.last_sequence,
                    )
                    with self.lock:
                        self.gaps_detected += 1
                    expected += 1
                    compatibility_values = {}
                    count_hint = 1
                    loss_recorded_through = expected
                    continue
                sample_xml, batch, used_count = fetched
                self._report_text_decoding(source_name, sample_xml)
                # Grow back towards BATCH_SIZE after a burst instead of re-probing it.
                count_hint = min(BATCH_SIZE, used_count * 2)

                if batch.header.instance_id != current_header.instance_id:
                    self.store.record_event(
                        source_name=source_name,
                        event_type="agent_instance_changed_during_fetch",
                        payload={
                            "previous_instance_id": current_header.instance_id,
                            "agent_instance_id": batch.header.instance_id,
                        },
                    )
                    raise MtconnectProtocolError(
                        "MTConnect Agent instance changed while a batch was being fetched."
                    )

                if expected < batch.header.first_sequence:
                    self.store.record_gap(
                        source_name=source_name,
                        instance_id=batch.header.instance_id,
                        missing_from=expected,
                        missing_to=batch.header.first_sequence - 1,
                        reason="agent_buffer_overflow",
                        agent_first_sequence=batch.header.first_sequence,
                        agent_last_sequence=batch.header.last_sequence,
                    )
                    with self.lock:
                        self.gaps_detected += 1
                    expected = batch.header.first_sequence
                    compatibility_values = {}

                if not batch.observations:
                    break

                validate_batch_continuity(batch, expected)
                # A cursorless recovery sample can report a newer Agent
                # frontier than the earlier /current response. Keep draining
                # against that observed frontier rather than declaring the
                # cycle caught up at the stale /current lastSequence.
                if batch.header.last_sequence >= current_header.last_sequence:
                    current_header = batch.header
                recovery_frontier = RecorderRecoveryFrontier(self.store)
                recovery_frontier.mark_pending(
                    source_name=source_name,
                    requested_from=expected,
                    xml_text=sample_xml,
                    batch=batch,
                )
                stored = self.store.store_batch(
                    source_name=source_name,
                    requested_from=expected,
                    xml_text=sample_xml,
                    batch=batch,
                    initial_values=compatibility_values,
                )
                first_record = batch.observations[0]
                last_machine_id = str(first_record.get("machine_id") or source_name)
                self._commit_checkpoint(
                    source_name=source_name,
                    base_url=base_url,
                    machine_id=last_machine_id,
                    instance_id=batch.header.instance_id,
                    next_sequence=batch.header.next_sequence,
                    probe_sha256=current_probe.sha256,
                    stored=stored,
                )
                recovery_frontier.mark_clear(
                    source_name=source_name,
                    instance_id=batch.header.instance_id,
                    next_sequence=batch.header.next_sequence,
                )
                expected = batch.header.next_sequence
                compatibility_values = stored.latest_values
                batches += 1
                log.info(
                    "[%s] committed sequences %s-%s (%s observations)",
                    source_name,
                    batch.first_observation_sequence,
                    batch.last_observation_sequence,
                    stored.observation_count,
                )

                if expected > current_header.last_sequence:
                    break

            if loss_recorded_through is not None:
                self._advance_past_recorded_loss(
                    source_name=source_name,
                    base_url=base_url,
                    machine_id=last_machine_id,
                    instance_id=current_header.instance_id,
                    next_sequence=expected,
                    probe_sha256=current_probe.sha256,
                )
            timestamp = _utc_now()
            with self.lock:
                source = self.source_status.setdefault(source_name, {})
                active_checkpoint = self.checkpoints.get(source_name)
                source.update(
                    {
                        "base_url": base_url,
                        "last_success_at": timestamp,
                        "last_error": "",
                        "agent_instance_id": current_header.instance_id,
                        "agent_first_sequence": current_header.first_sequence,
                        "agent_last_sequence": current_header.last_sequence,
                        "next_sequence": (
                            active_checkpoint.next_sequence if active_checkpoint else expected
                        ),
                        "machine_id": (
                            active_checkpoint.machine_id
                            if active_checkpoint
                            else last_machine_id
                        ),
                        "probe_sha256": current_probe.sha256,
                        "buffer_size": current_header.buffer_size,
                        "caught_up": expected > current_header.last_sequence,
                    }
                )
                self.backoff[source_name] = BACKOFF_INITIAL
                self.next_attempt_at[source_name] = 0.0
            return CaptureResult(source_name, True, "", transaction_complete=True)
        except Exception as exc:  # noqa: BLE001 - recorder must continue other sources
            error = f"{type(exc).__name__}: {exc}"
            with self.lock:
                delay = min(self.backoff.get(source_name, BACKOFF_INITIAL) * 2, BACKOFF_MAX)
                self.backoff[source_name] = delay
                self.next_attempt_at[source_name] = time.monotonic() + delay
                source = self.source_status.setdefault(source_name, {"base_url": base_url})
                source.update(
                    {
                        "base_url": base_url,
                        "last_error": error,
                        "next_retry_seconds": delay,
                    }
                )
            log.warning("[%s] recorder error: %s; retrying in %.1fs", source_name, error, delay)
            return CaptureResult(source_name, False, error, transaction_complete=False)

    def _harvest_capture_results(self) -> None:
        """Collect finished source work without waiting for a slower peer."""

        completed: list[
            tuple[str, str, Future[CaptureResult]]
        ] = []
        with self.lock:
            for source_name, (base_url, future) in list(self._capture_futures.items()):
                if not future.done():
                    continue
                self._capture_futures.pop(source_name, None)
                completed.append((source_name, base_url, future))

        if not completed:
            return

        outcomes: list[tuple[str, str, bool, bool]] = []
        for source_name, base_url, future in completed:
            try:
                result = future.result()
                if isinstance(result, CaptureResult):
                    if result.source_name != source_name:
                        raise RuntimeError(
                            "Capture result source identity does not match its worker."
                        )
                    ok = result.success
                    error = result.error
                    transaction_complete = result.transaction_complete
                else:
                    # Old in-process callers may still hand the worker a
                    # three-tuple. It remains health data, but it is not
                    # explicit proof of a completed restart-recovery cycle.
                    reported_source, ok, error = result
                    if reported_source != source_name:
                        raise RuntimeError(
                            "Capture result source identity does not match its worker."
                        )
                    transaction_complete = False
            except Exception as exc:
                ok = False
                error = f"{type(exc).__name__}: {exc}"
                transaction_complete = False
                with self.lock:
                    if self.sources.get(source_name) == base_url:
                        delay = min(
                            self.backoff.get(source_name, BACKOFF_INITIAL) * 2,
                            BACKOFF_MAX,
                        )
                        self.backoff[source_name] = delay
                        self.next_attempt_at[source_name] = time.monotonic() + delay
                        source = self.source_status.setdefault(
                            source_name,
                            {"base_url": base_url},
                        )
                        source.update(
                            {
                                "base_url": base_url,
                                "last_error": error,
                                "next_retry_seconds": delay,
                            }
                        )
                self._record_capture_drain_failure(
                    source_name,
                    exc,
                    scheduled_base_url=base_url,
                )
                log.exception("[%s] recorder source task escaped its error boundary", source_name)
            outcomes.append((source_name, base_url, ok, transaction_complete))

        with self.lock:
            for source_name, scheduled_url, ok, transaction_complete in outcomes:
                if ok and transaction_complete and self.restart_pause_recovery_required:
                    # Recovery is credited to the endpoint the worker actually
                    # completed against, even if a refresh has since repointed
                    # the logical source. The stale result must not update the
                    # replacement endpoint's health below.
                    endpoint = normalize_agent_base_url(scheduled_url)
                    recovery_requirement = (source_name, endpoint)
                    recovery_matched = recovery_requirement in self.restart_pause_recovery_sources
                    if not recovery_matched:
                        alias_owner = self._capture_alias_owner(source_name, endpoint)
                        if alias_owner:
                            recovery_requirement = (alias_owner, endpoint)
                            recovery_matched = recovery_requirement in self.restart_pause_recovery_sources
                    if recovery_matched:
                        self.restart_pause_recovery_sources.discard(recovery_requirement)
                    if recovery_matched and not self.restart_pause_recovery_sources and self.sources:
                        self.restart_pause_recovery_required = False
                current_url = self.sources.get(source_name)
                if current_url is None:
                    self._capture_outcomes.pop(source_name, None)
                    self.source_status.pop(source_name, None)
                    self.backoff.pop(source_name, None)
                    self.next_attempt_at.pop(source_name, None)
                    self.probes.pop(source_name, None)
                    continue
                if current_url != scheduled_url:
                    # A configuration refresh replaced this endpoint while its
                    # previous bounded transaction was draining. Do not let the
                    # stale result authorize health for the replacement source.
                    self._capture_outcomes.pop(source_name, None)
                    source = self.source_status.setdefault(source_name, {})
                    source.update(
                        {
                            "base_url": current_url,
                            "last_success_at": None,
                            "last_error": "",
                        }
                    )
                    self.backoff[source_name] = BACKOFF_INITIAL
                    self.next_attempt_at[source_name] = 0.0
                    continue
                self._capture_outcomes[source_name] = ok

            if not (self.enabled and self.configuration_ready and self.sources):
                return

            configured = set(self.sources)
            if any(self._capture_outcomes.get(name) is True for name in configured):
                self.state = "recording"
                self.message = f"Recording {len(self.sources)} MTConnect source(s) by sequence."
                self.last_error = ""
            elif all(self._capture_outcomes.get(name) is False for name in configured):
                self.state = "error"
                self.last_error = "No configured MTConnect source responded successfully."
                self.message = self.last_error

    def run_fetch_cycle(self) -> None:
        """Harvest completed sources and start due work without a global barrier."""

        self._harvest_capture_results()
        with self.lock:
            if not (self.enabled and self.configuration_ready and self.sources):
                return
            now = time.monotonic()
            due_sources = {
                name: url
                for name, url in self.sources.items()
                if name not in self._capture_futures
                and now >= self.next_attempt_at.get(name, 0.0)
            }
            for name, url in due_sources.items():
                self._capture_futures[name] = (
                    url,
                    self.executor.submit(self.capture_source, name, url),
                )
            if due_sources:
                self.capture_schedule_count += len(due_sources)
                self.last_capture_scheduled_at = _utc_now()

        # Fast sources may already have completed. Harvest them opportunistically,
        # but never wait for another source before returning to status publication.
        self._harvest_capture_results()

    def acknowledge_capture_pause(self) -> None:
        """Acknowledge one disabled control operation after all capture work drains.

        Capture futures include source reads, raw and derived store writes, and
        checkpoint commits. The acknowledgement is published only by the
        single runtime loop after it has harvested every finished future, so a
        status heartbeat cannot claim a boundary while capture work is active.
        """

        with self.lock:
            operation_id = self.control_operation_id
            if self.enabled or not operation_id:
                return
            if self.pause_request_predates_runtime_id == operation_id:
                self.state = "draining"
                self.message = (
                    "The disabled control request predates this Recorder process; "
                    "a new Start/Stop operation is required to prove a boundary."
                )
                return
            if self.restart_pause_recovery_required:
                self.state = "draining"
                self.message = (
                    "A prior-runtime pause requires successful source capture/recovery "
                    "before a new durable boundary can be acknowledged."
                )
                return
            if self._capture_futures:
                self.state = "draining"
                self.message = (
                    "Recording is disabled; waiting for "
                    f"{len(self._capture_futures)} capture task(s) to finish."
                )
                return
            if self._has_unresolved_capture_drain_failures():
                self.state = "draining"
                self.message = (
                    "A capture task escaped its error boundary; "
                    "the durable pause boundary is unproven."
                )
                return
            if self.pause_acknowledged_operation_id != operation_id:
                self.pause_acknowledged_operation_id = operation_id
                self.pause_acknowledged_at = _utc_now()
            self.state = "stopped"
            self.message = "Capture is paused; all scheduled capture work has drained."

    def publish_status(self, *, force: bool = False) -> None:
        now = time.monotonic()
        if not force and now - self.last_status_write < STATUS_INTERVAL:
            return
        self.last_status_write = now
        with self.lock:
            payload = {
                "schema": "fcp.mtconnect_recorder.status.v2",
                "heartbeat_at": _utc_now(),
                # Additive: existing readers ignore it, while a host updater can
                # prove which exact native process produced this heartbeat.
                "native_runtime": runtime_identity(),
                "federation": _federation_status(),
                "managed": MANAGED_MODE,
                "enabled": self.enabled,
                "configuration_ready": self.configuration_ready,
                "state": self.state,
                "message": self.message,
                "recording_started_at": self.recording_started_at,
                "sources": sorted(self.sources),
                "source_status": dict(self.source_status),
                # The capture transaction's observations are held in a worker
                # future until its raw store/checkpoint path returns. We do not
                # have an exact row count while one is still running, so keep
                # the legacy count unknown instead of publishing a false zero.
                "records_buffered": 0 if not self._capture_futures else None,
                "records_written": self.observations_written,
                "observations_written": self.observations_written,
                "raw_batches_written": self.raw_batches_written,
                "gaps_detected": self.gaps_detected,
                "capture_schedule_count": self.capture_schedule_count,
                "last_capture_scheduled_at": self.last_capture_scheduled_at,
                # Compatibility field: older status clients use this name for
                # the latest durable Recorder commit. Preserve its original
                # alias without manufacturing a timestamp for empty pauses.
                "last_flush_at": self.last_commit_at,
                "last_commit_at": self.last_commit_at,
                "capture_control": {
                    "operation_id": self.control_operation_id,
                    "requested_enabled": self.enabled,
                    "capture_scheduling": bool(
                        self.enabled
                        and self.configuration_ready
                        and self.sources
                        and not self.stop_event.is_set()
                    ),
                    "inflight_capture_tasks": len(self._capture_futures),
                    "drain_error_operation_id": self.capture_drain_error_operation_id,
                    "unresolved_drain_failures": sum(
                        item.get("state") == "unresolved"
                        for item in self.capture_drain_failures
                    ),
                    "acknowledged_operation_id": self.pause_acknowledged_operation_id,
                    "acknowledged_at": self.pause_acknowledged_at,
                    "pause_request_predates_runtime": bool(
                        self.control_operation_id
                        and self.pause_request_predates_runtime_id
                        == self.control_operation_id
                    ),
                    "restart_recovery_required": self.restart_pause_recovery_required,
                    "restart_recovery_pending_sources": len(
                        self.restart_pause_recovery_sources
                    ),
                    "durable_boundary": bool(
                        not self.enabled
                        and self.control_operation_id
                        and self.pause_acknowledged_operation_id
                        == self.control_operation_id
                        and not self._capture_futures
                        and not self._has_unresolved_capture_drain_failures()
                    ),
                },
                "last_error": self.last_error,
                "poll_interval_seconds": self.poll_interval,
                "request_timeout_seconds": REQUEST_TIMEOUT,
                "response_byte_limits": dict(RESPONSE_BYTE_LIMITS),
                "batch_size": BATCH_SIZE,
                "max_observations_per_batch": MAX_OBSERVATIONS_PER_BATCH,
                "max_sequence_span": MAX_SEQUENCE_SPAN,
                "max_batches_per_cycle": MAX_BATCHES_PER_CYCLE,
                "conditions_included": True,
                "raw_archive_enabled": True,
                "detailed_observation_archive_enabled": True,
                "wide_compatibility_jsonl_enabled": True,
                # Additive: existing readers ignore unknown keys, while an
                # operator whose host filesystem failed can see that a
                # heartbeat was lost rather than only finding a gap in the
                # file's timestamps.
                "status_publication_error": self.status_publication_error,
                # Also additive: whether each required background loop is
                # running, and whether it has been failing rather than idle.
                "workers": _worker_health(),
                "acceptance_observability": acceptance_observability_snapshot(),
            }
        try:
            _write_json_atomic(STATUS_FILE, payload)
        except OSError as exc:
            # The heartbeat is operational reporting, not capture state, and a
            # host filesystem failure while writing it must not decide this
            # process's lifecycle. Capture already contains its own I/O
            # failures inside the per-source boundary; letting the heartbeat
            # escape ended the run loop instead, and an escape from the
            # shutdown publish in ``run``'s ``finally`` replaced the real stop
            # reason and skipped stop-target cleanup.
            #
            # A supervised native recorder makes that concrete. Its supervisor
            # reads an operator stop from a graceful zero exit, so a failed
            # status write during Ctrl+C turned the operator's stop into a
            # nonzero exit and restarted capture behind them.
            #
            # Nothing is accepted silently and nothing is fabricated. The
            # failure is logged, carried into the next heartbeat that reaches
            # disk, and the published file itself stays exactly as stale as it
            # was -- which is what a host updater must read as "not proven
            # healthy", because freshness is judged from ``heartbeat_at``.
            reported = f"{type(exc).__name__}: {exc}"[:_MAX_STATUS_ERROR_CHARS]
            with self.lock:
                repeated = self.status_publication_error == reported
                self.status_publication_error = reported
            # A failing filesystem is usually still failing on the next cycle,
            # and a warning per heartbeat would answer one amplification with
            # another on the host that is already out of room. The condition is
            # announced when it appears or changes; while it persists unchanged
            # it stays at debug level.
            log.log(
                logging.DEBUG if repeated else logging.WARNING,
                "Recorder status heartbeat could not be written to %s: %s",
                STATUS_FILE,
                exc,
            )
            return
        with self.lock:
            self.status_publication_error = ""

    def run(self) -> None:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
        self.load_state()
        self.refresh_configuration(force=True)
        self.publish_status(force=True)

        log.info("Loss-aware MTConnect recorder started; managed=%s", MANAGED_MODE)
        log.info("Data directory: %s", DATA_DIR)
        log.info("Batch size: %s", BATCH_SIZE)
        if MANAGED_MODE:
            log.info("Control file: %s", CONTROL_FILE)
            log.info("Capability config file: %s", CONFIG_FILE)

        try:
            while not self.stop_event.is_set():
                cycle_started = time.monotonic()
                self.refresh_configuration()
                self.run_fetch_cycle()
                self.acknowledge_capture_pause()
                self.publish_status()

                if RUN_ONCE:
                    break

                with self.lock:
                    active = self.enabled and self.configuration_ready
                    interval = self.poll_interval if active else 0.25
                elapsed = time.monotonic() - cycle_started
                self.stop_event.wait(max(0.01, interval - elapsed))
        finally:
            # Do not cancel a source in the middle of raw-first/checkpoint-last.
            # A stop prevents another batch from starting inside capture_source;
            # the executor then drains every already-started/queued bounded task.
            self.executor.shutdown(wait=True, cancel_futures=False)
            self._harvest_capture_results()
            with self.lock:
                self.state = "stopped"
                self.message = "Recorder service is shutting down."
            self.publish_status(force=True)
            unregister_stop_target(self)
            log.info("Loss-aware MTConnect recorder stopped")

    def request_stop(
        self,
        signum: int | None = None,
        frame: Any = None,
        *,
        external: bool = False,
    ) -> None:
        del frame
        _record_stop_reason(
            EXTERNAL_STOP_REASON if external and signum is None else SIGNAL_STOP_REASON
        )
        if not self.stop_event.is_set():
            log.info(
                "Stopping recorder service (signal=%s, external=%s)",
                signum,
                external,
            )
            self.stop_event.set()


def run() -> None:
    runtime = RecorderRuntime()
    signal.signal(signal.SIGINT, runtime.request_stop)
    signal.signal(signal.SIGTERM, runtime.request_stop)
    runtime.run()


if __name__ == "__main__":
    run()
