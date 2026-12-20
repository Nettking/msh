# Telemetry semantics and representation authority

Status: proposed with the post-audit remediation branch (December 2026). It states what
each recorder representation means, which one is authoritative, and the rules that the
remediation made explicit. It does not change historical files.

## Representations and authority

| Representation | Location | Role |
| --- | --- | --- |
| Raw archive | `raw/<source>/<instance>/<date>/*.xml.gz` + `.manifest.json` | Authoritative for what the Agent sent. Since the remediation the archive holds the received bytes verbatim; `raw_encoding` in the manifest names the decoding used. Older archives hold a UTF-8 re-encoding. |
| Probe archive | `probe/<source>/<instance>/*.xml.gz` | Device model used to interpret observations (UTF-8 re-encoding of correctly decoded text). |
| Detailed observations | `observations/<source>/<instance>/<date>/*.ndjson` | Authoritative observation records: one line per sequence, lexical `native_value`, typed `value`, Agent `timestamp`, `received_at`. |
| Gap records | `gaps/<source>/<instance>/gap-<from>-<to>.json` | Authoritative for discontinuities. Reasons: `agent_buffer_overflow`, `recorder_ingress_limit`, plus planning reasons such as Agent restarts. |
| Recorder wide view | `jsonl/<source>/<instance>/<date>/*.jsonl` | Derived, reproducible from the two authoritative layers. One row per sequence with carried state. |
| Federation mirror view | mirror `*.jsonl` | Derived from published observations; same row contract as the recorder wide view. |

Analyses that need defensible provenance should start from detailed observations plus
gap records. The wide views are conveniences.

## Timestamps (H5, L1)

- `timestamp` is the Agent's observation time, ISO 8601 / RFC 3339, UTC. If the Agent
  sent none, `timestamp` is `null` and `timestamp_missing` is `true`; the receive time is
  never substituted. Federation accepts a `null` timestamp only together with
  `timestamp_missing: true`.
- `received_at` is the time the recorder received the batch. Replays keep the original
  value from the raw manifest (M2).
- Consumers parse every value independently as ISO 8601, never with a format inferred
  from the first row. `catalog.common.timestamps.parse_timestamps` implements the policy:
  offsets are converted to UTC, so day boundaries are UTC days; values without an offset,
  including date-only values, are interpreted as UTC (or rejected with `naive="reject"`);
  lower-case `t` and `z` are accepted (RFC 3339 section 5.6); and every invalid value is
  counted. Leap seconds (`23:59:60`) cannot be represented and count as malformed. Numbers
  are refused because their unit is ambiguous, except that a numeric column without any
  values counts as missing.
- Series are always parsed with an explicit `format` or `unit`. A guard test
  (`catalog/common/tests/test_timestamp_parsing_guard.py`) fails on any `to_datetime` call
  without one, except for an explicit list of single-value calls.
- Recorder storage files a batch under the day of its first observation's Agent timestamp,
  or of its receive time when the Agent sent none, never under the clock day.
- Wide rows (recorder and Federation mirror) carry `timestamp_missing: true` when the
  Agent sent no timestamp; `timestamp` stays `null` and `received_at` is kept separately.
  The canonical projection is the one representation that needs a time for every row: it
  uses the batch receive time and marks the row `timestamp_source = "batch"`; consumers
  that need machine time must keep only `timestamp_source = "observation"`.
- Telemetry timestamp columns are parsed with `parse_timestamp_series` or
  `coerce_timestamp_column`. Neither loses a row silently: every unusable value is counted
  by reason (missing, malformed, naive-rejected, numeric), the first 20 keep their index
  and original value in `attrs["timestamp_anomalies"]`, and one log line names the caller.
  Original values are never logged. A guard test rejects `errors="coerce"` parsing
  anywhere else, except single scalars and two calendar-date columns of day tables.

## Decoding (M1)

Response bytes are decoded in RFC 7303 order (section 3.2): a byte-order mark is
authoritative when present, otherwise the HTTP `charset` parameter, otherwise the XML
declaration, otherwise UTF-8. ISO-8859-1 is never assumed for `text/xml`. The raw archive
keeps the received bytes and their encoding, and crash recovery identifies archived batches
by the SHA-256 of those bytes. A raw manifest whose encoding is unknown, or does not decode
the archived bytes, is a protocol error.

Batch identity has one implementation, `catalog/mtconnect_recorder/archive_identity.py`.
Storage, the recovery frontier, admission planning, replay and the canonical projection
obtain it there, and Federation publication carries the manifest's `raw_sha256`. Archives
written before M1 are UTF-8 re-encodings and keep their identity. If a crash leaves a raw
archive without its manifest, recovery verifies the bytes against the recovery pointer and
registers them instead of fetching the range again, so the range is neither archived twice
nor lost after an Agent buffer rollover. Pointers written before this change lack the
encoding and receipt time needed for that and keep the previous behaviour (fetch again).
An orphaned archive that is unreadable or does not match its pointer never committed: it
is kept as `.<name>.unregistered`, an error is logged, and the range is fetched again.

## Values (M4)

- `native_value` is the exact text the Agent sent.
- For SAMPLE observations, which are measurements, `value` is a number for any decimal or
  exponent text, leading zeros included (`0012.500` is 12.5).
- For other categories, `value` is a number only for canonical decimal text. Text with
  leading zeros (for example the program `0012`) and exponent notation (`1E5`) stay text.
- In every category `NaN` and infinities stay text, and integers beyond 2^53 stay text.
- Numeric EVENT values such as feed override, and SAMPLE values such as spindle speed
  and load, are typed as before.
- Every written file is strict JSON, compact checkpoints included.

## Signal identity (M3)

Each observation carries `signal_key`, the column it occupies in both wide views: the data
item's name when it identifies one data item of the device, otherwise
`name[data_item_id]`. Names that would overwrite a row field (`timestamp`, `sequence`,
`machine_id` and the other row keys) are escaped as `__fcp_signal__<name>`.

Compatibility: on single-path machines `Fovr`, `Srpm` and `Sload` keep their columns.
Where two data items of one device share a name, the columns are `name[data_item_id]`.
An item without a name uses its id as its column name, and names and such ids share one key
space: a named item whose name equals another item's id also becomes `name[data_item_id]`.

## Discontinuities and state (H3, M5)

- A discontinuity is a gap record, a skipped sequence, or an Agent instance change. In the
  mirror it is a jump in sequence numbers within one instance, which can only arise from
  a recorded gap because the recorder archives every sequence of a batch.
- Both wide views start from empty signal state after a discontinuity. A value reappears
  only when the Agent reports that data item again. Values are never carried across a
  gap and never populated retroactively.
- Consequence for analyses: after a gap, slowly changing signals can be absent for a long
  time. That absence is informative, not random, and must be modelled or the affected
  window excluded; `scripts/assess_recorder_data_integrity.py` reports how long each
  channel stays unobserved after gaps.

## Ingress limits and loss accounting (H1)

The finite byte, element, depth, attribute and text limits are unchanged. When a response
exceeds a size limit the recorder halves the requested count; a sequence that exceeds the
limits on its own is recorded as a gap with reason `recorder_ingress_limit`, and the
checkpoint moves past it, so it is recorded once and not fetched again on every poll. An
Agent that ignores `count` cannot be asked for a smaller window: each sequence of a window
that exceeds the limits is then recorded as lost with that reason, not only the oversized
one. While `/current` exceeds a limit, headers come from one-sequence samples and
`/current` is retried every 300 s; a warning is logged once per episode.

A response is never refused for its text encoding: unknown labels are skipped in RFC 7303
order, and invalid bytes are decoded as U+FFFD. The exact bytes are archived either way,
the manifest records `raw_decode_errors: "replace"` so replay decodes the same way, and a
`text_decoding_degraded` event is recorded. A batch whose first timestamp is malformed is
filed under its receive day instead of failing; the timestamp itself is stored as sent.

## Publication faults (H4)

A fault in one source's archive quarantines that source: the cycle report says
`degraded`, the log names the source, code and batch identity, other sources keep
publishing, and the source is reconciled again after `quarantine_retry_seconds` (60 s)
even without new capture. A systemic fault - the outbox, its backing resource, or a
contract-level code - ends the cycle: the report says `failing` with the code, the log
records it once per change of code, and the next cycle retries from durable state. The
same unexpected error in every source (two or more) points at code or environment rather
than at one archive, so it also fails the cycle, with `recorder-publication-systemic-error`.

## Checkpoints (M2)

A missing checkpoint starts recovery from the durable archive. A corrupt checkpoint is
copied aside (`state.json.corrupt-<UTC stamp>`) and reported before recovery. An unreadable
checkpoint is retried and then fails the service rather than triggering a replay.

## Historical data and migration

- Nothing in this change rewrites historical files. Derived files written before the
  remediation keep their old semantics: numeric coercion of identifiers, possible bare
  `NaN`, carried state across gaps in mirror output, merged same-named columns on
  multi-path machines, and possibly replay-time `received_at`.
- To obtain current semantics for old data, re-derive into a new location from the raw
  archive and gap records with the remediated code, record the commit used, and keep the
  old files. A replay under a newer code version re-derives with the newer rules.
- Consolidated analytical repositories should not mix wide views derived by different code
  versions, and should carry detailed observations plus gap records as the primary layer.
