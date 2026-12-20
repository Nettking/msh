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

- `timestamp` is the Agent's observation time. An absent or empty XML timestamp
  produces `timestamp: null` and `timestamp_missing: true` in the detailed record.
  The recorder keeps `received_at` separate. Federation requires the same flag
  for a null timestamp.
- Nonempty whitespace is supplied but unreadable (PJ1). The detailed record
  retains the text as parsed from XML. Publication marks it invalid as below.
- An Agent timestamp that the storage contract cannot read (not RFC 3339, or without an
  offset) stays in the local files as sent. Publication sends it as missing
  (`timestamp: null`, `timestamp_missing: true`) and keeps the text in
  `timestamp_invalid`. Storage used to reject such a batch on every retry while the
  source's later batches waited behind it (E3).
- The storage contract reads a final lower-case `z` exactly as an upper-case `Z`; RFC 3339
  (section 5.6) allows both, and a lower-case `t`. Such a timestamp is published as sent
  (N4).
- `timestamp_invalid` follows the rule for every other published text field: printable
  text of at most 512 bytes is published as sent; anything else (control characters, lone
  surrogates, longer text, numbers, lists) is published JSON-escaped as ASCII and cut to
  512 characters. The local files keep the exact value (N4).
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
  Agent sent no timestamp. The timestamp stays null and receipt time stays separate.
- The canonical projection uses `timestamp_source = "observation"` for a readable
  Agent timestamp. Machine-time analyses must select those rows and check offsets
  separately because the projection assumes UTC for an omitted offset.
- For absent, empty or unreadable timestamps, the projection uses the manifest's
  recorded `received_at` and `timestamp_source = "batch"`. Only unreadable nonempty
  input sets `attributes.timestamp_invalid`, preserving the XML attribute text,
  including whitespace. If a needed receipt time is unusable, projection rejects
  that batch. Previously projected batches are skipped on replay. For consistent
  whitespace markers across versions, build a fresh projection in a separate store.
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
An orphaned archive that is unreadable, does not match its pointer, or no longer decodes to
the text its pointer records never committed: it is kept as
`.<name>.unregistered-<UTC time>`, an error is logged, and the range is fetched again. A
later set-aside archive never replaces an earlier one (E5).

Manifests and recovery pointers also record `decoded_sha256`, the SHA-256 of the text the
batch was parsed from. Replay fails when the recorded `raw_encoding` and
`raw_decode_errors` no longer turn the archived bytes into that text, so a changed setting
is detected instead of replayed silently as different text (E7). Manifests and pointers
written before this field existed are replayed as before. The digest is taken after leading
byte-order marks and surrounding whitespace are removed until nothing changes, at capture
and at replay alike; one pass at capture and two at replay rejected plain-text batches with
whitespace before a byte-order mark (N1).

Every component obtains a batch's identity from `archive_identity.archive_payload`,
Federation's recorder storage adapter included, which used to name a prepared delivery by
the text re-encoded as UTF-8 (N2). Received text keeps its received-bytes identity also when
it was created through the other package name of the recorder (`mtconnect_recorder` and
`catalog.mtconnect_recorder`).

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
An item without a name uses its id as its column name. When that id equals the name of
another data item of the device, the named item keeps the bare name, which analyses
select, and the unnamed item becomes `id[id]` (E4).

## Discontinuities and state (H3, M5)

- A discontinuity is a gap record, a skipped sequence, or an Agent instance change. In the
  mirror it is a jump in sequence numbers within one instance, which can only arise from
  a recorded gap because the recorder archives every sequence of a batch.
- Both wide views start from empty signal state after a discontinuity. A value reappears
  only when the Agent reports that data item again. Values are never carried across a
  gap and never populated retroactively.
- A sequence recorded as lost at the end of the Agent's window is a discontinuity too: the
  checkpoint moves past it with empty signal state, so the next batch carries nothing from
  before the loss (E1).
- Consequence for analyses: after a gap, slowly changing signals can be absent for a long
  time. That absence is informative, not random, and must be modelled or the affected
  window excluded; `scripts/assess_recorder_data_integrity.py` reports how long each
  channel stays unobserved after gaps.

## Ingress limits and loss accounting (H1)

The finite byte, element, depth, attribute and text limits are unchanged. When a response
exceeds a size limit the recorder halves the requested count; a sequence that exceeds the
limits on its own is recorded as a gap with reason `recorder_ingress_limit`, and the
checkpoint moves past it, so it is recorded once and not fetched again on every poll. A
source without a checkpoint for the Agent instance - a first capture, or an Agent restart
whose first observation is too large - gets one at that point (E6). An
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
RecursionError is not counted by that rule, because input nesting depth causes it and every
source can genuinely contain such input (E2). With a single source the rule cannot apply,
and an unexpected error is that source's quarantine.

A failed reconcile, of either kind, no longer stops delivery: rows already durable in the
outbox are delivered in the same cycle, and the cycle still reports `failing` with the
reconcile code (E2). Outbox faults are the exception, because delivery uses the outbox.

A local integrity error in one source's files - an unreadable or inconsistent publication
frontier record, raw archive or manifest - quarantines that source with
`recorder-local-integrity-error`, logged as an error. It used to end the cycle for every
source (R1). When every source (two or more) fails a local integrity check - an unreadable
publication state root, say - the fault is the environment, not one source's files: the
cycle fails with `recorder-publication-systemic-error`, and rows already in the outbox are
still delivered (N3). With a single source the rule cannot apply: the source is quarantined,
logged as an error, and the cycle reports `degraded`.

A cycle reconciles only when capture commits or the quarantine retry is due. Every cycle
reports the sources the latest completed reconcile quarantined, until a reconcile finds
them healthy, so an idle recorder keeps reporting `degraded` while a source stays fenced
(Q1). After a restart that holds from the first reconcile. Alert on `failing` and
`degraded`, and on increases of the health snapshot's `quarantined_sources` and
`retired_batches`: a withdrawn row keeps the state `degraded` until it is reinstated, so the
state alone does not show a new quarantine. Each quarantining reconcile also logs one error
line naming the source.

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

## Free-space floor

Recorder writes, the outbox's included, are admitted only while the data volume keeps its
free-space reserve: by default 10 GiB critical, 12 GiB pressure and 16 GiB warning (M6). A
host can move these levels with `FCP_FREE_SPACE_CRITICAL_GIB`, `FCP_FREE_SPACE_PRESSURE_GIB`
and `FCP_FREE_SPACE_WARNING_GIB` (GiB, decimals allowed; critical at least 1 GiB, and
critical <= pressure <= warning; an invalid setting is logged and the defaults apply).

## Upgrade order and rollback

- Upgrade storage and mirror nodes before recorders. A mirror from before the remediation
  rejects `timestamp: null`, which a remediated recorder publishes for missing and
  unreadable Agent timestamps; that recorder's publication would wait until the mirror is
  upgraded (D7).
- The upgrade does not rewrite rows already in a recorder's outbox: a re-derived chunk
  keeps the outbox version. A batch enqueued before the upgrade with an Agent timestamp
  storage cannot read, or a re-derived chunk storage refuses (R2), is rejected on every
  attempt and holds back its dataset. Resolve such rows with
  `scripts/recorder_outbox_rows.py` once every storage and mirror node runs the new version
  (N5). Use the repository root and the matching environment. Listing and dry runs
  are read-only. Before any confirmed withdrawal or reinstatement, pause all publishers
  using that outbox and finish in-flight requests. Reconcile uncertain results with
  storage first. A transaction protects local state, but a remote commit may already
  have happened. Resume only after verifying the outcome.
  1. List the rows storage has rejected:
     `python -m scripts.recorder_outbox_rows list --outbox <outbox.sqlite3> --created-before <time of the upgrade, with its UTC offset>`.
     The database is opened read-only. Each line names the row, dataset, sequence range,
     attempts, enqueue time, and the code and payload field of its last error; never
     observation content or error text. Keep the output local.
  2. A timestamp rejection shows `error=invalid-request` (production storage) or
     `error=invalid-telemetry-timestamp` (a local mirror) with
     `field=content.observations[<n>].timestamp`. Only a row that storage rejected for its
     payload can be retired: `invalid-request` or a storage-contract code for a field of
     the content, or `idempotency-conflict` for its identity (R2). A row waiting behind it,
     a pending acknowledgement, a failure storage reported as retryable and one raised on
     the way to storage (routing, authority, capacity) are refused (N5-a).
  3. Show what would happen with
     `retire --outbox <outbox.sqlite3> --outbox-id <id> --expect-error <code>`; this reads
     only. Then repeat with `--yes`. The withdrawal is one transaction that re-checks that
     the row is still pending with the same code, field and content. Below the free-space
     floor the write is refused with a message (N5-b). Keep the output of each withdrawal
     as the record of the withdrawn range.
  4. The dataset's later rows are delivered in the next cycle. The withdrawn batch stays in
     the local archive and is not enqueued again. Publication health reports `degraded`
     until the row is returned to delivery with
     `reinstate --outbox <outbox.sqlite3> --outbox-id <id> --yes`.
- **Before downgrading any recorder (RB1-b)**, quiesce capture and commit the final
  checkpoint. Preserve it. Let the remediated publisher reconcile and deliver while
  storage and mirrors remain upgraded. A full 64-marker page that made progress now
  schedules another bounded pass even when the checkpoint stops changing. Do not infer
  completion from health, an empty outbox or a compatibility check alone.
  1. Resolve blocked migrations, quarantines and delivery failures. Once drained,
     quiesce all writers, including publisher and operator tools. Where capture and
     publication share a lifecycle, quiesce upstream input first or keep the new
     version until safe separation is possible. Do not stop services as a test.
  2. Use the actual recorder data root, final checkpoint, outbox and destination
     identities. From the remediated checkout run on every recorder, keeping
     identifiers and output local:

     ```text
     python -m scripts.recorder_outbox_rows rollback-ready --quiesced --data-dir <data> --checkpoint <checkpoint.json> --outbox <outbox.sqlite3> --session-id <session> --group-id <group> --recorder-node-id <node>
     ```

     This offline check reads metadata and local receipts. It checks all discovery
     markers, active migrations, checkpoint coverage, raw file and manifest pairs,
     and compacted completion receipts across sources and instances. Active ranges
     and recorded gaps must reach the checkpoint continuously from the earliest
     surviving evidence. Prefix loss cannot be excluded from that evidence alone.
     Corrupt receipts, unsupported schema, uncompacted legacy completions and
     ambiguous overlap block the check. It reads no
     observation payloads. Budget a metadata scan of the archive and indexed receipt
     lookups. The quiescence flag is an operator assertion, not a lock. No writes
     may resume between checking and downgrade. Repeat after any change.
  3. Require exit 0 everywhere. Exit 3 or any error blocks downgrade. Unsupported
     layouts, missing evidence, previous instances without receipts, superseded
     raw variants without receipts, destination changes or withdrawn rows require
     investigation. Keep the new version and preserve evidence. Never remove
     markers or fabricate receipts to pass. This check establishes local delivery
     records, not continuing remote availability.
  4. Run `python -m scripts.recorder_outbox_rows rollback-check --outbox <outbox.sqlite3>`
     before recorder downgrade and again after it, before downgrading storage and
     mirrors (RB1). Require exit 0. This narrower check flags queued null or lower-case
     z timestamps incompatible with old storage. Exit 3 requires investigation on
     the upgraded stack. An old publisher can enqueue unreadable text rejected by
     both versions. Rolling forward alone cannot rewrite such a payload.
- The mirror's views follow the rules of the version that last wrote them (RB2). A mirror
  from before the remediation carries values across gaps (H3), drops the missing-timestamp
  flag and uses the old signal columns (M3), so do not use mirror views written while it
  runs. The telemetry product service (`FederatedTelemetryProductBridge`) rebuilds every
  view from the mirror's verified index in the first synchronisation pass after it starts
  with readable coordinator status from the relay, even if storage is unavailable. After rolling forward,
  confirm that this has happened, or rebuild with
  `python -c "from pathlib import Path; from catalog.federation.telemetry_mirror import FederatedTelemetryMirror as M; print(M(Path('<mirror directory>')).rebuild_materializations())"`.
- Data captured while a recorder runs the old code follows the old rules: receipt time
  substituted for a missing Agent timestamp (L1), non-UTF-8 responses mis-decoded (M1),
  oversized items stalling a source (H1) and malformed timestamps blocking delivery (E3). Treat a rollback window as its own period in
  analyses.
- Raw archives written by the remediated recorder hold the exact bytes the Agent sent,
  which need not be UTF-8, and lenient archives (`raw_decode_errors: "replace"`). Code
  from before the remediation decodes every archive as UTF-8 and cannot replay either kind
  (D7, E7). After a rollback, keep the checkpoint state, because a lost checkpoint starts a
  replay; if a replay is needed, run it with the remediated code. Ordinary capture after a
  rollback does not replay and is not affected.

## Known limitations

- An Agent that ignores `count` loses every sequence of an oversized window, not only the
  oversized one (D3); conforming Agents are not affected.
- If the checkpoint is lost as well as a raw archive's manifest, the archived range is
  recorded as lost although its bytes are kept (D5).
- A raw manifest without `received_at` (none of the current versions writes one) replays
  with the replay time as receipt time and is filed under the replay day (E8).
- A chunk whose re-derived content differs from what storage already holds is refused by
  storage; its dataset waits behind it until an operator withdraws it with the outbox tool
  (R2, N5).
- A withdrawn row's sequences are missing from the federated mirror; the local archive keeps
  them. Publishing such a batch's normalised content under a new identity (a repair rather
  than a withdrawal) is not implemented (N5).
- The storage contract reads timestamps with Python's `datetime.fromisoformat` after mapping
  the `Z` or `z` designator to `+00:00`, as it did before the remediation. It therefore also
  accepts ISO 8601 forms outside RFC 3339 (basic format, week dates, no seconds, a space
  separator, more than six fractional digits) and a stray `z` before an offset. Publisher
  and storage use the same function, so no batch is held back by it; a consumer with a
  stricter RFC 3339 parser can refuse such values (pre-existing).
- The canonical projection gives rows without an Agent timestamp the batch receive time
  (`timestamp_source = "batch"`, R3).
- After an Agent restart, archives of the previous instance that were not yet published
  are not published (pre-existing).
- `source_record_id` contains the observation's position in the response (L3); deduplicate
  on Agent instance and sequence.
- Incorrect CNC machine clocks are a known property of the data; this specification does
  not correct them.
- The canonical projection reads an Agent timestamp without an offset as UTC, while the
  storage contract publishes it as missing with `timestamp_invalid` (E3). Both read the
  `Z`/`z` designator with one shared rule (`catalog.common.time_utils`). A timestamp the
  projection cannot read no longer rejects its batch: the observation is projected with the
  batch time (`timestamp_source = "batch"`) and keeps the text in the attribute
  `timestamp_invalid` (PJ1).
- Capture refuses a response the XML parser cannot read after one normalisation pass, such
  as a byte-order mark and whitespace before an XML declaration, on every poll; the source
  stalls (pre-existing on every version, N1-r). One leading byte-order mark is accepted.
