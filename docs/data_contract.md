# Data contract

This document describes the data shapes FCP expects and the artifacts it creates. It is descriptive, not a promise that every historical file is clean. For session lifecycle and cache behavior, see [Workflow sessions](workflow_sessions.md). For external source synchronization, see [Source synchronization](source_synchronization.md).

## Raw telemetry input

Raw source telemetry is expected as JSON Lines (`*.jsonl`) under `data/` or another configured scan/input root. Each line should be a JSON object representing one telemetry sample.

Common fields used by shared code and scripts include:

- `timestamp` — parseable timestamp. Date discovery and filtering prefer this over filenames when present.
- machine identifier — one of `machine_id`, `machine`, or `resource` depending on source/script path.
- sequence number — commonly `sequence` when sequence-gap analyses are run.
- signal/context fields — examples include `Srpm`, `Sload`, `Sovr`, `Fovr`, `Frapidovr`, `execution`, `mode`, and `program`.

If records in a file do not contain parseable timestamps, some date discovery and filtering paths can fall back to dates encoded in filenames. This is a compatibility behavior for historical data, not the preferred contract.

## Multi-source telemetry input

FCP can now receive telemetry from more than one source system. Source-specific connectors must normalize records before writing JSONL under `data/` so that recursive JSONL discovery does not ingest vendor metadata or non-telemetry API dumps.

Recommended source landing layout:

```text
data/sources/<source-name>/jsonl/<optional-partitions>/<batch>.jsonl
data/source_state/<source-name>.json
```

Examples:

```text
data/sources/observer_phoenix/jsonl/2026-07-05.jsonl
data/sources/mtconnect_recorder/jsonl/IG500/<instance>/2026-07-05/seq-100-999-next-1000.jsonl
data/source_state/observer_phoenix.json
data/source_state/mtconnect_recorder_state.json
```

The `.jsonl` files are part of the telemetry corpus. The source-state `.json` files are not telemetry and store watermarks, source run metadata, and synchronization status.

For source connectors, the strongly recommended fields are:

- `timestamp` — UTC measurement timestamp.
- `machine_id` — stable machine identifier after source mapping.
- `source` — source name, for example `observer_phoenix` or `mtconnect_recorder`.
- `source_record_id` — stable source record key used for idempotent append/deduplication when available.
- `measurement_type` — source measurement family, for example `trend`.
- `value` and `unit` — scalar signal value and unit when the source record represents one scalar measurement.

Connectors may add source-specific fields such as `point_id`, `point_name`, `channel`, `channel_name`, `source_machine_path`, `alarm_info`, or MTConnect signal columns. Consumers should tolerate extra columns.

## MTConnect recorder contract

The active MTConnect recorder maintains two normalized representations in
addition to the immutable raw XML archive.

The FCP-compatible scan path contains one wide state snapshot per MTConnect
observation sequence:

```text
data/sources/mtconnect_recorder/jsonl/<source>/<instance>/<date>/seq-<first>-<last>-next-<next>.jsonl
```

Each observation updates its named signal and carries forward the latest known
values for the same machine. This preserves the wide columns expected by live,
playback, cache, and existing analysis code, such as `Srpm`, `execution`, and
`Xabs`. The latest-value map is part of the durable checkpoint and is reset after
an Agent instance change or a known sequence gap.

The complete normalized observation stream is stored separately as NDJSON so it
is not accidentally interpreted as wide telemetry:

```text
data/sources/mtconnect_recorder/observations/<source>/<instance>/<date>/seq-<first>-<last>-next-<next>.ndjson
```

Each detailed observation retains at least:

- `agent_instance_id` and `sequence`;
- the original observation `timestamp` and local `received_at` time;
- `data_item_id`, category, type, subtype, and complete observation attributes;
- original text value plus typed `value`;
- device UUID, component context, units, and the `/probe` SHA-256 used for enrichment.

The exact MTConnect `/sample` XML and model metadata are stored separately and
are not scanned as telemetry:

```text
data/sources/mtconnect_recorder/raw/<source>/<instance>/<date>/*.xml.gz
data/sources/mtconnect_recorder/probe/<source>/<instance>/*.xml.gz
data/sources/mtconnect_recorder/gaps/<source>/<instance>/*.json
```

The write order is raw XML, detailed observations, compatible wide snapshots,
and finally the durable checkpoint. On restart, archived-but-uncommitted raw
batches are replayed into deterministic output paths. If the Agent ring buffer
has already overwritten a required range, the recorder writes an explicit gap
record instead of silently advancing.

Since the December 2026 remediation, the raw archive keeps the received bytes, the
detailed observations carry `signal_key` and, when the Agent sent no timestamp,
`timestamp_missing`, and both wide views reset state at every discontinuity. See
[`specs/telemetry_semantics.md`](specs/telemetry_semantics.md) for the full rules and
which representation is authoritative.

## Normalized telemetry assumptions

Shared telemetry preparation normalizes the data enough for scripts to reuse it:

- timestamps are parsed and invalid timestamps can be dropped for timeline-oriented operations.
- machine IDs are stripped string values, with `unknown` used only where a machine column cannot be found.
- numeric signal fields are coerced to numeric values.
- unavailable textual context values are normalized before timeline/state inference.

Scripts may still impose their own additional requirements. When adding scripts, prefer using `catalog/common/` helpers instead of reimplementing parsing rules.

## Workflow session-filtered data

A workflow session stores its filtered raw JSONL copy under:

```text
results/workflows/<session-id>/data/
```

Filtering is based on `filter.start_date`, `filter.end_date`, and optional same-day `start_hour`/`end_hour` in `session_state.json`. The session config signature is derived from that filter payload and is used to decide whether filtered data and playback exports can be reused.

## Derived metrics artifact

Bootstrap/catch-up orchestration creates a compact shared metrics artifact under the workflow session data directory:

```text
results/workflows/<session-id>/data/_derived/basic_metrics.csv
```

It contains the compact columns needed by automatic health scripts: timestamp, machine, and sequence. This avoids repeated full JSONL parsing during bootstrap/catch-up.

## Playback-ready contract

A workflow session satisfies the playback-ready contract when:

1. `filter_result.matched_records` is greater than zero.
2. the workflow session filtered data directory exists.
3. `exports/timeline/timeline_rows.csv` exists or can be generated from the filtered data.
4. `exports/timeline/manifest.json` matches the workflow session filter signature and filtered-data generation timestamp when reusing cache.

The playback source schema requires at least:

- `timestamp`
- `machine_id`
- `state`

Timeline exports may include additional columns such as `date`, boolean state flags, `event_score`, `fired_rules`, signal columns, and context columns. Consumers should tolerate extra columns.

## Raw vs normalized validation

Health scripts often validate raw telemetry availability and sequence behavior. Playback validates normalized timeline fields. These checks answer different questions: a raw file can exist and still fail playback if timestamps, machine identifiers, or states cannot be normalized into the playback schema.

## Limitations

- Cache reuse is based on workflow session metadata signatures, timestamps, and output existence; it is not a full semantic validation of changed source data or changed script code.
- JSONL records with inconsistent field names may require script-specific handling.
- Filename-date fallback can include records without timestamps when the whole file has no parseable timestamp and the filename date is in scope.
- Source connectors are responsible for producing FCP-compatible JSONL. Non-telemetry source metadata should not be written as `.jsonl` under `data/`.
- MTConnect capture can only be complete while required observations remain in the Agent buffer. Any overwritten interval must be treated as an explicit gap.
