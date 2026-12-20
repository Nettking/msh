"""Guards against reintroducing H5.

* Every ``pandas.to_datetime`` call in catalog/ passes ``format`` or ``unit``, unless
  its argument is one scalar value: inferring a format from the first value silently
  turns valid cppagent timestamps into ``NaT``.
* No call outside ``catalog/common/timestamps.py`` coerces unusable values to ``NaT``
  (``errors="coerce"``), except for one scalar value or a calendar-date column of a day
  table. Telemetry timestamp columns go through ``parse_timestamp_series`` or
  ``coerce_timestamp_column``, which record every value they cannot use, so no row is
  lost without a trace.
"""

from __future__ import annotations

import ast
from collections.abc import Iterator
from pathlib import Path

CATALOG = Path(__file__).resolve().parents[2]
HELPERS = "catalog/common/timestamps.py"

#: (file, argument) pairs that parse one scalar value, where no row order exists.
SCALAR_CALLS = frozenset(
    {
        ("catalog/flask_app/services/chart_service.py", "window_end"),
        ("catalog/flask_app/services/chart_service.py", "window_start"),
        ("catalog/flask_app/services/overview_service.py", 'metadata.get("updated_at")'),
        ("catalog/flask_app/services/overview_service.py", 'metadata.get("created_at")'),
        ("catalog/flask_app/services/overview_service.py", "filter_end"),
        ("catalog/flask_app/services/playback_service.py", 'item["start"]'),
        ("catalog/flask_app/services/playback_service.py", 'item["end"]'),
        ("catalog/flask_app/services/playback_service.py", 'rec["start"]'),
        ("catalog/flask_app/services/playback_service.py", 'rec["end"]'),
        ("catalog/flask_app/services/playback_service.py", "previous_timestamp"),
        ("catalog/flask_app/services/playback_service.py", "current_timestamp"),
        ("catalog/flask_app/services/workflow_session_index.py", 'metadata.get("updated_at")'),
        ("catalog/flask_app/services/workflow_session_index.py", 'metadata.get("created_at")'),
        ("catalog/flask_app/services/workflow_session_index.py", 'filter_payload.get("end_date")'),
    }
)
#: Calendar-date columns of derived day tables, with what happens to unusable dates.
DATE_COLUMNS = {
    ("catalog/common/timeline_exports.py", 'normalized["date"]'): "falls back to the row timestamp's date",
    ("catalog/flask_app/routes.py", 'prepared["date"]'): "machine/day aggregate rows, not telemetry",
}


def _to_datetime_calls() -> Iterator[tuple[str, int, str, dict[str, str]]]:
    for path in sorted(CATALOG.rglob("*.py")):
        if "tests" in path.parts or path.name.startswith("test_"):
            continue
        source = path.read_text(encoding="utf-8")
        relative = path.relative_to(CATALOG.parent).as_posix()
        for node in ast.walk(ast.parse(source)):
            if not isinstance(node, ast.Call) or not node.args:
                continue
            name = node.func.attr if isinstance(node.func, ast.Attribute) else getattr(node.func, "id", "")
            if name != "to_datetime":
                continue
            keywords = {k.arg: ast.get_source_segment(source, k.value) or "" for k in node.keywords if k.arg}
            yield relative, node.lineno, ast.get_source_segment(source, node.args[0]) or "", keywords


def test_every_series_parse_has_an_explicit_format() -> None:
    violations = [
        f"{relative}:{line}: {argument}"
        for relative, line, argument, keywords in _to_datetime_calls()
        if not {"format", "unit"} & set(keywords) and (relative, argument) not in SCALAR_CALLS
    ]
    assert violations == []


def test_no_column_is_coerced_outside_the_recording_helpers() -> None:
    violations = [
        f"{relative}:{line}: {argument}"
        for relative, line, argument, keywords in _to_datetime_calls()
        if keywords.get("errors", "").strip("\"'") == "coerce"
        and relative != HELPERS
        and (relative, argument) not in SCALAR_CALLS
        and (relative, argument) not in DATE_COLUMNS
    ]
    assert violations == [], "use parse_timestamp_series or coerce_timestamp_column"


def test_allowlisted_calls_still_exist() -> None:
    present = {(relative, argument) for relative, _line, argument, _keywords in _to_datetime_calls()}
    stale = (SCALAR_CALLS | set(DATE_COLUMNS)) - present
    assert stale == set(), "remove allowlist entries that no longer match a call"
