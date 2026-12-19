"""Guard against reintroducing H5: Series are parsed with an explicit format.

``pandas.to_datetime`` without ``format=`` infers a format from the first value and silently
coerces values that do not match it, which drops valid cppagent timestamps. Every call in
catalog/ must pass ``format`` or ``unit`` unless its argument is a single scalar value,
listed below with the reason.
"""

from __future__ import annotations

import ast
from pathlib import Path

CATALOG = Path(__file__).resolve().parents[2]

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
        ("catalog/flask_app/services/workflow_session_index.py", 'metadata.get("updated_at")'),
        ("catalog/flask_app/services/workflow_session_index.py", 'metadata.get("created_at")'),
        ("catalog/flask_app/services/workflow_session_index.py", 'filter_payload.get("end_date")'),
    }
)


def _violations() -> list[str]:
    found = []
    for path in sorted(CATALOG.rglob("*.py")):
        if "tests" in path.parts or path.name.startswith("test_"):
            continue
        source = path.read_text(encoding="utf-8")
        relative = path.relative_to(CATALOG.parent).as_posix()
        for node in ast.walk(ast.parse(source)):
            if not isinstance(node, ast.Call) or not node.args:
                continue
            name = node.func.attr if isinstance(node.func, ast.Attribute) else getattr(node.func, "id", "")
            if name != "to_datetime" or {keyword.arg for keyword in node.keywords} & {"format", "unit"}:
                continue
            argument = ast.get_source_segment(source, node.args[0]) or ""
            if (relative, argument) not in SCALAR_CALLS:
                found.append(f"{relative}:{node.lineno}: {argument}")
    return found


def test_every_series_parse_has_an_explicit_format() -> None:
    assert _violations() == []
