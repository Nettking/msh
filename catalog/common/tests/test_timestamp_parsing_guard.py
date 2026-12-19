"""Guard against reintroducing H5: telemetry timestamp columns must be parsed with an explicit format.

``pandas.to_datetime`` without ``format=`` infers a format from the first value and silently
coerces values that do not match it, which drops valid cppagent timestamps.
"""

from __future__ import annotations

import ast
from pathlib import Path

CATALOG = Path(__file__).resolve().parents[2]


def _violations() -> list[str]:
    found = []
    for path in sorted(CATALOG.rglob("*.py")):
        if "tests" in path.parts or path.name.startswith("test_"):
            continue
        source = path.read_text(encoding="utf-8")
        for node in ast.walk(ast.parse(source)):
            if not isinstance(node, ast.Call) or not node.args:
                continue
            name = node.func.attr if isinstance(node.func, ast.Attribute) else getattr(node.func, "id", "")
            if name != "to_datetime":
                continue
            argument = (ast.get_source_segment(source, node.args[0]) or "").casefold()
            keywords = {keyword.arg for keyword in node.keywords}
            if "timestamp" in argument and not keywords & {"format", "unit"}:
                found.append(f"{path.relative_to(CATALOG.parent)}:{node.lineno}")
    return found


def test_timestamp_columns_are_parsed_with_an_explicit_format() -> None:
    assert _violations() == []
