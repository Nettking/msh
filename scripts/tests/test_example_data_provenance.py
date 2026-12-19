from __future__ import annotations

import hashlib
from pathlib import Path

from scripts.check_example_data_provenance import check

REPOSITORY = Path(__file__).resolve().parents[2]
HEADER = "| File | SHA-256 | Origin | Classification | Classified by | Date |\n| --- | --- | --- | --- | --- | --- |\n"


def _directory(tmp_path: Path, register_rows: str | None, files: dict[str, bytes]) -> Path:
    directory = tmp_path / "example-data"
    directory.mkdir()
    (directory / "README.md").write_text("Synthetic fixture.\n", encoding="utf-8")
    if register_rows is not None:
        (directory / "PROVENANCE.md").write_text("# Register\n\n" + HEADER + register_rows, encoding="utf-8")
    for name, content in files.items():
        (directory / name).write_bytes(content)
    return tmp_path


def _row(name: str, content: bytes, *, origin: str = "Synthetic", date: str = "2026-12-19") -> str:
    digest = hashlib.sha256(content).hexdigest()
    return f"| `{name}` | `{digest}` | {origin} | Public example data | The researcher | {date} |\n"


def test_repository_example_data_has_provenance() -> None:
    assert check(REPOSITORY) == []


def test_registered_file_with_matching_digest_passes(tmp_path: Path) -> None:
    content = b'{"synthetic": true}\n'
    assert check(_directory(tmp_path, _row("sample.jsonl", content), {"sample.jsonl": content})) == []


def test_unregistered_file_is_rejected(tmp_path: Path) -> None:
    problems = check(_directory(tmp_path, "", {"new-capture.jsonl": b"{}\n"}))
    assert problems == ["example-data/new-capture.jsonl has no entry in PROVENANCE.md"]


def test_changed_content_invalidates_the_classification(tmp_path: Path) -> None:
    root = _directory(tmp_path, _row("sample.jsonl", b"original\n"), {"sample.jsonl": b"replaced\n"})
    assert check(root) == ["example-data/sample.jsonl does not match the SHA-256 recorded in PROVENANCE.md"]


def test_missing_register_is_rejected_when_data_is_present(tmp_path: Path) -> None:
    assert check(_directory(tmp_path, None, {"sample.jsonl": b"{}\n"})) == ["example-data/PROVENANCE.md is missing"]


def test_incomplete_entry_is_rejected(tmp_path: Path) -> None:
    content = b"{}\n"
    problems = check(_directory(tmp_path, _row("sample.jsonl", content, origin="", date="19.12.2026"), {"sample.jsonl": content}))
    assert any("date must be YYYY-MM-DD" in problem for problem in problems)
    assert any("origin is empty" in problem for problem in problems)


def test_registered_file_left_out_of_an_archive_passes(tmp_path: Path) -> None:
    assert check(_directory(tmp_path, _row("sample.jsonl", b"{}\n"), {})) == []
