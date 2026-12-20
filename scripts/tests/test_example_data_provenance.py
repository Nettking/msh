from __future__ import annotations

import hashlib
import shutil
import subprocess
from pathlib import Path

import pytest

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


def test_nested_files_need_an_entry_keyed_by_relative_path(tmp_path: Path) -> None:
    content = b"{}\n"
    root = _directory(tmp_path, _row("nested/sample.jsonl", content), {})
    nested = root / "example-data" / "nested"
    nested.mkdir()
    (nested / "sample.jsonl").write_bytes(content)
    (nested / "other.csv").write_bytes(b"a\n")
    assert check(root) == ["example-data/nested/other.csv has no entry in PROVENANCE.md"]


def test_symbolic_links_are_rejected(tmp_path: Path) -> None:
    root = _directory(tmp_path, "", {})
    target = tmp_path / "outside.jsonl"
    target.write_bytes(b"{}\n")
    try:
        (root / "example-data" / "link.jsonl").symlink_to(target)
    except OSError:
        pytest.skip("symbolic links are not available on this file system")
    assert check(root) == ["example-data/link.jsonl is a symbolic link; example data must be regular files"]


def test_register_entries_must_stay_inside_the_directory(tmp_path: Path) -> None:
    problems = check(_directory(tmp_path, _row("../outside.jsonl", b"{}\n"), {}))
    assert any("file must be a relative path inside example-data/" in problem for problem in problems)


def test_example_data_is_never_line_ending_converted() -> None:
    git = shutil.which("git")
    if git is None or not (REPOSITORY / ".git").exists():
        pytest.skip("needs a Git checkout")
    paths = ["example-data/2026-03-23.jsonl", "example-data/nested/new.csv"]
    result = subprocess.run(
        [git, "-C", str(REPOSITORY), "check-attr", "text", "--", *paths],
        capture_output=True,
        text=True,
        check=True,
    )
    lines = result.stdout.splitlines()
    assert len(lines) == len(paths)
    assert all(line.endswith(": text: unset") for line in lines)


def test_lf_content_registered_and_checked_out_with_lf_passes(tmp_path: Path) -> None:
    content = b'{"line": 1}\n{"line": 2}\n'
    assert check(_directory(tmp_path, _row("lf.jsonl", content), {"lf.jsonl": content})) == []


def test_crlf_conversion_of_registered_data_fails_and_says_why(tmp_path: Path) -> None:
    content = b'{"line": 1}\n{"line": 2}\n'
    converted = content.replace(b"\n", b"\r\n")
    (problem,) = check(_directory(tmp_path, _row("lf.jsonl", content), {"lf.jsonl": converted}))
    assert problem.startswith("example-data/lf.jsonl does not match the SHA-256")
    assert "line endings were converted" in problem


def test_data_that_genuinely_contains_crlf_is_verified_byte_for_byte(tmp_path: Path) -> None:
    content = b"a,b\r\n1,2\r\n"
    assert check(_directory(tmp_path, _row("crlf.csv", content), {"crlf.csv": content})) == []
    (tmp_path / "lf").mkdir()
    (problem,) = check(_directory(tmp_path / "lf", _row("crlf.csv", content), {"crlf.csv": content.replace(b"\r\n", b"\n")}))
    assert "line endings were converted" in problem


def test_binary_files_are_verified_byte_for_byte(tmp_path: Path) -> None:
    image = bytes(range(256)) * 4
    assert check(_directory(tmp_path, _row("plot.png", image), {"plot.png": image})) == []
    flipped = image[:100] + bytes([image[100] ^ 1]) + image[101:]
    (tmp_path / "flipped").mkdir()
    (problem,) = check(_directory(tmp_path / "flipped", _row("plot.png", image), {"plot.png": flipped}))
    assert problem == "example-data/plot.png does not match the SHA-256 recorded in PROVENANCE.md"


def test_deeply_nested_files_are_checked(tmp_path: Path) -> None:
    content = b"{}\n"
    root = _directory(tmp_path, _row("a/b/c/d/sample.jsonl", content), {})
    deep = root / "example-data" / "a" / "b" / "c" / "d"
    deep.mkdir(parents=True)
    (deep / "sample.jsonl").write_bytes(content)
    (deep / "unregistered.csv").write_bytes(b"x\n")
    assert check(root) == ["example-data/a/b/c/d/unregistered.csv has no entry in PROVENANCE.md"]


def test_missing_registered_file_is_an_error_only_when_presence_is_required(tmp_path: Path) -> None:
    root = _directory(tmp_path, _row("sample.jsonl", b"{}\n"), {})
    assert check(root) == []
    assert check(root, require_present=True) == [
        "example-data/sample.jsonl is registered in PROVENANCE.md but missing"
    ]


def test_register_keys_use_forward_slashes_on_every_platform(tmp_path: Path) -> None:
    problems = check(_directory(tmp_path, _row("a\\b.jsonl", b"{}\n"), {}))
    assert any("file must be a relative path inside example-data/" in problem for problem in problems)
