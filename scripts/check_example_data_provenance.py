"""Require a provenance entry for every file shipped in ``example-data/``.

Each data file below ``example-data/``, including files in subdirectories, must be listed
in ``example-data/PROVENANCE.md`` by its path relative to that directory, with its SHA-256,
origin, classification, who classified it and when. The check binds a classification to
exact content: if a file changes, its entry must be reviewed again. Symbolic links are
rejected, because their targets are outside the check's control.

Verification policy:

* Every registered file is verified byte for byte, on every platform: its SHA-256 must
  equal the recorded value. No text normalisation is applied to research data or binary
  files. ``.gitattributes`` marks ``example-data/**`` as ``-text`` so that Git never
  converts their line endings; if a checkout or copy converted them anyway, the check
  fails and says so.
* Text normalisation is acceptable only for ``README.md`` and the register itself, which
  are documentation and carry no digest.
* A registered file may be absent from a source archive, because ``git archive`` leaves
  some out. In a repository checkout, ``--require-present`` makes an absent registered
  file an error.
"""

from __future__ import annotations

import hashlib
import os
import re
import sys
from dataclasses import dataclass
from pathlib import Path

DIRECTORY = "example-data"
REGISTER = "PROVENANCE.md"
EXEMPT = frozenset({"README.md", REGISTER})
COLUMNS = ("file", "sha256", "origin", "classification", "classified_by", "date")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


@dataclass(frozen=True)
class Entry:
    file: str
    sha256: str
    origin: str
    classification: str
    classified_by: str
    date: str


def _is_relative_key(name: str) -> bool:
    """Return whether ``name`` is a relative POSIX path that stays inside the directory."""
    parts = name.split("/")
    return bool(name) and "\\" not in name and all(part not in ("", ".", "..") for part in parts)


def parse_register(text: str) -> tuple[dict[str, Entry], list[str]]:
    """Parse the first Markdown table whose header starts with ``File``."""
    entries: dict[str, Entry] = {}
    problems: list[str] = []
    in_table = False
    for number, line in enumerate(text.splitlines(), 1):
        stripped = line.strip()
        if not stripped.startswith("|"):
            if in_table:
                break
            continue
        cells = [cell.strip().strip("`") for cell in stripped.strip("|").split("|")]
        if not in_table:
            in_table = bool(cells) and cells[0].casefold() == "file"
            continue
        if all(set(cell) <= set("-: ") for cell in cells):
            continue
        if len(cells) != len(COLUMNS):
            problems.append(f"{REGISTER}:{number}: expected {len(COLUMNS)} columns, found {len(cells)}")
            continue
        entry = Entry(*cells)
        if not _is_relative_key(entry.file):
            problems.append(f"{REGISTER}:{number}: {entry.file}: file must be a relative path inside {DIRECTORY}/, using /")
        if not _SHA256.match(entry.sha256):
            problems.append(f"{REGISTER}:{number}: {entry.file}: SHA-256 must be 64 lower-case hex digits")
        if not _DATE.match(entry.date):
            problems.append(f"{REGISTER}:{number}: {entry.file}: date must be YYYY-MM-DD")
        for field in ("origin", "classification", "classified_by"):
            if not getattr(entry, field):
                problems.append(f"{REGISTER}:{number}: {entry.file}: {field} is empty")
        if entry.file in entries:
            problems.append(f"{REGISTER}:{number}: {entry.file} is listed twice")
        entries[entry.file] = entry
    return entries, problems


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def data_files(directory: Path) -> tuple[list[tuple[str, Path]], list[str]]:
    """Return the data files keyed by relative POSIX path, and a problem per symbolic link."""
    files: list[tuple[str, Path]] = []
    problems: list[str] = []
    for current, dirnames, filenames in os.walk(directory, followlinks=False):
        dirnames.sort()
        base = Path(current)
        for name in sorted([*dirnames, *filenames]):
            path = base / name
            key = path.relative_to(directory).as_posix()
            if path.is_symlink():
                problems.append(f"{DIRECTORY}/{key} is a symbolic link; example data must be regular files")
            elif path.is_file() and key not in EXEMPT:
                files.append((key, path))
    return sorted(files), problems


def _line_endings_converted(content: bytes, recorded: str) -> bool:
    """Return whether ``content`` matches ``recorded`` once CRLF/LF conversion is undone."""
    lf = content.replace(b"\r\n", b"\n")
    candidates = {lf, lf.replace(b"\n", b"\r\n")} - {content}
    return any(hashlib.sha256(candidate).hexdigest() == recorded for candidate in candidates)


def check(root: Path, *, require_present: bool = False) -> list[str]:
    """Return a list of problems; an empty list means the directory is compliant."""
    directory = root / DIRECTORY
    if directory.is_symlink():
        return [f"{DIRECTORY} is a symbolic link; example data must be regular files"]
    if not directory.is_dir():
        return []
    files, problems = data_files(directory)
    register_path = directory / REGISTER
    if register_path.is_symlink():
        return problems
    if not register_path.is_file():
        return problems + ([f"{DIRECTORY}/{REGISTER} is missing"] if files else [])
    entries, register_problems = parse_register(register_path.read_text(encoding="utf-8"))
    problems.extend(register_problems)
    for key, path in files:
        entry = entries.get(key)
        if entry is None:
            problems.append(f"{DIRECTORY}/{key} has no entry in {REGISTER}")
        elif sha256_of(path) != entry.sha256:
            message = f"{DIRECTORY}/{key} does not match the SHA-256 recorded in {REGISTER}"
            if _line_endings_converted(path.read_bytes(), entry.sha256):
                message += (
                    ": its line endings were converted; check it out without conversion"
                    " (see .gitattributes)"
                )
            problems.append(message)
    if require_present:
        present = {key for key, _path in files}
        problems.extend(
            f"{DIRECTORY}/{key} is registered in {REGISTER} but missing"
            for key in sorted(set(entries) - present)
        )
    return problems


def main(argv: list[str] | None = None) -> int:
    arguments = list(argv or [])
    require_present = "--require-present" in arguments
    arguments = [argument for argument in arguments if argument != "--require-present"]
    root = Path(arguments[0]) if arguments else Path(__file__).resolve().parents[1]
    problems = check(root, require_present=require_present)
    for problem in problems:
        print(problem, file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
