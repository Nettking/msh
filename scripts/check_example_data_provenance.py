"""Require a provenance entry for every file shipped in ``example-data/``.

Each data file in ``example-data/`` must be listed in ``example-data/PROVENANCE.md``
with its SHA-256, origin, classification, who classified it and when. The check binds a
classification to exact content: if a file changes, its entry must be reviewed again.

Files listed in the register but absent from the checkout pass, because source archives
deliberately leave some of them out.
"""

from __future__ import annotations

import hashlib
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


def check(root: Path) -> list[str]:
    """Return a list of problems; an empty list means the directory is compliant."""
    directory = root / DIRECTORY
    if not directory.is_dir():
        return []
    data_files = sorted(p for p in directory.iterdir() if p.is_file() and p.name not in EXEMPT)
    register_path = directory / REGISTER
    if not register_path.is_file():
        return [f"{DIRECTORY}/{REGISTER} is missing"] if data_files else []
    entries, problems = parse_register(register_path.read_text(encoding="utf-8"))
    for path in data_files:
        entry = entries.get(path.name)
        if entry is None:
            problems.append(f"{DIRECTORY}/{path.name} has no entry in {REGISTER}")
        elif sha256_of(path) != entry.sha256:
            problems.append(f"{DIRECTORY}/{path.name} does not match the SHA-256 recorded in {REGISTER}")
    return problems


def main(argv: list[str] | None = None) -> int:
    root = Path(argv[0]) if argv else Path(__file__).resolve().parents[1]
    problems = check(root)
    for problem in problems:
        print(problem, file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
