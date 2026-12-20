"""Check the exact reviewed example tree without fetching its excluded payload.

The tree covers the register, the example blob ID, all names and all modes.
Changing any of them requires fresh custodian verification. This metadata check
does not attest a new payload digest. Use check_example_data_provenance.py
--require-present in an authorized complete checkout for that separate task.
"""

from __future__ import annotations

import subprocess
from pathlib import Path

from check_example_data_provenance import check

ROOT = Path(__file__).resolve().parents[1]
REVIEWED_TREE = "84b0cdd43ba756e9d96d6a1aeba832182743152a"


def main() -> int:
    actual = subprocess.check_output(
        ["git", "rev-parse", "--verify", "HEAD:example-data"], cwd=ROOT, text=True, timeout=15
    ).strip()
    if actual != REVIEWED_TREE or not (ROOT / "example-data/PROVENANCE.md").is_file() or check(ROOT):
        print("Example inventory changed or missing. Require a new authorized provenance check.")
        return 1
    print("Reviewed example tree and register matched. Payload bytes remain excluded.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
