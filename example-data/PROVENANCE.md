# Provenance register for `example-data/`

Every data file in this directory needs an entry here. The SHA-256 ties the classification
to the exact content, so a changed file needs a new review. `scripts/check_example_data_provenance.py`
enforces this, and `scripts/tests/test_example_data_provenance.py` runs it in the test suite.

| File | SHA-256 | Origin | Classification | Classified by | Date |
| --- | --- | --- | --- | --- | --- |
| `2026-03-23.jsonl` | `0066c1963154ffc803a79d3d012a6c6f8cd80a434e61a29f1d8da670e9af3075` | Synthetic; contains no MSH telemetry | Public example data | The researcher | 2026-12-19 |
