# Provenance register for `example-data/`

Every data file in this directory, including files in subdirectories, needs an entry here,
keyed by its path relative to this directory. Symbolic links are not allowed. The SHA-256 ties
the classification to the exact content, so a changed file needs a new review.

`scripts/check_example_data_provenance.py` enforces this. The `Example data provenance` workflow
(`.github/workflows/example-data-provenance.yml`) runs it together with
`scripts/tests/test_example_data_provenance.py`. The default `pytest` run collects only `catalog/`
and does not include them; run them locally with
`python -m pytest -o addopts= scripts/tests/test_example_data_provenance.py`.

## Verification policy

- Every registered file is verified byte for byte on every platform: its SHA-256 must
  equal the value below. No text normalisation is applied to research data or binary
  files.
- `.gitattributes` marks `example-data/**` as `-text`, so Git never converts line endings
  here, including on Windows with `core.autocrlf`. If a checkout or copy has converted
  them anyway, the check fails and says so.
- Text normalisation is acceptable only for `README.md` and this register, which are
  documentation and carry no digest.
- A registered file may be absent from a source archive, because `git archive` leaves
  some out. The workflow checks a repository checkout with `--require-present`, which
  makes an absent registered file an error.

## Register

| File | SHA-256 | Origin | Classification | Classified by | Date |
| --- | --- | --- | --- | --- | --- |
| `2026-03-23.jsonl` | `0066c1963154ffc803a79d3d012a6c6f8cd80a434e61a29f1d8da670e9af3075` | Synthetic; contains no MSH telemetry | Public example data | The researcher | 2026-12-19 |
