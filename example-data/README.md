# Example data

`2026-03-23.jsonl` is synthetic example data. It contains no MSH telemetry. The researcher
classified it as synthetic and intended for public availability on 19 December 2026. The
classification is tied to the file's SHA-256 in [`PROVENANCE.md`](PROVENANCE.md).

The file is left out of `git archive` source downloads and the ICSE publication ZIP only to
keep them small. The reproducible ICSE component and network demonstrations generate their
own synthetic inputs and do not need it. The legacy Termux sample-data seeding path has no
bundled telemetry in these archives; use separately authorised inputs for that optional path.

The implementation note `docs/implementation/digital_twin_from_recorder_data.md` profiles a
separate capture. Earlier versions of this README stated that it contains identifying details
from a production capture; that has been neither confirmed nor ruled out. Its provenance has
not been established, so it stays out of source archives and must not be treated as synthetic,
or as free of identifying production details, until it has been.

Every new file in this directory needs an entry in `PROVENANCE.md`: origin, classification,
who classified it, when, and its SHA-256. A recorded capture also needs documented
redistribution permission and a review of identifying machine, program, tool, part and
production-activity fields before it is added. Leaving a file out of an archive does not
remove it from Git history.
