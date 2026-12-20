from __future__ import annotations

from scripts.check_product_branding import LEGACY, searchable_text


def test_exact_host_name_and_path_are_not_treated_as_product_branding() -> None:
    docs = "docs/implementation/nitro_artifact_archive.md"
    fixture = "scripts/windows/tests/test_recorder_pause_resume_guard.py"

    host_phrase = LEGACY.upper() + "-to-Nitro Recorder backup"
    host_path = "C:\\" + LEGACY + "\\git\\data"

    assert LEGACY not in searchable_text(docs, host_phrase).casefold()
    assert LEGACY not in searchable_text(fixture, host_path).casefold()


def test_host_allowlist_does_not_hide_adjacent_or_unrelated_mentions() -> None:
    docs = "docs/implementation/nitro_artifact_archive.md"
    fixture = "scripts/windows/tests/test_recorder_pause_resume_guard.py"

    adjacent_phrase = LEGACY.upper() + "-branded product"
    adjacent_path = "C:\\" + LEGACY + "\\gitlab\\data"

    assert LEGACY in searchable_text(docs, adjacent_phrase).casefold()
    assert LEGACY in searchable_text(fixture, adjacent_path).casefold()


def test_host_gate_identities_are_only_allowed_at_their_defined_boundaries() -> None:
    prod = LEGACY + "-approved-main"
    trial = LEGACY + "-development-trial"
    env = LEGACY.upper() + "_APPROVED_MAIN"
    phrase = "no " + LEGACY.upper() + " telemetry"
    slug = "Nettking/" + LEGACY
    for path, literal in (
        ("catalog/federation/software_update.py", prod),
        ("catalog/federation/software_update.py", trial),
        ("scripts/windows/tests/host_main_approval.ps1", env),
        ("catalog/flask_app/tests/test_host_main_approval.py", slug),
        ("example-data/PROVENANCE.md", phrase),
    ):
        assert LEGACY not in searchable_text(path, literal).lower()
        assert LEGACY in searchable_text(path, literal + " " + LEGACY).lower()
        assert LEGACY in searchable_text("unrelated.py", literal).lower()
        assert LEGACY in searchable_text(path, literal + "-extra").lower()
        assert LEGACY in searchable_text(path, "extra-" + literal).lower()
    assert LEGACY in searchable_text("scripts/windows/fcp_update_engine.ps1", trial)
    assert LEGACY in searchable_text("catalog/federation/software_update.py", env).lower()
