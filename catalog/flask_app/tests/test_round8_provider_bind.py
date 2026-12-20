"""M7: setup must not silently expose the unauthenticated provider."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

import setup_fcp


@pytest.mark.parametrize("existing_env", ["", "FCP_PROVIDER_BIND=0.0.0.0\n"])
def test_provider_setup_writes_only_a_loopback_binding(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    existing_env: str,
) -> None:
    monkeypatch.chdir(tmp_path)
    if existing_env:
        (tmp_path / ".env").write_text(existing_env, encoding="utf-8")
    monkeypatch.delenv("FCP_PROVIDER_BIND", raising=False)
    monkeypatch.setattr(sys, "argv", ["setup_fcp.py", "--profile", "language-model-provider"])

    assert setup_fcp.main() == 0

    lines = (tmp_path / ".env").read_text(encoding="utf-8").splitlines()
    assert [line for line in lines if line.startswith("FCP_PROVIDER_BIND=")] == [
        "FCP_PROVIDER_BIND=127.0.0.1"
    ]
    assert "FCP_PROVIDER_PORT=11434" in lines
    assert "COMPOSE_PROFILES=provider" in lines
    output = capsys.readouterr().out
    assert "127.0.0.1" in output and "FCP_PROVIDER_BIND" in output
    assert "http://<this-laptop-ip>" not in output


def test_explicit_provider_interface_reaches_compose(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("FCP_PROVIDER_BIND", "192.0.2.42")
    monkeypatch.setattr(
        sys, "argv", ["setup_fcp.py", "--profile", "language-model-provider", "--start"]
    )
    bindings = []

    def record_compose(command, *, env, check):
        assert command[-1] == "model-provider" and check
        bindings.append(env.get("FCP_PROVIDER_BIND"))

    monkeypatch.setattr(setup_fcp.subprocess, "run", record_compose)
    assert setup_fcp.main() == 0
    assert bindings == ["192.0.2.42"]
