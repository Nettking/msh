"""H2. Host engines must independently authorize a release before activation."""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[3]
TIP = "b" * 40
OLD = "a" * 40


@pytest.fixture
def engine(tmp_path, monkeypatch):
    if os.name != "posix":
        pytest.skip("POSIX update engine")
    spec = importlib.util.spec_from_file_location(
        "_test_approved_main", ROOT / "scripts/posix/fcp_update_engine.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    pin = tmp_path / ".git" / "msh-approved-main"
    pin.parent.mkdir()
    state = SimpleNamespace(
        module=module, pin=pin, head=OLD, tip=TIP, fetches=[], mutations=[]
    )
    for var in ("GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("MSH_APPROVED_MAIN", TIP)

    def fake_git(root, *args, **kwargs):
        if args[0] == "fetch":
            state.fetches.append(args)
        if args[0] == "merge":
            state.mutations.append("merge")
            state.head = args[-1]
        outputs = {
            "rev-parse": (
                str(tmp_path) if "--show-toplevel" in args
                else state.tip if "FETCH_HEAD^{commit}" in args else state.head
            ),
            "remote": "https://github.com/Nettking/msh.git",
            "symbolic-ref": "main",
            "status": "",
            "cat-file": "",
            "merge-base": "",
            "fetch": "",
            "merge": "",
        }
        return subprocess.CompletedProcess(args, 0, stdout=outputs[args[0]])

    def fake_run(args, **kwargs):
        state.mutations.append(tuple(args[:3]))
        return subprocess.CompletedProcess(args, 0)

    monkeypatch.setattr(module, "git", fake_git)
    monkeypatch.setattr(module, "running_commit", lambda root: state.head)
    monkeypatch.setattr(module, "preflight_disk", lambda *args: state.mutations.append("preflight"))
    monkeypatch.setattr(module, "prune_build_cache", lambda *args: True)
    monkeypatch.setattr(module, "ensure_ollama_model", lambda *args: False)
    monkeypatch.setattr(module, "wait_runtime", lambda root, target: target)
    monkeypatch.setattr(module, "subprocess", SimpleNamespace(run=fake_run))
    return state


def _request(state, action="apply", target=TIP):
    root = state.pin.parent.parent
    request, result = root / "request.json", root / "result.json"
    now = datetime.now(timezone.utc)
    request.write_text(json.dumps({
        "schema": state.module.REQUEST_SCHEMA,
        "repository": "Nettking/msh",
        "branch": "main",
        "request_id": "example",
        "action": action,
        "target_commit": target,
        "created_at": now.isoformat(),
        "activate_after": now.isoformat(),
        "expires_at": (now + timedelta(minutes=1)).isoformat(),
    }), encoding="utf-8")
    assert state.module.process_once(root, request, result)
    response = json.loads(result.read_text(encoding="utf-8"))
    state.code = response["code"]
    return response["state"]


@pytest.mark.parametrize("ending", ["", "\n", "\r\n"])
def test_pinned_main_check_fast_forward_and_current_activation(engine, ending):
    engine.pin.write_bytes((TIP + ending).encode())
    assert _request(engine, "check", None) == "update_available"
    assert not engine.mutations
    assert _request(engine) == "runtime_verified"
    assert _request(engine) == "runtime_verified"
    assert engine.mutations.count("merge") == 1
    assert engine.mutations.count(("docker", "compose", "build")) == 2
    assert engine.fetches
    assert all(args[-2:] == ("origin", "refs/heads/main") for args in engine.fetches)


@pytest.mark.parametrize(
    "value",
    [None, "", OLD, TIP.upper(), TIP + "\r", TIP + "\n\n", " " + TIP, TIP + "\x00"],
)
def test_invalid_approval_blocks_check_and_current_activation(engine, value):
    engine.head = TIP
    if value is not None:
        engine.pin.write_bytes(value.encode())
    assert _request(engine, "check", None) == "error"
    assert engine.code == "release_not_approved"
    assert _request(engine) == "error"
    assert engine.code == "release_not_approved"
    assert not engine.mutations


@pytest.mark.parametrize("kind", ["file", "directory", "gitfile", "fifo"])
def test_indirect_or_nonregular_approval_refused(engine, kind, tmp_path):
    pin = engine.pin
    other = tmp_path / "other"
    if kind == "file":
        other.write_text(TIP)
        pin.symlink_to(other)
    elif kind == "fifo":
        os.mkfifo(pin)
    else:
        pin.parent.rmdir()
        other.mkdir()
        (other / pin.name).write_text(TIP)
        if kind == "gitfile":
            pin.parent.write_text("gitdir: other\n")
        else:
            pin.parent.symlink_to(other, target_is_directory=True)
    assert _request(engine) == "error"
    assert not engine.mutations


def test_ancestor_cannot_replace_pinned_fresh_tip(engine):
    engine.pin.write_text(OLD)
    assert _request(engine, target=OLD) == "error"
    assert engine.code == "target_unavailable"
    assert not engine.mutations


@pytest.mark.parametrize("current", [OLD, TIP])
def test_pin_revoked_before_mutation(engine, current, monkeypatch):
    engine.head = current
    engine.pin.write_text(TIP)

    def revoke(root):
        engine.pin.unlink(missing_ok=True)
        return current

    monkeypatch.setattr(engine.module, "running_commit", revoke)
    assert _request(engine) == "error"
    assert not engine.mutations


@pytest.mark.skipif(os.name != "nt", reason="Windows PowerShell update engine")
@pytest.mark.parametrize("scenario", ["approval", "mutation", "positive", "cleanup"])
def test_windows_host_approval(tmp_path, scenario):
    system32 = Path(os.environ["SystemRoot"]) / "System32"
    powershell = system32 / "WindowsPowerShell/v1.0/powershell.exe"
    # PowerShell 7 can pass its own module path through Python to Windows
    # PowerShell 5.1, hiding the built-in Get-FileHash command in the fixture.
    env = {
        **os.environ,
        "PATH": str(tmp_path),
        "PSModulePath": str(powershell.parent / "Modules"),
    }
    result = subprocess.run(
        [str(powershell), "-NoProfile", "-NonInteractive", "-ExecutionPolicy",
         "Bypass", "-File", str(ROOT / "scripts/windows/tests/host_main_approval.ps1"),
         str(tmp_path), scenario],
        cwd=tmp_path, env=env, text=True, capture_output=True, timeout=25, check=False,
    )
    assert result.returncode == 0, result.stderr
    assert "fixture-passed" in result.stdout
