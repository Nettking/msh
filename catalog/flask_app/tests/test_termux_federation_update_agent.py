from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
CODEC_PATH = REPO_ROOT / "termux" / "fcp_phone_update_codec.py"
AGENT_PATH = REPO_ROOT / "termux" / "fcp-phone-update-agent.sh"
PHONE_PATH = REPO_ROOT / "termux" / "fcp-phone.sh"

spec = importlib.util.spec_from_file_location("fcp_phone_update_codec", CODEC_PATH)
assert spec is not None and spec.loader is not None
codec = importlib.util.module_from_spec(spec)
spec.loader.exec_module(codec)


def _request(*, action: str = "check", target: str = "a" * 40) -> dict[str, object]:
    now = datetime.now(timezone.utc)
    value: dict[str, object] = {
        "schema": codec.REQUEST_SCHEMA,
        "request_id": "fed-phone-test",
        "action": action,
        "repository": "Nettking/msh",
        "branch": "main",
        "target_commit": target,
        "created_at": now.isoformat().replace("+00:00", "Z"),
        "expires_at": (now + timedelta(minutes=2)).isoformat().replace("+00:00", "Z"),
    }
    if action == "apply":
        value["activate_after"] = (now + timedelta(seconds=2)).isoformat().replace(
            "+00:00", "Z"
        )
    return value


def test_codec_accepts_only_bounded_exact_commit_requests(tmp_path: Path) -> None:
    request_path = tmp_path / "request.json"
    request_path.write_text(json.dumps(_request(action="apply")), encoding="utf-8")

    request_id, action, target, activate_epoch = codec.parse_request(request_path)

    assert request_id == "fed-phone-test"
    assert action == "apply"
    assert target == "a" * 40
    assert activate_epoch > 0

    invalid = _request()
    invalid["repository"] = "someone/else"
    request_path.write_text(json.dumps(invalid), encoding="utf-8")
    with pytest.raises(ValueError, match="unapproved_source"):
        codec.parse_request(request_path)

    invalid = _request(target="main")
    request_path.write_text(json.dumps(invalid), encoding="utf-8")
    with pytest.raises(ValueError, match="malformed_target"):
        codec.parse_request(request_path)


def test_codec_writes_durable_per_request_result(tmp_path: Path) -> None:
    result_path = tmp_path / "result.json"
    target = "b" * 40

    codec.write_result(
        result_path,
        request_id="fed-phone-result",
        action="apply",
        state="runtime_verified",
        current=target,
        target=target,
        running=target,
        code="updated",
        message="verified",
    )

    latest = json.loads(result_path.read_text(encoding="utf-8"))
    assert latest["schema"] == codec.RESULT_SCHEMA
    assert latest["running_commit"] == target
    request_results = list(tmp_path.glob("result-*.json"))
    assert len(request_results) == 1
    assert json.loads(request_results[0].read_text(encoding="utf-8")) == latest


def test_termux_agent_keeps_the_same_fail_closed_git_boundary() -> None:
    script = AGENT_PATH.read_text(encoding="utf-8")

    assert 'APPROVED_BRANCH="main"' in script
    assert "https://github.com/nettking/msh" in script
    assert "git@github.com:nettking/msh" in script
    assert 'git -C "$ROOT" fetch --no-tags origin "refs/heads/$APPROVED_BRANCH"' in script
    assert 'git -C "$ROOT" merge --ff-only "$target"' in script
    assert 'git -C "$ROOT" status --porcelain=v1 --untracked-files=all' in script
    assert 'FCP_PHONE_RESTART_AFTER_SETUP=true bash "$SETUP_SCRIPT" --update' in script
    assert 'write_result "$request_id" "$action" "runtime_verified"' in script

    forbidden = ("git reset", "git clean", "git checkout", "git rebase", "eval ", "sh -c")
    for command in forbidden:
        assert command not in script


@pytest.mark.skipif(os.name == "nt", reason="Termux agent runs in Bash on Linux")
@pytest.mark.parametrize(
    "scenario,expected",
    [
        ("missing-check", "error"),
        ("missing", "error"),
        ("missing-current", "error"),
        ("wrong", "error"),
        ("upper", "error"),
        ("whitespace", "error"),
        ("extra-line", "error"),
        ("nul", "error"),
        ("cr", "error"),
        ("symlink", "error"),
        ("directory", "error"),
        ("linked-git", "error"),
        ("gitfile", "error"),
        ("non-tip", "error"),
        ("unapproved-origin", "error"),
        ("stale-fetch", "error"),
        ("status-failure", "error"),
        ("revoked", "error"),
        ("revoked-current", "error"),
        ("revoked-after-merge", "error"),
        ("moved-main", "error"),
        ("moved-after-merge", "error"),
        ("dirty", "dirty"),
        ("wrong-branch", "error"),
        ("diverged", "diverged"),
        ("check", "update_available"),
        ("exact", "runtime_verified"),
        ("lf", "runtime_verified"),
        ("crlf", "runtime_verified"),
        ("current", "runtime_verified"),
    ],
)
def test_termux_local_approval(
    tmp_path: Path, scenario: str, expected: str
) -> None:
    """Run one real agent request with only file transport and a stubbed phone."""
    repo, origin, state = (tmp_path / name for name in ("repo", "origin", "state"))
    env = {
        "PATH": os.environ["PATH"],
        "HOME": str(tmp_path),
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_ALLOW_PROTOCOL": "file",
        "GIT_TERMINAL_PROMPT": "0",
        "GIT_AUTHOR_NAME": "Fixture",
        "GIT_AUTHOR_EMAIL": "fixture@example.invalid",
        "GIT_COMMITTER_NAME": "Fixture",
        "GIT_COMMITTER_EMAIL": "fixture@example.invalid",
        "PYTHON": sys.executable,
        "SCENARIO": scenario,
        "STATE": str(state),
    }

    def git(path: Path, *args: str) -> str:
        return subprocess.check_output(
            ["git", "-C", str(path), *args], env=env, text=True, timeout=5
        ).strip()

    (origin / "termux").mkdir(parents=True)
    git(origin, "init", "-q", "-b", "main")
    for path in (CODEC_PATH, AGENT_PATH, PHONE_PATH):
        (origin / "termux" / path.name).write_bytes(path.read_bytes())
    (origin / "termux/setup-phone.sh").write_text(
        'git -C "$(dirname "$0")/.." rev-parse HEAD > "$STATE/results/termux-running-commit"\n',
        encoding="utf-8",
    )
    git(origin, "add", "termux")
    git(origin, "commit", "-qm", "base")
    git(tmp_path, "clone", "-q", str(origin), str(repo))
    git(origin, "commit", "--allow-empty", "-qm", "tip")
    target = git(origin, "rev-parse", "HEAD")
    if scenario == "non-tip":
        git(origin, "commit", "--allow-empty", "-qm", "newer")
    if scenario.endswith("current") or scenario == "stale-fetch":
        git(repo, "fetch", "-q", "origin", "main")
        if scenario != "stale-fetch":
            git(repo, "merge", "-q", "--ff-only", target)
    if scenario == "dirty":
        (repo / "untracked").touch()
    if scenario == "wrong-branch":
        git(repo, "switch", "-qc", "other")
    if scenario == "diverged":
        git(repo, "commit", "--allow-empty", "-qm", "local")
    initial = git(repo, "rev-parse", "HEAD")
    git_dir = repo / ".git"
    pin = git_dir / "msh-approved-main"
    if not scenario.startswith("missing"):
        value = {
            "wrong": initial,
            "upper": target.upper(),
            "whitespace": target + " ",
            "extra-line": target + "\n\n",
            "nul": target + "\x00",
            "cr": target + "\r",
            "lf": target + "\n",
            "crlf": target + "\r\n",
        }.get(scenario, target)
        pin.write_bytes(value.encode("ascii"))
    if scenario == "symlink":
        pin.rename(tmp_path / "approval")
        pin.symlink_to(tmp_path / "approval")
    if scenario == "directory":
        pin.unlink()
        pin.mkdir()
    if scenario in ("linked-git", "gitfile"):
        actual = git_dir.rename(tmp_path / "actual")
        if scenario == "linked-git":
            git_dir.symlink_to(actual, target_is_directory=True)
        else:
            git_dir.write_text(f"gitdir: {actual}\n", encoding="utf-8")

    inbox = state / "data/federation/update-agent"
    inbox.mkdir(parents=True)
    action = "check" if scenario.endswith("check") else "apply"
    request = _request(action=action, target=target)
    if action == "apply":
        request["activate_after"] = request["created_at"]
    (inbox / "request.json").write_text(json.dumps(request), encoding="utf-8")
    env["MSH_APPROVED_MAIN"] = target  # environment must never grant approval
    # Keep the codec, checkout, fetch and merge real. Drive process_request
    # once instead of starting the polling loop or contacting any endpoint.
    definitions = AGENT_PATH.read_text(encoding="utf-8").split("\ncontainer_exists ||", 1)[0]
    harness = r"""
proot-distro() { return 1; }
curl() {
    if [[ "$SCENARIO" == moved-main ]]; then
        command git -C "$ROOT/../origin" commit --allow-empty -qm moved
    fi
    return 0
}
git() {
    if [[ "$3" == fetch ]]; then touch "$STATE/fetched"; fi
    case "$3:$SCENARIO" in
        remote:unapproved-origin) echo https://example.invalid/other; return ;;
        remote:*) echo https://github.com/Nettking/msh.git; return ;;
        fetch:stale-fetch|status:status-failure) return 1 ;;
        fetch:revoked|fetch:revoked-current|merge:revoked-after-merge)
            command git "$@" && rm -f "$ROOT/.git/msh-approved-main"
            return ;;
        merge:moved-after-merge)
            command git "$@" && command git -C "$ROOT/../origin" commit --allow-empty -qm moved
            return ;;
    esac
    command git "$@"
}
""" + definitions + r"""
codec() {
    "$PYTHON" "$CODEC" "$1" "$AGENT_DIR/$(basename "$2")" "${@:3}"
}
if ! process_request "$REQUEST_FILE"; then exit 1; fi
"""
    subprocess.run(
        ["bash", "-s", "--", "--repo-root", str(repo), "--state-directory", str(state)],
        env=env, input=harness, text=True, check=True, timeout=10, capture_output=True,
    )
    result = json.loads((inbox / "result.json").read_text(encoding="utf-8"))
    assert result["state"] == expected
    if scenario.startswith("missing") or scenario in {
        "wrong", "upper", "whitespace", "extra-line", "nul", "cr", "symlink", "directory"
    }:
        assert result["code"] == "release_not_approved"
        assert not (state / "fetched").exists()
    if scenario in ("non-tip", "moved-main"):
        assert result["code"] == "target_unavailable"
    activated = expected == "runtime_verified"
    assert (state / "results/termux-running-commit").exists() == activated
    merged = activated or scenario in ("revoked-after-merge", "moved-after-merge")
    assert git(repo, "rev-parse", "HEAD") == (target if merged else initial)


def test_phone_start_bootstraps_agent_and_records_only_ready_runtime() -> None:
    script = PHONE_PATH.read_text(encoding="utf-8")

    assert 'UPDATE_AGENT_PID_FILE="$RESULTS_DIR/termux-update-agent.pid"' in script
    assert 'RUNNING_COMMIT_FILE="$RESULTS_DIR/termux-running-commit"' in script
    assert 'nohup bash "$ROOT/termux/fcp-phone-update-agent.sh"' in script
    assert 'rm -f "$PID_FILE" "$RUNNING_COMMIT_FILE"' in script

    start_body = script.split("start_server() {", 1)[1].split("\n}\n\nrun_guest()", 1)[0]
    assert start_body.index("start_update_agent") < start_body.index("start_server_process")
    assert start_body.index("if http_ready; then") < start_body.index("record_running_commit")


@pytest.mark.skipif(os.name == "nt", reason="Termux shell syntax is validated on Linux")
def test_termux_update_shells_are_syntactically_valid() -> None:
    for path in (AGENT_PATH, PHONE_PATH):
        result = subprocess.run(
            ["bash", "-n", str(path)],
            capture_output=True,
            text=True,
            check=False,
        )
        assert result.returncode == 0, result.stderr
