"""WT-222: a rule installed in the operator's HOME never judges the suite."""
import os
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]


def _block_in_child(wt_env, **env):
    item = wt_env.queue.enqueue(project="QA", note="synthetic", source="test")
    wt_env.queue.claim_by_ref(item["ref"], "w1")
    result = subprocess.run(
        [sys.executable, "-m", "watchtower.cli", "block", item["ref"], "--worker", "w1",
         "--question", "test login", "--wait-on", "owner"],
        cwd=REPO_ROOT, env={**os.environ, **env}, capture_output=True, text=True, timeout=60)
    return result, wt_env.queue.get(item["ref"])


def test_spawned_wt_block_is_not_reviewed(wt_env):
    result, item = _block_in_child(wt_env)
    assert result.returncode == 0, result.stderr
    assert item["needs_input"]


def test_rejecting_hook_in_the_real_home_does_not_reach_the_suite(wt_env, tmp_path):
    home = tmp_path / "operator-home"
    hook = home / ".config/watchtower/before-owner-block"
    hook.parent.mkdir(parents=True)
    hook.write_text("#!/bin/sh\necho 'host rule rejects everything' >&2\nexit 1\n")
    hook.chmod(0o700)

    # Control: a spawned `wt` that does see this HOME is rejected by the hook.
    result, item = _block_in_child(wt_env, HOME=str(home))
    assert result.returncode == 1 and "host rule rejects everything" in result.stderr
    assert not item["needs_input"]

    # The suite started from that HOME: the spawned and in-process paths pass.
    suite = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider",
         f"--basetemp={tmp_path / 'inner'}",
         "tests/test_host_home_isolation.py::test_spawned_wt_block_is_not_reviewed",
         "tests/test_block_awaiting_client.py"],
        cwd=REPO_ROOT, env={**os.environ, "HOME": str(home)},
        capture_output=True, text=True, timeout=120)
    assert suite.returncode == 0, suite.stdout + suite.stderr
