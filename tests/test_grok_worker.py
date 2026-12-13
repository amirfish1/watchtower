"""Replay a cold local Grok dispatch without a model or a production store."""

import json
import os
from pathlib import Path
import sys
import textwrap
import time

import pytest


FAKE_GROK = textwrap.dedent("""
    import json, os, sys, time
    from pathlib import Path

    root = Path(os.environ["WT_TEST_GROK_ROOT"])
    if "--always-approve" not in sys.argv:
        print("permission required: claim was not run, as a headless run "
              "cannot ask for approval", flush=True)
        raise SystemExit(0)
    assert "--sandbox" not in sys.argv
    assert sys.argv[sys.argv.index("--model") + 1] == "grok-4.7"
    assert sys.argv[sys.argv.index("--effort") + 1] == "medium"
    prompt_path = sys.argv[sys.argv.index("--prompt-file") + 1]
    prompt = Path(prompt_path).read_text()
    sid = sys.argv[sys.argv.index("--session-id") + 1]
    assert sid == os.environ["WT_GROK_SESSION_ID"]
    tmp = root / "prompt.tmp"
    tmp.write_text(prompt)
    tmp.rename(root / "prompt")

    # Hold the simulated first response until the test has checked durable
    # ownership and the production watch. Then finish via the real worker CLI.
    deadline = time.monotonic() + 30
    while not (root / "finish").exists():
        assert time.monotonic() < deadline, "Fixture did not release the model"
        time.sleep(0.05)
    receipt = json.loads(prompt.splitlines()[-1])["initial_claim"]
    if receipt.get("ref"):
        sys.path.insert(0, os.environ["WT_TEST_WT_REPO"])
        from watchtower.cli import main
        assert main(["close", receipt["ref"], "--worker", os.environ["WT_WORKER_ID"],
                     "--no-code", "--summary", "Fixture work completed"]) == 0
""")


@pytest.mark.parametrize("queue, mode", [
    ("CCC", "before"), ("CCC", "claimed"), ("CCC", "installed"), ("CCC", "stop"), ("CCC", "empty"),
    ("OPS", "claimed"),
])
def test_fresh_grok_dispatch_hands_the_first_claim_to_the_engine(wt_env, monkeypatch, queue, mode):
    from watchtower import startup_check

    wt = wt_env
    fake = wt.bin / "grok"
    fake.write_text(f"#!{sys.executable}\n" + FAKE_GROK)
    fake.chmod(0o700)
    home = wt.tmp / "home"
    brief = home / ".watchtower" / "learnings" / f"{queue}.md"
    brief.parent.mkdir(parents=True)
    brief.write_text("Queue handoff\n")
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("WT_TEST_GROK_ROOT", str(wt.tmp))
    monkeypatch.setenv("WT_TEST_WT_REPO", str(Path(__file__).resolve().parents[1]))
    wt.config.set_repo_path(queue, str(wt.tmp))
    wt.config.set_auto_drain(queue, True)
    wt.config.set_desired_workers(queue, 1)
    wt.config.set_engine(queue, "grok")
    wt.config.set_model(queue, "grok-4.7")
    wt.config.set_effort(queue, "medium")

    spawn_env = wt.workers._spawn_env
    fixture_env = {key: value for key, value in os.environ.items()
                   if key.startswith("WATCHTOWER_")}
    monkeypatch.setattr(wt.workers, "_spawn_env", lambda *a, **kw: {
        **spawn_env(*a, **kw), **fixture_env,
    })
    if mode == "before":
        build = wt.workers.build_drain_command

        def old_command(*args, **kwargs):
            kwargs["preclaim"] = False
            argv = build(*args, **kwargs)
            argv.remove("--always-approve")
            return argv

        monkeypatch.setattr(wt.workers, "build_drain_command", old_command)

    # Preserve the production grace for the measured pair.
    monkeypatch.setattr(wt.workers, "_LAUNCH_FAILURE_GRACE_S", 6 if mode in ("before", "claimed") else 0)
    observe = wt.workers._wait_for_immediate_launch_failure
    children = []
    ticket = wt.queue.enqueue(project=queue, note="Cold Grok fixture", title="Cold Grok fixture")

    def observe_child(proc, **kwargs):
        children.append(proc)
        if mode == "stop":
            wt.workers.request_stop(kwargs["worker_id"])
        if mode == "empty":
            wt.queue.claim_by_ref(ticket["ref"], "other-fixture-worker")
        return observe(proc, **kwargs)

    monkeypatch.setattr(wt.workers, "_wait_for_immediate_launch_failure", observe_child)
    try:
        proc = None
        if mode == "installed":
            def stale_dispatch(*_):
                pytest.fail("The embedded process has retained the old launcher")

            monkeypatch.setattr(wt.workers, "dispatch_after_enqueue", stale_dispatch)
            with monkeypatch.context() as child_env:
                # Keep the isolated paths in the real dispatcher and worker.
                child_env.delenv("PYTEST_CURRENT_TEST")
                wt.workers.dispatch_from_installed_code(queue, ticket["ref"])
        else:
            reason = wt.workers.dispatch_after_enqueue(queue, ticket["ref"])
            assert "spawned worker" in reason, reason
            (proc,) = children
        assert len(wt.workers._load()["workers"]) == 1
        (worker,) = wt.workers._load()["workers"]
        assert not worker["fifo"]
        if mode == "before":
            assert proc.wait(5) == 0
            assert "headless run cannot ask for approval" in Path(worker["log"]).read_text()
        else:
            prompt = wt.tmp / "prompt"
            deadline = time.monotonic() + 15
            while not prompt.exists():
                assert time.monotonic() < deadline, Path(worker["log"]).read_text()
                time.sleep(0.05)
            payload = json.loads(prompt.read_text().splitlines()[-1])
            assert payload["cold_start_brief"] == "Queue handoff\n"
            saved = wt.queue.get(ticket["ref"])
            if mode == "stop":
                assert payload["initial_claim"] == {"stop": True}
                assert saved["status"] == "open"
            elif mode == "empty":
                assert payload["initial_claim"] == {}
                assert saved["claimed_by"] == "other-fixture-worker"
            else:
                assert saved["claimed_by"] == worker["worker_id"]
                assert saved["claim_proc"]["pid"] == worker["pid"]
                assert saved["claim_proc"]["engine"] == "grok"
                assert saved["claim_proc"]["bound"] == "record"
                assert saved["claimed_session_id"] == payload["initial_claim"]["claimed_session_id"]
                assert payload["initial_claim"]["claimed_by_you"] is True
                assert len([e for e in saved["history"] if e["event"] == "claim"]) == 1
        if mode in ("before", "claimed", "installed"):
            enqueued = startup_check.instant(ticket["created_at"])
            verdict = startup_check.check(
                Path(os.environ["WATCHTOWER_ACTIVITY_LOG"]), since=enqueued - 1,
                now=enqueued + 262, lookup=wt.queue.get, queues=(queue,), engine="grok",
            )
            assert verdict["status"] == ("fail" if mode == "before" else "pass"), verdict
            assert verdict["real_data"], verdict
            key = "slow_or_unclaimed" if mode == "before" else "samples"
            sample = json.loads(verdict["evidence"])[key][0]
            print(f"{mode}: {sample}")
            assert sample["ref"] == ticket["ref"] and sample["worker"] == worker["worker_id"]
        if mode != "before":
            (wt.tmp / "finish").touch()
            if proc is not None:
                assert proc.wait(10) == 0, Path(worker["log"]).read_text()
        if mode in ("claimed", "installed"):
            deadline = time.monotonic() + 10
            closed = wt.queue.get(ticket["ref"])
            while closed["status"] != "closed" and time.monotonic() < deadline:
                time.sleep(0.05)
                closed = wt.queue.get(ticket["ref"])
            assert closed["status"] == "closed"
            assert closed["resolution"]["session_id"] == saved["claimed_session_id"]
    finally:
        (wt.tmp / "finish").touch()
        for proc in children:
            if proc.poll() is None:
                proc.terminate()
                proc.wait(10)
