"""Saved live checks after a release run in one sequential sweep (Q1962).

A live-check wait with ``--check-cmd`` stays ``awaiting_release`` (never
claimable) with a pending sweep when its release is observed. ``wt
release-sweep`` runs each saved command: exit 0 closes, anything else reopens
for a worker exactly like today's live check, with the command and output.
"""
from __future__ import annotations

import importlib
import json
import os
from datetime import datetime, timedelta, timezone

import pytest

from tests.test_owner_view import _load, _ticket
from tests.test_release_wait import repo  # noqa: F401


@pytest.fixture(params=["file", "github"])
def env(request, tmp_path, monkeypatch):
    result = _load(tmp_path, monkeypatch, request.param)
    from watchtower import releases
    importlib.reload(releases)
    return (*result, releases)


def park(env, repo, cmd="true", *, timeout=None, **extra):
    q, _cli, _a, _ov, name, r = env
    ref = _ticket(q, name)
    kwargs = dict(repo=repo["path"], commit=repo["merged"], branch="origin/next",
                  target=extra.pop("target", "ccc:dashboard"), reason="merged fix; awaiting adoption",
                  summary="Fixed the reported problem.", verified="focused test passed",
                  check_cmd=cmd, **extra)
    if timeout is not None:
        kwargs["check_timeout"] = timeout
    r.park(ref, "w1", **kwargs)
    return ref


def comments(q, ref):
    """Comment texts on either backend."""
    state_file = os.environ.get("FAKE_GH_STATE")
    item = q.get(ref)
    if state_file and item.get("number"):
        state = json.loads(open(state_file).read())
        return [c["body"] for issue in state["issues"] if issue["number"] == item["number"]
                for c in issue.get("comments", [])]
    return [h.get("text", "") for h in item.get("history", []) if h.get("event") == "comment"]


def release(env, repo):
    _q, _cli, _a, _ov, _name, r = env
    return r.observe("ccc:dashboard", repo["merged"], evidence="running process report")


def test_park_stores_check_cmd_and_default_timeout(env, repo):
    q, *_rest, r = env
    ref = park(env, repo, "  echo ok  ")
    wait = q.get(ref)["release_wait"]
    assert wait["check_cmd"] == "echo ok" and wait["check_timeout"] == 1200
    assert wait["live_check"] is True
    plain = _ticket(q, env[4])
    r.park(plain, "w1", repo=repo["path"], commit=repo["merged"], branch="origin/next",
           target="ccc:dashboard", reason="merged", summary="Fixed", verified="tested")
    assert "check_cmd" not in q.get(plain)["release_wait"]
    timed = park(env, repo, "echo ok", timeout=30)
    assert q.get(timed)["release_wait"]["check_timeout"] == 30


def test_check_cmd_rejected_with_close_on_release_or_empty(env, repo, capsys):
    q, cli, _a, _ov, name, r = env
    ref = _ticket(q, name)
    kwargs = dict(repo=repo["path"], commit=repo["merged"], branch="origin/next",
                  target="ccc:dashboard", reason="merged", summary="Fixed", verified="tested")
    with pytest.raises(ValueError, match="close-on-release"):
        r.park(ref, "w1", live_check=False, check_cmd="true", **kwargs)
    with pytest.raises(ValueError, match="empty"):
        r.park(ref, "w1", check_cmd="   ", **kwargs)
    with pytest.raises(ValueError, match="positive"):
        r.park(ref, "w1", check_cmd="true", check_timeout=0, **kwargs)
    base = ["await-release", ref, "--worker", "w1", "--repo", repo["path"], "--commit",
            repo["merged"], "--release-branch", "origin/next", "--target", "ccc:dashboard",
            "--reason", "merged", "--summary", "Fixed", "--verified", "tested"]
    assert cli.main(base + ["--close-on-release", "--check-cmd", "true"]) == 1
    assert "close-on-release" in capsys.readouterr().err
    assert cli.main(base + ["--check-cmd", ""]) == 1
    assert "empty" in capsys.readouterr().err
    assert cli.main(base + ["--check-timeout", "5"]) == 1
    assert "--check-cmd" in capsys.readouterr().err
    assert q.get(ref)["status"] == "in_progress"
    assert cli.main(base + ["--live-check", "--check-cmd", "true", "--check-timeout", "5"]) == 0
    assert q.get(ref)["release_wait"]["check_timeout"] == 5


def test_observe_records_pending_sweep_not_claimable_and_idempotent(env, repo):
    q, *_rest, name, r = env
    ref = park(env, repo)
    assert release(env, repo) == [dict(ref=ref, status="awaiting_release", sweep="pending")]
    item = q.get(ref)
    assert item["status"] == "awaiting_release"
    assert item["release_sweep"]["state"] == "pending" and item["release_sweep"]["since"]
    assert item["release_event"]["build"] == repo["merged"]
    assert item["release_wait"]["check_cmd"] == "true"
    assert not item.get("run_requested")
    assert q.count_claimable(project=name) == 0
    with pytest.raises(ValueError):
        q.claim_by_ref(ref, "w2")
    # Repeated reports (and a reconcile probe) do nothing.
    assert release(env, repo) == []
    assert q.get(ref)["release_sweep"] == item["release_sweep"]
    assert r.reconcile(force=True) == []


def test_gated_ticket_with_check_cmd_still_gets_a_worker(env, repo, monkeypatch):
    q, *_rest, r = env
    ref = park(env, repo)
    monkeypatch.setattr(q, "effective_gates", lambda _: ["verify"])
    assert release(env, repo) == [dict(ref=ref, status="open")]
    assert q.get(ref)["run_requested"] is True


def test_sweep_pass_closes_with_commit_summary_and_evidence(env, repo):
    q, cli, *_rest, r = env
    ref = park(env, repo, "test -f base.txt && echo live-ok")
    release(env, repo)
    report = r.sweep(log=lambda _l: None)
    assert [row["outcome"] for row in report["results"]] == ["passed"]
    item = q.get(ref)
    assert item["status"] == "closed"
    res = item["resolution"]
    assert res["commit"] == repo["merged"]
    assert res["summary"].startswith("Fixed the reported problem.")
    assert f"Live check passed after release {repo['merged']}: `test -f base.txt && echo live-ok`" \
        in res["summary"]
    assert "live-ok" in res["summary"]
    assert not item.get("release_wait") and not item.get("release_sweep")
    assert r.sweep(log=lambda _l: None)["results"] == []


def test_sweep_failure_and_timeout_reopen_with_comment_and_continue(env, repo, monkeypatch):
    q, _cli, _a, _ov, name, r = env
    failing = park(env, repo, "echo broken-output; exit 3")
    slow = park(env, repo, "sleep 30", timeout=1)
    missing = park(env, repo, "true # cannot launch")
    passing = park(env, repo, "echo fine")
    release(env, repo)
    real_popen = r.subprocess.Popen

    def popen(argv, *a, **k):
        if argv[:2] == ["bash", "-c"] and argv[2].endswith("# cannot launch"):
            raise FileNotFoundError("bash")
        return real_popen(argv, *a, **k)
    monkeypatch.setattr(r.subprocess, "Popen", popen)
    report = r.sweep(log=lambda _l: None)
    outcomes = {row["ref"]: row for row in report["results"]}
    assert outcomes[failing]["outcome"] == "failed" and outcomes[failing]["detail"] == "exit 3"
    assert outcomes[slow]["outcome"] == "failed" and "timed out after 1s" in outcomes[slow]["detail"]
    assert outcomes[missing]["outcome"] == "failed" and "could not start" in outcomes[missing]["detail"]
    assert outcomes[passing]["outcome"] == "passed"
    assert q.get(passing)["status"] == "closed"
    for ref in (failing, slow, missing):
        it = q.get(ref)
        assert it["status"] == "open" and it["run_requested"] is True, ref
        assert not it.get("release_wait") and not it.get("release_sweep")
        assert it["release_event"]["build"] == repo["merged"]
    text = "\n".join(comments(q, failing))
    assert "echo broken-output; exit 3" in text and "exit 3" in text and "broken-output" in text
    assert "timed out after 1s" in "\n".join(comments(q, slow))
    assert q.count_claimable(project=name) == 3


def test_one_crashing_ticket_does_not_stop_the_others(env, repo, monkeypatch):
    q, *_rest, r = env
    first = park(env, repo, "true")
    second = park(env, repo, "true")
    release(env, repo)
    real = r._sweep_one

    def boom(item):
        if item["ref"] == first:
            raise RuntimeError("backend exploded")
        return real(item)
    monkeypatch.setattr(r, "_sweep_one", boom)
    report = r.sweep(log=lambda _l: None)
    outcomes = {row["ref"]: row["outcome"] for row in report["results"]}
    assert outcomes == {first: "error", second: "passed"}
    assert q.get(second)["status"] == "closed"
    assert q.get(first)["status"] == "awaiting_release"


def test_dry_run_and_lock_run_nothing(env, repo, tmp_path):
    q, *_rest, r = env
    marker = tmp_path / "ran"
    ref = park(env, repo, f"touch {marker}")
    release(env, repo)
    report = r.sweep(dry_run=True, log=lambda _l: None)
    assert report["results"] == [dict(ref=ref, outcome="would_run", cmd=f"touch {marker}")]
    with r._SweepLock() as held:
        assert held.held
        assert r.sweep_running()
        assert r.sweep(log=lambda _l: None)["skipped"] is True
    assert not marker.exists() and q.get(ref)["status"] == "awaiting_release"
    assert r.sweep(log=lambda _l: None)["results"][0]["outcome"] == "passed"
    assert marker.exists()


def test_stale_pending_sweep_falls_back_to_a_worker(env, repo):
    q, _cli, _a, _ov, name, r = env
    ref = park(env, repo)
    release(env, repo)
    now = datetime.now(timezone.utc)
    assert r.reopen_stale_sweeps(now=now + timedelta(minutes=90)) == []
    # A running sweep holds off the fallback.
    with r._SweepLock():
        assert r.reopen_stale_sweeps(now=now + timedelta(hours=3)) == []
    assert q.get(ref)["status"] == "awaiting_release"
    assert r.reopen_stale_sweeps(now=now + timedelta(hours=3)) == [
        dict(ref=ref, status="open", sweep="fallback")]
    item = q.get(ref)
    assert item["status"] == "open" and item["run_requested"] is True
    assert not item.get("release_sweep")
    assert q.count_claimable(project=name) == 1
    assert r.reopen_stale_sweeps(now=now + timedelta(hours=3)) == []


def test_reconcile_runs_the_fallback(env, repo, monkeypatch):
    q, *_rest, r = env
    ref = park(env, repo)
    release(env, repo)
    monkeypatch.setattr(r, "SWEEP_FALLBACK_S", 0)
    probed = []
    monkeypatch.setattr(r, "probe", lambda t: probed.append(t) or ("", ""))
    assert r.reconcile(force=True) == [dict(ref=ref, status="open", sweep="fallback")]
    assert probed == []  # sweep-pending waits need no probe


def test_local_release_check_stays_on_its_service_host(env, repo, monkeypatch):
    q, *_rest, r = env
    monkeypatch.setattr(r.messages, "local_node_ids", lambda: ("service-host",))
    ref = park(env, repo, "echo live-local")
    assert q.get(ref)["release_wait"]["target_node"] == "service-host"

    monkeypatch.setattr(r.messages, "local_node_ids", lambda: ("other-host",))
    monkeypatch.setattr(r, "probe", lambda _: pytest.fail("probed the wrong host"))
    assert r.reconcile(force=True) == []
    assert release(env, repo) == []

    monkeypatch.setattr(r.messages, "local_node_ids", lambda: ("service-host",))
    assert release(env, repo)

    monkeypatch.setattr(r.messages, "local_node_ids", lambda: ("other-host",))
    assert r.sweep(log=lambda _: None)["results"] == []
    assert r.reopen_stale_sweeps(now=datetime.now(timezone.utc) + timedelta(hours=3)) == []
    assert q.get(ref)["release_sweep"]["state"] == "pending"

    monkeypatch.setattr(r.messages, "local_node_ids", lambda: ("current-id", "service-host"))
    assert r.sweep(log=lambda _: None)["results"][0]["outcome"] == "passed"
    assert "live-local" in q.get(ref)["resolution"]["summary"]


def test_local_runner_leaves_shared_target_for_general_runner(env, repo, capsys):
    q, cli, *_rest, r = env
    target = "https://example.test/api/version"
    shared = park(env, repo, "echo shared", target=target)
    local = park(env, repo, "echo loopback", target="http://[::1]:8090/api/version")
    for deployment in (target, "http://[::1]:8090/api/version"):
        assert r.observe(deployment, repo["merged"], evidence="version report")
    assert "target_node" not in q.get(shared)["release_wait"]

    assert cli.main(["release-sweep", "--local-targets-only", "--json"]) == 0
    assert [row["ref"] for row in json.loads(capsys.readouterr().out)["results"]] == [local]
    assert q.get(local)["status"] == "closed"
    assert q.get(shared)["release_sweep"]["state"] == "pending"
    assert [row["ref"] for row in r.sweep(log=lambda _: None)["results"]] == [shared]


def test_legacy_local_sweep_needs_a_host_on_shared_store(env, repo):
    q, *_rest, name, r = env
    wait = dict(q.get(park(env, repo))["release_wait"])
    del wait["target_node"]
    unobserved = _ticket(q, name)
    q.await_release(unobserved, "w1", wait)
    pending = _ticket(q, name)
    q.await_release(pending, "w1", wait)
    q.mark_release_sweep(pending, wait, event={"build": repo["merged"], "wait": wait},
                         sweep={"state": "pending", "since": q._now_iso()})
    release(env, repo)
    assert q.get(unobserved)["release_sweep"]["target_node"] in r.messages.local_node_ids()
    assert q.get(unobserved)["release_wait"] == wait

    swept = {row["ref"] for row in r.sweep(log=lambda _: None)["results"]}
    assert unobserved in swept
    if name == "GHI":
        assert pending not in swept
        assert r.reopen_stale_sweeps(now=datetime.now(timezone.utc) + timedelta(hours=3)) == [
            dict(ref=pending, status="open", sweep="fallback")]
    else:
        assert pending in swept


def test_cli_release_sweep(env, repo, capsys):
    q, cli, *_rest = env
    ref = park(env, repo, "echo hello")
    release(env, repo)
    assert cli.main(["release-sweep", "--dry-run"]) == 0
    assert "would run `echo hello`" in capsys.readouterr().out
    assert cli.main(["release-sweep", "--json"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["results"][0]["ref"] == ref and out["results"][0]["outcome"] == "passed"
    assert cli.main(["release-sweep"]) == 0
    assert "no pending live checks" in capsys.readouterr().out


def test_no_parking_audit_allows_only_current_saved_check(env, repo, monkeypatch):
    import runpy
    from pathlib import Path
    from watchtower import watches

    q, *_rest, r = env
    ref = park(env, repo)
    release(env, repo)
    item = q.get(ref)
    monkeypatch.setattr(watches, "inventory", lambda: ([item], []))
    audit = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/audit-no-parking.py"))["audit"]
    assert audit()["status"] == "pass"
    with pytest.raises(ValueError, match="already observed"):
        r.validate_wait(item, item["release_wait"])

    original = item["release_wait"]
    item["release_wait"] = dict(original, entered_at="another generation")
    assert audit()["status"] == "fail"
    item["release_wait"] = original
    item["release_sweep"]["since"] = (datetime.now(timezone.utc) - timedelta(seconds=r.SWEEP_FALLBACK_S + 1)).isoformat()
    assert audit()["status"] == "fail"
    del item["release_sweep"]
    assert audit()["status"] == "fail"


def test_cross_host_release_uses_queue_checkout_without_rewriting_wait(env, repo, tmp_path):
    q, *_rest, name, r = env
    ref = park(env, repo, "test -f base.txt")
    saved = q.get(ref)["release_wait"]
    local = tmp_path / "other-host"
    os.rename(repo["path"], local)
    r.config.set_repo_path(name, str(local))
    assert release(env, repo)
    assert q.get(ref)["release_wait"] == saved
    assert r.sweep()["results"][0]["outcome"] == "passed"
    assert q.get(ref)["status"] == "closed"


def test_sweep_does_not_run_in_unrelated_queue_checkout(env, repo, tmp_path):
    q, *_rest, name, r = env
    ref = park(env, repo, "touch wrong-checkout")
    assert release(env, repo)
    os.rename(repo["path"], tmp_path / "unavailable")
    unrelated = tmp_path / "unrelated"
    unrelated.mkdir()
    r.config.set_repo_path(name, str(unrelated))
    assert r.sweep()["results"][0]["outcome"] == "failed"
    assert not (unrelated / "wrong-checkout").exists()
    assert q.get(ref)["status"] == "open"
