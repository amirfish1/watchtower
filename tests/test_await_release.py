"""Release waits never expire into the pool; only a containing build moves them."""
from tests.legacy_blocks import block as legacy_block, set_wait as legacy_wait

import importlib
import json
from datetime import datetime, timedelta, timezone

import pytest

from tests.legacy_defer import seed as seed_defer, snapshot

from tests.test_owner_view import _load, _ticket
from tests.test_release_wait import repo  # noqa: F401


@pytest.fixture(params=["file", "github"])
def env(request, tmp_path, monkeypatch):
    # The file case also reads and removes the GitHub list cache. Never
    # inherit an earlier backend reload's HOME or the operator's live cache.
    monkeypatch.setenv("WATCHTOWER_GH_LIST_CACHE_FILE", str(tmp_path / "gh-list-cache.json"))
    result = _load(tmp_path, monkeypatch, request.param)
    from watchtower import releases
    importlib.reload(releases)
    return (*result, releases)


def park(env, repo, *, live=True, commit=None):
    q, cli, _a, _ov, name, r = env
    ref = _ticket(q, name)
    r.park(ref, "w1", repo=repo["path"], commit=commit or repo["merged"],
           branch="origin/next", target="ccc:dashboard", reason="merged fix; awaiting adoption",
           live_check=live, summary="Fixed the reported problem.\n\n- Verified tests.",
           verified="focused regression suite passed")
    return ref


def test_wait_is_distinct_hidden_and_unclaimable_forever(env, repo, capsys):
    q, cli, _a, _ov, name, r = env
    ref = park(env, repo)
    item = q.get(ref)
    assert item["status"] == "awaiting_release"
    assert not item.get("deferred_until") and not item.get("claimed_by")
    assert q.count_claimable(project=name) == 0
    with pytest.raises(ValueError, match="not open"):
        q.claim_by_ref(ref, "w2")
    assert cli.main(["ls", "-q", name, "--json"]) == 0
    assert ref not in capsys.readouterr().out
    assert cli.main(["ls", "-q", name, "--status", "awaiting_release", "--json"]) == 0
    assert ref in capsys.readouterr().out
    from watchtower import liveness
    assert liveness.classify(liveness.project(item)).id == "release.wait"


def test_event_is_build_checked_and_live_check_happens_once(env, repo):
    q, _cli, _a, _ov, name, r = env
    ref = park(env, repo, commit=repo["relanded"])
    assert r.observe("watchtower:local", repo["merged"], evidence="other target") == []
    assert r.observe("ccc:dashboard", repo["base"], evidence="old build") == []
    assert r.observe("ccc:dashboard", "deadbeef", evidence="unknown build") == []
    # Cherry-picked fix: same patch in the serving build counts.
    from tests.test_release_wait import _git
    build = _git(repo["path"], "rev-parse", "origin/next")
    assert r.observe("ccc:dashboard", build, evidence="running process report") == [dict(ref=ref, status="open")]
    assert q.get(ref)["release_event"]["build"] == build
    assert not q.get(ref).get("release_wait")
    assert r.observe("ccc:dashboard", build, evidence="repeat") == []
    assert q.count_claimable(project=name) == 1
    assert q.claim_by_ref(ref, "w2")


@pytest.mark.parametrize("path", ["observer", "sweep_fallback"])
@pytest.mark.parametrize("readiness", ["needs-shaping", "needs-spec", "needs-rationale"])
def test_live_check_reopen_of_built_unready_ticket_is_claimable(env, repo, readiness, path):
    """WT-163: built despite needs-shaping, then reopened for its live check."""
    q, _cli, _a, _ov, name, r = env
    ref = park(env, repo)
    q.update(ref, readiness=readiness)
    assert q.get(ref)["readiness"] == readiness
    if path == "observer":
        r.observe("ccc:dashboard", repo["merged"], evidence="process boot")
    else:
        r.reopen_for_worker(q.get(ref), "release sweep did not run")
    item = q.get(ref)
    assert item["status"] == "open" and item["readiness"] == "ready"
    assert q.count_claimable(project=name) == 1
    assert q.claim_next("w2", project=name)["ref"] == ref


@pytest.mark.parametrize("path", ["observer", "sweep_fallback"])
def test_live_check_reopen_beats_the_queue_type_restriction(env, repo, path):
    """WT-193: a bugs-only queue still runs a built feature's live check."""
    q, _cli, _a, _ov, name, r = env
    from watchtower import config, health, workers
    config.set_auto_drain(name, True)
    config.set_grace_s(name, 0)
    config.set_claim_types(name, ["bug"])
    ref = park(env, repo)
    q.update(ref, item_type="feature")
    plain = _ticket(q, name)
    q.update(plain, item_type="feature")
    if q.get(plain)["status"] == "in_progress":
        q.update_status(plain, "open")
    if path == "observer":
        r.observe("ccc:dashboard", repo["merged"], evidence="process boot")
    else:
        r.reopen_for_worker(q.get(ref), "release sweep did not run")
    assert q.get(ref)["type"] == "feature" and q.get(plain)["status"] == "open"
    assert q.count_claimable(project=name, item_types=["bug"]) == 1
    assert q.count_manual_eligible(project=name, item_types=["bug"]) == 1
    row = health.queue_status(name, q.list_items(project=name), claim_types=["bug"])
    assert row["claimable_depth"] == 1
    planned = workers.reconcile_once(dry_run=True)["spawned"]
    assert [s["queue"] for s in planned] == [name]
    assert q.claim_next("w2", project=name, item_types=["bug"])["ref"] == ref
    # The ordinary feature nobody asked to run stays in the backlog.
    assert q.claim_next("w3", project=name, item_types=["bug"]) is None
    assert q.count_claimable(project=name, item_types=["bug"]) == 0
    # An explicit run request on it is honored too.
    q.mark_runnable(plain)
    assert q.claim_next("w3", project=name, item_types=["bug"])["ref"] == plain


@pytest.mark.parametrize("suffix", ["", " – bookyourmat"])
def test_legacy_bym_waits_follow_app_deployments_with_original_acceptance(env, repo, monkeypatch, suffix):
    q, _cli, _a, _ov, name, r = env
    old_target = "github:amirfish1/BYM-Finie:Production"
    app_target = f"{old_target} – bookyourmat-app"
    marketing_target = f"{old_target} – bookyourmat-marketing"
    monkeypatch.setattr(r, "served_spec", lambda t: {"pages": ["https://site"]} if t == marketing_target else None)

    def environment(path):
        assert path == "repos/amirfish1/BYM-Finie/environments/Production%20%E2%80%93%20bookyourmat-app"
        return {"name": "Production – bookyourmat-app"}

    monkeypatch.setattr(r, "_gh", environment)
    wait_options = dict(repo=repo["path"], commit=repo["merged"], branch="origin/next",
                        reason="waiting for production", summary="Fixed", verified="Focused test passed")
    current = _ticket(q, name)
    r.park(current, "w1", target=old_target, live_check=False, **wait_options)
    current_wait = q.get(current)["release_wait"]
    assert current_wait["target"] == app_target
    # An existing stored generation predates normalization at the CLI.
    legacy_wait = dict(current_wait, target=old_target + suffix, live_check=True)
    legacy = _ticket(q, name)
    q.await_release(legacy, "w1", legacy_wait)
    other = _ticket(q, name)
    r.park(other, "w1", target=marketing_target, **wait_options)

    assert r.observe(old_target, repo["base"], evidence="older app build") == []
    calls = []

    def probe(target):
        calls.append(target)
        return (repo["merged"], "GitHub app deployment") if target == app_target else ("", "")

    monkeypatch.setattr(r, "probe", probe)
    result = r.reconcile(force=True)
    assert calls == [app_target, marketing_target]
    assert {row["ref"]: row["status"] for row in result} == {legacy: "open", current: "closed"}
    item = q.get(legacy)
    assert item["release_event"]["target"] == app_target
    assert item["release_event"]["wait"] == legacy_wait
    assert item["run_requested"] is True
    assert q.get(other)["status"] == "awaiting_release"
    assert r.reconcile(force=True) == []
    with pytest.raises(ValueError, match="already observed"):
        r.validate_wait({"release_event": {"wait": legacy_wait}}, current_wait)


def test_preproven_close_preserves_summary_commit_and_evidence(env, repo):
    q, _cli, _a, _ov, _name, r = env
    ref = park(env, repo, live=False)
    assert r.observe("ccc:dashboard", repo["merged"], evidence="process boot") == [dict(ref=ref, status="closed")]
    item = q.get(ref)
    assert item["resolution"]["commit"] == repo["merged"]
    assert item["resolution"]["summary"].startswith("Fixed the reported problem.")
    assert item["release_event"]["wait"]["verified"] == "focused regression suite passed"
    assert r.observe("ccc:dashboard", repo["merged"], evidence="repeat") == []


def test_cannot_park_stranded_wrong_owner_or_missing_acceptance(env, repo):
    q, _cli, _a, _ov, name, r = env
    ref = _ticket(q, name)
    kwargs = dict(repo=repo["path"], commit=repo["merged"], branch="origin/next",
                  target="ccc:dashboard", reason="waiting", summary="Fixed", verified="focused test passed")
    with pytest.raises(ValueError, match="claimed by"):
        r.park(ref, "wrong", **kwargs)
    with pytest.raises(ValueError, match="no release will carry"):
        r.park(ref, "w1", **dict(kwargs, commit=repo["stranded"]))
    with pytest.raises(ValueError, match="--verified"):
        r.park(ref, "w1", live_check=False, **dict(kwargs, verified=""))
    assert q.get(ref)["status"] == "in_progress"


def test_observation_cas_does_not_reopen_manually_changed_ticket(env, repo):
    q, _cli, _a, _ov, _name, r = env
    ref = park(env, repo)
    stale = q.get(ref)
    q.update_status(ref, "closed", resolution={"summary": "manual close"})
    assert r.observe("ccc:dashboard", repo["merged"], evidence="late report", items=[stale]) == []
    assert q.get(ref)["status"] == "closed"


def test_owner_separates_waits_and_surfaces_three_day_or_dead_branch(env, repo):
    q, _cli, _a, ov, _name, r = env
    ref = park(env, repo)
    wait = q.get(ref)["release_wait"]
    entered = datetime.fromisoformat(wait["entered_at"].replace("Z", "+00:00"))
    fresh = ov.build(q.list_items(), now=entered + timedelta(days=2))
    assert fresh["blocked"] == 0 and len(fresh["awaiting_release"]) == 1
    assert fresh["release_attention"] == []
    stale = ov.build(q.list_items(), now=entered + timedelta(days=4))
    assert stale["release_attention"][0]["ref"] == ref
    from tests.test_release_wait import _git
    _git(repo["path"], "update-ref", "refs/remotes/origin/next", repo["base"])
    broken = ov.build(q.list_items(), now=entered)
    assert broken["release_attention"][0]["branch_state"] == "missing"
    assert r.observe("ccc:dashboard", repo["merged"], evidence="build") == []


def test_migration_preserves_old_window_and_never_touches_integration(env, repo, monkeypatch):
    q, _cli, _a, _ov, name, r = env
    good = _ticket(q, name)
    reason = f"[awaits release: {repo['merged'][:12]} on origin/next] next release"
    old = seed_defer(q, good, "w1", "+1d", reason)
    other = _ticket(q, name, worker="w2")
    seed_defer(q, other, "w2", "+1d", "[awaits integration: owner s; path PR] waiting")
    monkeypatch.setattr(r.config, "repo_path", lambda _: repo["path"])
    monkeypatch.setattr(r, "migration_target", lambda _: "ccc:dashboard")
    # GitHub backend config supplies its own path; fixture's is empty.
    dry = r.migrate(project=name)
    assert [i["ref"] for i in dry["candidates"]] == [good]
    assert q.get(good)["status"] == "open"
    result = r.migrate(project=name, apply=True)
    assert [i["ref"] for i in result["migrated"]] == [good]
    wait = q.get(good)["release_wait"]
    assert wait["previous_defer"]["until"] == old["deferred_until"]
    assert q.get(other)["status"] == "open" and snapshot(q, other)["deferred_until"]


def test_probe_failure_does_not_wake_and_targets_are_coalesced(env, repo, monkeypatch):
    q, _cli, _a, _ov, _name, r = env
    refs = [park(env, repo), park(env, repo)]
    calls = []
    def failed(target):
        calls.append(target)
        raise OSError("offline")
    monkeypatch.setattr(r, "probe", failed)
    assert r.reconcile(force=True) == [] and calls == ["ccc:dashboard"]
    assert all(q.get(ref)["status"] == "awaiting_release" for ref in refs)


def test_github_probe_uses_only_latest_successful_environment(env, monkeypatch):
    *_, r = env
    monkeypatch.setattr(r, "_gh", lambda path: ([dict(id=9, environment="production", sha="a" * 40)]
        if "deployments?" in path else [dict(state="pending")]))
    assert r.probe("github:test/repo:production") == ("", "")
    monkeypatch.setattr(r, "_gh", lambda path: ([dict(id=9, environment="production", sha="a" * 40)]
        if "deployments?" in path else [dict(state="success")]))
    assert r.probe("github:test/repo:production")[0] == "a" * 40


def test_same_status_new_wait_generation_is_not_overwritten(env, repo):
    q, _cli, _a, _ov, _name, r = env
    ref = park(env, repo)
    stale = q.get(ref)
    q.update_status(ref, "open", reason="different delivery")
    q.claim_by_ref(ref, "w2")
    r.park(ref, "w2", repo=repo["path"], commit=repo["relanded"], branch="origin/next",
           target="ccc:dashboard", reason="new fix must ship", summary="Fixed", verified="focused test passed")
    assert r.observe("ccc:dashboard", repo["merged"], evidence="old event", items=[stale]) == []
    assert q.get(ref)["release_wait"]["worker"] == "w2"


def test_real_running_build_endpoint_wakes_wait(env, repo):
    import json
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    q, _cli, _a, _ov, name, r = env
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"code_rev": repo["merged"]}).encode())
        def log_message(self, *args):
            pass
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        ref = _ticket(q, name)
        r.park(ref, "w1", repo=repo["path"], commit=repo["merged"], branch="origin/next",
               target=f"http://127.0.0.1:{server.server_port}/api/version", reason="adoption", summary="Fixed", verified="focused test passed")
        assert r.reconcile(force=True) == [dict(ref=ref, status="open")]
        assert q.get(ref)["release_event"]["evidence"].startswith("running build from http:")
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def test_required_gates_cannot_be_bypassed_by_automatic_close(env, repo, monkeypatch):
    q, _cli, _a, _ov, name, r = env
    ref = _ticket(q, name)
    kwargs = dict(repo=repo["path"], commit=repo["merged"], branch="origin/next",
                  target="ccc:dashboard", reason="adoption", live_check=False,
                  summary="Fixed", verified="passed")
    monkeypatch.setattr(q, "effective_gates", lambda _: ["verify"])
    with pytest.raises(ValueError, match="required gates"):
        r.park(ref, "w1", **kwargs)
    monkeypatch.setattr(q, "effective_gates", lambda _: [])
    r.park(ref, "w1", **kwargs)
    monkeypatch.setattr(q, "effective_gates", lambda _: ["verify"])
    assert r.observe("ccc:dashboard", repo["merged"], evidence="report") == [dict(ref=ref, status="open")]


def test_github_production_environment_is_exact_and_url_encoded(env, monkeypatch):
    *_, r = env
    calls = []
    env_name = "Production – bookyourmat-app"
    def gh(path):
        calls.append(path)
        return ([dict(id=2, environment=env_name, sha="a" * 40)] if "deployments?" in path
                else [dict(state="success")])
    monkeypatch.setattr(r, "_gh", gh)
    assert r.probe(f"github:owner/repo:{env_name}")[0] == "a" * 40
    assert "environment=Production%20%E2%80%93%20bookyourmat-app" in calls[0]


def test_github_wait_uses_explicit_state_without_a_clock_sentinel(env, repo):
    q, _cli, _a, _ov, name, r = env
    if name != "GHI":
        pytest.skip("GitHub wire compatibility")
    ref = park(env, repo)
    from watchtower.github_backend import _split_body
    item = q.get(ref)
    _, meta = _split_body(item["_github_body"])
    assert "deferred_until" not in meta
    assert meta["release_wait"] and item["status"] == "awaiting_release"
    assert not item["work_it"] and q.claim_next("other", project=name) is None
    r.observe("ccc:dashboard", repo["merged"], evidence="process")
    item = q.get(ref)
    _, meta = _split_body(item["_github_body"])
    assert "deferred_until" not in meta and "release_wait" not in meta
    assert item["run_requested"]


def test_daemon_version_endpoint_reports_frozen_boot_build(env, monkeypatch, tmp_path):
    import json
    import threading
    import urllib.request
    from watchtower import dashboard
    *_, r = env
    monkeypatch.setattr(r, "RUNTIME_BUILD", "a" * 40)
    httpd = dashboard.ThreadingHTTPServer(("127.0.0.1", 0), dashboard._Handler)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{httpd.server_port}/api/version") as res:
            assert json.load(res)["code_rev"] == "a" * 40
        # CCC may publish a port different from 8090, which another app owns.
        monkeypatch.delenv("CCC_SERVER", raising=False)
        port_file = tmp_path / "ccc-port.txt"
        port_file.write_text(f"http://127.0.0.1:{httpd.server_port}")
        monkeypatch.setattr(r, "CCC_PORT_FILE", port_file)
        assert r.probe("ccc:dashboard")[0] == "a" * 40
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join(timeout=2)


def test_legacy_release_defer_is_retired_even_when_target_is_known(env, repo, monkeypatch, capsys):
    q, cli, _a, _ov, name, r = env
    ref = _ticket(q, name)
    monkeypatch.setattr(r, "migration_target", lambda _: "ccc:dashboard")
    before = q.get(ref)
    assert cli.main(["defer", ref, "--worker", "w1", "--until", "+1d", "--reason", "adoption",
                     "--awaits", "release", "--commit", repo["merged"],
                     "--release-branch", "origin/next", "--repo", repo["path"], "--json"]) == 1
    assert "wt await-release" in capsys.readouterr().err
    assert q.get(ref) == before


def test_unknown_github_target_preserves_claim(env, repo, monkeypatch, capsys):
    q, cli, _a, _ov, name, r = env
    ref = _ticket(q, name)
    before = q.get(ref)
    args = ["await-release", ref, "--worker", "w1", "--commit", repo["merged"],
            "--release-branch", "origin/next", "--repo", repo["path"],
            "--reason", "adoption", "--live-check", "--summary", "Fixed",
            "--verified", "focused test passed", "--target"]
    monkeypatch.setattr(r, "_gh", lambda path: {"name": "Production"})
    for target in ("github:amirfish1/BYM-Finie:Production – bookyourmat",
                   "github:other/repo:production"):
        assert cli.main(args + [target]) == 1
        assert target in capsys.readouterr().err
        assert q.get(ref) == before

    def unavailable(path):
        raise OSError("unavailable")

    monkeypatch.setattr(r, "_gh", unavailable)
    assert cli.main(args + ["github:other/repo:Production"]) == 1
    assert "unreachable" in capsys.readouterr().err
    assert q.get(ref) == before


def test_await_release_and_observe_cli_round_trip(env, repo, capsys):
    import json
    q, cli, _a, _ov, name, _r = env
    ref = _ticket(q, name)
    args = ["await-release", ref, "--worker", "w1", "--commit", repo["merged"],
            "--release-branch", "origin/next", "--repo", repo["path"],
            "--target", "ccc:dashboard", "--reason", "adoption", "--live-check", "--json",
            "--summary", "Fixed", "--verified", "focused test passed"]
    assert cli.main(args) == 0
    assert json.loads(capsys.readouterr().out)["status"] == "awaiting_release"
    assert cli.main(["release-observe", "--target", "ccc:dashboard", "--build", repo["merged"],
                     "--evidence", "frozen process revision"]) == 0
    assert json.loads(capsys.readouterr().out) == [dict(ref=ref, status="open")]
    assert q.get(ref)["run_requested"]


def test_new_release_commit_is_fetched_before_build_comparison(env, repo, tmp_path):
    from tests.test_release_wait import _git
    q, _cli, _a, _ov, name, r = env
    bare = tmp_path / "origin.git"
    _git(repo["path"], "init", "--bare", str(bare))
    _git(repo["path"], "remote", "add", "origin", str(bare))
    _git(repo["path"], "push", "origin", "next")
    ref = park(env, repo)
    builder = tmp_path / "builder"
    _git(repo["path"], "clone", "--branch", "next", str(bare), str(builder))
    _git(builder, "config", "user.email", "t@example.com")
    _git(builder, "config", "user.name", "t")
    (builder / "release.txt").write_text("new production build\n")
    _git(builder, "add", "release.txt")
    _git(builder, "commit", "-m", "release after parking")
    build = _git(builder, "rev-parse", "HEAD")
    _git(builder, "push", "origin", "next")
    assert r.release_wait.on_branch(repo["path"], repo["merged"], build)["state"] == "unknown"
    assert r.observe("ccc:dashboard", build, evidence="new running release") == [dict(ref=ref, status="open")]
    # A deleted release branch must not keep a stale origin/next as proof.
    ref = _ticket(q, name, worker="w2")
    r.park(ref, "w2", repo=repo["path"], commit=repo["merged"], branch="origin/next",
           target="ccc:dashboard", reason="another ticket release check", summary="Fixed", verified="focused test passed")
    _git(builder, "push", "origin", "--delete", "next")
    assert r.observe("ccc:dashboard", build, evidence="branch was deleted") == []
    assert r.owner_rows([q.get(ref)])[0]["branch_state"] == "unknown"


def test_release_wait_satisfies_dependents_and_dispatches_once_per_queue(env, repo, monkeypatch, capsys):
    import json
    from watchtower import workers
    q, cli, _a, _ov, name, r = env
    parent = _ticket(q, name)
    children = [q.enqueue(project=name, note="dependent", blocked_by=[parent])["ref"]
                for _ in range(2)]
    assert q.count_claimable(project=name) == 0
    calls = []

    def dispatch(project, ref):
        # The transition must be persisted and its lock released first.
        assert q.get(parent)["status"] == "awaiting_release"
        assert q.count_claimable(project=name) == 2
        calls.append((project, ref))

    monkeypatch.setattr(workers, "dispatch_after_enqueue", dispatch)
    r.park(parent, "w1", repo=repo["path"], commit=repo["merged"],
           branch="origin/next", target="ccc:dashboard", reason="adoption", summary="Fixed", verified="focused test passed")
    assert calls == [(name, children[0])]
    assert q.get(parent)["status"] == "awaiting_release"
    assert cli.main(["ls", "-q", name, "--json"]) == 0
    rows = json.loads(capsys.readouterr().out)
    assert {row["ref"] for row in rows} == set(children)
    assert all(not row["waiting_on"] for row in rows)
    assert q.claim_by_ref(children[0], "w2")
    assert q.claim_next("w3", project=name)["ref"] == children[1]


@pytest.mark.parametrize("status", ["closed", "awaiting_release"])
def test_release_completion_preserves_stuck_and_missing_blockers(env, status):
    q, *_ = env
    parent = dict(ref="T-1", status=status)
    child = dict(ref="T-2", status="open", blocked_by=["T-1"])
    assert q._blocker_state(parent) == "satisfied"
    assert q.blocker_verdict(child, {"T-1": parent}) == ("ok", "")
    for flags in ({"product_nack": True}, {"resolution": {"unresolved": ["T-3 remaining"]}}):
        stuck = dict(parent, **flags)
        assert q._blocker_state(stuck) == "stuck"
        assert q.blocker_verdict(child, {"T-1": stuck}) == ("stuck", "T-1")
        assert q.waiting_on(child, {"T-1": stuck}) == ["T-1"]
    assert q.blocker_verdict(child, {}) == ("waiting", "T-1")
    assert q.waiting_on(dict(child, status="awaiting_release"), {}) == []


def test_completed_dependents_do_not_appear_in_unblock_notifications(env, monkeypatch):
    q, *_ = env
    rows = [dict(ref=f"T-{i}", status=status, blocked_by=["T-1"])
            for i, status in enumerate(("open", "closed", "awaiting_release"), 2)]
    monkeypatch.setattr(q, "list_items", lambda **_: rows)
    assert q._dependents_of("T-1") == ["T-2"]


def test_legacy_dependency_answer_names_release_state(env):
    q, _cli, answers, *_ = env
    assert "code complete, awaiting release" in answers.dependency_answer_text(
        dict(ref="T-1", status="awaiting_release"))


def test_legacy_dependency_wait_resumes_on_release_completion(env, repo, monkeypatch):
    q, cli, answers, _ov, name, r = env
    parent = park(env, repo)
    child = _ticket(q, name, worker="w2")
    legacy_block(q, child, session_id="w2", question="wait for prerequisite",
            wait_on="dependency", wait_ref=parent)
    calls = []
    monkeypatch.setattr(cli, "deliver_dependency_answer", lambda *args: calls.append(args) or True)
    assert answers.resume_dependency_waits() == [f"{child}:{parent}"]
    assert "code complete, awaiting release" in calls[0][1]


def test_dashboard_progress_counts_release_wait_as_complete(env, monkeypatch):
    from watchtower import dashboard
    q, _cli, _a, _ov, name, _r = env
    rows = [dict(ref=f"{name}-{i}", project=name, status=status)
            for i, status in enumerate(("open", "closed", "awaiting_release"), 1)]
    monkeypatch.setattr(q, "list_items", lambda **_: rows)
    page = dashboard.render_index(dict(queues=[dict(queue=name)], workers=[]), chat_rows=[])
    assert '<span>2/3</span>' in page


@pytest.mark.parametrize("reason", ["wait for natural QA acceptance", "post-release evidence window", "hosted acceptance remains open"])
def test_release_rejects_evidence_parking(env, repo, reason):
    q, _, _, _, name, r = env
    ref = _ticket(q, name)
    with pytest.raises(ValueError, match="release-only"):
        r.park(ref, "w1", repo=repo["path"], commit=repo["merged"], branch="origin/next",
               target="ccc:dashboard", reason=reason, summary="Fixed", verified="focused test passed")
    assert q.get(ref)["status"] == "in_progress"


def test_release_allows_one_post_release_acceptance_check(env, repo):
    q, cli, _, _, name, _ = env
    ref = _ticket(q, name)
    reason = "Production predates the fix. This incident carries the post-release acceptance check."
    progress = "After deployment, run the exact synthetic-studio request once."
    assert cli.main(["await-release", ref, "--worker", "w1", "--repo", repo["path"],
                     "--commit", repo["merged"], "--release-branch", "origin/next",
                     "--target", "ccc:dashboard", "--reason", reason,
                     "--live-check", "--progress", progress,
                     "--summary", "Fixed", "--verified", "focused test passed"]) == 0
    item = q.get(ref)
    assert item["status"] == "awaiting_release"
    assert item["release_wait"]["live_check"] is True
    assert any(h.get("text") == progress for h in item["history"])


def test_release_explains_retained_after_close_dependency(env, repo, capsys):
    q, cli, _, _, name, _ = env
    prerequisite = _ticket(q, name, worker="child-worker")
    q.close(prerequisite, "child-worker", resolution={"summary": "Complete", "no_code": True})
    ref = q.enqueue(project=name, note="Verify release", blocked_by=[prerequisite],
                    blocked_by_until_closed=[prerequisite])["ref"]
    q.claim_by_ref(ref, "w1")
    command = ["await-release", ref, "--worker", "w1", "--repo", repo["path"],
               "--commit", repo["merged"], "--release-branch", "origin/next",
               "--target", "ccc:dashboard", "--reason", "Waiting for the containing build",
               "--summary", "Fixed", "--verified", "focused test passed"]

    assert cli.main(command) == 1
    error = capsys.readouterr().err
    assert prerequisite in error
    assert f"wt edit {ref} --clear-after" in error
    assert q.get(ref)["blocked_by_until_closed"] == [prerequisite]
    assert cli.main(["edit", ref, "--clear-after"]) == 0
    assert cli.main(command) == 0
    assert q.get(ref)["status"] == "awaiting_release"


def test_observed_generation_gets_one_live_check_and_cannot_repark(env, repo):
    q, _, _, _, name, r = env
    ref = park(env, repo)
    r.observe("ccc:dashboard", repo["merged"], evidence="real containing build")
    q.claim_by_ref(ref, "live-check")
    with pytest.raises(ValueError, match="already observed"):
        r.park(ref, "live-check", repo=repo["path"], commit=repo["merged"], branch="origin/next",
               target="ccc:dashboard", reason="wait for another release")
    # The direct backend/API path must enforce the same generation guard.
    previous = q.get(ref)["release_event"]["wait"]
    with pytest.raises(ValueError, match="already observed"):
        q.await_release(ref, "live-check", previous)
    assert q.get(ref)["status"] == "in_progress"


def test_dependent_hints_survive_stale_and_missing_github_snapshots(env, monkeypatch):
    from watchtower import github_backend as gh
    q, _cli, _a, _ov, name, _r = env
    parent = _ticket(q, name)
    child = q.enqueue(project=name, note="dependent", blocked_by=[parent])["ref"]
    q.list_items(project=name, fresh=True)
    cache = gh._read_persisted_list_cache()
    for entry in cache.values():
        entry.update(at=0, stale=True)
    gh._list_cache_path().write_text(json.dumps(cache))
    calls = []

    def offline(self, args, **kwargs):
        calls.append(args)
        raise gh.GitHubBackendError("unrelated GitHub reader unavailable")

    monkeypatch.setattr(gh.GitHubIssuesBackend, "_run_raw", offline)
    assert q._dependents_of(parent) == [child]
    assert not calls
    gh._list_cache_path().unlink()
    assert q._dependents_of(parent) == ([child] if name == "T" else [])
    assert not calls


def test_release_save_returns_without_revalidating_unrelated_queues(env, repo, monkeypatch):
    from watchtower import github_backend as gh, config
    q, _cli, _a, _ov, name, r = env
    # The saved release must not depend on any other repository being online.
    config.set_backend("UNRELATED", "github")
    config.set_github_repo("UNRELATED", "another/repo")
    original = gh.GitHubIssuesBackend._run_raw
    calls = []

    def guarded(self, args, **kwargs):
        if self.repo == "another/repo":
            calls.append(args)
            raise gh.GitHubBackendError("unrelated repository is offline")
        return original(self, args, **kwargs)

    monkeypatch.setattr(gh.GitHubIssuesBackend, "_run_raw", guarded)
    ref = park(env, repo)
    assert q.get(ref)["status"] == "awaiting_release"
    assert not calls


def test_served_vercel_target_needs_agreeing_pages_and_a_promoted_build(env, monkeypatch, tmp_path):
    import subprocess
    from watchtower import config
    *_, r = env
    monkeypatch.setattr(config, "config_path", lambda: tmp_path / "queue-config.json")
    target = "github:owner/repo:Production – site"
    config.config_path().with_name("release-targets.json").write_text(json.dumps({target: {
        "vercel_project": "site", "vercel_scope": "team", "branch": "main",
        "pages": ["https://a.example/", "https://b.example/"]}}))
    pages = {"https://a.example/": "dpl_new", "https://b.example/": "dpl_old"}
    meta = {"name": "site", "target": "production", "readyState": "READY",
            "aliasAssignedAt": 1, "gitSource": {"ref": "main", "sha": "a" * 40}}
    monkeypatch.setattr(r, "_served_deployment", pages.__getitem__)
    monkeypatch.setattr(r.subprocess, "run", lambda *a, **k: subprocess.CompletedProcess(a, 0, json.dumps(meta), ""))
    monkeypatch.setattr(r, "_gh", lambda path: pytest.fail("a served target must not ask GitHub"))
    assert r.probe(target) == ("", "")  # the hosts disagree mid-promotion
    pages["https://b.example/"] = "dpl_new"
    build, evidence = r.probe(target)
    assert build == "a" * 40 and "dpl_new" in evidence
    for unpromoted in ({"aliasAssignedAt": None}, {"target": None}, {"gitSource": {"ref": "next", "sha": "a" * 40}}):
        meta_before, meta = meta, {**meta, **unpromoted}
        assert r.probe(target) == ("", "")
        meta = meta_before


@pytest.mark.parametrize("missing", ["--summary", "--verified", "both"])
def test_await_release_refuses_empty_summary_or_verified(env, repo, capsys, missing):
    """WT-154: a fix never parks without what changed and how it was checked."""
    q, cli, _, _, name, _ = env
    ref = _ticket(q, name)
    before = q.get(ref)
    fields = {"--summary": "Fixed the tap target.", "--verified": "not reproduced, not browser-checked"}
    if missing == "both":
        fields = {"--summary": "  ", "--verified": ""}
    else:
        fields[missing] = "   "
    command = ["await-release", ref, "--worker", "w1", "--repo", repo["path"],
               "--commit", repo["merged"], "--release-branch", "origin/next",
               "--target", "ccc:dashboard", "--reason", "merged fix", "--live-check"]
    for flag, value in fields.items():
        command += [flag, value]
    assert cli.main(command) == 1
    err = capsys.readouterr().err
    for flag in (("--summary", "--verified") if missing == "both" else (missing,)):
        assert flag in err
    assert "Nothing was changed" in err
    after = q.get(ref)
    assert after["status"] == "in_progress" and not after.get("release_wait")
    assert after["history"] == before["history"]


def test_await_release_posts_summary_and_verification_comment(tmp_path, monkeypatch, repo):
    """WT-154: the parked fix's summary is a visible GitHub issue comment."""
    import json as _json
    import os
    q, cli, _a, _ov, name = _load(tmp_path, monkeypatch, "github")
    ref = _ticket(q, name)
    summary = "Credits-ready message now waits for the booking to finish."
    verified = "reproduced at 390x844 before; focused test and browser check pass after"
    assert cli.main(["await-release", ref, "--worker", "w1", "--repo", repo["path"],
                     "--commit", repo["merged"], "--release-branch", "origin/next",
                     "--target", "ccc:dashboard", "--reason", "merged fix", "--live-check",
                     "--summary", summary, "--verified", verified]) == 0
    state = _json.loads(open(os.environ["FAKE_GH_STATE"]).read())
    bodies = [c["body"] for issue in state["issues"] for c in issue.get("comments", [])]
    posted = [b for b in bodies if summary in b]
    assert len(posted) == 1 and f"Verified: {verified}" in posted[0]
    entry = [h for h in q.get(ref)["history"] if h.get("event") == "await_release"][-1]
    assert entry.get("entry_key") and entry["release_wait"]["summary"] == summary


def _merged_fix(path, ref, *, merge_fix_into_next=False, conflict=False):
    """The BECKY-5300 history: two fix commits behind a merge that is on
    origin/next, while main has neither. Returns (merge, [fix commits])."""
    from pathlib import Path
    from tests.test_release_wait import _git

    def commit(name, text, message):
        (Path(path) / name).write_text(text)
        _git(path, "add", name)
        _git(path, "commit", "-q", "-m", message)
        return _git(path, "rev-parse", "HEAD")

    _git(path, "checkout", "-q", "-B", "main", "origin/next")
    _git(path, "checkout", "-q", "-b", "fix/merged")
    fixes = [commit("one.txt", "one\n", f"fix: one ({ref})"),
             commit("two.txt", "two\n", f"fix: two ({ref})")]
    _git(path, "checkout", "-q", "-B", "next", "main")
    commit("one.txt" if conflict else "peer.txt", "peer\n", "feat: unrelated work on next")
    ours, theirs = ("next", "fix/merged") if merge_fix_into_next else ("fix/merged", "next")
    _git(path, "checkout", "-q", ours)
    if conflict:
        import subprocess
        assert subprocess.run(["git", "-C", path, "merge", "-q", theirs], capture_output=True).returncode
        (Path(path) / "one.txt").write_text("one and peer\n")
        _git(path, "add", "one.txt")
        _git(path, "commit", "-q", "-m", "merge with a hand-made resolution")
    else:
        _git(path, "merge", "-q", "--no-ff", "-m", "merge", theirs)
    merge = _git(path, "rev-parse", "HEAD")
    _git(path, "update-ref", "refs/remotes/origin/next", merge)
    _git(path, "checkout", "-q", "main")
    return merge, fixes


@pytest.mark.parametrize("merge_fix_into_next", [False, True])
def test_merge_wait_is_released_only_when_every_fix_commit_was_picked(env, repo, merge_fix_into_next):
    """WT-183: a hotfix picks the ticket's commits; the parked merge never ships."""
    from tests.test_release_wait import _git
    q, _cli, _a, _ov, name, r = env
    ref = _ticket(q, name)
    merge, fixes = _merged_fix(repo["path"], ref, merge_fix_into_next=merge_fix_into_next)
    r.park(ref, "w1", repo=repo["path"], commit=merge, branch="origin/next", target="ccc:dashboard",
           reason="merged fix", summary="Fixed", verified="focused test passed")
    _git(repo["path"], "cherry-pick", fixes[0])
    partial = _git(repo["path"], "rev-parse", "HEAD")
    assert r.observe("ccc:dashboard", partial, evidence="partial hotfix") == []
    assert q.get(ref)["status"] == "awaiting_release"
    _git(repo["path"], "cherry-pick", fixes[1])
    build = _git(repo["path"], "rev-parse", "HEAD")
    assert r.observe("ccc:dashboard", build, evidence="full hotfix") == [dict(ref=ref, status="open")]


def test_merge_with_conflict_edits_is_not_equivalent_to_its_picks(repo):
    from tests.test_release_wait import _git
    from watchtower import release_wait
    merge, fixes = _merged_fix(repo["path"], "WT-9", conflict=True)
    _git(repo["path"], "cherry-pick", *fixes)
    assert release_wait.on_branch(repo["path"], merge, "main", "WT-9")["state"] == "missing"


def test_merge_whose_side_is_unclear_needs_both_sides(repo):
    from tests.test_release_wait import _git
    from watchtower import release_wait
    merge, fixes = _merged_fix(repo["path"], "WT-90")       # WT-9 is another ticket
    _git(repo["path"], "cherry-pick", *fixes)
    at = lambda ref: release_wait.on_branch(repo["path"], merge, "main", ref)["state"]  # noqa: E731
    assert at("WT-90") == "equivalent"
    assert at("WT-9") == at("") == "missing"
    _git(repo["path"], "cherry-pick", f"{merge}^2")
    assert at("WT-9") == at("") == "equivalent"


def test_merge_counts_ticket_commits_pushed_before_it(repo):
    """The first fix reached next before the merge, so it is on both sides."""
    from pathlib import Path
    from tests.test_release_wait import _git
    from watchtower import release_wait
    path = repo["path"]
    _git(path, "checkout", "-q", "-B", "main", "origin/next")
    _git(path, "checkout", "-q", "-B", "next")
    shas = {}
    for branch, name, message in (("next", "early.txt", "fix: early (WT-9)"),
                                  ("next", "peer.txt", "feat: peer"),
                                  ("fix/late", "late.txt", "fix: late (WT-9)")):
        if branch == "fix/late":
            _git(path, "checkout", "-q", "-b", branch, shas["early.txt"])
        (Path(path) / name).write_text(name)
        _git(path, "add", name)
        _git(path, "commit", "-q", "-m", message)
        shas[name] = _git(path, "rev-parse", "HEAD")
    _git(path, "merge", "-q", "--no-ff", "-m", "merge", "next")
    merge = _git(path, "rev-parse", "HEAD")
    _git(path, "checkout", "-q", "main")
    _git(path, "cherry-pick", shas["late.txt"])
    assert release_wait.on_branch(path, merge, "main", "WT-9")["state"] == "missing"
    _git(path, "cherry-pick", shas["early.txt"])
    assert release_wait.on_branch(path, merge, "main", "WT-9")["state"] == "equivalent"
