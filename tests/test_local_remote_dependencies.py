"""Real local persistence + offline GitHub issues, for both dependency directions."""
from tests.legacy_blocks import block as legacy_block, set_wait as legacy_wait

import time

import pytest

from test_github_backend import _install_fake_gh, _reload_isolated, _drainable


@pytest.fixture
def mixed(tmp_path, monkeypatch):
    state = _install_fake_gh(tmp_path, monkeypatch)
    monkeypatch.setenv("WATCHTOWER_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("WATCHTOWER_GH_ISSUE_TRANSPORT", "graphql")
    monkeypatch.setenv("WT_NO_AUTOSTART", "1")
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("REMOTE", "github")
    config.set_github_repo("REMOTE", "test-owner/test-repo")
    _drainable(config, "REMOTE")
    _drainable(config, "LOCAL")
    return q, state


def parent(q):
    return q.enqueue(project="REMOTE", title="owner acceptance", note="parent")["ref"]


def child(q, **kwargs):
    return q.enqueue(project="LOCAL", title="verify", note="child", **kwargs)["ref"]


def assert_waiting(q, ref):
    q.mark_runnable(ref)
    assert q.count_claimable(project="LOCAL") == 0
    assert q.count_manual_eligible(project="LOCAL") == 0
    assert q.peek_next(project="LOCAL") is None
    assert q.floor_routed_candidates("LOCAL", "") == []
    assert q.claim_next("downstream", project="LOCAL") is None
    with pytest.raises(ValueError, match="waiting|stuck"):
        q.claim_by_ref(ref, "downstream")


@pytest.mark.parametrize("edit", [False, True])
def test_local_dependency_waits_then_wakes(mixed, edit):
    q, _ = mixed
    upstream = parent(q)
    ref = child(q, blocked_by=[] if edit else [upstream])
    if edit:
        q.claim_by_ref(ref, "parked")
        legacy_block(q, ref, "parked", "existing dependency wait",
                wait_on="dependency", wait_ref=upstream)
        q.update(ref, blocked_by=[upstream], _dependency_wait=True)
    assert q.get(ref)["blocked_by"] == [upstream]
    assert q.get(ref)["needs_input"] is False
    assert_waiting(q, ref)
    # Owner-held remote parent must not wake its child.
    q.claim_by_ref(upstream, "upstream")
    legacy_block(q, upstream, "upstream", "owner acceptance remains outstanding")
    assert_waiting(q, ref)
    q.close(upstream, "upstream", resolution={"summary": "accepted", "no_code": True})
    assert q.count_claimable(project="LOCAL") == 1
    assert q.peek_next(project="LOCAL")["ref"] == ref
    import watchtower.health as health
    row = health.all_status(project="LOCAL", items=q.list_items(project="LOCAL"), fresh=True)[0]
    assert row["claimable_depth"] == 1 and row["blocked"] == 0
    assert q.claim_next("downstream", project="LOCAL")["ref"] == ref


@pytest.mark.parametrize("race", [None, "comment", "dependency_reopened"])
def test_backstop_rechecks_local_claim_with_github_dependency(mixed, monkeypatch, race):
    from watchtower import liveness

    q, _ = mixed
    upstream = parent(q)
    ref = child(q, blocked_by_until_closed=[upstream])
    q.claim_by_ref(upstream, "upstream")
    q.close(upstream, "upstream", resolution={"summary": "accepted", "no_code": True})
    q.claim_by_ref(ref, "downstream")
    monkeypatch.setattr(liveness, "claim_owner", lambda *_: liveness.Verdict("dead", "", "process gone", None))

    recover = q.recover_claim

    def apply_after_race(ident, **kwargs):
        if race == "comment":
            q.comment(ref, "new progress")
        elif race == "dependency_reopened":
            q.reopen(upstream)
        return recover(ident, **kwargs)

    monkeypatch.setattr(q, "recover_claim", apply_after_race)
    now = time.time() + liveness.stall_s() + 60
    acted, = liveness.sweep(now=now, only_ref=ref)
    assert acted["action"] == "reopen"
    item = q.get(ref)
    if race:
        assert acted["result"] == "race"
        assert item["status"] == "in_progress" and item["claimed_by"] == "downstream"
        assert not item.get("backstop")
    else:
        assert acted["result"] == "done"
        assert item["status"] == "open" and not item["claimed_by"]
        assert item["blocked_by_until_closed"] == [upstream]
        by_ref = q._refs_index(q.list_items(readonly=True))
        assert item["backstop"]["fingerprint"] == liveness.fingerprint(item, by_ref)


def test_closed_blocker_outside_the_recent_view_does_not_strand_a_dead_claim(mixed, monkeypatch):
    """Regression for OPS-2045: GitHub lists only recent closed issues, so the
    backstop read an old closed blocker as waiting while its write read it as
    done, and every reopen of the dead claim was refused as a race."""
    from watchtower import github_backend, liveness

    q, _ = mixed
    upstream = parent(q)
    ref = child(q, blocked_by=[upstream])
    q.claim_by_ref(upstream, "upstream")
    q.close(upstream, "upstream", resolution={"summary": "accepted", "no_code": True})
    q.claim_by_ref(ref, "downstream")
    backend_type = type(q._github_backend_for_project("REMOTE"))
    monkeypatch.setattr(backend_type, "list_items", lambda *_a, **_kw: [])
    monkeypatch.setattr(github_backend, "_read_persisted_list_cache", lambda: {})
    monkeypatch.setattr(liveness, "claim_owner",
                        lambda *_: liveness.Verdict("dead", "", "process gone", None))

    acted, = liveness.sweep(now=time.time() + liveness.stall_s() + 60, only_ref=ref)

    assert (acted["action"], acted["result"]) == ("reopen", "done")
    q.mark_runnable(ref)
    # The next command reuses the closed record instead of reading it again.
    monkeypatch.setattr(backend_type, "get", lambda *_a, **_kw: pytest.fail("re-read"))
    assert q.count_claimable(project="LOCAL") == 1


def count_exact_reads(q, monkeypatch):
    backend_type = type(q._github_backend_for_project("REMOTE"))
    reads, get = [], backend_type.get
    monkeypatch.setattr(backend_type, "get",
                        lambda self, ref, *a, **kw: reads.append(ref) or get(self, ref, *a, **kw))
    return backend_type, reads


@pytest.mark.parametrize("command", [
    ["ls", "-q", "REMOTE"], ["ls", "-q", "REMOTE", "--status", "open"], ["status", "-q", "REMOTE"]])
def test_display_reuses_listed_blockers(mixed, monkeypatch, capsys, command):
    """WT-182: listing read every blocker of the queue again, one GitHub call each."""
    from watchtower import cli

    q, _ = mixed
    upstream = parent(q)
    waiting = [q.enqueue(project="REMOTE", title=f"step {n}", note="n",
                         blocked_by=[upstream])["ref"] for n in range(3)]
    _, reads = count_exact_reads(q, monkeypatch)

    assert cli.main(command) == 0

    out = capsys.readouterr().out
    assert reads == []
    if command[0] == "ls":
        assert out.count(f"waiting on {upstream}:owner-acceptance") == len(waiting)
    else:
        assert f"[{len(waiting)} waiting on deps]" in out


def test_list_reads_only_displayed_rows_unlisted_blockers(mixed, monkeypatch, capsys):
    from watchtower import cli, github_backend

    q, _ = mixed
    upstreams = [parent(q) for _ in range(5)]
    for upstream in upstreams:
        child(q, blocked_by=[upstream])
    finished = parent(q)
    done = child(q, blocked_by=[finished])
    for ref in [*upstreams[1:], finished]:
        q.claim_by_ref(ref, "upstream")
        q.close(ref, "upstream", resolution={"summary": "accepted", "no_code": True})
    q.claim_by_ref(done, "downstream")
    q.close(done, "downstream", resolution={"summary": "done", "no_code": True})
    backend_type, reads = count_exact_reads(q, monkeypatch)
    monkeypatch.setattr(backend_type, "list_items", lambda *_a, **_kw: [])
    monkeypatch.setattr(github_backend, "_read_persisted_list_cache", lambda: {})

    assert cli.main(["ls", "-q", "LOCAL", "--limit", "2"]) == 0

    out = capsys.readouterr().out
    # The open blocker still shows as waiting, the closed one does not.
    assert out.count("waiting on") == 1
    assert f"waiting on {upstreams[0]}:owner-acceptance" in out
    assert sorted(reads) == sorted(upstreams[:2])


def test_supersession_keeps_cross_backend_and_release_gates(mixed):
    from watchtower.dependencies import local_host, resolve

    q, _ = mixed
    original = parent(q)
    replacement = child(q)
    strict = child(q, blocked_by_until_closed=[original])
    ordinary = parent(q)
    q.update(ordinary, blocked_by=[original])
    q.update(original, gates=["review"])
    held = q.close(original, resolution={
        "summary": "Closed as superseded", "no_code": True, "superseded_by": replacement,
    })
    assert held["status"] == "in_review"
    by_ref = resolve([], [original])
    assert q.waiting_on(q.get(strict), by_ref) == [original]
    q.accept(original)
    qualified = f"{local_host()}/{replacement}"
    assert q.get(original)["resolution"]["superseded_by"] == qualified
    assert q.waiting_on(q.get(strict), q.items_by_refs([original])) == [qualified]
    for ref in (strict, ordinary):
        with pytest.raises(ValueError, match="waiting"):
            q.claim_by_ref(ref, "downstream")

    q.update_status(replacement, "awaiting_release")
    assert q.claim_by_ref(ordinary, "ordinary")["ref"] == ordinary
    with pytest.raises(ValueError, match="waiting"):
        q.claim_by_ref(strict, "strict")
    q.close(replacement, resolution="Verified release")
    assert q.waiting_on(q.get(strict), resolve([], [original])) == []
    assert q.claim_by_ref(strict, "strict")["ref"] == strict


def test_supersession_validates_cycles_and_follows_a_chain(mixed):
    from watchtower.dependencies import resolve

    q, _ = mixed
    original = child(q)
    dependent = parent(q)
    q.update(dependent, blocked_by=[original])
    with pytest.raises(ValueError, match="cycle"):
        q.close(original, resolution={"summary": "Superseded", "superseded_by": dependent})
    assert q.get(original)["status"] == "open"
    middle = parent(q)
    final = child(q)
    q.close(original, resolution={"summary": "Superseded", "superseded_by": middle})
    with pytest.raises(ValueError, match="cycle"):
        q.close(middle, resolution={"summary": "Superseded", "superseded_by": original})
    with pytest.raises(ValueError, match="cycle"):
        q.update(middle, blocked_by=[dependent])
    q.close(middle, resolution={"summary": "Superseded", "superseded_by": final})
    q.close(final, resolution="Work complete")
    assert q.waiting_on(q.get(dependent), resolve([], [original])) == []
    assert q.claim_by_ref(dependent, "downstream")["ref"] == dependent

    q.reopen(original)
    assert q.waiting_on(q.get(dependent), resolve([], [original])) == [original]
    q.close(original, resolution=None)
    assert not q.get(original).get("resolution", {}).get("superseded_by")


def test_superseded_cli_requires_an_existing_replacement(mixed, capsys):
    from watchtower.cli import main

    q, _ = mixed
    original = child(q)
    replacement = child(q)
    args = ["close", original, "--no-code", "--summary",
            "Q1 superseded by Q2. Closed as superseded; Q2 is open."]
    assert main(args) == 1
    assert "requires --superseded-by REF" in capsys.readouterr().err
    assert main([*args, "--superseded-by", "LOCAL-9999"]) == 1
    assert "does not exist" in capsys.readouterr().err
    assert main([*args, "--superseded-by", original]) == 1
    assert "itself" in capsys.readouterr().err
    assert q.get(original)["status"] == "open"
    assert main([*args, "--superseded-by", f"{replacement}:old-name"]) == 0
    assert q.get(original)["resolution"]["superseded_by"] == replacement
    assert main(["close", replacement, "--no-code", "--summary", "Replacement accepted",
                 "--superseded-by", ""]) == 1
    assert main(["close", replacement, "--no-code", "--summary",
                 "The original was closed as superseded. The replacement is complete."]) == 0


def test_advisory_depth_follows_supersession_outside_recent_issue_view(mixed, monkeypatch):
    import json
    from watchtower import github_backend

    q, state = mixed
    old = parent(q)
    replacement = child(q)
    child(q, blocked_by=[old])
    q.close(old, resolution={"summary": "Superseded", "superseded_by": replacement})
    q.close(replacement, resolution="Replacement accepted")

    # The persisted snapshot can retain issues filtered out of list_items.
    issue, = json.loads(state.read_text())["issues"]
    issue["closedAt"] = "2020-01-01T00:00:00Z"
    backend_type = type(q._github_backend_for_project("REMOTE"))
    monkeypatch.setattr(backend_type, "list_items", lambda *_a, **_kw: [])
    monkeypatch.setattr(github_backend, "_read_persisted_list_cache",
                        lambda: {"test-owner/test-repo:closed": {"data": [issue]}})
    assert q.count_claimable(project="LOCAL") == 1


@pytest.mark.parametrize("kind", ["unresolved", "product_nack"])
def test_local_remote_stuck_parent_never_wakes(mixed, kind, monkeypatch):
    q, state = mixed
    upstream = parent(q)
    ref = child(q, blocked_by=[upstream])
    q.claim_by_ref(upstream, "upstream")
    resolution = {"summary": "partial", "no_code": True}
    if kind == "unresolved":
        resolution["unresolved"] = ["REMOTE-999 pending"]
    q.close(upstream, "upstream", resolution=resolution)
    if kind == "product_nack":
        # GitHub has no product-gate mutation API; exercise its normalized
        # parent state, including the cached depth path, without inventing one.
        backend = q._github_backend_for_project("REMOTE")
        cls = type(backend)
        original_get, original_list = cls.get, cls.list_items
        def nack(item):
            if item and item.get("ref") == upstream:
                item["product_nack"] = {"comment": "declined"}
            return item
        monkeypatch.setattr(cls, "get", lambda self, *a, **kw: nack(original_get(self, *a, **kw)))
        monkeypatch.setattr(cls, "list_items", lambda self, *a, **kw: [nack(i) for i in original_list(self, *a, **kw)])
    assert_waiting(q, ref)
    if kind == "unresolved":
        # claim_next already ran the escalation, which is idempotent.
        assert q.get(ref)["needs_input"] is True
        assert q.escalate_stuck_blockers() is False


def test_validation_unknown_self_and_cross_backend_cycles(mixed):
    q, _ = mixed
    upstream = parent(q)
    ref = child(q, blocked_by=[upstream])
    with pytest.raises(ValueError, match="cycle"):
        q.update(upstream, blocked_by=[ref])
    with pytest.raises(ValueError, match="itself"):
        q.update(ref, blocked_by=[ref])
    with pytest.raises(ValueError, match="does not exist"):
        q.update(ref, blocked_by=["REMOTE-999"])
    with pytest.raises(ValueError, match="does not exist"):
        child(q, blocked_by=["REMOTE-999"])
    other = child(q)
    q.update(upstream, blocked_by=[other])
    with pytest.raises(ValueError, match="cycle"):
        q.update(other, blocked_by=[ref])


def test_missing_or_inaccessible_parent_fails_closed(mixed, monkeypatch):
    q, state = mixed
    upstream = parent(q)
    ref = child(q, blocked_by=[upstream])
    backend = q._github_backend_for_project("REMOTE")
    from watchtower.github_backend import GitHubBackendError
    monkeypatch.setattr(type(backend), "get", lambda *a, **kw: (_ for _ in ()).throw(GitHubBackendError("offline")))
    assert q.claim_next("downstream", project="LOCAL") is None
    with pytest.raises(ValueError, match="waiting"):
        q.claim_by_ref(ref, "downstream")
    with pytest.raises(GitHubBackendError, match="offline"):
        q.update(ref, blocked_by=[upstream])
    monkeypatch.setattr(type(backend), "get", lambda *a, **kw: None)
    assert q.claim_next("downstream", project="LOCAL") is None
    assert q.waiting_on(q.get(ref), {}) == [upstream]


def test_remote_reads_outside_local_lock_and_scoped(mixed, monkeypatch):
    q, _ = mixed
    upstream = parent(q)
    ref = child(q, blocked_by=[upstream])
    backend = q._github_backend_for_project("REMOTE")
    orig_get = type(backend).get
    held = []
    orig_enter, orig_exit = q._FileLock.__enter__, q._FileLock.__exit__
    def enter(lock):
        result = orig_enter(lock)
        held.append(lock)
        return result
    def exit(lock, *args):
        held.remove(lock)
        return orig_exit(lock, *args)
    def get(backend, ident):
        assert not held, "remote I/O under local lock"
        return orig_get(backend, ident)
    monkeypatch.setattr(q._FileLock, "__enter__", enter)
    monkeypatch.setattr(q._FileLock, "__exit__", exit)
    monkeypatch.setattr(type(backend), "get", get)
    q.update(ref, blocked_by=[upstream])
    q.peek_next(project="LOCAL")
    q.claim_next("downstream", project="LOCAL")
    # A different queue without dependencies must never contact GitHub.
    def forbidden(*a, **kw):
        raise AssertionError("unrelated remote lookup")
    monkeypatch.setattr(type(backend), "get", forbidden)
    monkeypatch.setattr(type(backend), "list_items", forbidden)
    q.enqueue(project="OTHER", note="independent")
    assert q.count_claimable(project="OTHER") == 1
    assert q.claim_next("independent", project="OTHER")


def test_concurrent_new_edge_cannot_skip_cycle_validation(mixed, monkeypatch):
    q, _ = mixed
    upstream = parent(q)
    first, second = child(q), child(q)
    original = q._dependency_snapshot
    def snapshot(**kwargs):
        result = original(**kwargs)
        # Another writer adds a previously unseen remote edge before our lock.
        with q._FileLock(q._lock_path()):
            data = q._load_unlocked()
            for it in data["items"]:
                if it["ref"] == second:
                    it["blocked_by"] = [upstream]
            q._save_unlocked(data)
        return result
    monkeypatch.setattr(q, "_dependency_snapshot", snapshot)
    with pytest.raises(ValueError, match="dependency snapshot"):
        q.update(first, blocked_by=[second])
    assert q.get(first)["blocked_by"] == []


def test_installed_cli_edit_wait_and_wake(mixed, tmp_path, monkeypatch):
    import json
    import os
    import shutil
    import subprocess

    q, _ = mixed
    upstream = parent(q)
    ref = child(q)
    # All state, worker files, fake gh and config paths are isolated by mixed.
    monkeypatch.setenv("WATCHTOWER_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("WT_NO_SELF_UPDATE", "1")
    exe = shutil.which("wt")
    assert exe, "installed wt CLI required for this acceptance check"
    def cli(*args):
        result = subprocess.run([exe, *args], capture_output=True, text=True,
                                env=dict(os.environ), timeout=30)
        assert result.returncode == 0, result.stderr + result.stdout
        return result.stdout
    changed = json.loads(cli("edit", ref, "--after", upstream, "--json"))
    assert changed["blocked_by"] == [upstream]
    assert changed["needs_input"] is False
    rows = json.loads(cli("ls", "-q", "LOCAL", "--json"))
    assert next(r for r in rows if r["ref"] == ref)["waiting_on"] == [upstream]
    assert not cli("claim", "-q", "LOCAL", "--worker", "synthetic-wt85", "--json").strip()
    q.claim_by_ref(upstream, "synthetic-upstream")
    q.close(upstream, "synthetic-upstream", resolution={"summary": "accepted", "no_code": True})
    claimed = json.loads(cli("claim", "-q", "LOCAL", "--worker", "synthetic-wt85", "--json"))
    assert claimed["ref"] == ref


def test_reopen_and_claim_cannot_bypass_remote_parent(mixed):
    q, _ = mixed
    upstream = parent(q)
    ref = child(q, blocked_by=[upstream])
    q.close(ref, force=True, resolution={"summary": "old closed child", "no_code": True})
    with pytest.raises(ValueError, match="waiting"):
        q.reopen_and_claim(ref, "rebound")
    assert q.get(ref)["status"] == "closed"
    q.claim_by_ref(upstream, "upstream")
    q.close(upstream, "upstream", resolution={"summary": "accepted", "no_code": True})
    assert q.reopen_and_claim(ref, "rebound")["status"] == "in_progress"


def test_takeover_remote_parent_wait_and_wake(mixed, monkeypatch, tmp_path):
    from watchtower import takeover as t
    q, _ = mixed
    upstream = parent(q)
    ref = child(q, blocked_by=[upstream])
    sid = "11111111-2222-4333-8444-555555555555"
    obs = dict(session_id=sid, engine="claude", host="synthetic", repo_path=str(tmp_path),
               completed_turn="turn-1", settings={}, native_store="synthetic")
    monkeypatch.setattr(t.observations, "observe", lambda *a, **kw: obs)
    with pytest.raises(ValueError, match="dependency gates"):
        t.takeover(sid, ref)
    q.claim_by_ref(upstream, "upstream")
    q.close(upstream, "upstream", resolution={"summary": "accepted", "no_code": True})
    result = t.takeover(sid, ref)
    assert result["ticket"] == ref
    assert q.get(ref)["status"] == "in_progress"

    # Resume observes the same external gate after it changes again.
    q.reopen(upstream, reason="synthetic acceptance withdrawn")
    with q._FileLock(q._lock_path()):
        data = q._load_unlocked()
        for it in data["items"]:
            if it["ref"] == ref:
                it["supervision"]["state"] = "waiting"
                it["supervision"]["intent"]["state"] = "confirmed"
        q._save_unlocked(data)
    with pytest.raises(ValueError, match="dependency gates"):
        t.resume(ref, result["generation"])
    q.claim_by_ref(upstream, "upstream")
    q.close(upstream, "upstream", resolution={"summary": "accepted again", "no_code": True})
    assert t.resume(ref, result["generation"])["supervision"]["state"] == "running"


@pytest.fixture
def owning_host(mixed, tmp_path, monkeypatch):
    import json
    import os
    import subprocess
    import sys

    q, _ = mixed
    peer = tmp_path / "peer"
    peer.mkdir()
    paths = {f"WATCHTOWER_{key}": str(peer / name) for key, name in {
        "STORE": "queue.json", "CONFIG_FILE": "config.json", "DATA_DIR": "data",
        "STATE_DIR": "state", "ACTIVITY_LOG": "activity.log",
    }.items()}
    (peer / "config.json").write_text(json.dumps({
        "REMOTE": {"backend": "github", "github_repo": "test-owner/test-repo"},
    }))
    monkeypatch.setenv("TEST_DEPENDENCY_PEER", str(peer))
    ssh = tmp_path / "bin" / "ssh"
    ssh.write_text(f"""#!{sys.executable}
import os, shlex, sys
from pathlib import Path
if (Path(os.environ["TEST_DEPENDENCY_PEER"]) / "offline").exists():
    sys.exit(255)
assert sys.argv[-2] == "build-mac-ssh"
request = shlex.split(sys.argv[-1])[-3:]
assert request[0] == "find" and request[-1] == "--dependency-status"
os.environ.update({paths!r})
os.execv(sys.executable, [sys.executable, "-c",
    "import socket; socket.gethostname = lambda: 'Build-Mac.local'; "
    "from watchtower.cli import main; raise SystemExit(main())", *request])
""")
    ssh.chmod(0o755)
    routes = tmp_path / "data" / "dependency-hosts.json"
    routes.parent.mkdir(exist_ok=True)
    routes.write_text('{"build-mac":"build-mac-ssh"}')

    def run(code):
        subprocess.run([sys.executable, "-c", f"from watchtower import queue as q\n{code}"],
                       env={**os.environ, **paths}, check=True, timeout=10)

    return q, peer, run


def test_qualified_supersession_uses_replacement_on_the_owning_host(owning_host):
    from watchtower.dependencies import resolve

    q, peer, run = owning_host
    original = "build-mac/OPS-1"
    replacement = "build-mac/OPS-2"
    run('q.enqueue(project="OPS", note="old")\n'
        'q.enqueue(project="OPS", note="replacement")\n'
        'q.close("OPS-1", resolution={"summary": "Superseded", "superseded_by": "OPS-2"})')
    ref = child(q, blocked_by=[original])
    for _ in range(2):
        impostor = q.enqueue(project="OPS", note="other host")["ref"]
        q.close(impostor, resolution="Unrelated work complete")
    assert q.waiting_on(q.get(ref), resolve([], [original])) == [replacement]
    with pytest.raises(ValueError, match="waiting"):
        q.claim_by_ref(ref, "local")
    run('q.close("OPS-2", resolution="Replacement verified")')
    (peer / "offline").touch()
    with pytest.raises(ValueError, match="waiting"):
        q.claim_by_ref(ref, "local")
    (peer / "offline").unlink()
    assert q.claim_by_ref(ref, "local")["ref"] == ref


def test_qualified_parent_attachment_and_claim_use_the_owning_store(owning_host):
    q, peer, run = owning_host
    ref = "build-mac/OPS-2"
    run('q.enqueue(project="OPS", note="Mac cause")\n'
        'q.enqueue(project="OPS", note="Mac acceptance", blocked_by=["OPS-1"])')
    for _ in range(2):
        local = q.enqueue(project="OPS", note="unrelated local record")["ref"]
        q.close(local, force=True, resolution={"summary": "unrelated", "no_code": True})

    shared = parent(q)
    child_ref = parent(q)
    q.update(shared, blocked_by=[], blocked_by_until_closed=[ref])
    q.update(child_ref, blocked_by=[], blocked_by_until_closed=[shared])
    assert q.get(shared)["blocked_by_until_closed"] == [ref]
    assert q.get(child_ref)["blocked_by_until_closed"] == [shared]
    with pytest.raises(ValueError, match="waiting on build-mac/OPS-2"):
        q.claim_by_ref(shared, "consumer")

    run('q.close("OPS-1", force=True, resolution={"summary":"cause found","no_code":True})\n'
        'q.close("OPS-2", force=True, resolution={"summary":"verified","no_code":True})')
    (peer / "offline").touch()
    with pytest.raises(ValueError, match="waiting on build-mac/OPS-2"):
        q.claim_by_ref(shared, "consumer")
    with pytest.raises(ValueError, match="could not verify build-mac/OPS-2"):
        q.update(child_ref, blocked_by=[shared])
    (peer / "offline").unlink()
    assert q.claim_by_ref(shared, "consumer")["ref"] == shared
    q.close(shared, "consumer", resolution={"summary": "live acceptance", "no_code": True})
    assert q.claim_by_ref(child_ref, "consumer")["ref"] == child_ref


def test_qualified_ancestors_cannot_hide_a_cross_host_cycle(owning_host):
    q, _, run = owning_host
    shared = parent(q)
    run(f'q.enqueue(project="OPS", note="Mac cause", blocked_by=["{shared}"])\n'
        'q.enqueue(project="OPS", note="Mac acceptance", blocked_by=["OPS-1"])')
    with pytest.raises(ValueError, match="cycle"):
        q.update(shared, blocked_by=["build-mac/OPS-2"])
    assert not q.get(shared)["blocked_by"]
