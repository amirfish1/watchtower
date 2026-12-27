"""A remote branch update routes re-verification without answering for a human."""

import json
import os
from pathlib import Path
import subprocess

import pytest

from tests.test_owner_view import env  # noqa: F401

from watchtower import dependencies, landing_rechecks


def git(repo, *args):
    return subprocess.check_output(["git", "-C", str(repo), *args], text=True).strip()


def test_landing_rechecks_current_waits_once(env, tmp_path, monkeypatch):
    q, _, _, _, project = env
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q", "-b", "main")
    git(repo, "config", "user.name", "Test")
    git(repo, "config", "user.email", "test@example.test")
    git(repo, "commit", "--allow-empty", "-qm", "baseline")
    branch = "refs/remotes/origin/main"
    git(repo, "update-ref", branch, "HEAD")
    git(repo, "symbolic-ref", "refs/remotes/origin/HEAD", branch)
    monkeypatch.setattr(landing_rechecks.config, "all_queues", lambda: {
        "REPO-FIXER": {"auto_drain": True},
        project: {"repo_path": str(repo), **(
            {"backend": "github", "github_repo": "test-owner/test-repo"} if project == "GHI" else {}
        )},
    })
    store = tmp_path / "landing_rechecks.json"
    old = git(repo, "rev-parse", "HEAD")
    assert landing_rechecks.reconcile(store=store, force=True) == []

    dependency = q.enqueue(project=project, title="Repair dependency", note="Fixture")
    git(repo, "remote", "add", "origin", "git@github.com:test-owner/test-repo.git")
    git(repo, "commit", "--allow-empty", "-qm", f"Bug repair ({dependency['ref']})",
        "-m", f"Agent-Machine: {q.machine_tag()}")
    sha = git(repo, "rev-parse", "HEAD")
    # The integration parent can be the second parent (a merge of origin
    # into a feature branch) when the resulting merge is pushed to origin.
    for index in range(35):
        git(repo, "commit", "--allow-empty", "-qm", f"Repair part {index} ({dependency['ref']})",
            "-m", f"Agent-Machine: {q.machine_tag()}")
    git(repo, "branch", "feature")
    git(repo, "branch", "integration", old)
    git(repo, "switch", "-q", "integration")
    git(repo, "commit", "--allow-empty", "-qm", "Parallel integration change")
    old = git(repo, "rev-parse", "HEAD")
    git(repo, "switch", "-q", "feature")
    git(repo, "merge", "--no-ff", "-qm", "Land feature batch", "integration")

    refs = []
    for note in (f"Check the outcome of {dependency['ref']}", f"Has {sha[:9]} shipped?", "Unrelated"):
        item = q.enqueue(project=project, title=note, note=note)
        refs.append(item["ref"])
        q.claim_by_ref(item["ref"], "worker")
        q.block(item["ref"], "worker", note, wait_on="owner")
    assert landing_rechecks.reconcile(store=store, force=True) == []

    completed = q.enqueue(project=project, title="Already dispatched", note=f"Wait for {dependency['ref']}",
                          blocked_by=[dependency["ref"]])
    live = q.enqueue(project=project, title=f"Pending check for {dependency['ref']}", note="Fixture")
    q.close(dependency["ref"], resolution="Delivered")
    q.claim_by_ref(completed["ref"], "dispatched-worker")
    q.claim_by_ref(live["ref"], "worker")
    q.block(live["ref"], "worker", f"Check {dependency['ref']}", wait_on="owner")

    git(repo, "update-ref", branch, "HEAD")
    git(repo, "update-ref", "refs/remotes/origin/next", "HEAD")
    # Simulate a second already-known branch observing the same commit.
    store.write_text(json.dumps({str(repo): {branch: old, "refs/remotes/origin/next": old}}))
    if project == "GHI":
        from watchtower import github_backend
        github_backend.refresh_persisted_list_cache("test-owner/test-repo")
    inventory = landing_rechecks.watches.inventory
    with monkeypatch.context() as patch:
        snapshot, _ = inventory(open_only=True, include_closed_local=True)
        patch.setattr(landing_rechecks.watches, "inventory", lambda **kw: (
            snapshot, [{"missing": False, "stale": True}],
        ))
        if project == "GHI":
            with monkeypatch.context() as fault:
                def interrupted_enqueue(**kwargs):
                    assert kwargs["project"] == "REPO-FIXER"
                    raise OSError("interrupted after GitHub reservation")

                fault.setattr(q, "enqueue", interrupted_enqueue)
                with pytest.raises(OSError, match="interrupted after GitHub reservation"):
                    landing_rechecks.reconcile(store=store, force=True)
        jobs = landing_rechecks.reconcile(store=store, force=True)
        assert json.loads(store.read_text())[str(repo)][branch] == old
    refs.insert(2, live["ref"])
    assert len(jobs) == 3
    assert {j["ref"] for j in q.list_items(project="REPO-FIXER")} == set(jobs)
    for ref in refs[:3]:
        item = q.get(ref)
        assert item["needs_input"]
        assert q.current_wait(item)["on"] == "owner"
        assert sum("Integration recheck" in h.get("text", "") for h in item["history"]) == 1
    for ref in (refs[3], completed["ref"]):
        assert not any("Integration recheck" in h.get("text", "") for h in q.get(ref)["history"])

    # Replay after a crash between recording the jobs and saving the branch tips.
    if project == "GHI":
        github_backend.refresh_persisted_list_cache("test-owner/test-repo")
    store.write_text(json.dumps({str(repo): {branch: old}}))
    assert landing_rechecks.reconcile(store=store, force=True) == jobs
    for ref in refs[:3]:
        assert sum("Integration recheck" in h.get("text", "")
                   for h in q.get(ref)["history"]) == 1
    assert landing_rechecks.reconcile(store=store, force=True) == []

    if project == "GHI":
        # A peer sees the same advance through its own ledger. The raw issue
        # gets one notice per waiting target and only the elected host enqueues.
        state_path = Path(os.environ["FAKE_GH_STATE"])
        peer_store = tmp_path / "peer-heads.json"
        peer_store.write_text(json.dumps({str(repo): {branch: old}}))
        with monkeypatch.context() as patch:
            patch.setattr(dependencies, "local_host", lambda: "peer")
            patch.setenv("WATCHTOWER_STORE", str(tmp_path / "peer-queue.json"))
            assert landing_rechecks.reconcile(store=peer_store, force=True) == []
            assert q.list_items(project="REPO-FIXER") == []
        for issue in json.loads(state_path.read_text())["issues"]:
            count = sum(c["body"].startswith("Integration recheck") for c in issue["comments"])
            assert count == int(f"GHI-{issue['number']}" in refs[:3])

    # A later tip still gets its own recheck for a matching live wait.
    git(repo, "commit", "--allow-empty", "-qm", f"Later repair ({dependency['ref']})",
        "-m", f"Agent-Machine: {q.machine_tag()}")
    git(repo, "update-ref", branch, "HEAD")
    later = landing_rechecks.reconcile(store=store, force=True)
    assert len(later) == 2
    assert not set(later) & set(jobs)


@pytest.mark.parametrize(("origin", "scope", "local_match"), [
    ("hermes", "", False),
    ("watchtower", "", False),
    ("", "", False),
    ("ami", "", True),
    ("watchtower", "amirs-macbook-air-2/", True),
    ("ami", "hermes/", False),
])
def test_landing_rechecks_require_provenance_for_local_refs(
    env, tmp_path, monkeypatch, origin, scope, local_match,
):
    q, _, _, _, project = env
    monkeypatch.setattr(q, "machine_tag", lambda: "ami")
    monkeypatch.setattr(dependencies, "local_host", lambda: "amirs-macbook-air-2")
    repos = {}
    for name in ("stramp", "reddit"):
        repo = tmp_path / name
        repo.mkdir()
        repos[name] = repo
        git(repo, "init", "-q", "-b", "main")
        git(repo, "config", "user.name", "Test")
        git(repo, "config", "user.email", "test@example.test")
        git(repo, "commit", "--allow-empty", "-qm", "baseline")
        git(repo, "update-ref", "refs/remotes/origin/main", "HEAD")

    monkeypatch.setattr(landing_rechecks.config, "all_queues", lambda: {
        "REPO-FIXER": {"auto_drain": True},
        "OPS": {"repo_path": str(repos["stramp"])},
        project: {"repo_path": str(repos["reddit"]), **(
            {"backend": "github", "github_repo": "test-owner/test-repo"} if project == "GHI" else {}
        )},
    })
    store = tmp_path / "landing_rechecks.json"
    assert landing_rechecks.reconcile(store=store, force=True) == []

    # OPS refs are allocated independently on the two hosts. Test both the
    # original wrong-repo report and a collision in checkouts of the same repo.
    def blocked(repo):
        ref = q.enqueue(project="OPS", title="Release wait", note="Fixture", repo_path=str(repo))["ref"]
        q.claim_by_ref(ref, "worker")
        q.block(ref, "worker", "Verify this release", wait_on="owner")
        return ref

    wrong_repo = blocked(repos["reddit"])
    same_repo = blocked(repos["stramp"])
    parent = q.enqueue(project=project, title="Cross-repository dependency", note="Fixture",
                       repo_path=str(repos["reddit"]), blocked_by=[same_repo])["ref"]
    foreign_wait = local_wait = None
    if project == "GHI":
        from watchtower import github_backend
        from tests.legacy_blocks import block as legacy_block

        foreign_wait = q.enqueue(project=project, title=f"Wait for Hermes {same_repo}", note="Fixture")["ref"]
        q.claim_by_ref(foreign_wait, "worker")
        legacy_block(q, foreign_wait, session_id="worker", question=f"Wait for {same_repo}",
                     wait_on="dependency", wait_ref=same_repo, wait_extra={"ref_host": "her"})
        local_wait = q.enqueue(project=project, title=f"Wait for Mac {same_repo}", note="Fixture")["ref"]
        q.claim_by_ref(local_wait, "worker")
        legacy_block(q, local_wait, session_id="worker", question=f"Wait for {same_repo}",
                     wait_on="dependency", wait_ref=same_repo,
                     wait_extra={"ref_host": dependencies.local_host()})
        github_backend.refresh_persisted_list_cache("test-owner/test-repo")

    commit_args = ["-m", f"Repair ({scope}{wrong_repo}, {scope}{same_repo})"]
    if origin:
        commit_args.extend(["-m", f"Agent-Machine: {origin}"])
    else:
        # A prose mention of our host does not make it a Git trailer.
        commit_args.extend(["-m", "Agent-Machine: ami\nThis line is part of the commit prose."])
    git(repos["stramp"], "commit", "--allow-empty", "-q", *commit_args)
    git(repos["stramp"], "update-ref", "refs/remotes/origin/main", "HEAD")

    expected = set(filter(None, (same_repo, parent, local_wait))) if local_match else set()
    jobs = landing_rechecks.reconcile(store=store, force=True)
    assert {q.get(ref)["title"].split()[1] for ref in jobs} == expected
    assert {job["ref"] for job in q.list_items(project="REPO-FIXER")} == set(jobs)
    for ref in filter(None, (wrong_repo, same_repo, parent, foreign_wait, local_wait)):
        history = q.get(ref).get("history", [])
        comments = [h for h in history if "Integration recheck" in h.get("text", "")]
        assert len(comments) == int(ref in expected), ref


def test_landing_replay_after_tip_advances_files_only_new_commits(env, tmp_path, monkeypatch):
    q, _, _, _, project = env
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q", "-b", "main")
    git(repo, "config", "user.name", "Test")
    git(repo, "config", "user.email", "test@example.test")
    git(repo, "remote", "add", "origin", "git@github.com:test-owner/test-repo.git")
    main, following = "refs/remotes/origin/main", "refs/remotes/origin/next"

    def commit(message):
        git(repo, "commit", "--allow-empty", "-qm", message, "-m", f"Agent-Machine: {q.machine_tag()}")
        return git(repo, "rev-parse", "HEAD")

    baseline = commit("baseline")
    git(repo, "update-ref", main, baseline)
    git(repo, "update-ref", following, baseline)
    monkeypatch.setattr(landing_rechecks.config, "all_queues", lambda: {
        "REPO-FIXER": {"auto_drain": True},
        project: {"repo_path": str(repo), **(
            {"backend": "github", "github_repo": "test-owner/test-repo"} if project == "GHI" else {}
        )},
    })
    inventory = landing_rechecks.watches.inventory
    store = tmp_path / "heads.json"

    def scan(stale=False):
        if project == "GHI":
            from watchtower import github_backend
            github_backend.refresh_persisted_list_cache("test-owner/test-repo")
        with monkeypatch.context() as patch:
            patch.setattr(landing_rechecks.watches, "inventory", lambda **kw: (
                inventory(**kw)[0], [{"missing": False, "stale": stale}]))
            return landing_rechecks.reconcile(store=store, force=True)

    def saved():
        return json.loads(store.read_text())[str(repo)]

    repair = q.enqueue(project=project, title="Repair", note="Fixture")["ref"]
    ref = q.enqueue(project=project, title="Release wait", note=f"Depends on {repair}")["ref"]
    q.claim_by_ref(ref, "worker")
    q.block(ref, "worker", "Has the repair shipped?", wait_on="owner")
    assert scan() == []

    first = commit(f"Repair ({repair})")
    git(repo, "update-ref", following, first)
    jobs = scan(stale=True)
    assert len(jobs) == 1 and first in q.get(jobs[0])["note"]
    q.close(jobs[0], resolution="Reviewed")
    assert saved()[following] == baseline

    # The branch moves on before the replay: the covered commit is not refiled.
    git(repo, "update-ref", following, commit("Unrelated"))
    assert scan(stale=True) == []
    assert saved()[following] == baseline

    # A new matching commit in the same replay is reviewed on its own.
    second = commit(f"Second repair ({repair})")
    git(repo, "update-ref", following, second)
    with monkeypatch.context() as fault:
        def interrupted_enqueue(**kwargs):
            raise OSError("interrupted after reservation")

        fault.setattr(q, "enqueue", interrupted_enqueue)
        with pytest.raises(OSError, match="interrupted after reservation"):
            scan()
    # Its review was never filed, so the reservation alone must not cover it.
    git(repo, "update-ref", following, commit("Also unrelated"))
    later = scan(stale=True)
    assert len(later) == 1 and later != jobs
    note = q.get(later[0])["note"]
    assert second in note and first not in note
    git(repo, "update-ref", following, commit("Still unrelated"))
    assert scan() == []
    assert saved()[following] == git(repo, "rev-parse", "HEAD")

    # Reaching another branch is a separate landing of the same commits.
    git(repo, "update-ref", main, commit("Release"))
    released = scan(stale=True)
    assert len(released) == 1
    note = q.get(released[0])["note"]
    assert first in note and second in note and "origin/main" in note
    git(repo, "update-ref", main, commit("After release"))
    assert scan(stale=True) == []

    # A new question is a new wait, so earlier reviews do not answer it.
    q.answer(ref, "Check again")
    q.claim_by_ref(ref, "worker")
    q.block(ref, "worker", "Is the repair live now?", wait_on="owner")
    assert len(scan()) == 1
    assert len(q.list_items(project="REPO-FIXER")) == 4


def test_landing_ignores_refs_cited_only_as_reviewed_rules(env, tmp_path, monkeypatch):
    q, _, _, _, project = env
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q", "-b", "main")
    git(repo, "config", "user.name", "Test")
    git(repo, "config", "user.email", "test@example.test")
    git(repo, "remote", "add", "origin", "git@github.com:test-owner/test-repo.git")
    git(repo, "commit", "--allow-empty", "-qm", "baseline")
    branch = "refs/remotes/origin/main"
    git(repo, "update-ref", branch, "HEAD")
    monkeypatch.setattr(landing_rechecks.config, "all_queues", lambda: {
        "REPO-FIXER": {"auto_drain": True},
        project: {"repo_path": str(repo), **(
            {"backend": "github", "github_repo": "test-owner/test-repo"} if project == "GHI" else {}
        )},
    })
    store = tmp_path / "heads.json"
    assert landing_rechecks.reconcile(store=store, force=True) == []

    rule = q.enqueue(project=project, title="Codified rule", note="Fixture")["ref"]
    review = (f"After reviewing OPS-1, {rule}: Checked {rule} and it does not cover this.\n"
              f"Owner decision required: {rule} leaves pricing to the owner.\n"
              f"Reason for escalation: Checked {rule}, which is about defaults.")

    def blocked(title, question):
        ref = q.enqueue(project=project, title=title, note="Fixture")["ref"]
        q.claim_by_ref(ref, "worker")
        q.block(ref, "worker", question, wait_on="owner")
        return ref

    rule_only = blocked("Rule only", f"May I ship this?\n{review}")
    expected = {
        blocked("Question", f"May I ship this once {rule} lands?\n{review}"),
        blocked("Unlabelled prose", f"May I ship this?\nAfter reviewing {rule} I still need a yes"),
        blocked("Duplicate wait", f"May I ship this?\nAfter reviewing OPS-1, DUP:{rule}: Same wait, other studio."),
        q.enqueue(project=project, title="Dependency", note=review, blocked_by=[rule])["ref"],
    }

    git(repo, "commit", "--allow-empty", "-qm", f"Update the rule ({rule})",
        "-m", f"Agent-Machine: {q.machine_tag()}")
    git(repo, "update-ref", branch, "HEAD")
    if project == "GHI":
        from watchtower import github_backend
        github_backend.refresh_persisted_list_cache("test-owner/test-repo")
    jobs = landing_rechecks.reconcile(store=store, force=True)
    assert {q.get(job)["title"].split()[1] for job in jobs} == expected
    assert rule_only not in expected


def test_landing_ignores_the_parent_of_an_owner_blocked_follow_up(env, tmp_path, monkeypatch):
    q, _, _, _, project = env
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q")
    git(repo, "config", "user.name", "Test")
    git(repo, "config", "user.email", "test@example.test")
    git(repo, "remote", "add", "origin", "git@github.com:test-owner/test-repo.git")
    git(repo, "commit", "--allow-empty", "-qm", "baseline")
    branch = "refs/remotes/origin/next"
    git(repo, "update-ref", branch, "HEAD")
    monkeypatch.setattr(landing_rechecks.config, "all_queues", lambda: {
        "REPO-FIXER": {"auto_drain": True},
        project: {"repo_path": str(repo), **(
            {"backend": "github", "github_repo": "test-owner/test-repo"} if project == "GHI" else {}
        )},
    })
    store = tmp_path / "heads.json"
    assert landing_rechecks.reconcile(store=store, force=True) == []

    parent = q.enqueue(project=project, title="Parent", note="Fixture")["ref"]

    def blocked(title, note, question="Should owners get this alert?", **wait):
        ref = q.enqueue(project=project, title=title, note=note)["ref"]
        q.claim_by_ref(ref, "worker")
        q.block(ref, "worker", question, progress=f"The label is on next ({parent}).",
                **(wait or {"wait_on": "owner"}))
        return ref

    origin = f"Follow-up from {parent} (refused texts). Add an alert."
    ignored = {
        blocked("From", origin),
        blocked("To", f"Follow-up to closed {parent}. Add an alert."),
    }
    expected = {
        blocked("Question", origin, f"May I ship this once {parent} lands?"),
        blocked("Question phrase", origin, f"Is the follow-up from {parent} still needed?"),
        blocked("Other prose", f"{origin} Start after {parent} ships."),
        blocked("Vendor", origin, wait_on="external", wait_actor="Dana Reed"),
        q.enqueue(project=project, title="Dependency", note=origin, blocked_by=[parent])["ref"],
    }

    git(repo, "commit", "--allow-empty", "-qm", f"Test the parent (Refs {parent})",
        "-m", f"Agent-Machine: {q.machine_tag()}")
    git(repo, "update-ref", branch, "HEAD")
    if project == "GHI":
        from watchtower import github_backend
        github_backend.refresh_persisted_list_cache("test-owner/test-repo")
    jobs = landing_rechecks.reconcile(store=store, force=True)
    rechecked = {q.get(job)["title"].split()[1] for job in jobs}
    assert rechecked == expected
    assert not rechecked & ignored


def test_landing_merge_back_of_a_live_commit_needs_a_wait_on_it(env, tmp_path, monkeypatch):
    q, _, _, _, project = env
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q", "-b", "main")
    git(repo, "config", "user.name", "Test")
    git(repo, "config", "user.email", "test@example.test")
    git(repo, "remote", "add", "origin", "git@github.com:test-owner/test-repo.git")
    main, following = "refs/remotes/origin/main", "refs/remotes/origin/next"

    def commit(message):
        git(repo, "commit", "--allow-empty", "-qm", message, "-m", f"Agent-Machine: {q.machine_tag()}")
        return git(repo, "rev-parse", "HEAD")

    monkeypatch.setattr(landing_rechecks.config, "all_queues", lambda: {
        "REPO-FIXER": {"auto_drain": True},
        project: {"repo_path": str(repo), **(
            {"backend": "github", "github_repo": "test-owner/test-repo"} if project == "GHI" else {}
        )},
    })
    store = tmp_path / "heads.json"

    def scan():
        if project == "GHI":
            from watchtower import github_backend
            github_backend.refresh_persisted_list_cache("test-owner/test-repo")
        jobs = landing_rechecks.reconcile(store=store, force=True)
        return {q.get(job)["title"].split()[1] for job in jobs}

    repair = q.enqueue(project=project, title="Repair", note="Fixture")["ref"]
    prerequisite = q.enqueue(project=project, title="Prerequisite", note="Fixture")["ref"]
    git(repo, "update-ref", following, commit("baseline"))
    git(repo, "branch", "next")
    live = commit(f"Release ({repair})")
    git(repo, "update-ref", main, live)
    git(repo, "switch", "-q", "next")
    pending = commit("Pending on next")
    git(repo, "update-ref", following, pending)
    assert scan() == set()

    def waiting(title, note, question=""):
        ref = q.enqueue(project=project, title=title, note=note,
                        blocked_by=[] if question else [prerequisite])["ref"]
        if question:
            q.claim_by_ref(ref, "worker")
            q.block(ref, "worker", question, wait_on="owner")
        return ref

    waiting("Dependency", f"Reproduced on the live version ({live[:8]})")
    waiting("Other question", f"Cause (origin/main {live[:9]})", "Which wording do you want?")
    named = waiting("Named wait", "Fixture", f"Has {live[:9]} reached next?")
    by_ref = waiting("Ticket ref", f"Needs {repair}, seen on {live[:9]}")
    release = waiting("Release", f"Fixed by {pending[:9]}, not live yet")

    # The hotfix reaches main and is merged back in the same scan, which also
    # brings the older release commit to next.
    git(repo, "switch", "-q", "main")
    hotfix = commit("Hotfix")
    hotfix_wait = waiting("Hotfix", f"Fixed by {hotfix[:9]}")
    git(repo, "update-ref", main, hotfix)
    git(repo, "switch", "-q", "next")
    git(repo, "merge", "--no-ff", "-qm", "Merge hotfix back to next", "main")
    git(repo, "update-ref", following, "HEAD")
    assert scan() == {named, by_ref, hotfix_wait}

    # Promotion from next to main ships the commit, so prose is enough.
    git(repo, "switch", "-q", "main")
    git(repo, "merge", "--no-ff", "-qm", "Release next", "next")
    git(repo, "update-ref", main, "HEAD")
    assert scan() == {release}

    # So is a commit no watched branch had before.
    git(repo, "switch", "-q", "next")
    new = commit("New work")
    new_wait = waiting("New commit", f"Fixed by {new[:9]}")
    git(repo, "update-ref", following, new)
    assert scan() == {new_wait}


def test_landing_recheck_comment_is_not_a_citation(env, tmp_path, monkeypatch):
    q, _, _, _, project = env
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q", "-b", "main")
    git(repo, "config", "user.name", "Test")
    git(repo, "config", "user.email", "test@example.test")
    git(repo, "remote", "add", "origin", "git@github.com:test-owner/test-repo.git")
    main, following = "refs/remotes/origin/main", "refs/remotes/origin/next"

    def commit(message):
        git(repo, "commit", "--allow-empty", "-qm", message)
        return git(repo, "rev-parse", "HEAD")

    monkeypatch.setattr(landing_rechecks.config, "all_queues", lambda: {
        "REPO-FIXER": {"auto_drain": True},
        project: {"repo_path": str(repo), **(
            {"backend": "github", "github_repo": "test-owner/test-repo"} if project == "GHI" else {}
        )},
    })
    store = tmp_path / "heads.json"

    def scan():
        if project == "GHI":
            from watchtower import github_backend
            github_backend.refresh_persisted_list_cache("test-owner/test-repo")
        return landing_rechecks.reconcile(store=store, force=True)

    baseline = commit("baseline")
    git(repo, "update-ref", main, baseline)
    git(repo, "update-ref", following, baseline)
    assert scan() == []

    fix, tip = commit("Fix"), commit("Unrelated tip")
    ref = q.enqueue(project=project, title="Release", note=f"Fixed by {fix[:9]}")["ref"]
    q.claim_by_ref(ref, "worker")
    q.block(ref, "worker", "May I close this?", wait_on="owner")
    git(repo, "update-ref", following, tip)
    assert len(scan()) == 1
    current = q.get(ref)
    comments = current.get("_github_comments") or current["history"]
    assert any(tip in str(entry) for entry in comments)
    if project == "GHI":
        assert tip in current["text"]  # get() shows comments; the scan must not match them.

    # The ticket's own SHA still counts on main. The tip, which only the
    # recheck comment names, does not.
    git(repo, "update-ref", main, fix)
    assert len(scan()) == 1
    git(repo, "update-ref", main, tip)
    assert scan() == []


def test_queued_recheck_is_dropped_once_its_ticket_closes(env, tmp_path, monkeypatch):
    q, _, _, _, project = env
    monkeypatch.setattr(landing_rechecks.config, "all_queues", lambda: {
        "REPO-FIXER": {"auto_drain": True},
        project: {"backend": "github", "github_repo": "test-owner/test-repo"} if project == "GHI" else {},
    })

    def recheck(ref, source=landing_rechecks.SOURCE):
        return q.enqueue(project="REPO-FIXER", source=source, note="Fixture",
                         title=f"Recheck {ref} after 123456789abc landed")["ref"]

    closed, waiting, unreadable = (
        q.enqueue(project=project, title=name, note=name)["ref"] for name in ("Closed", "Waiting", "Unreadable"))
    claimed = recheck(closed)
    q.claim_by_ref(claimed, "reviewer")
    dropped = [recheck(closed), recheck(closed)]
    kept = [recheck(waiting), recheck(unreadable), recheck(closed, source="wt")]
    q.close(closed, resolution="Delivered")
    q.close(unreadable, resolution="Delivered")
    if project == "GHI":
        from watchtower import github_backend
        github_backend.refresh_persisted_list_cache("test-owner/test-repo")

    real = q.get

    def get(ref):
        if ref == unreadable:
            raise OSError("offline")
        return real(ref)

    with monkeypatch.context() as patch:
        patch.setattr(q, "get", get)
        assert landing_rechecks.reconcile(store=tmp_path / "heads.json", force=True) == []
    for ref in dropped:
        assert q.get(ref)["status"] == "closed"
        assert "closed before this recheck started" in q.get(ref)["resolution"]["summary"]
    assert q.get(claimed)["status"] == "in_progress"
    assert {q.get(ref)["status"] for ref in kept} == {"open"}


def test_later_landings_in_a_day_share_one_recheck(env, tmp_path, monkeypatch):
    q, _, _, _, project = env
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q", "-b", "main")
    git(repo, "config", "user.name", "Test")
    git(repo, "config", "user.email", "test@example.test")
    git(repo, "remote", "add", "origin", "git@github.com:test-owner/test-repo.git")
    git(repo, "commit", "--allow-empty", "-qm", "baseline")
    branch = "refs/remotes/origin/main"
    git(repo, "update-ref", branch, "HEAD")
    monkeypatch.setattr(landing_rechecks.config, "all_queues", lambda: {
        "REPO-FIXER": {"auto_drain": True},
        project: {"repo_path": str(repo), **(
            {"backend": "github", "github_repo": "test-owner/test-repo"} if project == "GHI" else {}
        )},
    })
    store = tmp_path / "heads.json"

    def waiting(title):
        cause = q.enqueue(project=project, title=f"{title} cause", note="Fixture")["ref"]
        ref = q.enqueue(project=project, title=title, note=f"Depends on {cause}")["ref"]
        q.claim_by_ref(ref, "worker")
        q.block(ref, "worker", "Which one?", wait_on="owner")
        return cause

    def scan():
        if project == "GHI":
            from watchtower import github_backend
            github_backend.refresh_persisted_list_cache("test-owner/test-repo")
        return landing_rechecks.reconcile(store=store, force=True)

    def land(ref):
        git(repo, "commit", "--allow-empty", "-qm", f"Part ({ref})",
            "-m", f"Agent-Machine: {q.machine_tag()}")
        git(repo, "update-ref", branch, "HEAD")
        [job] = scan()
        return job

    def claimable():
        return q.count_claimable(project="REPO-FIXER")

    ref, other = waiting("First"), waiting("Second")
    assert scan() == []
    first = land(ref)
    assert claimable() == 1
    # Still queued, so the next landing waits; another ticket is not affected.
    second = land(ref)
    assert claimable() == 1
    land(other)
    assert claimable() == 2
    q.claim_by_ref(first, "reviewer")
    q.close(first, resolution="Still waiting")
    third = land(ref)
    assert claimable() == 1
    assert scan() == []
    assert claimable() == 1

    real = landing_rechecks.time.time
    monkeypatch.setattr(landing_rechecks.time, "time", lambda: real() + 24 * 3600 + 60)
    assert scan() == []
    assert claimable() == 2
    assert second in q.get(third)["note"]
    assert third in q.get(second)["resolution"]["summary"]
    assert q.get(second)["status"] == "closed"
    # The combined review opens a new window; the closed copy does not.
    assert landing_rechecks._is_held(q.get(land(ref)))
