"""A remote branch update routes re-verification without answering for a human."""

import json
import subprocess

from tests.test_owner_view import env  # noqa: F401

from watchtower import landing_rechecks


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

    git(repo, "commit", "--allow-empty", "-qm", "Bug repair (BYM-UX-71)")
    sha = git(repo, "rev-parse", "HEAD")
    refs = []
    for note in ("Check the outcome of BYM-UX-71", f"Has {sha[:9]} shipped?", "Unrelated"):
        item = q.enqueue(project=project, title=note, note=note)
        refs.append(item["ref"])
        q.claim_by_ref(item["ref"], "worker")
        q.block(item["ref"], "worker", note, wait_on="owner")
    assert landing_rechecks.reconcile(store=store, force=True) == []

    git(repo, "update-ref", branch, "HEAD")
    git(repo, "update-ref", "refs/remotes/origin/next", "HEAD")
    # Simulate a second already-known branch observing the same commit.
    store.write_text(json.dumps({str(repo): {branch: old, "refs/remotes/origin/next": old}}))
    if project == "GHI":
        from watchtower import github_backend
        github_backend.refresh_persisted_list_cache("test-owner/test-repo")
    inventory = landing_rechecks.watches.inventory
    with monkeypatch.context() as patch:
        snapshot, _ = inventory(open_only=True)
        patch.setattr(landing_rechecks.watches, "inventory", lambda **kw: (
            snapshot, [{"missing": False, "stale": True}],
        ))
        jobs = landing_rechecks.reconcile(store=store, force=True)
        assert json.loads(store.read_text())[str(repo)][branch] == old
    assert len(jobs) == 2
    assert {j["ref"] for j in q.list_items(project="REPO-FIXER")} == set(jobs)
    for ref in refs[:2]:
        item = q.get(ref)
        assert item["needs_input"]
        assert q.current_wait(item)["on"] == "owner"
        assert sum("Integration recheck" in h.get("text", "") for h in item["history"]) == 1
    assert not any("Integration recheck" in h.get("text", "")
                   for h in q.get(refs[2])["history"])

    # Replay after a crash between recording the jobs and saving the branch tips.
    if project == "GHI":
        github_backend.refresh_persisted_list_cache("test-owner/test-repo")
    store.write_text(json.dumps({str(repo): {branch: old}}))
    assert landing_rechecks.reconcile(store=store, force=True) == jobs
    for ref in refs[:2]:
        assert sum("Integration recheck" in h.get("text", "")
                   for h in q.get(ref)["history"]) == 1
    assert landing_rechecks.reconcile(store=store, force=True) == []
