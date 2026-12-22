"""Verify that code awaiting a release is already on its release branch.

Reads git only; never fetches or writes. Ticket timers are retired.
"""

from __future__ import annotations

import os
import re
import subprocess
from typing import Dict, Tuple

AWAITS = ("release",)

INTEGRATION_GUIDANCE = (
    "--awaits integration is retired. Land it yourself on the release branch "
    "(push next/main per repo rules), then use wt await-release (code complete). "
    "If a parent must compose branches, close the source-complete child only when "
    "its own acceptance is met and make the parent depend on it with "
    "`wt edit PARENT --after CHILD`. For a real gate (owner approval, customer/money "
    "hard stop, or named reviewer), use `wt block --wait-on owner|external "
    "--wait-actor WHO`; preserve that gate."
)

def _git(repo: str, *args: str) -> Tuple[int, str]:
    try:
        proc = subprocess.run(["git", "-C", repo, *args], capture_output=True, text=True,
                              timeout=30)
    except (OSError, subprocess.SubprocessError) as exc:
        return -1, str(exc)
    return proc.returncode, (proc.stdout or proc.stderr or "").strip()


def _patches_on(repo: str, tip: str, head: str, limit: str) -> bool:
    """Is every non-merge commit in ``limit..head`` on ``tip``, as itself or as
    the same patch under another sha? ``git cherry`` omits commits ``tip``
    already contains and marks same-patch ones "-"."""
    rc, out = _git(repo, "cherry", tip, head, limit)
    return rc == 0 and all(line.startswith("- ") for line in out.splitlines())


def _merge_on_branch(repo: str, sha: str, tip: str, ref: str) -> bool:
    """Did all of the ticket's work behind merge ``sha`` reach ``tip`` as picks?

    The ticket's side of the merge is the one whose commit subjects name
    ``ref``: the first parent when the release branch was merged into a fix
    branch, the second when a fix branch was merged into it. When that does not
    single out one side, both must have shipped. Any doubt answers False."""
    sides = ((f"{sha}^1", f"{sha}^2"), (f"{sha}^2", f"{sha}^1"))
    cites = rf"(^|[^A-Za-z0-9-]){re.escape(ref)}([^0-9]|$)" if ref else ""
    if cites:
        named = []
        for head, other in sides:
            rc, out = _git(repo, "log", "--no-merges", "--format=%s", head, f"^{other}")
            if rc != 0:
                return False
            if any(re.search(cites, line) for line in out.splitlines()):
                named.append((head, other))
        if len(named) == 1:
            sides = tuple(named)
    for head, other in sides:
        rc, count = _git(repo, "rev-list", "--count", "--no-merges", head, f"^{other}")
        if rc != 0 or not count.isdigit() or not int(count) or not _patches_on(repo, tip, head, other):
            return False
        # Edits made while merging are in no commit's patch, so a pick cannot
        # carry them: each merge must match what git produces by itself.
        # --remerge-diff compares two-parent merges only.
        merges = (sha, f"^{other}")
        rc, octopus = _git(repo, "rev-list", "--min-parents=3", *merges)
        if rc != 0 or octopus:
            return False
        rc, edits = _git(repo, "log", "--merges", "--remerge-diff", "--no-ext-diff",
                         "--no-textconv", "--no-show-signature", "--format=", *merges)
        if rc != 0 or edits:
            return False
    if cites:
        # An earlier commit of this ticket can sit on both sides, when it was
        # pushed before the merge. It has to have shipped too.
        rc, out = _git(repo, "log", "--no-merges", "--format=%H", "-E", f"--grep={cites}", sha, f"^{tip}")
        if rc != 0 or not all(_patches_on(repo, tip, own, f"{own}^") for own in out.split()):
            return False
    return True


def on_branch(repo: str, commit: str, branch: str, ref: str = "") -> Dict[str, str]:
    """Is ``commit`` on ``branch`` in ``repo``? ``{"state", "sha", "detail"}``.

    ``state``: ``contained`` (an ancestor of the branch), ``equivalent`` (the
    same patch is on the branch under another sha, e.g. a cherry-pick),
    ``missing`` (neither), or ``unknown`` (git could not answer: no checkout,
    the commit or the branch does not resolve here). ``unknown`` is never read
    as contained.

    A two-parent merge is ``equivalent`` only when all the ticket's work behind
    it is on the branch; ``ref`` (the ticket) says which side that is."""
    repo = os.path.expanduser(str(repo or ""))
    if not repo or not os.path.isdir(repo):
        return {"state": "unknown", "sha": "", "detail": f"{repo or '(no repo)'} is not a directory"}
    rc, sha = _git(repo, "rev-parse", "--verify", "--quiet", f"{commit}^{{commit}}")
    if rc != 0 or not sha:
        return {"state": "unknown", "sha": "", "detail": f"commit {commit} does not resolve in {repo}"}
    rc, tip = _git(repo, "rev-parse", "--verify", "--quiet", f"{branch}^{{commit}}")
    if rc != 0 or not tip:
        return {"state": "unknown", "sha": sha,
                "detail": f"branch {branch} does not resolve in {repo} (try `git fetch`)"}
    rc, _out = _git(repo, "merge-base", "--is-ancestor", sha, tip)
    if rc == 0:
        return {"state": "contained", "sha": sha, "detail": ""}
    if rc != 1:
        return {"state": "unknown", "sha": sha, "detail": "git merge-base failed"}
    # Same patch under another sha (cherry-pick / re-land). Root commits have no
    # parent to compare against.
    rc, parents = _git(repo, "rev-list", "--parents", "-n", "1", sha)
    count = len(parents.split()) - 1 if rc == 0 else 0
    if ((count == 1 and _patches_on(repo, tip, sha, f"{sha}^"))
            or (count == 2 and _merge_on_branch(repo, sha, tip, ref))):
        return {"state": "equivalent", "sha": sha, "detail": ""}
    return {"state": "missing", "sha": sha, "detail": ""}


def check(awaits: str, repo: str, commit: str = "", branch: str = "",
          owner: str = "", path: str = "", ref: str = "") -> Dict[str, str]:
    """Validate a release integration claim. Returns ``{"awaits", "tag"}`` where
    ``tag`` is the text recorded in front of the defer reason; raises
    ``ValueError`` (nothing is written) when the claim does not hold."""
    awaits = str(awaits or "").strip().lower()
    if awaits == "integration":
        raise ValueError(INTEGRATION_GUIDANCE)
    if awaits not in AWAITS:
        raise ValueError(DEFER_GUIDANCE)
    commit, branch = str(commit or "").strip(), str(branch or "").strip()
    owner, path = " ".join(str(owner or "").split()), " ".join(str(path or "").split())
    if not commit or not branch:
        raise ValueError(
            "--awaits release needs --commit SHA and --release-branch REF (the branch releases "
            "are cut from, e.g. origin/next), so the claim can be checked.")
    found = on_branch(repo, commit, branch, ref)
    if found["state"] == "unknown":
        raise ValueError(
            f"cannot confirm {commit[:12]} is on {branch}: {found['detail']}. Not recorded as "
            f"awaiting release. Fix the check. {INTEGRATION_GUIDANCE}")
    if found["state"] == "missing":
        raise ValueError(
            f"{found['sha'][:12]} is not on {branch}, so no release will carry it. Pushing a "
            f"feature branch is not integration. {INTEGRATION_GUIDANCE}")
    how = "on" if found["state"] == "contained" else "same patch on"
    return {"awaits": "release", "tag": f"[awaits release: {found['sha'][:12]} {how} {branch}]"}


DEFER_GUIDANCE = (
    "wt defer is retired: tickets never wait on a clock or a future event. "
    "Continue working; close verified work with --caveat and a registered --watch NAME "
    "for future evidence (or record an unresolved item if no runnable check exists); "
    "use wt edit REF --after DEP for another ticket, wt block with a named person "
    "for a real decision, or wt await-release for code already integrated. "
    "Do not invent an event-wait replacement."
)
