"""Recheck active waits when a configured checkout's integration branch advances."""

from __future__ import annotations

from contextlib import nullcontext
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import time

from . import answers, config, dependencies, queue as q, storage, watches

_REF = re.compile(
    r"(?<![\w/-])(?:[a-zA-Z0-9][a-zA-Z0-9-]{0,62}/)?"
    r"[A-Z][A-Z0-9_]*(?:-[A-Z0-9_]+)*?-\d+(?!\w)"
)
_SHA = re.compile(r"(?<![\w-])[0-9a-fA-F]{7,40}(?![\w-])")
_FULL_SHA = re.compile(r"[0-9a-f]{40}")
# Lines the desk and `wt block` add to say which past decisions were checked.
# Refs there are rules, not work the ticket waits on. "DUP:" marks another open
# ticket for the same wait, so that one still counts.
_RULE_LINE = re.compile(
    r"^[ \t]*(?:After reviewing (?=[^\n]*:)|Owner decision required:|Reason for escalation:)[^\n]*",
    re.M | re.I,
)
_DUPLICATE = re.compile(rf"\bDUP:(?:{_REF.pattern})")
# Says which ticket this one came out of, not what it waits on.
_PARENT = re.compile(rf"\b(follow[- ]?up (?:from|to) (?:closed )?){_REF.pattern}", re.I)
_REVIEW_QUEUE = "REPO-FIXER"
SOURCE = "landing-recheck"
_TITLE = re.compile(r"Recheck (\S+) after ")
# One review per waiting ticket starts at once; landings in the next day share one.
_WINDOW_S = 24 * 3600
_HELD = "needs-shaping"  # Workers skip this readiness, so it holds a review back.
_REMOTE_REFS = tuple(f"refs/remotes/origin/{name}" for name in ("HEAD", "main", "master", "next"))
# A commit already here is live, so reaching another branch ships nothing new.
_LIVE_REFS = ("refs/remotes/origin/main", "refs/remotes/origin/master")
_COVERAGE = re.compile(
    r"^Landing key: ([0-9a-f]{64}) \((.+)\)\n"
    r"Landing wait: ([0-9a-f]{64}) on (\S+)\nLanding commits: ([0-9a-f ]+)", re.M,
)
_MAX_COVERED = 500  # Keeps the comment within the local history text limit.
_LAST_SCAN = float("-inf")


def _git(repo, *args):
    # Scan only operator-configured checkouts and already-fetched objects.
    # In partial clones an ordinary object read can start a network process.
    env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    env.update(GIT_NO_LAZY_FETCH="1", GIT_NO_REPLACE_OBJECTS="1", GIT_TERMINAL_PROMPT="0")
    try:
        proc = subprocess.run(
            ["git", "-C", repo, "-c", "protocol.allow=never", *args],
            capture_output=True, text=True, errors="replace", env=env, timeout=3,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    return proc.stdout if proc.returncode == 0 else None


def _heads(repo):
    output = _git(repo, "for-each-ref", "--format=%(refname) %(objectname) %(symref)",
                  *_REMOTE_REFS)
    if output is None:
        return {}
    heads = {}
    for line in output.splitlines():
        ref, sha, *target = line.split()
        branch = target[0] if target else ref
        if (ref in _REMOTE_REFS and branch.startswith("refs/remotes/origin/")
                and _FULL_SHA.fullmatch(sha)):
            heads[branch] = sha
    return heads


def _landed(repo, old, tip):
    if not _FULL_SHA.fullmatch(old):
        return None
    fmt = "%H%x00%B%x00%(trailers:key=Agent-Machine,valueonly,separator=%x2c)"
    output = _git(repo, "log", "-z", f"--format={fmt}", tip, "--not", old)
    if output is None:
        return None
    fields = output.removesuffix("\0").split("\0") if output else []
    return list(zip(fields[::3], fields[1::3], fields[2::3]))


def _already_live(repo, old, tip, live_heads):
    """Newly reachable commits that a live branch already had, as in a merge-back."""
    if not live_heads:
        return set()
    output = _git(repo, "rev-list", tip, "--not", old, *live_heads)
    if output is None:
        return set()  # An extra review is safer than a missed one.
    every = _git(repo, "rev-list", tip, "--not", old)
    return set((every or "").split()) - set(output.split())


def _scoped_refs(repo, message, machine, items, queues):
    """Resolve commit refs only in the repository and ledger they can name."""
    local_host = dependencies.local_host()
    machine = machine.strip().lower()
    local_trailer = machine != "watchtower" and machine in {local_host, q.machine_tag()}
    origin = q._repo_identity(repo)
    refs = set()
    for citation in _REF.findall(message):
        scope, _, ref = q.canonical_ref(citation).rpartition("/")
        cfg = queues.get(q._project_from_ident(ref), {})
        if cfg.get("backend") == "github":
            github_repo = cfg.get("github_repo")
            if not scope and github_repo and origin == f"github.com/{github_repo.lower()}":
                refs.add(ref)
            continue
        item = items.get(ref)
        if not item or not (scope == local_host if scope else local_trailer):
            continue
        path = item.get("repo_path") or cfg.get("repo_path")
        if not path:
            continue
        try:
            resolved = str(Path(path).expanduser().resolve())
        except (OSError, RuntimeError, ValueError):
            continue
        if resolved == repo or (origin and q._repo_identity(resolved) == origin):
            refs.add(ref)
    return refs


def _citations(item, queues):
    wait = q.current_wait(item) or {}
    body = "\n".join(str(item.get(key) or "") for key in ("title", "note", "text", "progress"))
    asked = str(item.get("block_question") or "")
    prose = f"{body}\n{asked}"
    # An owner's answer does not depend on the parent's commits. The question
    # itself can still name the parent.
    named = f"{_PARENT.sub(r'\1', body)}\n{asked}" if wait.get("on") == "owner" else prose
    # GitHub items repeat the question in their text, so filter every field.
    refs = set(_REF.findall(
        _RULE_LINE.sub(lambda line: " ".join(_DUPLICATE.findall(line[0])), named)))
    refs.update(item.get("blocked_by") or [])
    refs.update(filter(None, (item.get("ref"), wait.get("ref"), wait.get("root"))))
    refs = {dependencies.local_key(q.canonical_ref(ref)) for ref in refs}
    scope, _, wait_ref = q.canonical_ref(wait.get("ref")).rpartition("/")
    if wait.get("on") == "dependency" and wait_ref:
        shared_wait = queues.get(item.get("project"), {}).get("backend") == "github"
        shared_ref = queues.get(q._project_from_ident(wait_ref), {}).get("backend") == "github"
        if not shared_ref:
            ref_host = scope or wait.get("ref_host") or (
                answers._wait_host(item, wait) if shared_wait else q.machine_tag()
            )
            if ref_host not in {dependencies.local_host(), q.machine_tag()}:
                refs.discard(wait_ref)
    shas = {sha.lower() for sha in _SHA.findall(prose)}
    # The current question, or a verified commit supplied at block time, names
    # what the ticket waits on. Other prose may only name the version it was
    # reproduced on.
    question = str(item.get("block_question") or "") if item.get("needs_input") else ""
    wait_shas = {sha.lower() for sha in _SHA.findall(question)}
    commit = item.get("block_commit") or ""
    if _SHA.fullmatch(commit):
        wait_shas.add(commit.lower())
    return refs, shas | wait_shas, wait_shas


def _episode(item):
    if item.get("needs_input"):
        wait = q.current_wait(item) or {}
        return ("question", item.get("blocked_at"), wait.get("revision"), item.get("block_question"))
    deps = tuple(sorted(item.get("blocked_by") or []))
    return ("dependency", *deps) if deps else ()


def _blocked(item):
    return (item.get("status") in {"open", "in_progress", q.PARKED_STATUS}
            and bool(_episode(item)) and not config.ticket_is_archived(item))


def _matches(commit, cited):
    _, refs, shas, already_live = commit
    cited_refs, cited_shas, wait_shas = cited
    if already_live:
        cited_shas = wait_shas
    return bool(refs & cited_refs or any(
        sha == prefix or (len(sha) == 40 and sha.startswith(prefix))
        for sha in shas for prefix in cited_shas
    ))


def _digest(value):
    return hashlib.sha256(json.dumps(value).encode()).hexdigest()


def _covered(comments, wait, branches, host):
    """Commits already assigned a review for this wait on every given branch.

    This host's own assignment counts only once its review exists, so an
    interrupted enqueue is retried even if the branch has advanced since.
    """
    filed = {item.get("dedupe_key") for item in q._load_unlocked(readonly=True)["items"]
             if item.get("project") == _REVIEW_QUEUE}
    seen = {branch: set() for branch in branches}
    for comment in comments:
        for key, owner, covered_wait, names, shas in _COVERAGE.findall(comment):
            if covered_wait != wait or (owner == host and f"landing-recheck:{key}" not in filed):
                continue
            for branch in seen.keys() & set(names.split(",")):
                seen[branch].update(shas.split())
    return set.intersection(*seen.values())


def _record(item, repo, branches, tip, matched, queues):
    backend = q._github_backend_for_project(item["project"])
    # GitHub targets are shared, but REPO-FIXER queues are machine-local.
    # Elect the queue that will file the review under the existing issue write lock.
    with backend._body_lock(sweep=True) if backend else nullcontext():
        return _record_locked(item, repo, branches, tip, matched, queues, backend)


def _record_locked(item, repo, branches, tip, matched, queues, backend):
    ref = item["ref"]
    current = q.get(ref)
    if not current or not _blocked(current) or _episode(current) != _episode(item):
        return None
    edges = current.get("blocked_by") or []
    if edges and not current.get("needs_input"):
        blockers = dependencies.resolve([], edges, fresh=True)
        if q.blocker_verdict(current, blockers)[0] == "ok":
            return None
    cited = _citations(current, queues)
    if current.get("repo_path") != item.get("repo_path"):
        # A concurrent edit may have invalidated the provenance of its own ref.
        cited[0].discard(ref)
    evidence = [commit[0] for commit in matched if _matches(commit, cited)]
    if not evidence:
        return None

    target = (backend.repo.lower(), current["number"]) if backend else ref
    waiting = (target, _episode(current), q._repo_identity(repo) or repo)
    key = _digest((*waiting, tip))
    wait = _digest(waiting)
    branch = branches[0]
    host = dependencies.local_host()
    marker = f"\nLanding key: {key}"
    reservation = f"{marker} ({host})"
    # The assignment is durable before the local enqueue. If interrupted, the
    # owning host files it on the next scan and peers leave it alone.
    comments = ([str(c.get("body") or "") for c in current.get("_github_comments") or []
                 if isinstance(c, dict)] if backend else
                [h.get("text") or "" for h in current.get("history") or []
                 if h.get("event") == "comment"])
    if any(marker in comment for comment in comments):
        if backend and not any(reservation in comment for comment in comments):
            return None
    else:
        # An unsaved scan replays from the old head. If the branch moved in the
        # meantime the tip is new, but the commits may already have a review.
        covered = _covered(comments, wait, branches, host)
        evidence = [sha for sha in evidence if sha not in covered]
        if not evidence:
            return None
        note = (f"Integration recheck for {tip} on {branch}. "
                "The review will check shipped behavior and whether the current wait is still needed."
                f"\n\nReview assigned to {host}.{reservation}"
                f"\nLanding wait: {wait} on {','.join(branches)}"
                f"\nLanding commits: {' '.join(evidence[:_MAX_COVERED])}")
        if not q.comment(ref, note, by="system"):
            raise ValueError(f"could not reserve landing recheck on {ref}")

    evidence_text = ", ".join(evidence[:20])
    if len(evidence) > 20:
        evidence_text += f" (+{len(evidence) - 20} more)"
    started = _last_started(ref)
    held = started is not None and time.time() - started < _WINDOW_S
    job = q.enqueue(
        project=_REVIEW_QUEUE, source=SOURCE, placement=q.machine_placement(),
        readiness=_HELD if held else "",
        dedupe_key=f"landing-recheck:{key}",
        title=f"Recheck {ref} after {tip[:12]} landed",
        note=(
            f"WatchTower observed {branch} advance to {tip} in the configured checkout {repo}. "
            f"Matching newly reachable commits: {evidence_text}. "
            f"Re-read {ref} and its current wait before acting. A ticket citation or Git reachability "
            "is a lead. Fetch the integration branch, verify the actual change and any required live "
            "acceptance, and check whether the exact wait has become moot. Record the evidence on "
            f"{ref} with `wt comment {ref} \"...\" --worker <your-id>` plus `--fyi` when the wait stands and "
            "its holder has nothing to do (saved without waking that session), or `--wake` when the "
            "holder must act or you are unsure. Then close or unblock it through the normal guarded "
            "command if all acceptance and approval requirements are satisfied. Preserve any still-required human decision, "
            "separate action, active claim, or review gate. If a Q tag is present, preserve its "
            "identity and distinguish obsolete from answered by the owner. Verify the resulting state."
        ),
    )
    return job["ref"]


def _is_held(job):
    return job.get("status") == "open" and job.get("readiness") == _HELD


def _last_started(ref):
    """When the latest review of ``ref`` started: now if one is still queued."""
    started = []
    for job in q._load_unlocked(readonly=True)["items"]:
        if job.get("project") != _REVIEW_QUEUE or job.get("source") != SOURCE or _is_held(job):
            continue
        found = _TITLE.match(str(job.get("title") or ""))
        if not found or found[1] != ref:
            continue
        if job.get("claimed_at"):
            started.append(datetime.fromisoformat(job["claimed_at"].replace("Z", "+00:00")).timestamp())
        elif job.get("status") != "closed":
            started.append(time.time())
    return max(started, default=None)


def _release_held():
    """Once a ticket's window ends, combine its held reviews into the newest one."""
    held = {}
    for job in q.list_items(status="open", project=_REVIEW_QUEUE, readonly=True):
        found = _TITLE.match(str(job.get("title") or ""))
        if found and job.get("source") == SOURCE and _is_held(job) and not job.get("needs_input"):
            held.setdefault(found[1], []).append(job)
    released = []
    for ref, jobs in held.items():
        started = _last_started(ref)
        if started is not None and time.time() - started < _WINDOW_S:
            continue
        *older, newest = sorted(jobs, key=lambda job: job["number"])
        note = str(newest.get("note") or "")
        if older:
            note += (f" This review also covers the earlier landings held in "
                     f"{', '.join(job['ref'] for job in older)}; read their notes for the commits.")
        # Release first: an interruption then costs a spare review, never a lost one.
        if not q.update(newest["ref"], note=note, readiness=""):
            continue
        released.append(newest["ref"])
        for job in older:
            q.update_status(job["ref"], "closed", by_kind="system", require_status="open", resolution={
                "summary": f"Combined into {newest['ref']}, which covers these commits too.",
                "no_code": True,
            })
    return released


def _retire_closed():
    """Close queued reviews whose ticket has closed since they were filed.

    A burst of landings can queue one review per commit; the first may settle
    the ticket while the rest still wait for a worker.
    """
    queued = {}
    for job in q.list_items(status="open", project=_REVIEW_QUEUE, readonly=True):
        found = _TITLE.match(str(job.get("title") or ""))
        if found and job.get("source") == SOURCE and not job.get("needs_input"):
            queued.setdefault(found[1], []).append(job["ref"])
    if not queued:
        return []
    # The cached snapshot spares a remote read for every ticket still open.
    items, _ = watches.inventory(open_only=True, include_closed_local=True)
    still_open = {item["ref"] for item in items if item.get("status") != "closed"}
    retired = []
    for ref in sorted(queued.keys() - still_open):
        try:
            target = q.get(ref)
        except Exception:  # noqa: BLE001 - an unreadable ticket keeps its review
            continue
        if not target or target.get("status") != "closed":
            continue
        for job in queued[ref]:
            # A review claimed in the meantime stays with its worker.
            if q.update_status(job, "closed", by_kind="system", require_status="open", resolution={
                "summary": f"Not needed: {ref} closed before this recheck started.",
                "no_code": True,
            }):
                retired.append(job)
    return retired


def reconcile(*, store=None, force=False):
    """Observe remote-tracking changes without fetching or touching working trees."""
    global _LAST_SCAN
    now = time.monotonic()
    if not force and now - _LAST_SCAN < 60:
        return []
    _LAST_SCAN = now
    queues = config.all_queues()
    review = queues.get(_REVIEW_QUEUE, {})
    if review.get("backend") == "github" or not review.get("auto_drain"):
        return []
    _retire_closed()
    _release_held()
    repos = {
        str(Path(cfg["repo_path"]).expanduser().resolve())
        for cfg in queues.values()
        if isinstance(cfg, dict) and cfg.get("repo_path")
    }
    if not repos:
        return []

    path = store or storage.data_dir() / "landing-heads.json"
    with storage.file_lock(path.with_suffix(".lock")):
        before = json.loads(path.read_text()) if path.exists() else {}
        after = {}
        changes = {}
        for repo in sorted(repos):
            old_heads = before.get(repo, {})
            heads = _heads(repo)
            after[repo] = dict(old_heads)
            for branch, tip in heads.items():
                old = old_heads.get(branch)
                if old and old != tip:
                    landed = _landed(repo, old, tip)
                    if landed is None:
                        continue
                    live = set() if branch in _LIVE_REFS else _already_live(
                        repo, old, tip, [old_heads[ref] for ref in _LIVE_REFS if old_heads.get(ref)])
                    branches, commits = changes.setdefault((repo, tip), ([], {}))
                    branches.append(branch.removeprefix("refs/remotes/"))
                    commits.update({sha: (message, machine, sha in live)
                                    for sha, message, machine in landed})
                after[repo][branch] = tip

        jobs = []
        if changes:
            items, coverage = watches.inventory(open_only=True, include_closed_local=True)
            jobs = _recheck(changes, items, queues)
            # An unavailable open issue snapshot cannot establish that there
            # was nothing to recheck. Replay once the poller catches up.
            if any(source["missing"] or source["stale"] for source in coverage):
                return sorted(set(jobs))
        if after != before:
            with storage.atomic_destination(path) as tmp:
                tmp.write_text(json.dumps(after, indent=2) + "\n")
    return sorted(set(jobs))


def _recheck(changes, items, queues):
    by_ref = {item["ref"]: item for item in items}
    blocked = [(item, _citations(item, queues)) for item in items if _blocked(item)]
    jobs = []
    for (repo, tip), (branches, landed) in changes.items():
        commits = [
            (sha, _scoped_refs(repo, message, machine, by_ref, queues),
             {sha, *(cited.lower() for cited in _SHA.findall(message))}, already_live)
            for sha, (message, machine, already_live) in landed.items() if _FULL_SHA.fullmatch(sha)
        ]
        for item, cited in blocked:
            matched = [commit for commit in commits if _matches(commit, cited)]
            if not matched:
                continue
            job = _record(item, repo, branches, tip, matched, queues)
            if job:
                jobs.append(job)
    return jobs
