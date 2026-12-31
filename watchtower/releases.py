"""Untimed release waits. Observing builds never deploys or restarts a service.

One read per distinct target per daemon tick, no worker slot and no timer wake.
Unknown/unreachable builds leave the wait untouched. A build must contain the
recorded patch in the ticket's repository; an unrelated deployment cannot wake it.
"""
from __future__ import annotations

import ipaddress
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time
import urllib.request
import urllib.parse
from datetime import datetime, timezone

from . import config, messages, queue as q, release_wait

STATUS = "awaiting_release"
DEFAULT_CHECK_TIMEOUT = 1200
SWEEP_FALLBACK_S = 2 * 3600   # a pending sweep older than this goes to a worker
OUTPUT_TAIL = 3000
RUNTIME_BUILD = ""  # set once by the daemon from its boot revision, never disk HEAD
CCC_PORT_FILE = Path.home() / ".claude" / "command-center" / "port.txt"
_SHA = re.compile(r"^[0-9a-fA-F]{7,40}$")
_GITHUB = re.compile(r"^github:([\w.-]+/[\w.-]+):([^:\r\n]+)$")
_BYM_APP_TARGET = "github:amirfish1/BYM-Finie:Production – bookyourmat-app"
_LOCAL_TARGETS = ("ccc:dashboard", "watchtower:local")


def _local_target(target):
    if target in _LOCAL_TARGETS:
        return True
    try:
        host = urllib.parse.urlparse(target).hostname
        if host in ("localhost", "localhost."):
            return True
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _local_node():
    nodes = messages.local_node_ids()
    if not nodes:
        raise ValueError("cannot identify this host for a local release target")
    return nodes[0]


def _release_node(item):
    return ((item.get("release_wait") or {}).get("target_node")
            or (item.get("release_sweep") or {}).get("target_node"))


def _on_release_host(item):
    node = _release_node(item)
    return not node or node in messages.local_node_ids()


def _canonical_target(target):
    # Vercel stopped publishing the bare environment for BYM's app. Keep
    # existing wait records intact so their acceptance evidence and CAS survive.
    if target == "github:amirfish1/BYM-Finie:Production":
        return _BYM_APP_TARGET
    return target


# WT-207: only stored waits may follow this misspelling. New waits must
# specify a real environment, even when we know how to repair the old one.
_BYM_MISSPELLED_TARGET = "github:amirfish1/BYM-Finie:Production – bookyourmat"


def _stored_target(target):
    return _BYM_APP_TARGET if target == _BYM_MISSPELLED_TARGET else _canonical_target(target)


def _legacy_defer(item):
    """Read retired fields only for explicit migration, never admission."""
    if item.get("_github_body"):
        from .github_backend import _split_body
        return _split_body(item["_github_body"])[1]
    return item


def require_parkable(item, worker, expected_defer=None):
    if item.get("status") not in ("open", "in_progress"):
        raise ValueError(f"{item.get('ref')} is {item.get('status')}; only open/in-progress can await release")
    if item.get("needs_input") or item.get("duplicate_of"):
        raise ValueError("resolve the question or duplicate before awaiting release")
    if dependencies := item.get("blocked_by"):
        raise ValueError(
            f"{item['ref']} still records dependencies ({', '.join(dependencies)}). "
            "If all are satisfied and no longer needed, clear them with "
            f"`wt edit {item['ref']} --clear-after`, then retry. "
            "Keep any unfinished dependency in place."
        )
    if item.get("pipeline_foreign") or item.get("supervision") or q._plan_active_unlocked(item):
        raise ValueError("active plan/supervision owns the ticket; complete it before awaiting release")
    if (item.get("pending_answer") or {}).get("state") in q.ANSWER_INFLIGHT:
        raise ValueError("finish answer delivery before awaiting release")
    if q.group_role(item) == "parent":
        raise ValueError("a group parent cannot await release; park its members")
    if item.get("status") == "in_progress" and item.get("claimed_by") != worker:
        raise ValueError(f"ticket is claimed by {item.get('claimed_by')}, not {worker}")
    if expected_defer is not None and (item.get("status") != "open" or
                                       _legacy_defer(item).get("defer_reason") != expected_defer):
        raise ValueError("defer changed since the migration scan; not migrated")


def validate_target(target):
    if target in _LOCAL_TARGETS or _GITHUB.fullmatch(target):
        return target
    # Explicit version endpoint for other services/hosts. These are read-only
    # build reports with code_rev/sha; no executable probe commands in tickets.
    if target.startswith("https://") or target.startswith("http://"):
        url = urllib.parse.urlparse(target)
        if url.hostname and not url.username and not url.password:
            return target
    raise ValueError("--target needs github:OWNER/REPO:ENV, ccc:dashboard, watchtower:local, or a build JSON URL")


def _require_known_target(target):
    """Check admission only. An environment can exist before its first build."""
    match = _GITHUB.fullmatch(target)
    if not match or served_spec(target):
        return
    if target == _BYM_MISSPELLED_TARGET:
        raise ValueError(f"unknown --target {target!r}. Use {_BYM_APP_TARGET!r}")
    repo, env = match.groups()
    try:
        result = _gh(f"repos/{repo}/environments/{urllib.parse.quote(env, safe='')}")
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        raise ValueError(f"Unknown or unreachable --target {target!r}. Check the exact "
                         "GitHub environment name and gh access, then retry.") from exc
    if not isinstance(result, dict) or result.get("name") != env:
        raise ValueError(f"unknown --target {target!r}. Use the exact GitHub environment name.")


def validate_wait(item, wait):
    """A release generation cannot turn into a future-evidence holding pen."""
    reason = str(wait.get("reason") or "")
    if re.search(r"(?i)natural|future (?:event|evidence)|acceptance remains|evidence window", reason):
        raise ValueError(
            "awaiting_release is release-only. Use --live-check for a one-time check "
            "after the containing deployment. Future natural evidence needs close + --watch."
        )
    prior = (item.get("release_event") or {}).get("wait") or {}
    commit = str(wait.get("commit") or "")
    if (commit and _stored_target(prior.get("target")) == _canonical_target(wait.get("target"))
            and str(prior.get("commit") or "").startswith(commit)):
        raise ValueError("this release was already observed: complete its one live check; do not repark it")


def park(ref, worker, *, repo, commit, branch, target, reason, summary="", verified="",
         live_check=True, progress="", expected_defer=None, check_cmd=None,
         check_timeout=DEFAULT_CHECK_TIMEOUT):
    if check_cmd is not None:
        if not live_check:
            raise ValueError("--check-cmd is a live check; it cannot be used with --close-on-release")
        if not str(check_cmd).strip():
            raise ValueError("--check-cmd is empty; pass the command that checks the live behaviour")
        try:
            check_timeout = int(check_timeout)
        except (TypeError, ValueError):
            raise ValueError("--check-timeout must be a whole number of seconds") from None
        if check_timeout <= 0:
            raise ValueError("--check-timeout must be a positive number of seconds")
    item = q.get(ref)
    if not item:
        raise ValueError(f"no item {ref}")
    require_parkable(item, worker, expected_defer)
    if not reason.strip():
        raise ValueError("--reason is required")
    target = _canonical_target(validate_target(target))
    validate_wait(item, dict(reason=reason, target=target, commit=commit))
    proof = release_wait.check("release", repo, commit, branch, ref=item["ref"])
    full = release_wait.on_branch(repo, commit, branch, item["ref"])["sha"]
    # WT-154: a parked fix must say what changed and how it was checked, the
    # same way wt close needs a resolution. "not reproduced, not
    # browser-checked" is an honest --verified; an empty one is not.
    missing = [flag for flag, value in (("--summary", summary), ("--verified", verified))
               if not str(value or "").strip()]
    if missing:
        raise ValueError(
            f"await-release needs {' and '.join(missing)}: --summary says what the fix "
            "changed; --verified says how the reported problem was confirmed and how the "
            "fix was checked (or plainly 'not reproduced, not browser-checked'). Nothing was changed.")
    if not live_check:
        # Required gates run through wt close, not through an automatic event.
        if q.effective_gates(item):
            raise ValueError("ticket has required gates; use --live-check and complete via wt close")
    _require_known_target(target)
    wait = dict(commit=full, branch=branch, repo=repo, target=target,
                reason=reason, entered_at=q._now_iso(), live_check=live_check,
                summary=summary, verified=verified, worker=worker, branch_proof=proof["tag"])
    if _local_target(target):
        wait["target_node"] = _local_node()
    if check_cmd is not None:
        wait.update(check_cmd=str(check_cmd).strip(), check_timeout=check_timeout)
    if expected_defer is not None:
        wait["previous_defer"] = dict(reason=expected_defer, until=_legacy_defer(item).get("deferred_until", ""))
    return q.await_release(ref, worker, wait, progress=progress, expected_defer=expected_defer)


def _release_repo(item, *, refreshing=False):
    """Resolve the checkout on this host without changing the saved CAS token."""
    wait = item["release_wait"]
    saved = os.path.expanduser(str(wait.get("repo") or ""))
    if not saved or os.path.isdir(saved):
        return saved
    local = os.path.expanduser(config.repo_path(item.get("project", "")) or "")
    if not os.path.isdir(local):
        return saved
    # Observation fetches and proves ancestry itself. A sweep may run on a
    # different host, so verify the parked commit before running its command.
    if refreshing or release_wait._git(local, "cat-file", "-e", f"{wait['commit']}^{{commit}}")[0] == 0:
        return local
    return saved


def observe(target, build, *, evidence, items=None):
    """Apply a successful release/adoption report once to each matching wait.

    A CAS includes the whole wait generation. Repeated reports do nothing after
    it leaves this status, including when a live check later closes with a permanent watch.
    """
    target = _canonical_target(validate_target(target))
    if not _SHA.fullmatch(build or "") or not str(evidence or "").strip():
        raise ValueError("release observation needs a build commit SHA and evidence")
    results = []
    refreshed = {}
    for item in items if items is not None else q.list_items(status=STATUS):
        if item.get("status") != STATUS or config.ticket_is_archived(item):
            continue
        if item.get("release_sweep"):
            continue  # already observed; the sweep (or its fallback) owns it now
        wait = item.get("release_wait") or {}
        if _stored_target(wait.get("target")) != target or not _on_release_host(item):
            continue
        # Refresh remote tracking once per repo/event. A new deployment often
        # names a merge created after the ticket was parked. Never treat failed
        # refresh as evidence that the old branch still contains the patch.
        repo = _release_repo(item, refreshing=True)
        if repo not in refreshed:
            rc, remotes = release_wait._git(repo, "remote")
            if rc or "origin" not in remotes.splitlines():
                refreshed[repo] = rc == 0  # local-only repository/fixture
            else:
                refreshed[repo] = release_wait._git(repo, "fetch", "--prune", "--no-tags", "origin")[0] == 0
                if refreshed[repo] and release_wait._git(repo, "cat-file", "-e", f"{build}^{{commit}}")[0]:
                    refreshed[repo] = release_wait._git(repo, "fetch", "--no-tags", "origin", build)[0] == 0
        if not refreshed[repo]:
            continue
        # Both release branch reachability and actual running build are checked.
        if release_wait.on_branch(repo, wait["commit"], wait["branch"], item["ref"])["state"] not in ("contained", "equivalent"):
            continue
        found = release_wait.on_branch(repo, wait["commit"], build, item["ref"])
        if found["state"] not in ("contained", "equivalent"):
            continue
        event = dict(target=target, build=build, evidence=evidence, observed_at=q._now_iso(),
                     wait=wait)
        live = wait.get("live_check", True) or bool(q.effective_gates(item))
        if live and wait.get("check_cmd") and not q.effective_gates(item):
            # Saved check: stay awaiting_release (never claimable) until the
            # single release sweep runs it; see sweep() and the 2 h fallback.
            sweep_state = dict(state="pending", since=q._now_iso())
            if _local_target(target) and not wait.get("target_node"):
                # Older waits lacked an origin. Keep their saved wait intact
                # and route the check to the host that actually saw the build.
                sweep_state["target_node"] = _local_node()
            updated = q.mark_release_sweep(item["ref"], wait, event=event, sweep=sweep_state)
            if updated:
                q._log("RELEASE_OBSERVED", f"{item['ref']} {target} {build} -> sweep pending",
                       queue=item.get("project", ""))
                results.append(dict(ref=item["ref"], status=STATUS, sweep="pending"))
            continue
        resolution = None if live else dict(summary=wait["summary"], commit=wait["commit"],
                                            caveats=[], follow_ups=[], unresolved=[])
        updated = q.update_status(item["ref"], "open" if live else "closed",
                                  session_id="watchtower-release-observer", require_status=STATUS,
                                  release_expect=wait, resolution=resolution,
                                  extras={"release_event": event, **({"run_requested": True} if live else {})},
                                  reason=f"Release observed: {target} build {build}; {evidence}")
        if updated:
            q._log("RELEASE_OBSERVED", f"{item['ref']} {target} {build} -> {updated['status']}",
                   queue=item.get("project", ""))
            results.append(dict(ref=item["ref"], status=updated["status"]))
    return results


def _gh(path):
    proc = subprocess.run(["gh", "api", path], capture_output=True, text=True, timeout=15)
    if proc.returncode:
        raise ValueError("GitHub deployment evidence unavailable")
    return json.loads(proc.stdout)


def served_spec(target):
    """Host settings for a target whose live build only its public pages show.

    ``release-targets.json`` beside queue-config.json maps a target name to
    ``{"vercel_project", "vercel_scope", "branch", "pages": [url, ...]}``. It
    exists for projects that record no GitHub deployments. A missing or broken
    file maps nothing, so the other targets keep being observed.
    """
    path = config.config_path().with_name("release-targets.json")
    try:
        spec = json.loads(path.read_text()).get(target)
    except FileNotFoundError:
        return None
    except (OSError, ValueError, AttributeError) as exc:
        q._log("RELEASE_TARGETS", f"unreadable {path}: {type(exc).__name__}")
        return None
    return spec


def _served_deployment(page):
    request = urllib.request.Request(page, headers={"Cache-Control": "no-cache"})
    with urllib.request.urlopen(request, timeout=6) as response:
        html = response.read().decode("utf-8", "replace")
    found = re.search(r'<html\b[^>]*\bdata-dpl-id="(dpl_[A-Za-z0-9]+)"', html)
    return found.group(1) if found else ""


def probe_served(spec):
    """Read-only: the Vercel deployment every listed public page is serving.

    The project's production pointer can lag or lead what visitors get, so the
    pages name the deployment and Vercel only supplies its commit.
    """
    served = {_served_deployment(page) for page in spec["pages"]}
    if len(served) != 1 or not all(served):
        return "", ""
    deployment = served.pop()
    proc = subprocess.run(
        ["vercel", "api", f"/v13/deployments/{deployment}", "--scope", spec["vercel_scope"], "--raw"],
        capture_output=True, text=True, timeout=20, cwd=tempfile.gettempdir())
    if proc.returncode:
        raise ValueError("Vercel deployment evidence unavailable")
    meta = json.loads(proc.stdout)
    source = meta.get("gitSource") or {}
    if (meta.get("name") != spec["vercel_project"] or meta.get("target") != "production"
            or meta.get("readyState") != "READY" or not meta.get("aliasAssignedAt")
            or source.get("ref") != spec["branch"]):
        return "", ""
    return str(source.get("sha") or ""), (
        f"{len(spec['pages'])} public pages serve {deployment}; "
        f"Vercel {spec['vercel_project']} promoted production from {spec['branch']}")


def probe(target):
    """Return (build, source evidence). No successful report means no event."""
    target = _canonical_target(target)
    spec = served_spec(target)
    if spec:
        return probe_served(spec)
    if target == "watchtower:local":
        return RUNTIME_BUILD, "WatchTower daemon boot revision"
    match = _GITHUB.fullmatch(target)
    if match:
        repo, env = match.groups()
        # Only the newest deployment in this environment: never use an older
        # successful deploy after a rollback or while a newer deploy is pending.
        deploys = _gh(f"repos/{repo}/deployments?environment={urllib.parse.quote(env, safe='')}&per_page=1")
        if not deploys or deploys[0].get("environment") != env:
            return "", ""
        dep = deploys[0]
        states = _gh(f"repos/{repo}/deployments/{dep['id']}/statuses?per_page=1")
        if not states or states[0].get("state") != "success":
            return "", ""
        return str(dep.get("sha") or ""), f"GitHub deployment {repo}/{dep['id']} success ({env})"
    url = target
    if target == "ccc:dashboard":
        base = os.environ.get("CCC_SERVER", "").strip() or CCC_PORT_FILE.read_text().strip()
        if base.isdigit():
            base = f"http://127.0.0.1:{base}"
        validate_target(base)
        url = base.rstrip("/") + "/api/version"
    with urllib.request.urlopen(url, timeout=5) as response:
        report = json.load(response)
    return str(report.get("code_rev") or report.get("sha") or ""), f"running build from {url}"


_LAST_SCAN = 0.0


def reconcile(*, force=False):
    """Daemon event observer; coalesces target reads, never spawns waiters."""
    global _LAST_SCAN
    if not force and time.monotonic() - _LAST_SCAN < 60:
        return []
    _LAST_SCAN = time.monotonic()
    items = q.list_items(status=STATUS)
    out = reopen_stale_sweeps(items)
    targets = sorted({_stored_target((i.get("release_wait") or {}).get("target", "")) for i in items
                      if not config.ticket_is_archived(i) and not i.get("release_sweep")
                      and _on_release_host(i)})
    for target in targets:
        try:
            build, evidence = probe(target)
            if build:
                out.extend(observe(target, build, evidence=evidence, items=items))
        except (OSError, ValueError, KeyError, TypeError, AttributeError, subprocess.SubprocessError):
            # Never turn a failed probe into a release, or a worker wake.
            continue
    return out


def owner_rows(items, *, now=None):
    """Separate inventory plus only stale/unreachable waits in owner attention."""
    now = now or datetime.now(timezone.utc)
    rows = []
    for item in items:
        if item.get("status") != STATUS or config.ticket_is_archived(item):
            continue
        wait = item.get("release_wait") or {}
        try:
            age = (now - datetime.fromisoformat(wait["entered_at"].replace("Z", "+00:00"))).total_seconds()
            branch = release_wait.on_branch(_release_repo(item), wait["commit"], wait["branch"], item["ref"])["state"]
        except (KeyError, ValueError):
            age, branch = 0, "unknown"
        rows.append(dict(ref=item["ref"], target=_canonical_target(wait.get("target", "")),
                         commit=wait.get("commit", ""),
                         age_days=round(age / 86400, 2), branch_state=branch,
                         attention=age >= 3 * 86400 or branch not in ("contained", "equivalent")))
    return rows


def migration_target(repo):
    """Only known release sources; never guess a service adoption from GitHub."""
    from pathlib import Path
    name = Path(repo).resolve().name.lower()
    if name == "watchtower":
        return "watchtower:local"
    if name.startswith("claude-command-center"):
        # A CCC repo includes dashboard AND worker; require explicit target.
        return ""
    if name.startswith("bym"):
        rc, remote = release_wait._git(repo, "remote", "get-url", "origin")
        match = re.search(r"github\.com[:/]([\w.-]+/[\w.-]+?)(?:\.git)?$", remote)
        if rc == 0 and match and match.group(1).lower() == "amirfish1/bym-finie":
            return _BYM_APP_TARGET
    return ""


def migrate(*, project=None, apply=False, repo_override="", target_override=""):
    """Conservative migration of typed release defers, with a per-record report.

    Preserve integration holds and all untyped data windows. Legacy tag SHAs
    are abbreviated; resolve and verify them before writing. Retain old fields
    in the new wait for an exact reversal. Every migration requires a live check.
    """
    report = dict(apply=apply, migrated=[], candidates=[], skipped=[])
    for item in q.list_items(status="open", project=project):
        reason = _legacy_defer(item).get("defer_reason") or ""
        match = re.match(r"\[awaits release: ([0-9a-f]{7,40}) (?:on|same patch on) ([^\]]+)\]", reason)
        if not match:
            continue
        commit, branch = match.groups()
        repo = repo_override or item.get("repo_path") or config.repo_path(item.get("project", "")) or ""
        target = target_override or migration_target(repo)
        row = dict(ref=item["ref"], commit=commit, branch=branch, repo=repo, target=target)
        try:
            if not target:
                raise ValueError("release target cannot be inferred safely; use await-release with an explicit target")
            release_wait.check("release", repo, commit, branch, ref=item["ref"])
            report["candidates"].append(row)
            if apply:
                park(item["ref"], "watchtower-release-migration", repo=repo, commit=commit,
                     branch=branch, target=target, reason=reason, live_check=True,
                     summary=f"Migrated legacy release defer for {commit} on {branch}.",
                     verified="not re-verified: carried over from the legacy defer; "
                              "the live check after release confirms it",
                     progress="Migrated typed release defer: no timer; one live check after release.",
                     expected_defer=reason)
                report["migrated"].append(row)
        except ValueError as exc:
            report["skipped"].append(dict(row, reason=str(exc)))
    return report


# ---------------------------------------------------------------------------
# Release sweep: one sequential runner for saved live checks (Q1962).
# ---------------------------------------------------------------------------

SWEEP_SESSION = "watchtower-release-sweep"


def sweep_lock_path():
    return q._resolve_store_path().with_name("release-sweep.lock")


class _SweepLock:
    """Single-runner, non-blocking flock. ``held`` is False when another
    sweep already has it; the caller then skips its whole run."""

    def __init__(self):
        self._fh = None
        self.held = False

    def __enter__(self):
        import fcntl
        path = sweep_lock_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        self._fh = open(path, "a+")
        try:
            fcntl.flock(self._fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.held = True
        except OSError:
            self._fh.close()
            self._fh = None
        return self

    def __exit__(self, *exc):
        if self._fh is not None:
            self._fh.close()  # closing drops the flock
            self._fh = None
        self.held = False
        return False


def sweep_running():
    with _SweepLock() as lock:
        return not lock.held


def _pending(item):
    return (item.get("status") == STATUS and not config.ticket_is_archived(item)
            and (item.get("release_sweep") or {}).get("state") == "pending"
            and bool((item.get("release_wait") or {}).get("check_cmd"))
            and _on_release_host(item))


def _age_s(stamp, now=None):
    try:
        then = datetime.fromisoformat(str(stamp).replace("Z", "+00:00"))
    except ValueError:
        return float("inf")  # unreadable: treat as stale so nothing is stranded
    return ((now or datetime.now(timezone.utc)) - then).total_seconds()


def reopen_for_worker(item, why):
    """Today's live-check reopen: open + run_requested, CAS on the wait."""
    wait = item.get("release_wait") or {}
    event = item.get("release_event") or {}
    return q.update_status(item["ref"], "open", session_id=SWEEP_SESSION, require_status=STATUS,
                           release_expect=wait,
                           extras={"release_event": event, "run_requested": True},
                           reason=why)


def reopen_stale_sweeps(items=None, *, now=None):
    """Fallback: a sweep pending past SWEEP_FALLBACK_S while no sweep runs
    goes to a worker the old way, so nothing waits forever on a dead timer."""
    stale = [i for i in (items if items is not None else q.list_items(status=STATUS))
             if _pending(i) and _age_s(i["release_sweep"].get("since"), now) >= SWEEP_FALLBACK_S]
    if not stale or sweep_running():
        return []
    out = []
    for item in stale:
        why = (f"Release sweep did not run its saved live check within "
               f"{SWEEP_FALLBACK_S // 3600} h of release; a worker runs it instead: "
               f"`{item['release_wait']['check_cmd']}`")
        try:
            updated = reopen_for_worker(item, why)
        except (OSError, ValueError, subprocess.SubprocessError):
            continue
        if updated:
            q._log("RELEASE_SWEEP", f"{item['ref']} fallback -> open (sweep stale)",
                   queue=item.get("project", ""))
            out.append(dict(ref=item["ref"], status=updated["status"], sweep="fallback"))
    return out


def run_check(command, *, cwd, timeout, env_extra=None):
    """Run one saved check with ``bash -c``. Returns (exit_code, tail, note).

    exit_code is None on a timeout or launch error. Only the output tail is
    kept; the environment is never echoed.
    """
    import signal
    env = dict(os.environ, **(env_extra or {}))
    try:
        proc = subprocess.Popen(["bash", "-c", command], cwd=cwd, env=env,
                                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, start_new_session=True)
    except OSError as exc:
        return None, "", f"could not start: {type(exc).__name__}: {exc}"
    try:
        out, _ = proc.communicate(timeout=timeout)
        note = ""
    except subprocess.TimeoutExpired:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except OSError:
            proc.kill()
        out, _ = proc.communicate()
        return None, _tail(out), f"timed out after {timeout}s"
    return proc.returncode, _tail(out), note


def _tail(raw, limit=OUTPUT_TAIL):
    text = (raw or b"").decode("utf-8", "replace") if isinstance(raw, bytes) else str(raw or "")
    return text[-limit:]


def _fence(text):
    return "```\n" + text.replace("```", "``\u200b`").rstrip() + "\n```"


def _eligible_for_sweep(item, *, local_targets_only):
    if not _pending(item):
        return False
    if not _local_target(item["release_wait"].get("target", "")):
        return not local_targets_only
    # A legacy pending check on GitHub may have been observed elsewhere. If
    # nobody recorded its host, let the stale fallback hand it to a worker.
    return bool(_release_node(item)) or config.backend(item["project"]) == "file"


def sweep(*, dry_run=False, queue=None, local_targets_only=False, log=print):
    """Run every pending saved live check, one at a time.

    Pass -> close with the wait's commit and summary plus the check evidence.
    Fail, timeout or launch error -> today's live-check reopen with a comment
    the next worker starts from. One check's failure never stops the others.
    """
    report = dict(skipped=False, dry_run=dry_run, results=[])
    with _SweepLock() as lock:
        if not lock.held:
            report["skipped"] = True
            log("release-sweep: another sweep holds the lock; skipping")
            return report
        items = [i for i in q.list_items(status=STATUS, project=queue)
                 if _eligible_for_sweep(i, local_targets_only=local_targets_only)]
        items.sort(key=lambda i: str((i.get("release_sweep") or {}).get("since") or ""))
        for item in items:
            ref = item["ref"]
            wait = item["release_wait"]
            command = wait["check_cmd"]
            if dry_run:
                report["results"].append(dict(ref=ref, outcome="would_run", cmd=command))
                log(f"{ref}: would run `{command}` in {_release_repo(item)}")
                continue
            try:
                row = _sweep_one(item)
            except Exception as exc:  # noqa: BLE001 - one bad ticket must not stop the rest
                row = dict(ref=ref, outcome="error", error=f"{type(exc).__name__}: {exc}"[:500])
            report["results"].append(row)
            log(f"{ref}: {row['outcome']}" + (f" ({row.get('detail')})" if row.get("detail") else ""))
    return report


def _sweep_one(item):
    ref = item["ref"]
    # Re-read: the ticket may have moved (fallback, manual reopen) since the list.
    fresh = q.get(ref) or {}
    if (not _eligible_for_sweep(fresh, local_targets_only=False)
            or fresh.get("release_wait") != item.get("release_wait")):
        return dict(ref=ref, outcome="changed")
    wait = fresh["release_wait"]
    event = fresh.get("release_event") or {}
    build = str(event.get("build") or "?")
    command = wait["check_cmd"]
    timeout = int(wait.get("check_timeout") or DEFAULT_CHECK_TIMEOUT)
    repo = _release_repo(fresh)
    started = time.time()
    if not repo or not os.path.isdir(repo):
        code, tail, note = None, "", f"could not start: repository {repo or '(none)'} is missing"
    else:
        code, tail, note = run_check(command, cwd=repo, timeout=timeout, env_extra={
            "WT_TICKET_REF": ref, "WT_RELEASE_BUILD": build,
            "WT_RELEASE_COMMIT": str(wait.get("commit") or ""),
            "WT_RELEASE_TARGET": str(wait.get("target") or "")})
    seconds = round(time.time() - started, 1)
    if code == 0:
        head = (f"{wait.get('summary') or ''}".rstrip()
                + f"\n\nLive check passed after release {build}: `{command}`")
        room = 4000 - len(head) - 40
        body = head + (("\n\nOutput tail:\n" + _fence(tail[-room:])) if tail.strip() and room > 200 else "")
        resolution = dict(summary=body, commit=wait["commit"], caveats=[], follow_ups=[], unresolved=[])
        updated = q.update_status(ref, "closed", session_id=SWEEP_SESSION, require_status=STATUS,
                                  release_expect=wait, resolution=resolution,
                                  extras={"release_event": event},
                                  reason=f"Live check passed after release {build}")
        if not updated:
            return dict(ref=ref, outcome="changed", detail="ticket moved before close")
        q._log("RELEASE_SWEEP", f"{ref} check passed ({seconds}s) -> closed", queue=item.get("project", ""))
        return dict(ref=ref, outcome="passed", seconds=seconds)
    status = note or f"exit {code}"
    why = (f"Release sweep: the saved live check failed after release {build} ({status}). "
           f"Start from this check: `{command}`")
    updated = reopen_for_worker(fresh, why)
    if not updated:
        return dict(ref=ref, outcome="changed", detail="ticket moved before reopen")
    comment = (f"Release sweep ran the saved live check after release {build} and it did not pass.\n\n"
               f"Command (cwd `{repo}`, timeout {timeout}s): `{command}`\n"
               f"Result: {status} after {seconds}s\n\n"
               + ("Output tail:\n" + _fence(tail) if tail.strip() else "No output.")
               + "\n\nThe ticket is open for a worker: find out why the live check fails, "
                 "fix it or the check, then close.")
    try:
        q.comment(ref, comment, by="system", session_id=SWEEP_SESSION)
    except Exception:  # noqa: BLE001 - the reopen reason already carries the command
        pass
    q._log("RELEASE_SWEEP", f"{ref} check failed ({status}) -> open", queue=item.get("project", ""))
    return dict(ref=ref, outcome="failed", detail=status, seconds=seconds)
