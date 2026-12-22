"""Cross-host exclusion for the GitHub backend's read/write critical section.

A repository label's unique name arbitrates acquisition. Cleanup uses its
immutable node ID, never its reusable name (which could belong to a new owner).
No lease expires: GitHub issue writes cannot be fenced after a timed takeover.
"""
from __future__ import annotations

import contextlib
import hashlib
import json
import os
import re
import subprocess
import sys
import threading
import time
import uuid
from urllib.parse import quote, unquote

from . import github_backend as gb

LABEL = "watchtower:body-lock:v1"
WAIT_SECONDS = 30
REEXEC_WAIT_SECONDS = 30
DELETE_ATTEMPTS = 4
# GitHub server-side failures (OPS-1037): label POST on a taken name can
# answer 500/502 with an EMPTY body (gh: "unexpected end of JSON input")
# instead of 422 already_exists, and deleteLabel can answer "Something went
# wrong". Neither says anything about the lock, so neither may end an attempt.
_TRANSIENT = re.compile(r"HTTP 5\d\d|unexpected end of JSON input|Something went wrong")


_LOCAL = threading.local()
_TRANSACTIONS = threading.Condition()
_ACTIVE = 0
_QUIESCING = False


@contextlib.contextmanager
def _transaction():
    global _ACTIVE
    with _TRANSACTIONS:
        # Nested writes already belong to a draining transaction. Blocking
        # those would prevent that transaction from ever finishing.
        _TRANSACTIONS.wait_for(lambda: not _QUIESCING or getattr(_LOCAL, "depth", 0))
        _LOCAL.depth = getattr(_LOCAL, "depth", 0) + 1
        _ACTIVE += 1
    try:
        yield
    finally:
        with _TRANSACTIONS:
            _ACTIVE -= 1
            _LOCAL.depth -= 1
            _TRANSACTIONS.notify_all()


@contextlib.contextmanager
def quiesce_for_reexec():
    """Keep new writers out until exec, without abandoning active writers.

    exec discards other threads but preserves PID/start identity. An
    interrupted write would leave a fence that recovery regards as live.
    A timeout postpones adoption rather than weakening that recovery rule.
    """
    global _QUIESCING
    with _TRANSACTIONS:
        if _QUIESCING or getattr(_LOCAL, "depth", 0):
            owns_gate = drained = False
        else:
            owns_gate = _QUIESCING = True
            drained = _TRANSACTIONS.wait_for(lambda: _ACTIVE == 0, REEXEC_WAIT_SECONDS)
    try:
        yield drained
    finally:
        if owns_gate:
            with _TRANSACTIONS:
                _QUIESCING = False
                _TRANSACTIONS.notify_all()


def child_options():
    """An orphan gh child must keep the local recovery fence until it exits."""
    fd = getattr(_LOCAL, "fd", None)
    return {"pass_fds": (fd,)} if fd is not None else {}


def using_graphql():
    return getattr(_LOCAL, "graphql", False)


class _RestPrimaryLimit(gb.GitHubBackendError):
    """REST refused the lock request before the issue transaction began."""


def _check_rest_limit(proc):
    if gb._rest_primary_limit(proc):
        raise _RestPrimaryLimit((proc.stderr or proc.stdout).strip())


def _fence_path(nonce):
    from .github_pipeline import path
    return path().parent / "gh-write-fences" / nonce


def _remember_cleanup(repo, nonce):
    # Publish the repository while still holding the fence. The daemon can
    # find the retry without reading every repository on every tick.
    receipt = _fence_path("cleanup") / f"{nonce}.{quote(repo, safe='')}"
    receipt.parent.mkdir(exist_ok=True)
    receipt.touch()


def _json(proc):
    if proc.returncode:
        # Before parsing: a 5xx body may be HTML or empty, and gh's stderr
        # carries the status that tells a transient failure from a refusal.
        raise gb.GitHubBackendError(f"GitHub write lock API failed: {proc.stderr or proc.stdout}")
    try:
        result = json.loads(proc.stdout or "{}")
    except (TypeError, ValueError) as exc:
        raise gb.GitHubBackendError("GitHub write lock received invalid JSON; refusing to write") from exc
    if not isinstance(result, dict) or result.get("errors"):
        raise gb.GitHubBackendError(f"GitHub write lock API failed: {proc.stderr or proc.stdout}")
    return result


def _start(pid):
    from .workers import _pid_start_token
    token = _pid_start_token(pid, utc=True)
    return hashlib.sha256(token.encode()).hexdigest()[:16] if token else ""


def _description():
    from .github_pipeline import owner_marker
    token = _start(os.getpid())
    if not token:
        raise gb.GitHubBackendError("Cannot prove this process identity; refusing GitHub write lock")
    return f"{owner_marker()} {os.getpid()} {token} {uuid.uuid4().hex}"


def _graphql_repo(backend):
    owner, repo = backend.repo.split("/", 1)
    result = _json(backend._gh_api("POST", "graphql", {
        "query": "query($owner:String!,$repo:String!,$label:String!){"
                 "repository(owner:$owner,name:$repo){id label(name:$label){node_id:id name description}}}",
        "variables": {"owner": owner, "repo": repo, "label": LABEL},
    }))
    repository = (result.get("data") or {}).get("repository")
    if not isinstance(repository, dict) or not repository.get("id") or "label" not in repository:
        raise gb.GitHubBackendError("GitHub write lock repository lookup was not confirmed")
    return repository


def _read(backend):
    if using_graphql():
        label = _graphql_repo(backend)["label"]
    else:
        proc = backend._gh_api("GET", f"repos/{backend.repo}/labels/{quote(LABEL, safe='')}")
        _check_rest_limit(proc)
        label = None if proc.returncode and "HTTP 404" in proc.stderr else _json(proc)
    if label is None:
        return None
    if not isinstance(label, dict) or label.get("name") != LABEL or not label.get("node_id"):
        raise gb.GitHubBackendError("GitHub write lock label is malformed; refusing to guess its owner")
    return label


def _create(backend, description, repository_id):
    if repository_id:
        return backend._gh_api("POST", "graphql", {
            "query": "mutation($repo:ID!,$name:String!,$description:String!,$color:String!){"
                     "createLabel(input:{repositoryId:$repo,name:$name,description:$description,color:$color})"
                     "{label{node_id:id name description}}}",
            "variables": {"repo": repository_id, "name": LABEL, "color": "ededed",
                          "description": description},
        })
    return backend._gh_api("POST", f"repos/{backend.repo}/labels", {
        "name": LABEL, "color": "ededed", "description": description,
    })


def _label_conflict(proc, repository_id):
    try:
        errors = json.loads(proc.stdout or "{}").get("errors", [])
    except (AttributeError, ValueError):
        return False
    if repository_id:
        return any(isinstance(error, dict) and error.get("type") == "UNPROCESSABLE"
                   and error.get("path") == ["createLabel"]
                   and error.get("message") == "Name has already been taken" for error in errors)
    return any(isinstance(error, dict) and error.get("code") == "already_exists" for error in errors)


def _transient(text):
    return bool(_TRANSIENT.search(str(text or "")))


def _delete(backend, node_id):
    # The name may already have been reused. deleteLabel addresses ONLY the
    # captured object, including when two dead-owner recoverers race.
    for attempt in range(1, DELETE_ATTEMPTS + 1):
        try:
            result = _json(backend._gh_api("POST", "graphql", {
                "query": "mutation($id:ID!){deleteLabel(input:{id:$id}){clientMutationId}}",
                "variables": {"id": node_id},
            }))
            if isinstance((result.get("data") or {}).get("deleteLabel"), dict):
                return
            error = gb.GitHubBackendError("GitHub write lock deletion was not confirmed; refusing to continue")
        except gb.GitHubBackendError as exc:
            error = exc
        # A failed response can hide a completed deletion. The immutable node
        # ID, never the reusable name, decides whether our object is gone.
        try:
            current = _read(backend)
        except gb.GitHubBackendError:
            pass
        else:
            if current is None or current["node_id"] != node_id:
                return
        if attempt == DELETE_ATTEMPTS or not _transient(error):
            raise error
        time.sleep(attempt)


def _recover_here(backend, label, *, ended_only=False):
    from .github_pipeline import owner_marker
    from .queue import fcntl
    try:
        host, raw_pid, started, nonce = str(label.get("description") or "").split()
        pid = int(raw_pid)
    except (TypeError, ValueError):
        return False
    if (host != owner_marker() or pid <= 0 or not re.fullmatch(r"[0-9a-f]{16}", started)
            or not re.fullmatch(r"[0-9a-f]{32}", nonce)):
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        dead = True
    except (PermissionError, OSError):
        return False
    else:
        current = _start(pid)
        dead = bool(current) and current != started
    # Parent death alone is insufficient: a gh child can still be writing.
    # It inherits this descriptor; only the owning host can prove it drained.
    try:
        fence = _fence_path(nonce).open("r+")
    except OSError:
        return False
    with fence:
        try:
            fcntl.flock(fence.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            return False
        if (ended_only or not dead) and fence.read() != "ended":
            return False
        _delete(backend, label["node_id"])
        # Keep the small fence file: a second recoverer may already have
        # opened it, and deleting/recreating its path would split the lock.
    return True


class EndedLockRecovery:
    """One daemon's background sweep of failed label cleanups."""

    def __init__(self, *, stop_event=None):
        # Check configured repositories on startup for fences written by
        # older clients, which recorded "ended" without a repository receipt.
        self._legacy_repos = None
        self._requested = threading.Event()
        self._stop = stop_event if stop_event is not None else threading.Event()
        self._thread = None

    def kick(self):
        # Coalesce ticks while an API request is still in flight.
        self._requested.set()
        if self._thread is None:
            self._thread = threading.Thread(target=self._run, name="gh-lock-cleanup", daemon=True)
            self._thread.start()

    def _run(self):
        while not self._stop.is_set():
            before = time.time()
            requested = self._requested.wait(0.5)
            if self._stop.is_set():
                return
            # A relative wait can pause during suspend. Check the wall clock
            # so resume prompts a sweep even if reconciliation is still busy.
            if requested or time.time() - before > 1:
                self._requested.clear()
                self.sweep()

    def sweep(self):
        from . import config, queue

        try:
            if self._legacy_repos is None:
                self._legacy_repos = {config.github_repo(project) for project in queue._github_projects()}
                self._legacy_repos.discard("")
            receipts = {}
            for receipt in _fence_path("cleanup").glob("*"):
                nonce, _, encoded_repo = receipt.name.partition(".")
                if encoded_repo and re.fullmatch(r"[0-9a-f]{32}", nonce):
                    receipts.setdefault(unquote(encoded_repo), {})[nonce] = receipt
            repos = self._legacy_repos | receipts.keys()
            for repo in sorted(repos, key=lambda repo: (repo not in receipts, repo)):
                try:
                    self._sweep_repo(repo, receipts.get(repo, {}))
                except (gb.GitHubBackendError, OSError) as exc:
                    print(f"[watchtower] GitHub write lock cleanup for {repo} failed: {exc}", flush=True)
        except Exception as exc:  # A maintenance failure must leave retries enabled.
            print(f"[watchtower] GitHub write lock sweep failed: {exc}", flush=True)

    def _sweep_repo(self, repo, receipts):
        from . import queue
        from .github_pipeline import owner_marker

        backend = gb.GitHubIssuesBackend("WT", repo=repo, queue_label="watchtower:WT",
                                         auto_drain=False, partition_by_label=False)
        with _transaction():
            previous_graphql = using_graphql()
            try:
                try:
                    label = _read(backend)
                except _RestPrimaryLimit:
                    _LOCAL.graphql = True
                    label = _read(backend)
                description = str((label or {}).get("description") or "").split()
                nonce = ""
                if (len(description) == 4 and description[0] == owner_marker()
                        and re.fullmatch(r"[0-9a-f]{32}", description[-1])):
                    nonce = description[-1]
                    if _recover_here(backend, label, ended_only=True):
                        queue._log("GH_LOCK_RECOVERED", f"{repo} removed ended label {label['node_id']}")
                        nonce = ""
            finally:
                _LOCAL.graphql = previous_graphql

        for recorded, receipt in receipts.items():
            if recorded != nonce:
                receipt.unlink(missing_ok=True)
        # Keep observing an older owning-host transaction until it ends or
        # its label disappears. A missing fence is not a recoverable lock.
        if not nonce or not _fence_path(nonce).is_file():
            self._legacy_repos.discard(repo)


def _acquire(backend, description, repository_id=None):
    deadline = time.monotonic() + WAIT_SECONDS
    while True:
        # Creation is atomic on GitHub. Unlike label create --force, an
        # existing name fails instead of replacing its owner's description.
        try:
            proc = _create(backend, description, repository_id)
        except gb.GitHubBackendError as exc:
            # A lost response may have created our object. Adopt only this
            # acquisition's unique description; otherwise preserve the error.
            label = _read(backend)
            if label and label.get("description") == description:
                return label["node_id"]
            raise exc
        if not repository_id:
            _check_rest_limit(proc)
        if proc.returncode == 0:
            label = _json(proc)
            if repository_id:
                label = ((label.get("data") or {}).get("createLabel") or {}).get("label")
            if (not isinstance(label, dict) or label.get("name") != LABEL
                    or label.get("description") != description or not label.get("node_id")):
                raise gb.GitHubBackendError("GitHub write lock creation not confirmed; refusing to write")
            return label["node_id"]
        try:
            label = _read(backend)
        except gb.GitHubBackendError as exc:
            if not _transient(exc) or time.monotonic() >= deadline:
                raise
            time.sleep(min(1, max(0, deadline - time.monotonic())))
            continue
        if label and label.get("description") == description:
            return label["node_id"]
        # Do not turn a permissions/quota/validation error into a retry or
        # recovery write. Only GitHub's explicit uniqueness conflict or a
        # server error (which hides whether the name was taken) waits.
        server_error = _transient(proc.stderr or proc.stdout)
        if not (server_error or _label_conflict(proc, repository_id)):
            raise gb.GitHubBackendError(f"Cannot acquire GitHub write lock: {proc.stderr or proc.stdout}")
        if label is None:
            if time.monotonic() < deadline:
                if server_error:
                    time.sleep(min(1, max(0, deadline - time.monotonic())))
                continue
            if server_error:
                raise gb.GitHubBackendError(f"Cannot acquire GitHub write lock: {proc.stderr or proc.stdout}")
            raise gb.GitHubBackendError("GitHub write lock changed during acquisition; retry")
        # A foreign holder exists, so the name was taken whatever status the
        # POST reported: wait for it or recover it exactly like a 422.
        if _recover_here(backend, label):
            continue
        if time.monotonic() >= deadline:
            raise gb.GitHubBackendError(
                f"{backend.repo} write lock busy ({label.get('description')}); "
                "no issue was written. Retry, or run the write on the owning "
                "host after the recorded transaction or process ends. Never delete by name "
                "or steal a live/unproven lock.")
        time.sleep(min(1, max(0, deadline - time.monotonic())))


CAFFEINATE = "/usr/bin/caffeinate"
IOREG = "/usr/sbin/ioreg"
_POWER = re.compile(r'"(System Capabilities|AppleClamshellState|AppleClamshellCausesSleep)" = (\w+)')
# Set once a full deferral wait ran out, so a daemon sweep over many tickets
# does not wait WAIT_SECONDS for each one. Cleared by the next full wake.
_DEFERRAL_EXPIRED = False


class HostNotAwake(gb.GitHubBackendError):
    """This Mac may be suspended at any moment, so no transaction began."""


def _sleep_risk():
    """Why macOS may suspend this process within seconds, or "" (WT-179).

    ``System Capabilities`` is the kernel's own record of the wake type
    (IOPM.h: CPU=1, graphics=2). DarkWake runs the CPU without graphics and
    ends in forced sleep that no idle assertion prevents; a full wake with the
    display merely off keeps the graphics bit. A closed lid that "causes
    sleep" is a full wake about to be forced down. An unreadable state is not
    evidence of either, and never blocks a write.
    """
    if sys.platform != "darwin":
        return ""
    try:
        proc = subprocess.run([IOREG, "-rn", "IOPMrootDomain", "-d1"], capture_output=True,
                              text=True, errors="replace", timeout=5)
    except (OSError, subprocess.TimeoutExpired):
        return ""
    state = dict(_POWER.findall(proc.stdout))
    raw = state.get("System Capabilities", "")
    if raw.isdigit() and int(raw) & 3 == 1:
        return f"DarkWake (System Capabilities = {raw}, no graphics)"
    if state.get("AppleClamshellState") == state.get("AppleClamshellCausesSleep") == "Yes":
        return "lid closed, sleep imminent"
    return ""


def _not_awake(repo, risk):
    return HostNotAwake(
        f"{repo} write deferred: this Mac is not fully awake ({risk}); no issue was written. "
        "Retry after it wakes. This is expected, not an infrastructure fault.")


def _await_full_wake(repo):
    """Defer a new transaction until macOS is fully awake, for a bounded time.

    The monotonic clock stops while macOS sleeps, so a writer suspended here
    normally continues by itself when the user opens the Mac.
    """
    global _DEFERRAL_EXPIRED
    risk = _sleep_risk()
    if risk and not _DEFERRAL_EXPIRED:
        from . import queue
        queue._log("GH_LOCK_DEFERRED", f"{repo} {risk}")
        deadline = time.monotonic() + WAIT_SECONDS
        while risk and time.monotonic() < deadline:
            time.sleep(1)
            risk = _sleep_risk()
    _DEFERRAL_EXPIRED = bool(risk)
    if risk:
        raise _not_awake(repo, risk)


@contextlib.contextmanager
def _stay_awake():
    """macOS: hold an idle-sleep assertion for the whole transaction (WT-160).

    No lease expires, so a Mac that idles to sleep while holding the label
    blocks every other host's writes until it wakes (OPS-1398, OPS-1977).
    ``caffeinate -i -w PID`` prevents idle sleep and also exits by itself if
    this process dies. It cannot stop lid-close or forced sleep on battery:
    _await_full_wake() keeps transactions from starting then, and the no-steal
    rule still covers a Mac forced down in the middle of one. Failure to start is not fatal:
    the assertion only shortens how long an existing lock can stay stranded.
    """
    proc = None
    if sys.platform == "darwin":
        try:
            # close_fds keeps the recovery fence out of this helper: an
            # inherited descriptor would make recovery wait on caffeinate.
            proc = subprocess.Popen(
                [CAFFEINATE, "-i", "-w", str(os.getpid())],
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL, close_fds=True)
        except OSError:
            proc = None
    try:
        yield proc
    finally:
        if proc is not None:
            try:
                proc.terminate()
                proc.wait(timeout=2)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
            except OSError:
                pass


@contextlib.contextmanager
def hold(backend):
    """One issue transaction, with owning-host recovery of a crashed holder."""
    from .queue import fcntl
    if fcntl is None:
        raise gb.GitHubBackendError("GitHub write locking requires POSIX descriptor locks")
    # A write nested in another repository's transaction must not stall or fail
    # it halfway: finishing quickly is what frees the outer label.
    nested = getattr(_LOCAL, "depth", 0)
    if not nested:
        # Outside _transaction(), so a deferred writer never delays re-exec.
        _await_full_wake(backend.repo)
    description = _description()
    nonce = description.rsplit(" ", 1)[1]
    path = _fence_path(nonce)
    path.parent.mkdir(parents=True, exist_ok=True)
    previous_fd = getattr(_LOCAL, "fd", None)
    previous_graphql = using_graphql()
    with _transaction(), path.open("x+") as fence, _stay_awake():
        fcntl.flock(fence.fileno(), fcntl.LOCK_EX)
        _LOCAL.fd = fence.fileno()
        deleted = False
        try:
            try:
                repo_id = _graphql_repo(backend)["id"] if previous_graphql else None
                node_id = _acquire(backend, description, repo_id)
            except _RestPrimaryLimit:
                # The transaction has not started. Both APIs arbitrate the
                # same name, so retrying with the same nonce also handles a
                # lost creation response without taking someone else's lock.
                _LOCAL.graphql = True
                node_id = _acquire(backend, description, _graphql_repo(backend)["id"])
            try:
                # Acquisition can wait on a foreign holder, or be suspended,
                # long after the first check. Nothing is written yet.
                risk = "" if nested else _sleep_risk()
                if risk:
                    raise _not_awake(backend.repo, risk)
                yield
            finally:
                _delete(backend, node_id)
                deleted = True
        finally:
            try:
                try:
                    if not deleted:
                        # A lost creation reply can also leave our label behind.
                        _remember_cleanup(backend.repo, nonce)
                finally:
                    # A sibling process can retry cleanup once all inherited
                    # descriptors are closed and the fence records "ended".
                    fence.write("ended")
                    fence.flush()
            finally:
                _LOCAL.fd = previous_fd
                _LOCAL.graphql = previous_graphql
    # Only successful transactions remove their file. Lost responses and
    # process death leave the fence available for owning-host recovery.
    path.unlink()
