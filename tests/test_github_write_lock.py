"""OPS-463: independent hosts must not both return a GitHub claim."""
import contextlib
import json
import os
import shlex
import subprocess
import sys
import time
from pathlib import Path

import pytest

from watchtower import github_backend as gb
from test_github_body_writes import _setup
from test_github_backend import restore_watchtower_modules  # noqa: F401
from test_release_wait import repo  # noqa: F401

CHILD = r'''
import json, os, subprocess, sys, time
from pathlib import Path
from watchtower.github_backend import GitHubIssuesBackend
from watchtower import github_write_lock as lock
b = GitHubIssuesBackend('GHI', repo='test-owner/test-repo', auto_drain=True,
                        grace_s=0, partition_by_label=False, queue_label='watchtower:GHI')
root = Path(os.environ['HOST_EVENTS'])
name = os.environ['HOST_NAME']
mode = os.environ['HOST_MODE']
real_get, real_api = b.get, b._gh_api
first = True

def get(ref):
    global first
    item = real_get(ref)
    if first:
        first = False
        (root / (name + '-read')).touch()
        if mode == 'pause':
            deadline = time.monotonic() + 30
            while not (root / 'continue').exists():
                if time.monotonic() > deadline: raise RuntimeError('parent did not continue')
                time.sleep(.02)
    return item

def api(method, path, *args, **kw):
    result = real_api(method, path, *args, **kw)
    if method == 'POST' and path.endswith('/labels') and result.returncode:
        (root / (name + '-contended')).touch()
    return result
b.get, b._gh_api = get, api
if mode in ('crash', 'orphan-child'):
    with b._body_lock():
        if mode == 'orphan-child':
            child = subprocess.Popen([sys.executable, '-c',
                "import time; from pathlib import Path; "
                "p=Path(__import__('os').environ['HOST_EVENTS'])/'child-done'; "
                "exec('while not p.exists(): time.sleep(.02)')"],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, **lock.child_options())
            (root / 'orphan-pid').write_text(str(child.pid))
        (root / (name + '-locked')).touch()
        os._exit(42)
try:
    item = b.claim_by_ref('GHI-1', name)
    print(json.dumps({'ok': True, 'claimed_by': item['claimed_by']}))
except Exception as exc:
    print(json.dumps({'ok': False, 'error': str(exc)}))
'''


def wait_path(path):
    deadline = time.monotonic() + 30
    while not path.exists():
        if time.monotonic() >= deadline:
            raise AssertionError(f"no event {path}")
        time.sleep(.02)


def host(tmp_path, name, mode, *, home=None):
    home = home or tmp_path / name
    home.mkdir(exist_ok=True)
    env = dict(os.environ, HOME=str(home), HOST_EVENTS=str(tmp_path), HOST_NAME=name,
               HOST_MODE=mode, WATCHTOWER_STORE=str(home / 'queue.json'),
               WATCHTOWER_GH_CLAIM_LOCKS_DIR=str(home / 'claim-locks'))
    env.pop('WT_WORKER_ID', None)
    return subprocess.Popen([sys.executable, '-c', CHILD], env=env,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)


def finish(proc):
    out, err = proc.communicate(timeout=45)
    assert proc.returncode == 0, (out, err)
    return json.loads(out)


def stop(proc):
    if proc.poll() is None:
        proc.kill()
    proc.wait(timeout=10)


def test_isolated_hosts_exclude_stale_claim_and_owner_mutations(tmp_path, monkeypatch):
    state, q, ref, backend = _setup(tmp_path, monkeypatch)
    a = host(tmp_path, 'worker-a', 'pause')
    b = None
    try:
        wait_path(tmp_path / 'worker-a-read')
        b = host(tmp_path, 'worker-b', 'claim')
        wait_path(tmp_path / 'worker-b-contended')
        # B reached the SERVER lock while A held a snapshot. It did not get
        # to read that same open issue, even with independent local files.
        assert not (tmp_path / 'worker-b-read').exists()
        (tmp_path / 'continue').touch()
        assert finish(a) == {'ok': True, 'claimed_by': 'worker-a'}
        loser = finish(b)
        assert loser['ok'] is False and 'not open' in loser['error']
    finally:
        stop(a)
        if b: stop(b)
    old = q.get(ref)
    assert old['claimed_by'] == 'worker-a'
    assert q.release(ref, 'worker-a')['status'] == 'open'
    backend.claim_by_ref(ref, 'worker-b')
    with pytest.raises(ValueError, match='claimed by worker-b'):
        q.release(ref, 'worker-a')
    with pytest.raises(ValueError, match='claimed by worker-b'):
        q.close(ref, 'worker-a', resolution={'summary': 'stale close'})
    # A release that began with an OLD snapshot must recheck it under the
    # mutex, even when both the old and the new status are in_progress.
    with monkeypatch.context() as mp:
        mp.setattr(q, 'get', lambda ident: old)
        assert q.release(ref, 'worker-a') is None
    assert backend.get(ref)['claimed_by'] == 'worker-b'
    assert json.loads(state.read_text())['issues'][0]['state'] == 'OPEN'
    q.close(ref, 'worker-b', resolution={'summary': 'current owner done'})
    with pytest.raises(ValueError, match='already closed'):
        q.close(ref, 'worker-a', resolution={'summary': 'stale reclose'})
    assert backend.get(ref)['resolution']['summary'] == 'current owner done'


@pytest.mark.parametrize('mode', ['crash', 'orphan-child'])
def test_crash_recovery_requires_owning_host_and_drained_children(tmp_path, monkeypatch, mode):
    state, q, ref, backend = _setup(tmp_path, monkeypatch)
    from watchtower import github_write_lock as lock
    owner_home = tmp_path / 'owner'
    crashed = host(tmp_path, 'owner', mode, home=owner_home)
    try:
        wait_path(tmp_path / 'owner-locked')
        crashed.communicate(timeout=30)
        assert crashed.returncode == 42
        original = json.loads(state.read_text())['mutex_labels'][lock.LABEL]
        monkeypatch.setattr(lock, 'WAIT_SECONDS', 0)
        # This is the wrong host/store. A dead foreign PID is no proof here.
        with pytest.raises(gb.GitHubBackendError, match='write lock busy'):
            with backend._body_lock(): pytest.fail('foreign lock stolen')
        monkeypatch.setenv('WATCHTOWER_STORE', str(owner_home / 'queue.json'))
        if mode == 'orphan-child':
            try:
                with pytest.raises(gb.GitHubBackendError, match='write lock busy'):
                    with backend._body_lock(): pytest.fail('child request was not drained')
                assert json.loads(state.read_text())['mutex_labels'][lock.LABEL] == original
            finally:
                (tmp_path / 'child-done').touch()
            # Wait for the inherited request fence to drain, not just a PID
            # to disappear (an adopted child may remain a zombie).
            deadline = time.monotonic() + 15
            while True:
                try:
                    with backend._body_lock():
                        break
                except gb.GitHubBackendError as exc:
                    if 'write lock busy' not in str(exc) or time.monotonic() >= deadline:
                        raise
                    time.sleep(.02)
        else:
            with backend._body_lock():
                replacement = json.loads(state.read_text())['mutex_labels'][lock.LABEL]
                assert replacement['node_id'] != original['node_id']
                # Delayed cleanup of the OLD object cannot erase this one;
                # the old node is already gone, so that cleanup is complete.
                lock._delete(backend, original['node_id'])
                assert json.loads(state.read_text())['mutex_labels'][lock.LABEL] == replacement
        assert json.loads(state.read_text())['mutex_labels'] == {}
        assert backend.claim_by_ref(ref, 'recovered')['claimed_by'] == 'recovered'
    finally:
        (tmp_path / 'child-done').touch()
        stop(crashed)


def test_lock_api_failure_never_writes_issue_or_falls_back(tmp_path, monkeypatch):
    state, q, ref, backend = _setup(tmp_path, monkeypatch)
    before = json.loads(state.read_text())['issues']
    real_api = backend._gh_api
    def denied(method, path, *args, **kw):
        if method == 'POST':
            return subprocess.CompletedProcess([], 1, '{}', 'gh: Forbidden (HTTP 403)')
        return real_api(method, path, *args, **kw)
    monkeypatch.setattr(backend, '_gh_api', denied)
    with pytest.raises(gb.GitHubBackendError, match='Cannot acquire GitHub write lock'):
        backend.claim_by_ref(ref, 'denied')
    assert json.loads(state.read_text())['issues'] == before


def test_failed_cleanup_recovers_ended_transaction_in_live_process(tmp_path, monkeypatch):
    state, q, ref, backend = _setup(tmp_path, monkeypatch)
    from watchtower import github_write_lock as lock
    real_api = backend._gh_api
    outage = [True]
    def lost_cleanup(method, path, *args, **kw):
        if path == 'graphql' and outage[0]:
            return subprocess.CompletedProcess([], 1, '{}', 'gh: Service Unavailable (HTTP 503)')
        return real_api(method, path, *args, **kw)
    monkeypatch.setattr(backend, '_gh_api', lost_cleanup)
    monkeypatch.setattr(lock, 'DELETE_ATTEMPTS', 2)
    # An outage that outlasts cleanup's retries strands the lock.
    with pytest.raises(gb.GitHubBackendError, match='API failed'):
        with backend._body_lock():
            pass
    outage[0] = False
    stranded = json.loads(state.read_text())['mutex_labels'][lock.LABEL]
    monkeypatch.setattr(lock, 'WAIT_SECONDS', 0)
    # The daemon PID is STILL alive. Its completed transaction, not its
    # liveness or a TTL, is what makes cleanup safe to retry.
    with backend._body_lock():
        replacement = json.loads(state.read_text())['mutex_labels'][lock.LABEL]
        assert replacement['node_id'] != stranded['node_id']
    assert json.loads(state.read_text())['mutex_labels'] == {}


@pytest.mark.parametrize("legacy", [False, True])
def test_daemon_recovers_ended_lock_without_an_owning_host_write(tmp_path, monkeypatch, legacy):
    from watchtower import github_write_lock as lock

    state, q, ref, backend = _setup(tmp_path, monkeypatch)
    recovery = lock.EndedLockRecovery()
    if not legacy:
        recovery.sweep()  # Finish discovery before this transaction starts.
    original_api = backend._gh_api

    def failed_cleanup(method, path, *args, **kwargs):
        if path == "graphql":
            return subprocess.CompletedProcess([], 1, "{}", "gh: Service Unavailable (HTTP 503)")
        return original_api(method, path, *args, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(backend, "_gh_api", failed_cleanup)
        mp.setattr(lock, "DELETE_ATTEMPTS", 1)
        with pytest.raises(gb.GitHubBackendError, match="API failed"):
            with backend._body_lock():
                pass

    stranded = json.loads(state.read_text())
    nonce = stranded["mutex_labels"][lock.LABEL]["description"].split()[-1]
    fence = lock._fence_path(nonce)
    assert fence.read_text() == "ended"
    receipt, = lock._fence_path("cleanup").iterdir()
    if legacy:
        receipt.unlink()
    foreign = tmp_path / "foreign" / "queue.db"
    with monkeypatch.context() as mp:
        mp.setenv("WATCHTOWER_STORE", str(foreign))
        lock.EndedLockRecovery().sweep()
    assert json.loads(state.read_text()) == stranded

    with fence.open() as child_fence:
        q.fcntl.flock(child_fence, q.fcntl.LOCK_EX)
        recovery.sweep()
        assert json.loads(state.read_text()) == stranded
    # The original owner is this live process. Only the drained ended fence
    # permits the daemon to clear the immutable label id.
    with monkeypatch.context() as mp:
        mp.setenv("FAKE_LOCK_REST_PRIMARY_LIMIT", "1")
        recovery.sweep()
    assert json.loads(state.read_text())["mutex_labels"] == {}
    assert json.loads(state.read_text())["issues"] == stranded["issues"]
    assert fence.read_text() == "ended"
    assert not receipt.exists()
    monkeypatch.setenv("WATCHTOWER_STORE", str(foreign))
    assert backend.claim_by_ref(ref, "other-host")["claimed_by"] == "other-host"


def test_daemon_cleanup_sweeps_after_suspend_without_a_tick(monkeypatch):
    from types import SimpleNamespace
    from watchtower import github_write_lock as lock

    wall_clock = iter([100.0, 100.5, 100.5, 7300.5])
    monkeypatch.setattr(lock, "time", SimpleNamespace(time=lambda: next(wall_clock)))
    recovery = lock.EndedLockRecovery()
    waits = []

    def wait(seconds):
        waits.append(seconds)
        return False

    def sweep():
        assert waits == [0.5, 0.5]
        raise StopIteration

    monkeypatch.setattr(recovery._requested, "wait", wait)
    monkeypatch.setattr(recovery, "sweep", sweep)
    with pytest.raises(StopIteration):
        recovery._run()
    assert waits == [0.5, 0.5]


def test_server_error_conflict_still_recovers_stranded_lock(tmp_path, monkeypatch):
    """OPS-1037: GitHub answered a taken label name with HTTP 500 and an empty
    body (gh: "unexpected end of JSON input") instead of 422 already_exists.
    That status says nothing about the lock, so the owning host must still
    recover its own ended transaction instead of failing every writer."""
    state, q, ref, backend = _setup(tmp_path, monkeypatch)
    from watchtower import github_write_lock as lock
    real_api = backend._gh_api
    outage = [True]
    def flaky(method, path, *args, **kw):
        if path == 'graphql' and outage[0]:
            return subprocess.CompletedProcess([], 1, '{"errors":[{"message":"Something went wrong"}]}',
                                               'gh: Something went wrong while executing your query')
        result = real_api(method, path, *args, **kw)
        if method == 'POST' and path.endswith('/labels') and result.returncode:
            return subprocess.CompletedProcess([], 1, '', 'unexpected end of JSON input')
        return result
    monkeypatch.setattr(backend, '_gh_api', flaky)
    monkeypatch.setattr(lock, 'DELETE_ATTEMPTS', 1)
    with pytest.raises(gb.GitHubBackendError, match='Something went wrong'):
        with backend._body_lock():
            pass
    assert lock.LABEL in json.loads(state.read_text())['mutex_labels']
    outage[0] = False
    monkeypatch.setattr(lock, 'WAIT_SECONDS', 0)
    assert backend.claim_by_ref(ref, 'after-outage')['claimed_by'] == 'after-outage'
    assert json.loads(state.read_text())['mutex_labels'] == {}


def test_transient_or_lost_cleanup_response_does_not_fail_finished_write(tmp_path, monkeypatch):
    """A deleteLabel that errors, then succeeds with its response lost, has
    still removed our node: the transaction succeeded and leaves no lock."""
    state, q, ref, backend = _setup(tmp_path, monkeypatch)
    real_api = backend._gh_api
    calls = []
    def flaky_cleanup(method, path, *args, **kw):
        if path == 'graphql' and 'deleteLabel' in args[0]['query']:
            calls.append(path)
            if len(calls) == 1:
                return subprocess.CompletedProcess([], 1, '', 'gh: Internal Server Error (HTTP 500)')
            if len(calls) == 2:
                real_api(method, path, *args, **kw)
                return subprocess.CompletedProcess([], 1, '', 'gh: Bad Gateway (HTTP 502)')
        return real_api(method, path, *args, **kw)
    monkeypatch.setattr(backend, '_gh_api', flaky_cleanup)
    assert backend.claim_by_ref(ref, 'flaky')['claimed_by'] == 'flaky'
    assert len(calls) == 2
    assert json.loads(state.read_text())['mutex_labels'] == {}


def test_cli_records_release_wait_with_rest_quota_exhausted(tmp_path, monkeypatch, capsys, repo):
    from watchtower import cli

    state, q, ref, backend = _setup(tmp_path, monkeypatch)
    backend.claim_by_ref(ref, "worker")
    monkeypatch.delenv("WATCHTOWER_GH_ISSUE_TRANSPORT")
    monkeypatch.setenv("FAKE_LOCK_REST_PRIMARY_LIMIT", "1")
    # Both the REST issue view and the lock's REST calls now fail. The normal
    # CLI path must still persist the body and release the claim's label.
    assert cli.main([
        "await-release", ref, "--worker", "worker", "--repo", str(repo["path"]),
        "--commit", repo["merged"], "--release-branch", "origin/next",
        "--target", "ccc:dashboard", "--reason", "merged fix", "--json",
        "--summary", "Fixed", "--verified", "focused test passed",
    ]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["status"] == "awaiting_release"
    assert result["release_wait"]["commit"] == repo["merged"]
    native = json.loads(state.read_text())
    assert backend.in_progress_label not in native["issues"][0]["labels"]
    assert native["mutex_labels"] == {}
    assert gb._rest_issue_transport_enabled()


def test_graphql_acquisition_respects_a_rest_holder(tmp_path, monkeypatch):
    from watchtower import github_write_lock as lock

    state, q, ref, backend = _setup(tmp_path, monkeypatch)
    monkeypatch.setattr(lock, "WAIT_SECONDS", 0)
    with lock.hold(backend):
        original = json.loads(state.read_text())["mutex_labels"]
        monkeypatch.setenv("FAKE_LOCK_REST_PRIMARY_LIMIT", "1")
        with pytest.raises(gb.GitHubBackendError, match="write lock busy"):
            with lock.hold(backend):
                pytest.fail("GraphQL entered a REST holder's transaction")
        assert json.loads(state.read_text())["mutex_labels"] == original
    assert json.loads(state.read_text())["mutex_labels"] == {}


def test_darwin_holds_idle_sleep_assertion_for_the_whole_transaction(tmp_path, monkeypatch):
    """WT-160: a Mac must not idle-sleep while it owns the repository label.
    The assertion spans acquisition through label deletion, is tied to this
    PID, never inherits the recovery fence, and ends with the transaction."""
    state, q, ref, backend = _setup(tmp_path, monkeypatch)
    from watchtower import github_write_lock as lock
    record = tmp_path / "caffeinate.json"
    fake = tmp_path / "caffeinate"
    script = """\
import errno
import json
import os
import sys
import time
from pathlib import Path

fds = []
for name in os.listdir('/dev/fd'):
    try:
        stat = os.fstat(int(name))
    except OSError as exc:
        # The descriptor used by listdir itself has already been closed.
        if exc.errno != errno.EBADF:
            raise
    else:
        fds.append([stat.st_dev, stat.st_ino])

record = Path(sys.argv[1])
pending = record.with_suffix('.tmp')
pending.write_text(json.dumps({'argv': sys.argv[2:], 'fds': fds}))
pending.replace(record)
time.sleep(60)
"""
    fake.write_text(
        "#!/bin/sh\n"
        f"exec {shlex.join([sys.executable, '-c', script, str(record)])} \"$@\"\n"
    )
    fake.chmod(0o755)
    monkeypatch.setattr(lock, "CAFFEINATE", str(fake))
    monkeypatch.setattr(lock.sys, "platform", "darwin")
    seen = {}
    real_delete = lock._delete

    def delete(b, node_id):
        # Still asserted while the label is being removed.
        assert seen["live"].poll() is None
        real_delete(b, node_id)

    real_stay = lock._stay_awake

    @contextlib.contextmanager
    def spy():
        with real_stay() as proc:
            seen["live"] = proc
            yield proc

    monkeypatch.setattr(lock, "_stay_awake", spy)
    monkeypatch.setattr(lock, "_delete", delete)
    with backend._body_lock():
        assert lock.LABEL in json.loads(state.read_text())["mutex_labels"]
        (fence_fd,) = lock.child_options()["pass_fds"]
        fence_stat = os.fstat(fence_fd)
        deadline = time.time() + 5
        while not record.exists() and time.time() < deadline:
            time.sleep(0.02)
        assert seen["live"].poll() is None
    info = json.loads(record.read_text())
    assert info["argv"] == ["-i", "-w", str(os.getpid())]
    assert [fence_stat.st_dev, fence_stat.st_ino] not in info["fds"]
    assert seen["live"].poll() is not None
    assert json.loads(state.read_text())["mutex_labels"] == {}


def test_non_darwin_and_missing_caffeinate_never_block_the_write(tmp_path, monkeypatch):
    state, q, ref, backend = _setup(tmp_path, monkeypatch)
    from watchtower import github_write_lock as lock
    monkeypatch.setattr(lock.sys, "platform", "linux")
    with lock._stay_awake() as proc:
        assert proc is None
    monkeypatch.setattr(lock.sys, "platform", "darwin")
    monkeypatch.setattr(lock, "CAFFEINATE", str(tmp_path / "missing"))
    assert backend.claim_by_ref(ref, "no-caffeinate")["claimed_by"] == "no-caffeinate"
    assert json.loads(state.read_text())["mutex_labels"] == {}


def test_release_sweep_yields_to_queued_writer(tmp_path, monkeypatch):
    """Even a sweep already waiting must let a foreground writer through first."""
    import threading
    from concurrent.futures import ThreadPoolExecutor
    from watchtower import releases

    _, _, ref, backend = _setup(tmp_path, monkeypatch)
    path = backend._claim_lock_path()
    worker_ready = threading.Event()
    sweep_ready = threading.Event()
    original = gb._FileLock.__enter__
    order = []

    def entering(lock):
        if threading.current_thread().name.startswith("sweep"):
            sweep_ready.set()
        elif lock._path == path:
            # Pause the worker after registering intent but before flock.
            worker_ready.set()
            assert sweep_ready.wait(5)
        return original(lock)

    def write():
        with backend._body_lock():
            order.append("worker")

    def read(ident):
        order.append("sweep")
        return None

    monkeypatch.setattr(gb._FileLock, "__enter__", entering)
    monkeypatch.setattr(backend, "get", read)
    with ThreadPoolExecutor(1) as worker, ThreadPoolExecutor(1, thread_name_prefix="sweep") as pool:
        pending = worker.submit(write)
        assert worker_ready.wait(5)
        future = pool.submit(backend.update_status, ref, "closed",
                             session_id=releases.SWEEP_SESSION)
        pending.result(timeout=10)
        future.result(timeout=10)
    assert order == ["worker", "sweep"]


def _ioreg(capabilities, *, closed="No", causes_sleep="Yes"):
    return ('+-o IOPMrootDomain  <class IOPMrootDomain, id 0x100000281>\n    {\n'
            f'      "System Capabilities" = {capabilities}\n'
            f'      "AppleClamshellCausesSleep" = {causes_sleep}\n'
            f'      "AppleClamshellState" = {closed}\n    }}\n')


@pytest.fixture
def mac_power(tmp_path, monkeypatch):
    """A fake ioreg; call the fixture to change what the kernel reports."""
    from watchtower import github_write_lock as lock
    output = tmp_path / "ioreg.txt"
    fake = tmp_path / "ioreg"
    fake.write_text(f"#!/bin/sh\nexec cat {shlex.quote(str(output))}\n")
    fake.chmod(0o755)
    monkeypatch.setattr(lock, "IOREG", str(fake))
    monkeypatch.setattr(lock, "CAFFEINATE", str(tmp_path / "missing"))
    monkeypatch.setattr(lock.sys, "platform", "darwin")
    monkeypatch.setattr(lock, "_DEFERRAL_EXPIRED", False)

    def report(*args, **kwargs):
        output.write_text(_ioreg(*args, **kwargs))
    report(15)
    return report


@pytest.mark.parametrize("args, kwargs, risky", [
    ((15,), {}, False),                                    # full wake
    ((9,), {}, True),                                      # DarkWake: CPU + network
    ((25,), {}, True),                                     # DarkWake with another bit set
    ((15,), {"closed": "Yes"}, True),                      # lid just closed on battery
    ((15,), {"closed": "Yes", "causes_sleep": "No"}, False),  # clamshell desktop mode
    (("garbage",), {}, False),                             # unknown never blocks a write
])
def test_sleep_risk_reads_the_kernel_wake_type(mac_power, monkeypatch, args, kwargs, risky):
    from watchtower import github_write_lock as lock
    mac_power(*args, **kwargs)
    assert bool(lock._sleep_risk()) is risky
    monkeypatch.setattr(lock.sys, "platform", "linux")
    assert lock._sleep_risk() == ""


def test_darkwake_never_creates_the_label_and_sweeps_wait_once(tmp_path, monkeypatch, mac_power):
    """WT-179: a Mac about to be forced back to sleep must not take the lock."""
    state, q, ref, backend = _setup(tmp_path, monkeypatch)
    from watchtower import github_write_lock as lock, queue
    logged, naps, created = [], [], []
    monkeypatch.setattr(queue, "_log", lambda verb, detail, *a: logged.append(verb))
    monkeypatch.setattr(lock, "WAIT_SECONDS", 0.05)
    real_sleep = time.sleep
    monkeypatch.setattr(lock.time, "sleep", lambda s: (naps.append(s) if s == 1 else None, real_sleep(0.03)))
    real_create = lock._create
    monkeypatch.setattr(lock, "_create", lambda *a: (created.append(1), real_create(*a))[1])
    mac_power(9)
    with pytest.raises(lock.HostNotAwake, match="not fully awake.*no issue was written"):
        backend.claim_by_ref(ref, "dark")
    waited = len(naps)
    assert waited and logged == ["GH_LOCK_DEFERRED"]
    with pytest.raises(lock.HostNotAwake):
        backend.claim_by_ref(ref, "dark")
    assert len(naps) == waited and not created
    assert not backend.get(ref).get("claimed_by")
    mac_power(15)
    assert backend.claim_by_ref(ref, "awake")["claimed_by"] == "awake"
    assert lock._DEFERRAL_EXPIRED is False
    assert json.loads(state.read_text())["mutex_labels"] == {}


def test_deferred_write_continues_after_full_wake(tmp_path, monkeypatch, mac_power):
    state, q, ref, backend = _setup(tmp_path, monkeypatch)
    from watchtower import github_write_lock as lock
    mac_power(9)
    monkeypatch.setattr(lock.time, "sleep", lambda s: mac_power(15))
    assert backend.claim_by_ref(ref, "resumed")["claimed_by"] == "resumed"


def test_darkwake_during_acquisition_releases_before_writing(tmp_path, monkeypatch, mac_power):
    state, q, ref, backend = _setup(tmp_path, monkeypatch)
    from watchtower import github_write_lock as lock
    real_acquire = lock._acquire

    def acquire(*args):
        node = real_acquire(*args)
        assert lock.LABEL in json.loads(state.read_text())["mutex_labels"]
        mac_power(9)
        return node

    monkeypatch.setattr(lock, "_acquire", acquire)
    with pytest.raises(lock.HostNotAwake):
        backend.claim_by_ref(ref, "late")
    assert json.loads(state.read_text())["mutex_labels"] == {}
    assert not backend.get(ref).get("claimed_by")


def test_nested_write_finishes_its_outer_transaction_in_darkwake(tmp_path, monkeypatch, mac_power):
    state, q, ref, backend = _setup(tmp_path, monkeypatch)
    from watchtower import github_write_lock as lock
    with lock._transaction():
        mac_power(9)
        with lock.hold(backend):
            assert lock.LABEL in json.loads(state.read_text())["mutex_labels"]
    assert json.loads(state.read_text())["mutex_labels"] == {}
