"""Shared sandbox fixtures for the queue-settings and failure-mode suites.

Every fixture here is opt-in by name (``wt_env``, ``run_cli``, ``fake_bin``,
``fake_gh``) so the pre-existing per-module fixtures in this directory keep
working untouched.

The point of ``wt_env`` is that a test can exercise the *real* CLI and the
*real* reconciler without touching the developer's machine: every file
WatchTower writes (queue store, worker registry, queue config, launch-failure
ledger, GitHub connectivity state, activity log) is redirected under
``tmp_path``, the LaunchAgent/daemon side effects of ``wt drain on`` are
neutralised, and engine binaries are resolved from a fake bin directory
instead of PATH.
"""

from __future__ import annotations

import importlib
import io
import os
import shutil
import site
import stat
import sys
import tempfile
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from types import SimpleNamespace

import pytest


def pytest_configure(config):
    """Run the whole suite, and every process it starts, under an empty HOME.

    The operator's ~/.config/watchtower/before-owner-block judged test blocks
    and could stop the daily release (OPS-2531). Patching the lookup covered
    only in-process calls; a spawned `wt` resolves HOME for itself (WT-222).
    This runs before any test module imports watchtower, so paths cached at
    import time agree with what child processes see. Tests that set their own
    HOME still win.
    """
    # The few tests that read the host on purpose use this, never HOME.
    os.environ.setdefault("WT_TEST_HOST_HOME", str(Path.home()))
    # pytest may live in the user site-packages, which Python finds via HOME.
    os.environ.setdefault("PYTHONUSERBASE", site.getuserbase())
    home = tempfile.mkdtemp(prefix="wt-test-home-")
    config.add_cleanup(lambda: shutil.rmtree(home, ignore_errors=True))
    os.environ["HOME"] = home


@pytest.fixture(autouse=True)
def hermetic_persistent_storage(tmp_path, monkeypatch):
    """Keep persisted runtime data isolated, including CLI subprocesses."""
    monkeypatch.setenv("WATCHTOWER_DATA_DIR", str(tmp_path / "persistent-data"))


@pytest.fixture(autouse=True)
def hermetic_git_config(tmp_path_factory, monkeypatch):
    """A host's global hooks must not rewrite the commits tests make.

    A machine-wide ``prepare-commit-msg`` replaced the ``Agent-Machine``
    trailer the landing-recheck tests write, failing them on that host only.
    """
    # `git bisect run` and hooks export these; a test's `git init` would then
    # write into the real clone (core.bare, identity, refs).
    for name in ("GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR", "GIT_INDEX_FILE"):
        monkeypatch.delenv(name, raising=False)
    path = tmp_path_factory.mktemp("git-config") / "gitconfig"
    path.write_text("[user]\n\tname = Test\n\temail = test@example.test\n")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(path))


@pytest.fixture(autouse=True)
def isolated_watch_scheduler(monkeypatch):
    """Keep reconcile's background scheduler from outliving test storage."""
    from watchtower import watches

    schedule = watches.schedule
    monkeypatch.setattr(watches, "schedule", lambda: None)
    return schedule


@pytest.fixture(autouse=True)
def hermetic_config_paths(tmp_path, monkeypatch):
    """A host's real ~/.watchtower/queue-config.json must never be an input.

    Authoritative owner-block export refuses while an unmigrated legacy
    settings file exists, so tests passed on clean CI runners and failed on
    any machine that had used WatchTower. Point the legacy and active config
    at an empty temp location unless the test redirects them itself.
    """
    from watchtower import config

    legacy = tmp_path / "no-legacy-home" / "queue-config.json"
    monkeypatch.setattr(config, "_LEGACY_CONFIG_FILE", legacy)
    if not os.environ.get("WATCHTOWER_CONFIG_FILE"):
        monkeypatch.setattr(config, "CONFIG_FILE", legacy)


@pytest.fixture(autouse=True)
def hermetic_worker_registry(tmp_path, monkeypatch):
    """A test that saves a worker record must never replace the host's registry.

    WT-198: one did, and the live daemon lost track of every running worker.
    The env var covers module reloads and subprocesses; the attribute covers
    the already imported module.
    """
    from watchtower import workers

    path = tmp_path / "worker-registry" / "workers.json"
    monkeypatch.setenv("WATCHTOWER_WORKERS_FILE", str(path))
    monkeypatch.setattr(workers, "WORKERS_FILE", path)


@pytest.fixture(autouse=True)
def hermetic_no_autostart(monkeypatch):
    """`wt drain on` must never spawn a real watcher from a test.

    Autostart forks `wt start` and logs under the real ~/.watchtower, so a
    host without a live daemon failed these tests and risked a stray
    service. Tests of the autostart path itself delenv this explicitly.
    """
    monkeypatch.setenv("WT_NO_AUTOSTART", "1")


@pytest.fixture(autouse=True)
def hermetic_no_self_update(monkeypatch):
    """A test's daemon loop must never pull the checkout under test.

    When main moved during a run, `deploy.sync` fast-forwarded that checkout
    and re-executed over pytest itself: exit 2, no summary (WT-222). Tests of
    the update path delenv this and stub git or the re-exec.
    """
    monkeypatch.setenv("WT_NO_SELF_UPDATE", "1")


@pytest.fixture(autouse=True)
def hermetic_service_paths(tmp_path, monkeypatch):
    """No test may install or remove the host's actual supervisor unit."""
    from watchtower import cli

    monkeypatch.setattr(cli, "_SYSTEMD_UNIT", tmp_path / "watchtower.service")
    monkeypatch.setattr(cli, "_LAUNCHAGENT_PLIST", tmp_path / "watchtower.plist")


@pytest.fixture(autouse=True)
def fixture_model_catalogs(monkeypatch):
    """Model lists come from fixture catalogs, never this machine's real
    ~/.codex / CCC files (WT-13)."""
    d = Path(__file__).parent / "fixtures" / "models"
    for env, attr, name in (
        ("WATCHTOWER_CODEX_MODELS_CACHE", "CODEX_MODELS_CACHE", "codex.json"),
        ("WATCHTOWER_CLAUDE_MODELS_FILE", "CLAUDE_MODELS_FILE", "claude.json"),
        ("WATCHTOWER_DEVIN_MODELS_FILE", "DEVIN_MODELS_FILE", "devin.json"),
        ("WATCHTOWER_MODELS_FILE", "USER_MODELS_FILE", "models.json"),
    ):
        monkeypatch.setenv(env, str(d / name))
        if "watchtower.models" in sys.modules:
            monkeypatch.setattr(sys.modules["watchtower.models"], attr, d / name)


@pytest.fixture(autouse=True)
def hermetic_activity_log(tmp_path, monkeypatch):
    """WT-8: every test gets its own activity log. Fixtures that only redirect
    the config file (e.g. test_smoke) otherwise appended config._save's CONFIG
    audit lines to the real ~/.watchtower/activity.log on every suite run.
    Tests that set $WATCHTOWER_ACTIVITY_LOG themselves still win."""
    monkeypatch.setenv("WATCHTOWER_ACTIVITY_LOG", str(tmp_path / "activity.log"))


@pytest.fixture(autouse=True)
def hermetic_headroom(tmp_path, monkeypatch):
    """No test reads the live CCC quota headroom: an absent file reads as "no
    data". Live headroom lifts usage-limit cooldowns (OPS-247), so without this
    cooldown tests pass or fail with this machine's real quota."""
    monkeypatch.setenv("WATCHTOWER_HEADROOM_FILE", str(tmp_path / "no-headroom.json"))


@pytest.fixture(autouse=True)
def strict_answer_edges(monkeypatch):
    """WT-31 D2.6g: an undeclared ``pending_answer`` transition raises in
    tests (production only logs ANSWER_EDGE_UNDECLARED)."""
    monkeypatch.setenv("WATCHTOWER_STRICT_EDGES", "1")


@pytest.fixture(autouse=True)
def hermetic_session_origins(tmp_path, monkeypatch):
    """WT-27: the origin ledger and spawn-env markers never touch the real
    ~/.watchtower, and a suite run from inside a worker session does not make
    every test look like a worker descendant."""
    from watchtower import origins
    monkeypatch.setattr(origins, "ORIGINS_FILE", tmp_path / "session-origins.json")
    for key in (origins.ENV_WORKER, origins.ENV_SESSION, origins.ENV_REF,
                origins.ENV_QUEUE, origins.ENV_ROLE):
        monkeypatch.delenv(key, raising=False)


@pytest.fixture(autouse=True)
def hermetic_outbox_and_caller_identity(tmp_path, monkeypatch):
    """Keep the real outbox, the real delegate and the real caller identity
    out of every test.

    Three leaks closed here (OPS-835: live sessions spammed with
    "[watchtower] Q-1 claimed" after any pytest run under an agent harness):

    * ``messages._outbox_file()`` reads ``$WATCHTOWER_OUTBOX_FILE`` fresh per
      call, and module-local fixtures (e.g. test_workers_lifecycle's ``wt``)
      never set it -- so a notification send from any test parked in the
      developer's real ``~/.watchtower/outbox.json`` and the live daemon kept
      delivering it. Point it at tmp_path for every test; tests that set
      their own (test_messages, test_chat_cli, test_chat_policy) simply
      override this again.
    * ``cmd_add`` defaults a ticket's ``submitter`` from the ambient
      ``CLAUDE_CODE_SESSION_ID``/``CODEX_THREAD_ID`` (``_default_report_to``),
      so a claim inside a test notified whatever real session ran pytest.
      Tests that exercise that defaulting set the var themselves.
    * ``messages._delegate_base()`` auto-detects a local CCC from
      ``~/.claude/command-center/port.txt`` whenever
      ``$WATCHTOWER_DELEGATE_URL`` is unset, so the delegate adapter -- the
      last one in ``deliver()``'s chain, reached by every send to a target
      no other adapter can serve -- POSTed the developer's *live* CCC on
      ``/api/inject-input`` with ``origin=wt``. That is how the reconciler's
      release instruction, addressed to a fabricated worker session_id
      (``66666666-...``/``22222222-...`` from test_workers_lifecycle's
      release tests), reached a real machine on every ``pytest`` run and
      then parked in the outbox for the daemon to retry. Disable the
      delegate for every test; the ones that exercise it (test_messages)
      point it at their own stub server.
    """
    monkeypatch.setenv("WATCHTOWER_DELEGATE_URL", "off")
    monkeypatch.setenv("WATCHTOWER_OUTBOX_FILE", str(tmp_path / "outbox.json"))
    # Same class of leak, GraphQL-quota accounting (W4-4): `_log_quota` appends
    # on the tail of every heavy list, so without this every `gh`-faking test
    # in the suite wrote fabricated poll costs into the live fleet's
    # ~/.watchtower/gh-quota.log -- the one file an operator reads to decide
    # whether the real burn is under control.
    monkeypatch.setenv("WATCHTOWER_GH_QUOTA_LOG", str(tmp_path / "gh-quota.log"))
    # Devin session lookup (WATCHTOWER-32) reads devin's own sessions.db; a
    # devin worker in a test must never resolve against the real one.
    monkeypatch.setenv(
        "WATCHTOWER_DEVIN_SESSIONS_DB", str(tmp_path / "devin-sessions.db")
    )
    monkeypatch.delenv("CLAUDE_CODE_SESSION_ID", raising=False)
    monkeypatch.delenv("CODEX_THREAD_ID", raising=False)
    # A spawned worker running pytest exports these; `wt answer` reads them to
    # attribute an answer to an agent (WT-46), so leaving them in turned every
    # test answer into kind=worker.
    monkeypatch.delenv("WT_WORKER_ID", raising=False)
    monkeypatch.delenv("WT_WORKER", raising=False)


# The GraphQL quota probe `gh` answers here. `_list_issues` reads the real
# hourly quota in-band (`_graphql_quota_snapshot`) and, under
# `_GH_GRAPHQL_LOW_THRESHOLD`, serves cached data instead of fetching. With
# the developer's own `gh` on PATH that made ~11 cache/ETag tests depend on
# how much quota the live fleet had left this hour: they passed on a rested
# account and failed together, as "a fresh read returned the persisted
# snapshot", once the fleet had burned the window down (WATCHTOWER-27).
# A fixed healthy reading makes the guard's not-firing deterministic.
_INERT_GH = """#!/bin/sh
case "$*" in
  *rateLimit*) echo '{"data":{"rateLimit":{"limit":5000,"remaining":5000,"used":0}}}' ;;
  *) echo "inert test gh refused: $*" >&2; exit 2 ;;
esac
"""


@pytest.fixture(autouse=True)
def inert_engine_binaries(tmp_path, monkeypatch):
    """Keep a test from resolving the developer's real `codex`/`gh`.

    A test that wants a working `gh` installs its own fake later in setup, so
    its bin dir lands in front of this one on PATH.
    """
    bin_dir = tmp_path / "watchtower-test-bin"
    bin_dir.mkdir()
    codex = bin_dir / "codex"
    codex.write_text("#!/bin/sh\nexit 0\n")
    codex.chmod(0o755)
    gh = bin_dir / "gh"
    gh.write_text(_INERT_GH)
    gh.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}")
    # Spawned sessions get ~/.local/bin added to PATH. On a fleet machine that
    # holds the real `claude` and `ccc`, and a test would start real sessions.
    monkeypatch.setenv("WT_USER_BIN", str(tmp_path / "no-user-bin"))


@pytest.fixture(autouse=True)
def reset_gh_quota_cache():
    """The quota snapshot is a module global cached for 30s -- i.e. across
    test boundaries. Whatever a test taught it must not decide whether the
    next test's read is allowed to fetch."""
    import watchtower.github_backend as github_backend

    empty = {"ts": 0.0, "snapshot": None}
    github_backend._GH_GRAPHQL_QUOTA_CACHE.update(empty)
    yield
    github_backend._GH_GRAPHQL_QUOTA_CACHE.update(empty)


@pytest.fixture(autouse=True)
def daemon_memo_ttls_off(monkeypatch):
    """OPS-1126: a test that runs the daemon loop in-process turns on the
    daemon's memo TTLs (cli.DAEMON_MEMO_TTLS), which are process globals in
    modules no fixture reloads. Left on, the next test inside the window read
    the previous test's GitHub pipeline sidecar and observation paths."""
    import importlib

    from watchtower import cli

    for module, attr, _ttl in cli.DAEMON_MEMO_TTLS:
        monkeypatch.setattr(importlib.import_module(f"watchtower.{module}"), attr, 0.0)


# Every path-ish knob WatchTower reads from the environment. Redirecting all of
# them is what makes a test hermetic; missing one means a test writes into
# ~/.watchtower on a live fleet machine.
_ENV_FILES = {
    "WATCHTOWER_STORE": "queue.json",
    "WATCHTOWER_WORKERS_FILE": "workers.json",
    "WATCHTOWER_CONFIG_FILE": "queue-config.json",
    "WATCHTOWER_ACTIVITY_LOG": "activity.log",
    "WATCHTOWER_LAUNCH_FAILURES_FILE": "launch-failures.json",
    "WATCHTOWER_WORKER_SESSIONS_FILE": "worker-sessions.json",
    "WATCHTOWER_WORKER_IDS_FILE": "worker-ids.json",
    "WATCHTOWER_SESSION_ORIGINS_FILE": "session-origins.json",
    "WATCHTOWER_CODEX_THREAD_REGISTRY": "codex-threads.json",
    "WATCHTOWER_GH_CONNECTIVITY_FILE": "gh-connectivity.json",
    "WATCHTOWER_GH_LIST_CACHE_FILE": "gh-list-cache.json",
    "WATCHTOWER_GH_QUOTA_LOG": "gh-quota.log",
    "WATCHTOWER_CCC_SPAWN_DEFAULTS_FILE": "no-ccc-spawn-defaults.json",
    "WATCHTOWER_DAEMON_PID": "daemon.pid",
    "WATCHTOWER_DASHBOARD_PID": "dashboard.pid",
}
_ENV_DIRS = {
    "WATCHTOWER_DATA_DIR": "persistent-data",
    "WATCHTOWER_STOP_SIGNALS_DIR": "stop-signals",
    "CLAUDE_CONFIG_DIR": "claude-home",
    "WATCHTOWER_GH_CLAIM_LOCKS_DIR": "gh-claim-locks",
    "WATCHTOWER_SNAPSHOTS_DIR": "snapshots",
}

# Leftover state from an enclosing shell (a real fleet machine runs `wt` with
# some of these exported) would otherwise leak into a sandboxed test.
_ENV_CLEAR = (
    "WATCHTOWER_CLAUDE_BIN",
    "WATCHTOWER_CODEX_BIN",
    "WATCHTOWER_KIMI_BIN",
    "WATCHTOWER_ANTIGRAVITY_BIN",
    "WATCHTOWER_SESSION_ID",
    "WATCHTOWER_MACHINE",
    "FAKE_GH_STATE",
)


@pytest.fixture()
def wt_env(tmp_path, monkeypatch):
    """A fully isolated WatchTower install rooted at ``tmp_path``."""
    # These modules cache their paths at import time, so this fixture has to
    # reload them — and then reload them again at teardown against the restored
    # environment. Without that second reload the *next* test file (which may
    # not reload `workers` itself) inherits module globals pointing into a
    # deleted tmp_path, and fails for reasons that have nothing to do with it.
    saved_env = {
        var: os.environ.get(var)
        for var in (*_ENV_FILES, *_ENV_DIRS, *_ENV_CLEAR, "PATH")
    }

    for var, name in _ENV_FILES.items():
        monkeypatch.setenv(var, str(tmp_path / name))
    for var, name in _ENV_DIRS.items():
        monkeypatch.setenv(var, str(tmp_path / name))
    for var in _ENV_CLEAR:
        monkeypatch.delenv(var, raising=False)

    # A fake bin dir that shadows PATH: engine/`gh` lookups resolve here, so a
    # test decides for itself which tools "exist" on this machine.
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}")

    import watchtower.cli as cli
    import watchtower.codex_registry as codex_registry
    import watchtower.config as config
    import watchtower.github_backend as github_backend
    import watchtower.health as health
    import watchtower.queue as queue
    import watchtower.workers as workers

    # Order matters: config first (everything reads it), then the store, then
    # the modules that read both. reload() re-executes into the same module
    # object, so cli's module-level `from . import queue as q` stays valid.
    for mod in (config, queue, github_backend, health, workers, codex_registry):
        importlib.reload(mod)

    # Legacy-registry migration and the one-time GitHub drain migration are
    # install-time events; neither should fire inside a test.
    monkeypatch.setattr(config, "_REGISTRY_FILE", tmp_path / "no-registry.json")
    config.GH_DRAIN_MIGRATION_MARKER.parent.mkdir(parents=True, exist_ok=True)
    config.GH_DRAIN_MIGRATION_MARKER.write_text("{}\n")

    # `wt drain on` / `wt config --auto-drain on` activate a service unit and
    # background a real `wt start` when the daemon looks dead. Point both the
    # launchd plist and the systemd unit at nothing and claim the daemon is
    # alive (our own pid) so the settings path is testable without spawning
    # anything or touching the developer's real ~/.config/systemd.
    monkeypatch.setattr(cli, "_LAUNCHAGENT_PLIST", tmp_path / "no-such.plist")
    monkeypatch.setattr(cli, "_SYSTEMD_UNIT", tmp_path / "no-such.service")
    monkeypatch.setattr(cli, "DAEMON_PID_FILE", tmp_path / "daemon.pid")
    cli.DAEMON_PID_FILE.write_text(str(os.getpid()))

    yield SimpleNamespace(
        cli=cli,
        config=config,
        queue=queue,
        github_backend=github_backend,
        health=health,
        workers=workers,
        codex_registry=codex_registry,
        tmp=tmp_path,
        bin=bin_dir,
    )

    # monkeypatch's own undo runs after this finalizer, so restore the
    # environment by hand before reloading; otherwise the reload re-reads the
    # sandbox paths we are trying to forget.
    for var, value in saved_env.items():
        if value is None:
            os.environ.pop(var, None)
        else:
            os.environ[var] = value
    for mod in (config, queue, github_backend, health, workers, codex_registry):
        importlib.reload(mod)


class CliResult(SimpleNamespace):
    """Exit code plus captured streams from one ``wt`` invocation."""

    @property
    def output(self) -> str:
        return self.out + self.err


@pytest.fixture()
def run_cli(wt_env):
    """Invoke ``wt`` in-process and capture code/stdout/stderr.

    In-process (rather than a subprocess) so ``monkeypatch`` in the test still
    applies and coverage sees the real code path; ``SystemExit`` from argparse
    is translated into an exit code like a shell would see.
    """

    def _run(*argv: str) -> CliResult:
        out, err = io.StringIO(), io.StringIO()
        code = 0
        with redirect_stdout(out), redirect_stderr(err):
            try:
                code = wt_env.cli.main(list(argv)) or 0
            except SystemExit as exc:  # argparse --help / bad usage
                code = exc.code if isinstance(exc.code, int) else 1
        return CliResult(code=code, out=out.getvalue(), err=err.getvalue())

    return _run


@pytest.fixture()
def fake_bin(wt_env):
    """Install a fake executable at the front of PATH.

    ``fake_bin("codex", "exit 0")`` makes the codex engine look installed;
    omitting a name leaves that engine genuinely unavailable, which is how the
    "engine not installed" failure mode is reproduced without uninstalling
    anything.
    """

    def _install(name: str, body: str = "exit 0", *, shebang: str = "#!/bin/sh") -> Path:
        path = wt_env.bin / name
        path.write_text(f"{shebang}\n{body}\n")
        path.chmod(path.stat().st_mode | stat.S_IEXEC | stat.S_IXGRP | stat.S_IXOTH)
        return path

    return _install


# --------------------------------------------------------------------------- gh
# A scriptable fake `gh`. Unlike test_github_backend's stateful fake (which
# simulates a working GitHub), this one simulates GitHub *failing* in the
# specific ways an operator hits: gh missing, gh not logged in, repo not found,
# rate limited, hung, or answering with garbage.
_GH_SCRIPT = r"""#!/bin/sh
mode="${FAKE_GH_MODE:-ok}"
printf '%s\n' "$*" >> "${FAKE_GH_CALLS:-/dev/null}"
case "$mode" in
  unauthenticated)
    echo 'gh: To get started with GitHub CLI, please run:  gh auth login' >&2
    echo 'Alternatively, populate the GH_TOKEN environment variable with a GitHub API authentication token.' >&2
    exit 4 ;;
  no_repo)
    echo 'GraphQL: Could not resolve to a Repository with the name '"'"'ghost/missing'"'"'. (repository)' >&2
    exit 1 ;;
  rate_limited)
    echo 'API rate limit exceeded for user ID 1234. (HTTP 403)' >&2
    exit 1 ;;
  server_error)
    echo 'HTTP 503: Service Unavailable (https://api.github.com/graphql)' >&2
    exit 1 ;;
  bad_json)
    echo 'not json at all'
    exit 0 ;;
  non_list_json)
    echo '{"issues": []}'
    exit 0 ;;
  hang)
    sleep "${FAKE_GH_HANG_S:-120}"
    exit 0 ;;
  *)
    case "$1 $2" in
      "issue list") echo '[]' ;;
      "label create") ;;
      "repo view") echo '{"visibility": "private"}' ;;
      *) echo '[]' ;;
    esac
    exit 0 ;;
esac
"""


@pytest.fixture()
def fake_gh(wt_env, fake_bin):
    """Install the scriptable fake ``gh`` and return a mode setter."""
    calls = wt_env.tmp / "gh-calls.log"
    os.environ["FAKE_GH_CALLS"] = str(calls)
    path = wt_env.bin / "gh"
    path.write_text(_GH_SCRIPT)
    path.chmod(0o755)

    def _mode(mode: str, **env: str) -> None:
        os.environ["FAKE_GH_MODE"] = mode
        for key, value in env.items():
            os.environ[key] = str(value)

    _mode("ok")
    yield SimpleNamespace(
        set=_mode,
        path=path,
        calls=lambda: calls.read_text().splitlines() if calls.exists() else [],
    )
    for key in ("FAKE_GH_MODE", "FAKE_GH_CALLS", "FAKE_GH_HANG_S"):
        os.environ.pop(key, None)


@pytest.fixture()
def uninstall_gh(wt_env, monkeypatch):
    """Make ``gh`` genuinely absent from PATH (only the sandbox bin dir)."""
    monkeypatch.setenv("PATH", str(wt_env.bin))
    assert not (wt_env.bin / "gh").exists()


@pytest.fixture()
def no_engines(wt_env, monkeypatch):
    """Make every agent engine unavailable.

    PATH alone is not enough: ``_resolve_engine_bin`` also probes
    ``~/.local/bin`` and ``~/.kimi-code/bin``, which on a real fleet machine do
    contain these CLIs. The ``WATCHTOWER_*_BIN`` overrides short-circuit that
    search, so pointing them at a path that does not exist is the only way to
    simulate an engine-less host without uninstalling anything.
    """
    monkeypatch.setenv("PATH", str(wt_env.bin))
    missing = str(wt_env.tmp / "no-such-bin")
    for var in ("WATCHTOWER_CLAUDE_BIN", "WATCHTOWER_CODEX_BIN",
                "WATCHTOWER_KIMI_BIN", "WATCHTOWER_ANTIGRAVITY_BIN"):
        monkeypatch.setenv(var, missing)
    for engine in ("claude", "codex", "kimi"):
        assert not wt_env.workers.engine_available(engine)


@pytest.fixture()
def instant_daemon(monkeypatch, tmp_path):
    """Emulate a watcher that wakes the instant a stage is requested (WT-24).

    CLI transitions only ``stages.request`` (they never spawn); tests that
    assert on the resulting planner / verifier / assessor spawn use this so the
    stage pass runs right after the request. Tests of the no-local-spawn rule
    itself must NOT use it."""
    from watchtower import stages, workers
    real = stages.request
    real_repo = workers.assessment_repo

    def repo(item):      # tests rarely configure a repo; stage cwd is never the daemon's
        try:
            return real_repo(item)
        except ValueError:
            return str(tmp_path)

    repo.real = real_repo
    monkeypatch.setattr(workers, "assessment_repo", repo)

    def request(ref, why=""):
        out = real(ref, why)
        stages.reconcile_stages(only_ref=ref)
        return out

    monkeypatch.setattr(stages, "request", request)
    return stages


@pytest.fixture(autouse=True)
def no_spawn_stagger(monkeypatch):
    monkeypatch.setenv("WATCHTOWER_SPAWN_STAGGER_S", "0")


@pytest.fixture(autouse=True)
def isolated_attribution_state(tmp_path, monkeypatch):
    """Legacy transport suites exercise the rollback mode; envelope tests opt in."""
    monkeypatch.setenv("WATCHTOWER_STATE_DIR", str(tmp_path / "wt-state"))
    monkeypatch.setenv("CCC_STATE_DIR", str(tmp_path / "ccc-state"))
    monkeypatch.setenv("WT_ATTRIBUTION_EMIT", "0")
    monkeypatch.setenv("WT_UDS_RECONCILE_S", "0")


@pytest.fixture(autouse=True)
def isolated_launch_failures(tmp_path, monkeypatch):
    """No test reads or prunes the host's ~/.watchtower/launch-failures.json.

    Hand-built fixtures (test_gates' ``vcfg``, the liveness suites) redirect
    only the files they think of. Since WT-117 any other queue's usage-limit
    cooldown on the same engine login applies to every queue, so a live
    fleet's codex cooldown made those tests' stage spawns "wait" (WT-121).
    Tests that set their own path (env + reload, or setattr) still win."""
    from watchtower import workers
    path = tmp_path / "launch-failures.isolated.json"
    monkeypatch.setenv("WATCHTOWER_LAUNCH_FAILURES_FILE", str(path))
    monkeypatch.setattr(workers, "LAUNCH_FAILURES_FILE", path)


@pytest.fixture(autouse=True)
def isolated_spawn_pacing(tmp_path, monkeypatch):
    """Host load and the host's cold-start ledger never defer test spawns.

    WT-126 paces automatic spawns by real os.getloadavg(); a loaded test
    host would otherwise make every non-dry reconcile test flaky. Pacing
    tests turn it back on with WATCHTOWER_SPAWN_PACING=on."""
    monkeypatch.setenv("WATCHTOWER_SPAWN_PACING", "off")
    monkeypatch.setenv("WATCHTOWER_SPAWN_PACING_FILE", str(tmp_path / "spawn-pacing.isolated.json"))


@pytest.fixture(autouse=True)
def no_unserviced_exit_helper(monkeypatch):
    """A test launch must not leave a helper behind that ends the worker
    (WT-197): test workers often carry pytest's own pid."""
    monkeypatch.setenv("WATCHTOWER_UNSERVICED_EXIT", "off")


@pytest.fixture(autouse=True)
def no_unserviced_answer_helper(monkeypatch):
    """`wt answer` in a test must not leave a helper that wakes a session
    (WT-199)."""
    monkeypatch.setenv("WATCHTOWER_UNSERVICED_ANSWER", "off")


@pytest.fixture(autouse=True)
def isolated_engine_ancestry(monkeypatch):
    """Synthetic identity tests must not see the developer agent ancestry."""
    from watchtower import sender_envelope
    monkeypatch.setattr(sender_envelope, "_nearest_engine", lambda: "")


@pytest.fixture(autouse=True)
def gh_issue_transport_graphql(monkeypatch):
    """The fake gh in test_github_backend.py speaks `gh issue ...`, so the
    existing suite pins the legacy transport. tests/test_github_rest_transport.py
    covers the default REST transport against its own fake `gh api`."""
    monkeypatch.setenv("WATCHTOWER_GH_ISSUE_TRANSPORT", "graphql")


@pytest.fixture(autouse=True)
def hermetic_antigravity_accounts(tmp_path, monkeypatch):
    """Account bindings and CLI settings in tests never touch the host's state."""
    monkeypatch.setenv("WATCHTOWER_ANTIGRAVITY_STATE_DIR", str(tmp_path / "agy-accounts"))
    monkeypatch.setenv("WATCHTOWER_ANTIGRAVITY_HOME", str(tmp_path / "agy-home"))
