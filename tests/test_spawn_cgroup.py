"""A worker spawned by a oneshot filer must leave that filer's cgroup."""

from watchtower import workers
from watchtower.workers import cgroup_contains, migrate_pid_to_cgroup

WATCHTOWER = "/user.slice/user-1003.slice/user@1003.service/app.slice/watchtower.service"
WATCHDOG = "/user.slice/user-1003.slice/user@1003.service/app.slice/hermes-health-watchdog.service"


def test_cgroup_contains_the_unit_and_its_children_only():
    inside = f"0::{WATCHTOWER}\n"
    child = f"0::{WATCHTOWER}/worker-9\n"
    outside = f"0::{WATCHDOG}\n"
    assert cgroup_contains(inside, WATCHTOWER)
    assert cgroup_contains(child, WATCHTOWER)
    assert not cgroup_contains(outside, WATCHTOWER)
    assert not cgroup_contains(inside, "")
    assert not cgroup_contains("", WATCHTOWER)


def test_migrate_skips_a_worker_already_in_the_daemon_cgroup():
    calls = []
    result = migrate_pid_to_cgroup(
        42, f"0::{WATCHTOWER}\n", WATCHTOWER, lambda pid: calls.append(pid))
    assert result == "already"
    assert calls == []


def test_migrate_writes_a_worker_born_in_the_filer_cgroup():
    calls = []
    result = migrate_pid_to_cgroup(
        497499, f"0::{WATCHDOG}\n", WATCHTOWER, lambda pid: calls.append(pid))
    assert result == "moved"
    assert calls == [497499]


def test_migrate_reports_a_refused_write_without_raising():
    def refuse(pid):
        raise PermissionError(pid)

    result = migrate_pid_to_cgroup(7, f"0::{WATCHDOG}\n", WATCHTOWER, refuse)
    assert result == "skipped:PermissionError"


def test_migrate_skips_when_the_daemon_cgroup_is_unknown():
    assert migrate_pid_to_cgroup(7, f"0::{WATCHDOG}\n", "", lambda pid: None) == (
        "skipped:no-unit-cgroup")
    assert migrate_pid_to_cgroup(0, f"0::{WATCHDOG}\n", WATCHTOWER, lambda pid: None) == (
        "skipped:no-pid")


# ----------------------------------------------- resumed sessions (WT-203)
def _login(tmp_path, monkeypatch, signed_in=True):
    monkeypatch.setenv("HOME", str(tmp_path))
    for key in ("CLAUDE_CODE_OAUTH_TOKEN", "CLAUDE_CONFIG_DIR", "ANTHROPIC_BASE_URL"):
        monkeypatch.delenv(key, raising=False)
    if signed_in:
        (tmp_path / ".claude.json").write_text('{"oauthAccount": {"id": "x"}}')


def test_caller_api_key_is_dropped_for_a_signed_in_claude(tmp_path, monkeypatch):
    _login(tmp_path, monkeypatch)
    env = {"ANTHROPIC_API_KEY": "dummy", "PATH": "/bin"}
    assert workers.claude_login_env(env) == {"PATH": "/bin"}
    assert env["ANTHROPIC_API_KEY"] == "dummy"
    assert workers.claude_login_env(env, "devin") == env


def test_api_key_stays_when_it_is_the_setup(tmp_path, monkeypatch):
    _login(tmp_path, monkeypatch, signed_in=False)
    env = {"ANTHROPIC_API_KEY": "dummy"}
    assert workers.claude_login_env(env) == env
    _login(tmp_path, monkeypatch)
    gateway = dict(env, ANTHROPIC_BASE_URL="https://gateway.example")
    assert workers.claude_login_env(gateway) == gateway


def test_worker_and_resume_environments_drop_the_key(tmp_path, monkeypatch):
    from watchtower import cli
    _login(tmp_path, monkeypatch)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "dummy")
    assert "ANTHROPIC_API_KEY" not in workers._spawn_env("w-1", engine="claude")
    assert "ANTHROPIC_API_KEY" not in cli._resume_env("claude", "sid")
    assert "ANTHROPIC_API_KEY" in cli._resume_env("kimi", "sid")


def test_every_resume_spawn_leaves_the_callers_cgroup(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from watchtower import cli, messages
    _login(tmp_path, monkeypatch)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "dummy")
    sid = "11111111-2222-3333-4444-555555555555"
    envs, moved = [], []
    pipe = SimpleNamespace(write=lambda b: None, flush=lambda: None, close=lambda: None)

    def popen(argv, **kw):
        envs.append(kw["env"])
        return SimpleNamespace(pid=987654, stdin=pipe, poll=lambda: None)

    monkeypatch.setattr(cli.subprocess, "Popen", popen)
    monkeypatch.setattr(workers, "_protect_spawned_worker_cgroup",
                        lambda pid, name, queue: moved.append(pid))
    monkeypatch.setattr(messages.resume_verify, "verify_resume_child",
                        lambda proc: (False, None))
    monkeypatch.setattr(messages, "_find_transcript", lambda s: tmp_path / s)
    monkeypatch.setattr(messages, "_stale_claim_stop_prefix", lambda s: "")
    monkeypatch.setattr(messages, "_session_busy", lambda s: False)
    monkeypatch.setattr(messages, "_session_cwd_from_transcript", lambda s: None)
    monkeypatch.setattr(messages, "_logs_dir", lambda: tmp_path)
    monkeypatch.setattr(messages, "_resume_ledger_add", lambda *a: None)
    monkeypatch.setattr(messages, "_gemini_bin", lambda: "gemini")

    assert messages._deliver_resume({"session_id": sid, "engine": "claude"}, "hi")["ok"]
    assert cli._resume_session_headless(sid, str(tmp_path), "hi", "claude")
    assert all("ANTHROPIC_API_KEY" not in env for env in envs)
    assert messages._deliver_gemini_resume({"session_id": sid, "engine": "gemini"}, "hi")["ok"]
    assert moved == [987654] * 3
