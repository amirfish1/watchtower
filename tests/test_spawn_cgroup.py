"""A worker spawned by a oneshot filer must leave that filer's cgroup."""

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
