"""Fleet-wide cold-start pacing for automatic spawns (WT-126)."""
from types import SimpleNamespace

import pytest

from watchtower import spawn_pacing


@pytest.fixture
def pacing(monkeypatch):
    monkeypatch.setenv("WATCHTOWER_SPAWN_PACING", "on")
    load = [0.5]
    clock = [1000.0]
    monkeypatch.setattr(spawn_pacing, "load_per_core", lambda: load[0])
    monkeypatch.setattr(spawn_pacing, "time", SimpleNamespace(time=lambda: clock[0]))
    return SimpleNamespace(load=load, clock=clock)


def test_window_caps_cold_starts_fleet_wide(pacing):
    assert spawn_pacing.admit("A", 2) == (2, {})
    allowed, why = spawn_pacing.admit("B", 3)
    assert allowed == 1 and why["recent_starts"] == 2
    allowed, why = spawn_pacing.admit("C", 1)
    assert allowed == 0 and why["reason"].startswith("3 cold starts in the last 120s")
    pacing.clock[0] += 121
    # B and C waited, so a newcomer yields the freed slots to them.
    allowed, why = spawn_pacing.admit("A", 3)
    assert allowed == 1 and why["waiting_ahead"] == ["B", "C"]
    assert spawn_pacing.admit("B", 2) == (2, {})
    assert spawn_pacing.admit("C", 1)[0] == 0  # window full again; C keeps its place
    pacing.clock[0] += 121
    assert spawn_pacing.admit("C", 1) == (1, {})
    pacing.clock[0] += 400  # A stopped asking: its stale place lapses
    assert spawn_pacing.admit("D", 3) == (3, {})


def test_high_load_defers_with_starvation_floor_and_manual_run(pacing):
    pacing.load[0] = 2.7
    allowed, why = spawn_pacing.admit("A", 2)
    # Nothing started recently: the floor admits one even under load.
    assert allowed == 1 and "starvation floor" in why["reason"]
    allowed, why = spawn_pacing.admit("B", 1)
    assert allowed == 0 and why["reason"] == "host load 2.70/core >= 1.5"
    assert why["load_per_core"] == 2.7
    assert spawn_pacing.admit("B", 1, manual=True) == (1, {})
    pacing.clock[0] += 599
    assert spawn_pacing.admit("B", 1)[0] == 0
    pacing.clock[0] += 600
    assert spawn_pacing.admit("B", 1)[0] == 1
    pacing.load[0] = 1.49
    pacing.clock[0] += 121
    assert spawn_pacing.admit("B", 3) == (3, {})


def test_disabled_or_unknown_load_does_not_block(pacing, monkeypatch):
    pacing.load[0] = None
    assert spawn_pacing.admit("A", 3) == (3, {})
    monkeypatch.setenv("WATCHTOWER_SPAWN_PACING", "off")
    assert spawn_pacing.admit("A", 5) == (5, {})
    assert spawn_pacing.admit("A", 0) == (0, {})


def _queues(wt_env, names):
    for name in names:
        wt_env.config.set_auto_drain(name, True)
        wt_env.config.set_repo_path(name, str(wt_env.tmp))
        wt_env.config.set_grace_s(name, 0)
        wt_env.queue.enqueue(project=name, note=f"work for {name}")


def _reconcile_spawns(wt_env, monkeypatch):
    launches = []

    def spawn(queue, n=1, **kwargs):
        launches.extend([queue] * n)
        return []

    monkeypatch.setattr(wt_env.workers, "spawn_workers", spawn)
    return launches


def test_staffing_wave_is_paced_and_deferred_queues_resume(wt_env, pacing, monkeypatch):
    names = [f"W{i}" for i in range(6)]
    _queues(wt_env, names)
    launches = _reconcile_spawns(wt_env, monkeypatch)
    result = wt_env.workers.reconcile_once()
    assert len(launches) == 3
    deferred = {s["queue"] for s in result["skipped"] if s["reason"].startswith("spawn deferred")}
    assert deferred == set(names) - set(launches)
    log = wt_env.queue._resolve_activity_log_path().read_text()
    assert log.count("SPAWN_DEFERRED") == 3 and "admitted=0" in log
    pacing.clock[0] += 121
    # Deferred staffing is recomputed, not dropped: the next pass starts them.
    wt_env.workers.reconcile_once()
    assert set(deferred) <= set(launches[3:])


def test_staffing_wave_waits_while_host_is_saturated(wt_env, pacing, monkeypatch):
    names = [f"S{i}" for i in range(4)]
    _queues(wt_env, names)
    launches = _reconcile_spawns(wt_env, monkeypatch)
    pacing.load[0] = 2.7
    wt_env.workers.reconcile_once()
    assert len(launches) == 1  # starvation floor only
    pacing.clock[0] += 30
    wt_env.workers.reconcile_once()
    assert len(launches) == 1
    log = wt_env.queue._resolve_activity_log_path().read_text()
    assert "host load 2.70/core >= 1.5" in log


def test_client_request_starts_under_load_one_per_window(pacing):
    """OPS-2308: a client's request waited 21 minutes behind internal queues."""
    pacing.load[0] = 3.15
    assert spawn_pacing.admit("BYMOPS", 1)[0] == 1  # takes the floor slot
    pacing.clock[0] += 38
    assert spawn_pacing.admit("OPS", 3, unstaffed=True)[0] == 0
    # The client goes ahead of the longer-waiting internal queue.
    allowed, why = spawn_pacing.admit("LCPP", 2, unstaffed=True, client=True)
    assert allowed == 1 and "waiting client request" in why["reason"]
    assert spawn_pacing.admit("GUT", 1, unstaffed=True, client=True)[0] == 0
    pacing.clock[0] += 121
    assert spawn_pacing.admit("OPS", 3, unstaffed=True)[0] == 0
    assert spawn_pacing.admit("GUT", 1, unstaffed=True, client=True)[0] == 1


def test_reconciler_staffs_the_client_queue_while_saturated(wt_env, pacing, monkeypatch):
    _queues(wt_env, ["AINT", "BINT"])
    wt_env.config.set_auto_drain("ZCLIENT", True)
    wt_env.config.set_repo_path("ZCLIENT", str(wt_env.tmp))
    wt_env.config.set_grace_s("ZCLIENT", 0)
    blocker = wt_env.queue.enqueue(project="TRACK", note="fix first")
    wt_env.queue.enqueue(project="ZCLIENT", note="internal note")
    wt_env.queue.enqueue(project="ZCLIENT", note="client ask", client_id="c1",
                         blocked_by=[blocker["ref"]])
    launches = _reconcile_spawns(wt_env, monkeypatch)
    assert spawn_pacing.admit("OTHER", 1)[0] == 1  # the floor slot is gone
    pacing.load[0] = 3.15
    wt_env.workers.reconcile_once()
    assert launches == []  # a client request that cannot be claimed yet does not count
    wt_env.queue.close(blocker["ref"], resolution="fixed")
    wt_env.workers.reconcile_once()
    assert launches == ["ZCLIENT"]


def test_dry_run_is_not_paced(wt_env, pacing):
    _queues(wt_env, [f"D{i}" for i in range(5)])
    pacing.load[0] = 9.0
    assert len(wt_env.workers.reconcile_once(dry_run=True)["spawned"]) == 5


def test_watch_check_fails_unpaced_wave_and_passes_paced_one(tmp_path):
    from watchtower import watch_checks
    log = tmp_path / "activity.log"

    def write(lines):
        log.write_text("".join(f"2026-11-26 {t} UTC  Q  {verb} x\n" for t, verb in lines))

    since = "2026-11-26T13:00:00Z"
    write([(f"14:00:{s:02d}", "SPAWN_START") for s in range(0, 50, 8)])  # incident shape
    result = watch_checks.spawn_pacing(since, log)
    assert result["status"] == "fail" and "peak 7 in any 120s" in result["evidence"]
    write([("13:59:00", "SPAWN_START")] * 9 + [("14:00:00", "SPAWN_START")] * 3)
    assert watch_checks.spawn_pacing(since, log)["status"] == "fail"
    assert watch_checks.spawn_pacing("2026-11-26T13:59:30Z", log)["status"] == "pending"
    log.write_text(log.read_text() + "2026-11-26 14:00:05 UTC  Q  SPAWN_DEFERRED spawning 0 of 1: "
                   "3 cold starts in the last 120s (max 3)\n"
                   "2026-11-26 14:02:01 UTC  Q  SPAWN_START x\n")
    result = watch_checks.spawn_pacing("2026-11-26T13:59:30Z", log)
    assert result["status"] == "pass" and result["real_data"] is True
    assert "1 window deferrals" in result["evidence"]


def test_unstaffed_waiter_goes_ahead_of_scale_up(pacing):
    # 2026-12-18: BECKY (already 3 workers) first waited at 15:56:30, GUT
    # (0 workers) at 15:56:51; BECKY took the next window's 3 slots and GUT
    # stayed at zero. An empty queue now outranks a scale-up.
    assert spawn_pacing.admit("X", 3) == (3, {})  # fill the window
    assert spawn_pacing.admit("BECKY", 3)[0] == 0
    pacing.clock[0] += 1
    assert spawn_pacing.admit("GUT", 3, unstaffed=True)[0] == 0
    pacing.clock[0] += 121
    # Each queue ahead holds one slot, so the empty queue is sure to staff.
    allowed, why = spawn_pacing.admit("BECKY", 3)
    assert allowed == 2 and why["waiting_ahead"] == ["GUT"]
    assert spawn_pacing.admit("GUT", 3, unstaffed=True)[0] == 1


def test_unstaffed_waiters_keep_arrival_order(pacing):
    assert spawn_pacing.admit("X", 3) == (3, {})
    assert spawn_pacing.admit("A", 1, unstaffed=True)[0] == 0
    pacing.clock[0] += 1
    assert spawn_pacing.admit("B", 3, unstaffed=True)[0] == 0
    pacing.clock[0] += 121
    allowed, why = spawn_pacing.admit("B", 3, unstaffed=True)
    assert allowed == 2 and why["waiting_ahead"] == ["A"]
