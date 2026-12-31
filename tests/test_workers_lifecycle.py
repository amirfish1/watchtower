"""Comprehensive WatchTower worker-lifecycle tests.

Covers the FIFO-pushable-worker architecture and the reconcile/spawn decision
logic end to end, WITHOUT spawning a real ``claude``:

* Spawn decisions use ``reconcile_once(dry_run=True)`` — deterministic, no
  subprocess.
* "Live" workers are simulated by recording a worker whose pid is this test
  process (always alive) and holding a real FIFO reader fd open, so
  ``notify_workers`` can actually deliver and we read the message back.
* "Dead" workers are simulated with the pid of a process that has already
  exited, and a FIFO with no reader (so an O_WRONLY|O_NONBLOCK open gets ENXIO).

Everything runs against a fully isolated sandbox (store + workers.json +
queue-config.json + stop-signals dir all under tmp_path).
"""

from __future__ import annotations

import importlib
import json
import os
import select
import shutil
import socket
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest


@pytest.fixture()
def wt(tmp_path, monkeypatch):
    """Isolated WatchTower: fresh store, workers, config, stop-signals."""
    monkeypatch.setenv("WATCHTOWER_STORE", str(tmp_path / "queue.json"))
    monkeypatch.setenv("WATCHTOWER_WORKERS_FILE", str(tmp_path / "workers.json"))
    monkeypatch.setenv("WATCHTOWER_CONFIG_FILE", str(tmp_path / "config.json"))
    monkeypatch.setenv("WATCHTOWER_STOP_SIGNALS_DIR", str(tmp_path / "stop-signals"))
    monkeypatch.setenv(
        "WATCHTOWER_WORKER_SESSIONS_FILE", str(tmp_path / "worker-sessions.json")
    )
    monkeypatch.setenv(
        "WATCHTOWER_WORKER_IDS_FILE", str(tmp_path / "worker-ids.json")
    )
    monkeypatch.setenv(
        "WATCHTOWER_LAUNCH_FAILURES_FILE", str(tmp_path / "launch-failures.json")
    )
    monkeypatch.setenv("WATCHTOWER_ACTIVITY_LOG", str(tmp_path / "activity.log"))
    monkeypatch.setenv(
        "WATCHTOWER_CCC_SPAWN_DEFAULTS_FILE", str(tmp_path / "no-ccc-spawn-defaults.json")
    )
    monkeypatch.setenv(
        "WATCHTOWER_CODEX_THREAD_REGISTRY", str(tmp_path / "codex-thread-registry.json")
    )
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path / "claude-home"))

    import watchtower.queue as q
    import watchtower.health as health
    import watchtower.config as config
    import watchtower.workers as workers
    import watchtower.codex_registry as codex_registry
    importlib.reload(q)
    importlib.reload(config)
    importlib.reload(health)
    importlib.reload(workers)
    importlib.reload(codex_registry)
    # Keep registry-migration hermetic: point at a non-existent file.
    monkeypatch.setattr(config, "_REGISTRY_FILE", tmp_path / "no-registry.json")

    class Ns:
        pass
    ns = Ns()
    ns.q, ns.health, ns.config = q, health, config
    ns.workers = workers
    ns.codex_registry = codex_registry
    ns.tmp = tmp_path
    ns._readers = []  # open reader fds to close at teardown
    yield ns
    for fd in ns._readers:
        try:
            os.close(fd)
        except OSError:
            pass


@pytest.fixture(autouse=True)
def no_real_message_delivery(monkeypatch):
    """No test in this file may put a message on a real wire.

    The release tests hand ``release_idle_workers`` a fabricated session_id
    (``66666666-...``, ``22222222-...``) and then run the *real*
    ``_deliver_release_instruction``, whose last transport is
    ``messages.send`` -> ``deliver()`` -> the CCC delegate. Sandboxing paths
    is not enough: the delegate is a loopback HTTP POST, so every ``pytest``
    run injected "you are no longer a WatchTower worker for HEALTHY" into a
    live command centre (siblings of OPS-835). ``conftest``'s
    ``WATCHTOWER_DELEGATE_URL=off`` closes that adapter fleet-wide; this
    fixture is the belt to that braces, and keeps the next release test from
    reaching *any* future transport. Returns the recorded sends so a test can
    assert on them.
    """
    import watchtower.messages as messages

    sent = []

    def _refuse(target, text, *args, **kwargs):
        sent.append((target, text))
        return {"ok": False, "error": "delivery disabled in tests"}

    monkeypatch.setattr(messages, "send", _refuse)
    return sent


def test_reconcile_cannot_overwrite_watch_registry_after_fixture_scope(wt, monkeypatch):
    from watchtower import watches

    ambient_store = wt.tmp / "ambient.json"
    test_store = wt.tmp / "queue.json"
    ambient_registry = ambient_store.with_suffix(".watches.json")
    original = b'{"checks":{"existing":{}},"bindings":{}}'
    ambient_registry.write_bytes(original)
    monkeypatch.setenv("WATCHTOWER_STORE", str(ambient_store))
    monkeypatch.setattr(watches, "_runner", None)
    monkeypatch.setattr(watches, "inventory", lambda: ([], []))
    save = watches._save
    saving = threading.Event()
    release = threading.Event()

    def pause_before_save(data):
        saving.set()
        if release.wait(timeout=5):
            save(data)

    monkeypatch.setattr(watches, "_save", pause_before_save)
    try:
        with monkeypatch.context() as scope:
            scope.setenv("WATCHTOWER_STORE", str(test_store))
            wt.workers.reconcile_once()
            if watches._runner is not None:
                assert saving.wait(timeout=5)
    finally:
        release.set()
        if watches._runner is not None:
            watches._runner.join(timeout=5)
            assert not watches._runner.is_alive()

    assert ambient_registry.read_bytes() == original


# --------------------------------------------------------------------------- helpers
def _dead_pid():
    """A pid guaranteed not to be running (a child we just reaped)."""
    p = subprocess.Popen(["true"])
    p.wait()
    return p.pid


def test_test_environment_uses_the_inert_codex_binary():
    """A test must not resolve the developer's real Codex executable."""
    resolved = Path(shutil.which("codex") or "")

    assert resolved.parent.name == "watchtower-test-bin"


def test_find_engine_ancestor_ignores_codex_app_server(wt, monkeypatch):
    """The shared app server is not a worker continuation process."""
    monkeypatch.setattr(wt.workers.os, "getppid", lambda: 9001)
    monkeypatch.setattr(wt.workers, "_pid_alive", lambda pid: True)
    monkeypatch.setattr(
        wt.workers.subprocess,
        "run",
        lambda *args, **kwargs: SimpleNamespace(
            stdout=(
                "9000 /Users/x/.local/bin/codex -c "
                "model_context_window=1000000 app-server --listen stdio://\n"
            )
        ),
    )

    assert wt.workers._find_engine_ancestor_pid("codex") == 0


def _live_worker(wt, queue, *, with_fifo=True, ref=""):
    """Record a worker that is alive (this pid) with a real FIFO + held reader.

    Returns the worker record. The reader fd is tracked for teardown so the
    FIFO stays openable for writing during the test."""
    workers = wt.workers
    wid = f"{queue.lower()}-live-{len(wt._readers)}"
    fifo_path = ""
    log = wt.tmp / f"{wid}.log"
    log.write_text("")  # real log file so mtime (idle clock) is resolvable
    if with_fifo:
        fifo_path, rdwr_fd = workers._make_stdin_fifo(log)
        wt._readers.append(rdwr_fd)
    sid = f"00000000-0000-0000-0000-{len(wt._readers):012d}"
    transcript_dir = wt.tmp / "claude-home" / "projects" / "-test-project"
    transcript_dir.mkdir(parents=True, exist_ok=True)
    transcript = transcript_dir / f"{sid}.jsonl"
    transcript.write_text('{"type":"user"}\n')
    rec = workers.record_worker(
        os.getpid(), queue, "claude", wid, str(wt.tmp), str(log),
        fifo=fifo_path or "", session_id=sid, ref=ref,
    )
    rec["_test_activity_path"] = str(transcript)
    return rec


def _claude_registry_readable(wt):
    """WT-31: the claim_owner resolver judges a claude worker ``dead`` only
    when the Claude session registry is readable (else ``unproven``)."""
    (wt.tmp / "claude-home" / "sessions").mkdir(parents=True, exist_ok=True)


def _dead_worker(wt, queue):
    """Record a worker whose process is gone and whose FIFO has no reader."""
    workers = wt.workers
    wid = f"{queue.lower()}-dead"
    log = wt.tmp / f"{wid}.log"
    fifo_path, rdwr_fd = workers._make_stdin_fifo(log)
    os.close(rdwr_fd)  # drop the only reader -> writes will ENXIO
    return workers.record_worker(
        _dead_pid(), queue, "claude", wid, str(wt.tmp), str(log), fifo=fifo_path or "",
    )


# ===================================================================== reconcile
def test_reconcile_cold_drain_on_spawns(wt):
    wt.config.set_auto_drain("Q", True)
    wt.q.enqueue(project="Q", note="work")
    r = wt.workers.reconcile_once(dry_run=True)
    assert [s["queue"] for s in r["spawned"]] == ["Q"]


def test_reconcile_explains_remote_placement_then_staffs_ssh_tasks(wt, monkeypatch):
    monkeypatch.setenv("WATCHTOWER_PLACEMENT", "cloud")
    wt.config.set_auto_drain("Q", True)
    first = wt.q.enqueue(project="Q", note="Mac CLI task via SSH", placement="mac")
    second = wt.q.enqueue(project="Q", note="another Mac CLI task via SSH", placement="mac")
    r = wt.workers.reconcile_once(dry_run=True)
    assert not r["spawned"]
    reason = next(s["reason"] for s in r["skipped"] if s["queue"] == "Q")
    assert "2 placement mac (this machine: cloud)" in reason
    assert "unexplained" not in reason
    # A targeted placement correction permits SSH orchestration without
    # teaching the dispatcher to bypass other tickets' machine pins.
    for item in (first, second):
        wt.q.update(item["ref"], placement="any")
    assert wt.q.count_claimable(project="Q") == 2
    r = wt.workers.reconcile_once(dry_run=True)
    assert [s["queue"] for s in r["spawned"]] == ["Q"]


def test_reconcile_continues_when_one_queue_depth_lookup_fails(wt, monkeypatch):
    """A transient queue-backend failure must not stop other queues draining."""
    from watchtower.github_backend import GitHubBackendError

    wt.config.set_auto_drain("BROKEN", True)
    wt.config.set_auto_drain("HEALTHY", True)
    wt.q.enqueue(project="HEALTHY", note="work")

    real_count_claimable = wt.q.count_claimable

    def count_claimable(*, project=None, **kwargs):
        if project == "BROKEN":
            raise GitHubBackendError("GitHub backend unavailable")
        return real_count_claimable(project=project, **kwargs)

    monkeypatch.setattr(wt.q, "count_claimable", count_claimable)

    result = wt.workers.reconcile_once(dry_run=True)

    assert [s["queue"] for s in result["spawned"]] == ["HEALTHY"]
    assert any(
        skipped["queue"] == "BROKEN" and "depth lookup failed" in skipped["reason"]
        for skipped in result["skipped"]
    )


def test_reconcile_dry_run_spawn_is_labeled_in_activity(wt):
    wt.config.set_auto_drain("Q", True)
    wt.q.enqueue(project="Q", note="work")

    wt.workers.reconcile_once(dry_run=True)

    activity = (wt.tmp / "activity.log").read_text()
    spawn_line = next(
        line for line in activity.splitlines() if "  SPAWN    " in line
    )
    assert "(dry-run; no process started)" in spawn_line
    assert "— plan:" in spawn_line
    assert "(pid 0)" not in spawn_line


def test_reconcile_drain_off_skips(wt):
    wt.config.set_auto_drain("Q", False)
    wt.q.enqueue(project="Q", note="work")
    r = wt.workers.reconcile_once(dry_run=True)
    assert not r["spawned"]
    assert any(s["queue"] == "Q" and "auto_drain=off" in s["reason"] for s in r["skipped"])


def test_reconcile_drain_off_still_staffs_a_requested_run(wt):
    """auto_drain=off means "no automatic work", not "ignore the ▶ button":
    a run_requested ticket is the one thing that still gets a worker (the
    dead-end this whole eligibility change exists to fix)."""
    wt.config.set_auto_drain("Q", False)
    parked = wt.q.enqueue(project="Q", note="backlog")
    wanted = wt.q.enqueue(project="Q", note="run this one")
    wt.q.mark_runnable(wanted["ref"])

    r = wt.workers.reconcile_once(dry_run=True)

    assert [s["queue"] for s in r["spawned"]] == ["Q"]
    # Only the requested ticket counts as depth -- the parked backlog stays
    # parked, and the worker is told so.
    assert "1 requested to run" in r["spawned"][0]["spawn_reason"]
    assert wt.q.get(parked["ref"])["run_requested"] is False


def test_three_run_requests_on_a_drain_off_queue_run_one_at_a_time(wt):
    """Spec Part 3: three ▶ presses run serially, in order, respecting the
    worker budget -- not three workers at once."""
    wt.config.set_auto_drain("Q", False)
    wt.config.set_desired_workers("Q", 1)
    refs = [wt.q.enqueue(project="Q", note=f"work {i}")["ref"] for i in range(3)]
    for ref in refs:
        wt.q.mark_runnable(ref)

    first = wt.workers.reconcile_once(dry_run=True)
    assert [s["queue"] for s in first["spawned"]] == ["Q"]

    # That worker is now live: the next tick must not add a second one, however
    # many tickets are still queued to run.
    _live_worker(wt, "Q")
    assert not wt.workers.reconcile_once(dry_run=True)["spawned"]

    # And it works them oldest-first, one ticket at a time.
    assert wt.q.claim_next("w1", project="Q")["ref"] == refs[0]
    wt.q.close(refs[0], "w1", resolution={"summary": "done"})
    assert wt.q.claim_next("w1", project="Q")["ref"] == refs[1]


def test_cancelled_run_request_stops_being_staffed(wt):
    """Pressing ▶ again while still queued takes the queue back to parked."""
    wt.config.set_auto_drain("Q", False)
    item = wt.q.enqueue(project="Q", note="never mind")
    wt.q.mark_runnable(item["ref"])
    wt.q.clear_run_request(item["ref"])

    r = wt.workers.reconcile_once(dry_run=True)

    assert not r["spawned"]
    assert any(s["queue"] == "Q" and s["reason"] == "auto_drain=off" for s in r["skipped"])


# ==================================================== never-configured queue (WT-131)
def test_config_ensure_entries_is_batched_and_idempotent(wt):
    created = wt.config.ensure_entries(["A", "B", "A", "", None])
    assert created == ["A", "B"]
    assert "A" in wt.config.all_queues() and "B" in wt.config.all_queues()
    assert wt.config.ensure_entries(["A"]) == []  # already exists -> no-op


def test_enqueue_alone_does_not_register_a_brand_new_queue(wt):
    """OPS-563: `wt add` must not persist a config row for every queue name
    it is ever pointed at -- that left dead entries behind for ephemeral
    queues (e.g. a session-tracking name re-derived per invocation) that
    were never run or drain-enabled. See
    test_manual_run_spawns_worker_for_never_configured_queue below for the
    WT-131 guarantee this used to provide: registration now happens lazily,
    at ▶/`wt run` time, via mark_runnable."""
    assert "NEWQ" not in wt.config.all_queues()
    wt.q.enqueue(project="NEWQ", note="first ever ticket")
    assert "NEWQ" not in wt.config.all_queues()


def test_manual_run_spawns_worker_for_never_configured_queue(wt):
    item = wt.q.enqueue(project="NEWQ", note="first ever ticket")
    wt.q.mark_runnable(item["ref"])

    r = wt.workers.reconcile_once(dry_run=True)

    assert [s["queue"] for s in r["spawned"]] == ["NEWQ"]


def test_reconcile_backfills_config_for_queue_missing_it_by_any_other_path(wt):
    """Belt-and-suspenders for the enqueue()-side fix above: even if a
    queue's config entry is missing for some other reason (hand-edited
    config, a backend that bypasses queue.enqueue()), reconcile_once() must
    not blind itself to a queue with real open tickets and a pending run."""
    item = wt.q.enqueue(project="NEWQ2", note="first ever ticket")
    wt.q.mark_runnable(item["ref"])
    data = wt.config._load()
    data.pop("NEWQ2", None)
    wt.config._save(data)
    assert "NEWQ2" not in wt.config.all_queues()

    r = wt.workers.reconcile_once(dry_run=True)

    assert [s["queue"] for s in r["spawned"]] == ["NEWQ2"]
    assert "NEWQ2" in wt.config.all_queues()


def test_manual_run_worker_is_told_to_work_only_requested_tickets(wt, monkeypatch):
    """The file backend has no eligibility gate on claim, so the goal is what
    keeps a manual-run worker off the backlog its owner deliberately parked."""
    wt.config.set_auto_drain("Q", False)
    wt.q.enqueue(project="Q", note="backlog")
    wanted = wt.q.enqueue(project="Q", note="run this one")
    wt.q.mark_runnable(wanted["ref"])
    seen = {}

    def fake_spawn(queue, n=1, **kwargs):
        seen.update(kwargs)
        return [{"worker_id": "q-manual", "queue": queue}]

    monkeypatch.setattr(wt.workers, "spawn_workers", fake_spawn)

    wt.workers.reconcile_once(dry_run=True)

    assert "run_requested" in seen["extra_instructions"]
    assert "not auto-draining" in seen["extra_instructions"].lower()


def test_dispatch_after_enqueue_acts_on_a_requested_run_with_drain_off(wt, monkeypatch):
    """▶ must feel immediate: `wt run` dispatches instead of waiting for the
    next 30s reconciler tick."""
    wt.config.set_auto_drain("Q", False)
    item = wt.q.enqueue(project="Q", note="run me")

    parked = wt.workers.dispatch_after_enqueue("Q", item["ref"])
    assert "auto_drain off" in parked

    wt.q.mark_runnable(item["ref"])
    monkeypatch.setattr(
        wt.workers, "spawn_workers",
        lambda queue, n=1, **kwargs: [{"worker_id": "q-manual", "queue": queue}],
    )

    assert wt.workers.dispatch_after_enqueue("Q", item["ref"]) == "spawned worker q-manual"


def test_dispatch_timings_attribute_a_slow_ticket_read(wt, monkeypatch):
    wt.config.set_auto_drain("Q", True)
    item = wt.q.enqueue(project="Q", note="measure startup")
    monkeypatch.setattr(
        wt.workers, "spawn_workers",
        lambda queue, n=1, **kwargs: [{"worker_id": "q-timed", "queue": queue}],
    )
    real_list = wt.q.dispatch_snapshot

    def slow_read(*args, **kwargs):
        time.sleep(0.02)
        return real_list(*args, **kwargs)

    monkeypatch.setattr(wt.q, "dispatch_snapshot", slow_read)
    assert wt.workers.dispatch_after_enqueue("Q", item["ref"]) == "spawned worker q-timed"
    timings = [json.loads(line.split("STARTUP_TIMING", 1)[1])
               for line in (wt.tmp / "activity.log").read_text().splitlines()
               if "STARTUP_TIMING" in line]
    phases = {row["phase"]: row for row in timings}
    assert {"ticket_read", "busy_read", "notify_workers", "staffing_lock",
            "idle_release", "reconcile"} <= phases.keys()
    assert phases["ticket_read"]["elapsed_s"] >= 0.02
    assert phases["ticket_read"]["ref"] == item["ref"]
    assert all(row["outcome"] == "ok" and row["pid"] == os.getpid() for row in timings)


def test_startup_timing_preserves_failure_when_logging_fails(wt, monkeypatch):
    def broken_log(*args, **kwargs):
        raise OSError("audit unavailable")

    monkeypatch.setattr(wt.q, "_log", broken_log)
    with pytest.raises(ValueError, match="original failure"):
        with wt.workers._startup_timing("Q", "staffing_lock"):
            raise ValueError("original failure")
    with wt.workers._startup_timing("Q", "staffing_lock"):
        pass


@pytest.mark.parametrize("with_ref", [True, False])
def test_dispatch_loads_notification_snapshot_once(wt, monkeypatch, with_ref):
    """WT-99: ticket inspection and busy exclusions pay for one store read."""
    wt.config.set_auto_drain("Q", True)
    busy = _live_worker(wt, "Q")
    _live_worker(wt, "Q")
    held = wt.q.enqueue(project="Q", note="in flight")
    wt.q.claim_by_ref(held["ref"], busy["worker_id"])
    item = wt.q.enqueue(project="Q", note="fresh")
    real_list = wt.q.dispatch_snapshot
    reads = []

    def counted_list(*args, **kwargs):
        reads.append(args[0])
        return real_list(*args, **kwargs)

    monkeypatch.setattr(wt.q, "dispatch_snapshot", counted_list)
    assert wt.workers.dispatch_after_enqueue(
        "Q", item["ref"] if with_ref else "",
    ) == "nudged 1 live worker(s) — immediate pickup"
    assert reads == ["Q"]
    assert [_fifo_pending(fd) for fd in wt._readers] == [False, True]


def test_dispatch_rechecks_capacity_after_notification_snapshot(wt, monkeypatch):
    """A racing claim must stop staffing despite dispatch's open snapshot."""
    wt.config.set_auto_drain("Q", True)
    holder = _live_worker(wt, "Q")
    item = wt.q.enqueue(project="Q", note="claimed during notification")

    def racing_notify(*args, **kwargs):
        wt.q.claim_by_ref(item["ref"], holder["worker_id"])
        return 0

    monkeypatch.setattr(wt.workers, "notify_workers", racing_notify)
    monkeypatch.setattr(wt.workers, "spawn_workers",
                        lambda *a, **k: pytest.fail("spawned for stale open snapshot"))
    reason = wt.workers.dispatch_after_enqueue("Q", item["ref"])
    assert "spawned" not in reason
    assert wt.q.get(item["ref"])["claimed_by"] == holder["worker_id"]


@pytest.mark.parametrize("drain", [False, True])
def test_dispatch_names_unready_readiness_not_auto_drain(wt, monkeypatch, drain):
    """An unclaimable readiness is the real blocker whatever the drain
    setting; the DISPATCH line must say so instead of "auto_drain off"."""
    wt.config.set_auto_drain("Q", drain)
    item = wt.q.enqueue(project="Q", note="park me", readiness="needs-rationale")
    monkeypatch.setattr(wt.workers, "spawn_workers",
                        lambda *a, **k: pytest.fail("spawned for an unready ticket"))

    reason = wt.workers.dispatch_after_enqueue("Q", item["ref"])

    assert reason.startswith("not ready — readiness needs-rationale")
    assert "auto_drain" not in reason


def test_dispatch_reconciles_only_the_dispatched_queue(wt, monkeypatch):
    """WT-2: a ▶ knows which queue needs staffing, so it must not pay for a
    fleet-wide pass -- other queues' depth reads and the maintenance sweeps
    are the periodic tick's job, and running them inline delayed SPAWN_PLAN
    by ~13 s."""
    wt.config.set_auto_drain("OTHER", True)
    wt.q.enqueue(project="OTHER", note="backlog elsewhere")
    wt.config.set_auto_drain("Q", False)
    item = wt.q.mark_runnable(wt.q.enqueue(project="Q", note="run me")["ref"])

    swept = []
    for name in ("release_zombie_workers", "reap_released_workers",
                 "requeue_orphaned_tickets", "backfill_recent_session_titles"):
        monkeypatch.setattr(wt.workers, name,
                            lambda *a, _n=name, **k: swept.append(_n) or [])
    monkeypatch.setattr(
        wt.workers, "spawn_workers",
        lambda queue, n=1, **kwargs: [{"worker_id": f"{queue.lower()}-w", "queue": queue}],
    )

    assert wt.workers.dispatch_after_enqueue("Q", item["ref"]) == "spawned worker q-w"
    assert swept == []

    scoped = wt.workers.reconcile_once(dry_run=True, only_queue="Q")
    assert {s["queue"] for s in scoped["spawned"] + scoped["skipped"]} <= {"Q"}
    full = wt.workers.reconcile_once(dry_run=True)
    assert "OTHER" in {s["queue"] for s in full["spawned"]}


def test_reconcile_empty_queue_skips(wt):
    wt.config.set_auto_drain("Q", True)  # config entry exists, but no tickets
    r = wt.workers.reconcile_once(dry_run=True)
    assert not r["spawned"]
    assert any(s["queue"] == "Q" and s["reason"] == "depth=0" for s in r["skipped"])


def test_reconcile_needs_shaping_only_skips_no_spawn(wt):
    """A queue whose only open tickets need human shaping/spec has ZERO
    claimable work -- claim_next won't hand them to a default worker, so
    spawning one just churns spawn -> idle -> reap forever (the bug this
    guards against)."""
    wt.config.set_auto_drain("Q", True)
    wt.q.enqueue(project="Q", note="needs shaping", readiness="needs-shaping")
    wt.q.enqueue(project="Q", note="needs spec", readiness="needs-spec")
    r = wt.workers.reconcile_once(dry_run=True)
    assert not r["spawned"]
    assert any(
        s["queue"] == "Q" and s["reason"].startswith("0 claimable")
        for s in r["skipped"]
    )


def test_reconcile_ready_ticket_alongside_needs_spec_still_spawns(wt):
    """A queue with one ready + one needs-spec ticket has real claimable work,
    so it should still spawn -- readiness gating must not zero out the whole
    queue, only the non-claimable tickets within it."""
    wt.config.set_auto_drain("Q", True)
    wt.q.enqueue(project="Q", note="ready work", readiness="ready")
    wt.q.enqueue(project="Q", note="needs spec", readiness="needs-spec")
    r = wt.workers.reconcile_once(dry_run=True)
    assert [s["queue"] for s in r["spawned"]] == ["Q"]


def test_reconcile_live_equals_desired_skips(wt):
    wt.config.set_auto_drain("Q", True)
    wt.q.enqueue(project="Q", note="work")
    _live_worker(wt, "Q")  # one live worker == desired (1)
    r = wt.workers.reconcile_once(dry_run=True)
    assert not r["spawned"]


def test_reconcile_blocked_worker_does_not_starve_other_claimable_work(wt, monkeypatch):
    """A worker parked on a human question (``needs_input``) is alive but does
    no dispatch work until answered, which can take hours. Before WT-129 it
    still counted toward desired_workers, so one blocked ticket could occupy
    the queue's entire budget and starve every other claimable ticket
    alongside it (WT-129 blocking WT-131's dispatch).

    Since CLIENT-CHAT-21, a reachable blocked-only worker still covers the
    budget slot (no second worker spawns for it) but now via a wake nudge on
    its FIFO rather than sitting there doing nothing -- it retries
    `wt claim` itself and picks up the other ticket."""
    wt.config.set_auto_drain("Q", True)  # desired_workers defaults to 1
    blocked = wt.q.enqueue(project="Q", note="needs a human call")
    wt.q.enqueue(project="Q", note="unrelated claimable work")

    worker = _live_worker(wt, "Q")
    claimed = wt.q.claim_next(
        worker["worker_id"], project="Q", session_uuid=worker["session_id"],
    )
    assert claimed["ref"] == blocked["ref"]
    wt.q.block(blocked["ref"], question="fix or dismiss?", session_id=worker["worker_id"])
    # Legacy hold-while-blocked scenario (GitHub / plan-gate style); WT-28
    # parking has its own coverage in test_park_blocks.py.
    monkeypatch.setattr(wt.q, "migrate_legacy_blocks", lambda *a, **k: [])

    r = wt.workers.reconcile_once(dry_run=False)
    assert len([s for s in r["spawned"] if s["queue"] == "Q"]) == 0

    fd = wt._readers[-1]
    msg = json.loads(os.read(fd, 65536).decode().strip())
    assert "Q" in msg["message"]["content"][0]["text"]


def test_reconcile_wakes_fifo_less_blocked_worker_falls_back_to_spawn(wt):
    """CLIENT-CHAT-21's other half: a blocked-only worker with no live FIFO
    (e.g. a Codex worker that already exited between turns) can't be woken,
    so it must NOT be counted as covering the spawn budget -- a second
    worker still needs to spawn to pick up the other claimable ticket."""
    wt.config.set_auto_drain("Q", True)  # desired_workers defaults to 1
    blocked = wt.q.enqueue(project="Q", note="needs a human call")
    wt.q.enqueue(project="Q", note="unrelated claimable work")

    worker = _live_worker(wt, "Q", with_fifo=False)
    claimed = wt.q.claim_next(
        worker["worker_id"], project="Q", session_uuid=worker["session_id"],
    )
    assert claimed["ref"] == blocked["ref"]
    wt.q.block(blocked["ref"], question="fix or dismiss?", session_id=worker["worker_id"])

    r = wt.workers.reconcile_once(dry_run=True)
    assert len([s for s in r["spawned"] if s["queue"] == "Q"]) == 1


def test_reconcile_does_not_wake_blocked_worker_past_release_ceiling(wt):
    """A blocked-only worker idle past RELEASED_TTL_S is about to be reclaimed
    by the ordinary idle-release path anyway (see _idle_snapshot's
    blocked_only_past_ceiling) -- waking it here would race that reclaim, so
    it must fall back to spawning a fresh worker instead."""
    wt.config.set_auto_drain("Q", True)  # desired_workers defaults to 1
    blocked = wt.q.enqueue(project="Q", note="needs a human call")
    wt.q.enqueue(project="Q", note="unrelated claimable work")

    worker = _live_worker(wt, "Q")
    claimed = wt.q.claim_next(
        worker["worker_id"], project="Q", session_uuid=worker["session_id"],
    )
    assert claimed["ref"] == blocked["ref"]
    wt.q.block(blocked["ref"], question="fix or dismiss?", session_id=worker["worker_id"])
    _age_worker_log(wt, worker, wt.workers.RELEASED_TTL_S + 30)

    r = wt.workers.reconcile_once(dry_run=True)
    assert len([s for s in r["spawned"] if s["queue"] == "Q"]) == 1


def test_reconcile_does_not_spawn_replacement_for_worker_still_draining(wt):
    """A worker that blocks one ticket and immediately claims the next isn't
    idle -- it's still actively draining the queue. Before this fix, blocking
    even a single ticket zeroed the worker's `staffed` credit for as long as
    it held that ticket, so the reconciler spawned a fresh "replacement"
    worker on every subsequent tick even while the original kept working --
    each replacement then blocked its own ticket too, cascading into a pile
    of workers nobody asked for (WATCHTOWER-1: "why do I have 3 workers when
    I approved only 1?")."""
    wt.config.set_auto_drain("Q", True)  # desired_workers defaults to 1
    blocked = wt.q.enqueue(project="Q", note="needs a human call")
    active = wt.q.enqueue(project="Q", note="actively working this one")

    worker = _live_worker(wt, "Q")
    claimed = wt.q.claim_next(
        worker["worker_id"], project="Q", session_uuid=worker["session_id"],
    )
    assert claimed["ref"] == blocked["ref"]
    wt.q.block(blocked["ref"], question="fix or dismiss?", session_id=worker["worker_id"])
    claimed2 = wt.q.claim_next(
        worker["worker_id"], project="Q", session_uuid=worker["session_id"],
    )
    assert claimed2["ref"] == active["ref"]

    r = wt.workers.reconcile_once(dry_run=True)
    assert len([s for s in r["spawned"] if s["queue"] == "Q"]) == 0


def test_reconcile_desired_two_spawns_two(wt):
    wt.config.set_auto_drain("Q", True)
    wt.config.set_desired_workers("Q", 2)
    wt.q.enqueue(project="Q", note="work")
    wt.q.enqueue(project="Q", note="work")
    r = wt.workers.reconcile_once(dry_run=True)
    assert len([s for s in r["spawned"] if s["queue"] == "Q"]) == 2


def test_reconcile_caps_spawn_at_depth(wt):
    """Never spawn more workers than there are tickets. Even if desired=2 and
    there's only 1 ticket, spawn only 1 worker. (WT-98)"""
    wt.config.set_auto_drain("Q", True)
    wt.config.set_desired_workers("Q", 2)
    wt.q.enqueue(project="Q", note="work")
    r = wt.workers.reconcile_once(dry_run=True)
    # Desired is 2, but we only have 1 ticket, so spawn only 1.
    assert len([s for s in r["spawned"] if s["queue"] == "Q"]) == 1


def test_reconcile_does_not_overspawn_while_claiming(wt):
    """When 1 live worker exists and 1 ticket is open, don't spawn more workers
    while the live worker is claiming. Cap spawn at unclaimed tickets. (WT-98)"""
    wt.config.set_auto_drain("Q", True)
    wt.config.set_desired_workers("Q", 2)
    wt.q.enqueue(project="Q", note="work")
    # Simulate: 1 live worker (hasn't claimed yet), 1 open ticket, desired=2
    _live_worker(wt, "Q")
    r = wt.workers.reconcile_once(dry_run=True)
    # Even though desired=2 and actual=1, spawn 0 because 1 live can claim the 1 open.
    assert len([s for s in r["spawned"] if s["queue"] == "Q"]) == 0


def test_concurrent_reconciles_do_not_overspawn(wt, monkeypatch):
    """WT-75: the daemon tick and dispatch_after_enqueue (`wt add`) can
    reconcile the same queue concurrently. Without serialization both read the
    same live count and each spawns the full desired delta (4 spawned for
    desired=2). reconcile_once holds a cross-process file lock and
    spawn_workers registers workers before releasing it, so the racing pass
    sees them and skips — `desired` workers TOTAL across both passes."""
    import threading

    wt.config.set_auto_drain("Q", True)
    wt.config.set_desired_workers("Q", 2)
    wt.q.enqueue(project="Q", note="work")
    wt.q.enqueue(project="Q", note="work")

    real_record = wt.workers.record_worker
    spawn_calls = []

    def fake_spawn(
        queue, n=1, engine="claude", *, repo_path="", dry_run=False,
        launch_failures=None, **_kwargs,
    ):
        # Real spawn minus the subprocess: linger inside the critical section
        # (so an unserialized second pass would count live=0 meanwhile), then
        # register n live (this-pid) workers exactly like spawn_workers does.
        time.sleep(0.2)
        recs = []
        for i in range(max(1, n)):
            wid = f"{queue.lower()}-fake-{len(spawn_calls)}-{i}"
            log = wt.tmp / f"{wid}.log"
            log.write_text("")
            recs.append(
                real_record(os.getpid(), queue, engine, wid, str(wt.tmp), str(log))
            )
        spawn_calls.append((queue, n))
        return recs

    monkeypatch.setattr(wt.workers, "spawn_workers", fake_spawn)

    results = [None, None]

    def run(i):
        # Exercise the real staffing lock without unrelated fleet maintenance
        # (stage supervision, title backfills, orphan sweeps) consuming this
        # concurrency test's deadline on a busy development host.
        results[i] = wt.workers.reconcile_once(dry_run=False, only_queue="Q")

    threads = [threading.Thread(target=run, args=(i,)) for i in range(2)]
    for t in threads:
        t.start()
    # This checks serialization, not a latency budget. Loaded fleet hosts
    # need time for both passes to finish before the fixture is torn down.
    for t in threads:
        t.join(timeout=60)

    assert all(r is not None for r in results), "a reconcile pass deadlocked"
    total = sum(len(r["spawned"]) for r in results)
    assert total == 2, (results, spawn_calls)
    assert wt.workers.live_worker_count("Q") == 2
    # The losing pass must have skipped with the fully-staffed reason.
    skips = [s for r in results for s in r["skipped"] if s["queue"] == "Q"]
    assert any("staffed=2==desired=2" in s["reason"] for s in skips)


def test_dispatch_does_not_wait_for_another_queues_launch(wt, monkeypatch):
    """WT-68: preserve same-queue serialization without queuing B behind
    A's launch-failure observation. The periodic pass must re-read B's capacity
    when it reaches B, so an intervening scoped launch is never duplicated."""
    for queue in ("A", "B"):
        wt.config.set_auto_drain(queue, True)
        wt.q.enqueue(project=queue, note="waiting")
    entered, release = threading.Event(), threading.Event()
    results, errors, launches = {}, [], []

    def spawn(queue, n=1, engine="claude", **kwargs):
        if queue == "A":
            entered.set()
            assert release.wait(20), "test did not release launch observation"
        launches.append(queue)
        return [wt.workers.record_worker(
            os.getpid(), queue, engine, f"new-{queue}", str(wt.tmp),
            str(wt.tmp / f"new-{queue}.log"))]

    def run(name, **kwargs):
        try:
            results[name] = wt.workers.reconcile_once(**kwargs)
        except BaseException as exc:
            errors.append(exc)

    monkeypatch.setattr(wt.workers, "spawn_workers", spawn)
    full = threading.Thread(target=run, args=("full",), kwargs={"dry_run": True})
    scoped = threading.Thread(target=run, args=("scoped",), kwargs={"only_queue": "B"})
    full.start()
    try:
        assert entered.wait(10)
        scoped.start()
        scoped.join(5)
        assert not scoped.is_alive(), "B dispatch waited for A launch observation"
        assert not errors
        assert launches == ["B"]
    finally:
        release.set()
        full.join(30)
        if scoped.ident is not None:
            scoped.join(30)
    assert not full.is_alive() and not scoped.is_alive()
    assert not errors
    assert launches == ["B", "A"]
    assert len(results["scoped"]["spawned"]) == 1
    assert len(results["full"]["spawned"]) == 1
    assert wt.workers.live_worker_count("B") == 1


def test_staffing_lock_keeps_the_exclusive_stage_barrier(wt):
    """Separate processes see both the global recovery barrier and queue lock."""
    import hashlib
    probe = """
import fcntl, sys
with open(sys.argv[1], 'a') as f:
    try:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        sys.exit(3)
"""
    barrier = wt.tmp / "reconcile.lock"
    per_queue = wt.tmp / "reconcile-queues" / (hashlib.sha256(b"Q").hexdigest() + ".lock")
    with wt.workers._staffing_lock("Q"):
        for path in (barrier, per_queue):
            assert subprocess.run([sys.executable, "-c", probe, str(path)]).returncode == 3
    for path in (barrier, per_queue):
        assert subprocess.run([sys.executable, "-c", probe, str(path)]).returncode == 0

    entered = threading.Event()
    def staff():
        with wt.workers._staffing_lock("Q"):
            entered.set()
    with wt.q._FileLock(barrier):
        thread = threading.Thread(target=staff)
        thread.start()
        assert not entered.wait(0.1), "staffing bypassed exclusive stage/recovery lock"
    thread.join(10)
    assert entered.is_set() and not thread.is_alive()


def test_enqueue_to_claim_during_concurrent_launch_observation(wt, monkeypatch):
    """A real local child claims B while five A launches observe the unchanged
    6s failure window. No model, provider, fleet setting or real queue is used.
    With the old global staffing lock B waited >=30s before even launching."""
    wt.config.set_auto_drain("A", True)
    wt.config.set_desired_workers("A", 5)
    wt.config.set_auto_drain("B", True)
    for _ in range(5):
        wt.q.enqueue(project="A", note="concurrent launch load")
    repo = str(Path(__file__).resolve().parents[1])
    entered = threading.Event()
    children, errors = [], []
    original_observe = wt.workers._wait_for_immediate_launch_failure
    sandbox = {key: value for key, value in os.environ.items()
               if key.startswith("WATCHTOWER_")}

    def command(queue, engine, worker, *args, **kwargs):
        script = (
            # Production _spawn_env deliberately strips pytest's sandbox.
            # These harmless Python children must explicitly restore it
            # BEFORE importing q; never let them use a real queue store.
            f"import os,sys,time; os.environ.update({sandbox!r}); "
            f"sys.path.insert(0, {repo!r}); "
            "from pathlib import Path; "
            "from watchtower import queue as q; "
            f"assert q.claim_next({worker!r}, project={queue!r}); "
            f"Path({str(wt.tmp / (queue + '-claim-time'))!r}).write_text(str(time.monotonic())); "
            "time.sleep(60)"
        )
        return [sys.executable, "-c", script]

    def observe(proc, **kwargs):
        children.append(proc)
        if kwargs["queue"] == "A":
            entered.set()
        return original_observe(proc, **kwargs)

    def load():
        try:
            wt.workers.reconcile_once(only_queue="A")
        except BaseException as exc:
            errors.append(exc)

    monkeypatch.setattr(wt.workers, "build_drain_command", command)
    monkeypatch.setattr(wt.workers, "_wait_for_immediate_launch_failure", observe)
    # A one-shot engine avoids FIFO/provider machinery; the subprocess above
    # is the only executable. Keep the real production observation duration.
    for queue in ("A", "B"):
        wt.config.set_engine(queue, "kimi")
    monkeypatch.setattr(wt.workers, "_LAUNCH_FAILURE_GRACE_S", 6)
    thread = threading.Thread(target=load)
    thread.start()
    try:
        assert entered.wait(10)
        start = time.monotonic()
        ticket = wt.q.enqueue(project="B", note="latency probe")
        reason = wt.workers.dispatch_after_enqueue("B", ticket["ref"])
        elapsed = time.monotonic() - start
        claimed = wt.q.get(ticket["ref"])
        assert claimed["status"] == "in_progress", reason
        claim_elapsed = float((wt.tmp / "B-claim-time").read_text()) - start
        print(f"enqueue-to-claim: {claim_elapsed:.3f}s; dispatch return: {elapsed:.3f}s")
        assert claim_elapsed < 30, f"concurrent launch load delayed B by {claim_elapsed:.3f}s"
        assert len([p for p in children if p.poll() is None]) >= 2
        log = (wt.tmp / "activity.log").read_text()
        assert "SPAWN_START" in log
    finally:
        thread.join(45)
        # Terminate only the exact harmless children created by this test.
        for proc in children:
            if proc.poll() is None:
                proc.terminate()
        for proc in children:
            proc.wait(timeout=10)
    assert not thread.is_alive() and not errors
    assert len(children) == 6


def test_scoped_dispatch_fills_slots_during_fleet_maintenance(wt, monkeypatch):
    """Slow session supervision must not block two ready tickets behind one
    busy worker; the later periodic pass must see those launches, not duplicate them."""
    from watchtower import takeover

    wt.config.set_auto_drain("Q", True)
    wt.config.set_desired_workers("Q", 3)
    busy = _live_worker(wt, "Q")
    held = wt.q.enqueue(project="Q", note="held")
    wt.q.claim_by_ref(held["ref"], busy["worker_id"])
    for _ in range(2):
        wt.q.enqueue(project="Q", note="waiting")
    entered, release = threading.Event(), threading.Event()
    results, errors = {}, []

    def maintenance(**kwargs):
        entered.set()
        assert release.wait(20), "test did not release maintenance"
        return []

    def spawn(queue, n=1, engine="claude", **kwargs):
        return [wt.workers.record_worker(
            os.getpid(), queue, engine, f"new-{i}", str(wt.tmp),
            str(wt.tmp / f"new-{i}.log")) for i in range(n)]

    def run(name, **kwargs):
        try:
            results[name] = wt.workers.reconcile_once(**kwargs)
        except BaseException as exc:
            errors.append(exc)

    monkeypatch.setattr(takeover, "reconcile", maintenance)
    monkeypatch.setattr(wt.workers, "spawn_workers", spawn)
    # Dry-run full pass still executes takeover observation, without unrelated
    # maintenance side effects. The scoped pass performs real registry writes.
    full = threading.Thread(target=run, args=("full",), kwargs={"dry_run": True})
    scoped = threading.Thread(target=run, args=("scoped",), kwargs={"only_queue": "Q"})
    full.start()
    try:
        assert entered.wait(5)
        scoped.start()
        scoped.join(10)
        assert not scoped.is_alive(), "dispatch waited for fleet maintenance"
        assert not errors
        assert len(results["scoped"]["spawned"]) == 2
    finally:
        release.set()
        full.join(20)
        if scoped.ident:
            scoped.join(20)
    assert not full.is_alive() and not errors
    assert results["full"]["spawned"] == []
    assert wt.workers.live_worker_count("Q") == 3


def test_reconcile_launch_failure_cooldown_blocks_spawn_storm(wt, monkeypatch):
    """A Codex quota failure exits after creating a session. Reconcile must not
    create a fresh cloud session every tick while the reset/cooldown is active."""
    monkeypatch.setattr(wt.workers, "engine_available", lambda e: e in {"claude", "codex"})
    wt.config.set_auto_drain("Q", True)
    wt.config.set_engine("Q", "codex")
    wt.config.set_fallback_to_default_worker("Q", True)
    wt.q.enqueue(project="Q", note="work")
    sid = "11111111-1111-1111-1111-111111111111"
    script = (
        "print('OpenAI Codex v0.140.0')\n"
        f"print('session id: {sid}')\n"
        "print(\"ERROR: You've hit your usage limit. Visit "
        "https://chatgpt.com/codex/settings/usage to purchase more credits "
        "or try again at Jul 9th, 2099 12:09 AM.\")\n"
    )

    monkeypatch.setattr(
        wt.workers,
        "build_drain_command",
        lambda *a, **k: [sys.executable, "-c", script],
    )
    monkeypatch.setattr(wt.workers, "_LAUNCH_FAILURE_GRACE_S", 2)

    first = wt.workers.reconcile_once(dry_run=False)
    assert not first["spawned"]
    assert len(first["launch_failed"]) == 2
    assert first["launch_failed"][0]["reason"] == "engine usage limit"
    assert first["launch_failed"][0]["session_id"] == sid
    assert first["fallbacks"] == [{
        "queue": "Q", "from_engine": "codex", "to_engine": "claude",
        "reason": "engine usage limit",
    }]
    assert wt.config.engine("Q") == "codex"
    activity = (wt.tmp / "activity.log").read_text()
    correlated_failures = [
        line for line in activity.splitlines() if "  SPAWN_FAIL" in line
    ]
    assert len(correlated_failures) == 2
    assert all(
        f"reconcile_id={first['reconcile_id']}" in line
        and "cause=initial_staffing" in line
        for line in correlated_failures
    )

    ledger = json.loads((wt.tmp / "worker-sessions.json").read_text())
    assert sid in ledger["session_ids"]

    second = wt.workers.reconcile_once(dry_run=False)
    assert not second["spawned"]
    assert not second["launch_failed"]
    assert any(
        s["queue"] == "Q" and "launch cooldown" in s["reason"]
        for s in second["skipped"]
    )


def test_spawn_plan_line_is_readable_and_cooldown_skip_is_logged(wt):
    """The plan line leads with a plain-English sentence, the verb never glues
    onto the first field, and a cooldown that blocks the spawn says so in the
    activity log rather than only in reconcile's return value."""
    wt.config.set_auto_drain("Q", True)
    wt.config.set_engine("Q", "codex")
    wt.q.enqueue(project="Q", note="work")
    log = wt.tmp / "fail.log"
    log.write_text("error: unexpected argument\n")
    wt.workers._record_launch_failure(
        queue="Q", engine="codex", worker_id="q-old", pid=1, log_path=log,
        reason="engine exited immediately (exit 2)",
    )

    result = wt.workers.reconcile_once(dry_run=False)

    assert result["spawned"] == []
    plan = _activity_lines(wt, "SPAWN_PLAN")[0]
    assert "SPAWN_PLAN wants to spawn 1 worker (initial staffing); 0/1 workers running, 1 of 1 open tickets claimable | reconcile_id=" in plan
    skip = _activity_lines(wt, "SPAWN_SKIP")[0]
    assert "codex is cooling down until" in skip
    assert "engine exited immediately (exit 2)" in skip
    assert "fallback to the default worker is off for this queue" in skip
    assert "requested=1" in skip


def test_reconcile_usage_limit_falls_back_to_default_engine(wt, monkeypatch):
    """A quota-exhausted engine is substituted for this launch only: the
    queue's stored engine/model are the user's and are never rewritten
    (WATCHTOWER-30)."""
    wt.config.set_auto_drain("Q", True)
    wt.config.set_engine("Q", "kimi")
    wt.config.set_model("Q", "kimi-code/k3")
    wt.config.set_fallback_to_default_worker("Q", True)
    wt.q.enqueue(project="Q", note="work")
    calls = []

    def fake_spawn(
        queue, n=1, engine="claude", *, repo_path="", dry_run=False,
        launch_failures=None, model="", inherit_queue_model=True, **_kwargs,
    ):
        calls.append((engine, model, inherit_queue_model))
        if engine == "kimi":
            launch_failures.append({"reason": "engine usage limit"})
            return []
        return [{"worker_id": "fallback-worker", "queue": queue, "engine": engine}]

    monkeypatch.setattr(wt.workers, "spawn_workers", fake_spawn)
    monkeypatch.setattr(wt.config, "fallback_engine", lambda failed, **kw: "codex")
    monkeypatch.setattr(wt.config, "fallback_model", lambda engine: "gpt-5.6-terra")

    result = wt.workers.reconcile_once(dry_run=False)

    assert calls == [("kimi", "", True), ("codex", "gpt-5.6-terra", False)]
    assert wt.config.engine("Q") == "kimi"
    assert wt.config.model("Q") == "kimi-code/k3"
    assert result["fallbacks"] == [{
        "queue": "Q", "from_engine": "kimi", "to_engine": "codex",
        "reason": "engine usage limit",
    }]


def test_reconcile_usage_limit_without_opt_in_does_not_substitute(
    wt, monkeypatch
):
    wt.config.set_auto_drain("Q", True)
    wt.config.set_engine("Q", "kimi")
    wt.q.enqueue(project="Q", note="work")
    calls = []

    def fake_spawn(queue, n=1, engine="claude", launch_failures=None, **_kw):
        calls.append(engine)
        launch_failures.append({"reason": "engine usage limit"})
        return []

    monkeypatch.setattr(wt.workers, "spawn_workers", fake_spawn)
    monkeypatch.setattr(wt.config, "fallback_engine", lambda failed, **kw: "codex")

    result = wt.workers.reconcile_once(dry_run=False)

    assert calls == ["kimi"]
    assert result["fallbacks"] == []
    assert wt.config.engine("Q") == "kimi"


_KIMI_QUOTA_LOG = (
    '{"role":"meta","type":"turn.step.retrying","failed_attempt":1,'
    '"error_name":"APIConnectionError","error_message":"Connection error."}\n'
    "error: failed to run prompt: provider.api_error: 403 You've reached your "
    "usage limit for this billing cycle.\n"
)


def _dead_launch_worker(wt, **overrides):
    """Register a worker record whose pid is guaranteed dead."""
    log = wt.tmp / f"{overrides.get('worker_id', 'w')}.log"
    log.write_text(overrides.pop("log_text", _KIMI_QUOTA_LOG))
    rec = {
        "worker_id": "q-dead1234", "pid": 2 ** 31 - 1, "queue": "Q",
        "engine": "kimi", "repo_path": str(wt.tmp), "log": str(log),
        "started_at": "2099-01-01T00:00:00Z", "model": "kimi-code/k3",
    }
    rec.update(overrides)
    rec["log"] = str(log)
    (wt.tmp / "workers.json").write_text(json.dumps({"workers": [rec]}))
    return rec


def test_prune_postmortem_records_late_quota_failure(wt):
    """kimi backs off an APIConnectionError for ~2min before printing its 403,
    so the death lands well outside _LAUNCH_FAILURE_GRACE_S and used to go
    unrecorded -- leaving no cooldown and respawning into the same wall."""
    _dead_launch_worker(wt, worker_id="q-late")

    wt.workers.list_workers(prune=True)

    cooldown = wt.workers.active_launch_failure_cooldown("Q", "kimi")
    assert cooldown and cooldown["reason"] == "engine usage limit"
    assert cooldown["worker_id"] == "q-late"


def test_prune_postmortem_records_codex_socket_timeout(wt):
    log = json.dumps({"type": "error", "error":
        "app-server did not open /tmp/wt.sock within 60s"}) + "\n"
    _dead_launch_worker(wt, worker_id="q-socket", engine="codex", log_text=log)

    wt.workers.list_workers(prune=True)

    cooldown = wt.workers.active_launch_failure_cooldown("Q", "codex")
    assert cooldown and cooldown["reason"] == "engine app-server socket timeout"
    assert cooldown["worker_id"] == "q-socket"
    assert cooldown["consecutive"] == 1
    assert "LAUNCH_FAIL" in (wt.tmp / "activity.log").read_text()


def test_socket_timeout_text_and_warnings_are_not_terminal_failures(wt):
    log = wt.tmp / "warning.log"
    for text in (
        "app-server did not open /tmp/wt.sock within 60s",
        json.dumps({"type": "warning", "error":
                    "app-server did not open /tmp/wt.sock within 60s"}),
        json.dumps({"type": "error", "error":
                    "ticket mentions: app-server did not open /tmp/wt.sock within 60s"}),
    ):
        log.write_text(text)
        assert wt.workers._classify_launch_failure_log(log) is None


def test_socket_timeout_after_established_session_is_not_launch_failure(wt):
    _dead_launch_worker(wt, worker_id="q-ran", engine="codex",
        session_id="11111111-1111-1111-1111-111111111111",
        log_text=json.dumps({"type": "error", "error":
            "app-server did not open /tmp/wt.sock within 60s"}))
    wt.workers.list_workers(prune=True)
    assert wt.workers.active_launch_failure_cooldown("Q", "codex") is None


def test_prune_postmortem_skips_workers_that_actually_ran(wt):
    """A worker with an engine session established did real work; a "usage
    limit" string in its log is ticket text, not a launch failure."""
    _dead_launch_worker(
        wt,
        worker_id="q-ran",
        session_id="11111111-1111-1111-1111-111111111111",
        log_text="ticket: users hit a usage limit on the pricing page\n",
    )

    wt.workers.list_workers(prune=True)

    assert wt.workers.active_launch_failure_cooldown("Q", "kimi") is None


def test_prune_postmortem_skips_long_lived_and_chatty_workers(wt, monkeypatch):
    """Age and log-size ceilings keep the classifier off logs of workers that ran."""
    _dead_launch_worker(wt, worker_id="q-old", started_at="2020-01-01T00:00:00Z")
    wt.workers.list_workers(prune=True)
    assert wt.workers.active_launch_failure_cooldown("Q", "kimi") is None

    monkeypatch.setattr(wt.workers, "_LAUNCH_POSTMORTEM_MAX_LOG_BYTES", 16)
    _dead_launch_worker(wt, worker_id="q-chatty")
    wt.workers.list_workers(prune=True)
    assert wt.workers.active_launch_failure_cooldown("Q", "kimi") is None


def test_prune_postmortem_is_not_run_when_not_pruning(wt):
    """prune=False leaves the record in place, so the post-mortem must wait --
    otherwise every reconciler tick would re-log the same LAUNCH_FAIL."""
    _dead_launch_worker(wt, worker_id="q-keep")

    wt.workers.list_workers(prune=False)

    assert wt.workers.active_launch_failure_cooldown("Q", "kimi") is None


# WT-117: the Codex app-server opens its thread before the first model call
# meets the account's usage limit (~18s after spawn, past the launch grace).
_CODEX_QUOTA_LOG = "\n".join(json.dumps(e) for e in (
    {"type": "thread.started", "thread_id": "01a212c9-114c-7bb1-a0df-122bf9fc2947"},
    {"method": "error", "params": {"error": {
        "message": "You\u2019ve hit your usage limit. Visit "
                   "https://chatgpt.com/settings/usage to purchase more credits "
                   "or try again at Nov 26th, 2099 5:05 AM.",
        "codexErrorInfo": "usageLimitExceeded"}, "willRetry": False}},
)) + "\n"


@pytest.fixture
def codex_account(wt, monkeypatch):
    monkeypatch.setenv("CODEX_HOME", str(wt.tmp / "codex-home"))
    (wt.tmp / "codex-home").mkdir()
    monkeypatch.setenv("WATCHTOWER_HEADROOM_FILE", str(wt.tmp / "no-headroom.json"))
    return wt


def test_prune_postmortem_records_codex_quota_death_after_its_thread_opened(codex_account):
    wt = codex_account
    _dead_launch_worker(wt, worker_id="q-codex", engine="codex",
                        session_id="01a212c9-114c-7bb1-a0df-122bf9fc2947",
                        log_text=_CODEX_QUOTA_LOG)

    wt.workers.list_workers(prune=True)

    cooldown = wt.workers.active_launch_failure_cooldown("Q", "codex")
    assert cooldown and cooldown["reason"] == "engine usage limit"
    assert cooldown["worker_id"] == "q-codex"
    assert cooldown["cooldown_until_human"] == "2099-11-26T05:05:00Z"


def test_usage_limit_cooldown_covers_every_queue_on_the_same_login(codex_account):
    """One exhausted account must not be rediscovered by a doomed launch per queue."""
    wt = codex_account
    log = wt.tmp / "limit.log"
    log.write_text(_CODEX_QUOTA_LOG)
    wt.workers._record_launch_failure(
        queue="OPS", engine="codex", worker_id="ops-1", pid=0, log_path=log,
        reason="engine usage limit", retry_at=time.time() + 3600)

    shared = wt.workers.active_launch_failure_cooldown("WT", "codex")
    assert shared and shared["reason"] == "engine usage limit"
    assert shared["shared_from"] == "OPS"
    # Other engines, and transient failures, stay per queue.
    assert wt.workers.active_launch_failure_cooldown("WT", "claude") is None
    wt.workers._record_launch_failure(
        queue="CCC", engine="kimi", worker_id="ccc-1", pid=0, log_path=log,
        reason="engine api unavailable")
    assert wt.workers.active_launch_failure_cooldown("WT", "kimi") is None
    # Nothing is written for the borrowing queue.
    data = json.loads((wt.tmp / "launch-failures.json").read_text())
    assert "WT:codex" not in data


def test_grok_balance_cooldown_covers_every_queue(codex_account, monkeypatch):
    """OPS-1719: one empty Grok balance, not a launch and an alert per queue."""
    wt = codex_account
    monkeypatch.setenv("GROK_HOME", str(wt.tmp / "grok-home"))
    log = wt.tmp / "balance.log"
    log.write_text("402")
    wt.workers._record_launch_failure(
        queue="OPS", engine="grok", worker_id="ops-1", pid=0, log_path=log,
        reason=wt.workers._GROK_BALANCE_REASON)

    shared = wt.workers.active_launch_failure_cooldown("CCC", "grok")
    assert shared and shared["shared_from"] == "OPS"


def test_usage_limit_cooldown_is_not_shared_with_another_codex_login(codex_account, monkeypatch):
    wt = codex_account
    log = wt.tmp / "limit.log"
    log.write_text(_CODEX_QUOTA_LOG)
    wt.workers._record_launch_failure(
        queue="OPS", engine="codex", worker_id="ops-1", pid=0, log_path=log,
        reason="engine usage limit", retry_at=time.time() + 3600)
    (wt.tmp / "second-account").mkdir()
    monkeypatch.setenv("CODEX_HOME", str(wt.tmp / "second-account"))

    assert wt.workers.active_launch_failure_cooldown("WT", "codex") is None
    assert wt.workers.active_launch_failure_cooldown("OPS", "codex") is not None


def test_session_bearing_postmortem_ignores_quota_phrases_outside_engine_errors(codex_account):
    wt = codex_account
    _dead_launch_worker(wt, worker_id="q-ran", engine="codex",
                        session_id="01a212c9-114c-7bb1-a0df-122bf9fc2947",
                        log_text="ticket: customers hit a usage limit\n"
                        + json.dumps({"type": "item.completed", "text": "usage limit"}) + "\n")
    wt.workers.list_workers(prune=True)
    assert wt.workers.active_launch_failure_cooldown("Q", "codex") is None


def _fail(wt, **kw):
    log = wt.tmp / "fail.log"
    log.write_text(kw.pop("log_text", "usage limit reached\n"))
    return wt.workers._record_launch_failure(
        queue="Q", engine="kimi", worker_id="q-w", pid=1,
        log_path=log, reason="engine usage limit", **kw,
    )


def test_repeat_launch_failures_escalate_the_cooldown(wt):
    """kimi's billing-cycle 403 carries no reset timestamp, so the cooldown falls
    back to a flat 5 minutes -- a queue still on that engine would respawn into
    the same wall every 5 minutes for the rest of the cycle. Consecutive
    failures must back off instead."""
    base = wt.workers._LAUNCH_FAILURE_DEFAULT_COOLDOWN_S
    spans = []
    for _ in range(4):
        rec = _fail(wt)
        spans.append(rec["cooldown_until"] - time.time())
        # Expire the cooldown the way the passage of time would, leaving the
        # record in place so the streak survives.
        data = json.loads((wt.tmp / "launch-failures.json").read_text())
        data["Q:kimi"]["cooldown_until"] = time.time() - 1
        (wt.tmp / "launch-failures.json").write_text(json.dumps(data))
        assert wt.workers.active_launch_failure_cooldown("Q", "kimi") is None

    assert [round(s / base) for s in spans] == [1, 2, 4, 8]
    assert json.loads(
        (wt.tmp / "launch-failures.json").read_text()
    )["Q:kimi"]["consecutive"] == 4


def test_launch_failure_cooldown_is_capped(wt, monkeypatch):
    monkeypatch.setattr(wt.workers, "_LAUNCH_FAILURE_MAX_COOLDOWN_S", 900)
    for _ in range(10):
        rec = _fail(wt)
        data = json.loads((wt.tmp / "launch-failures.json").read_text())
        data["Q:kimi"]["cooldown_until"] = time.time() - 1
        (wt.tmp / "launch-failures.json").write_text(json.dumps(data))
        wt.workers.active_launch_failure_cooldown("Q", "kimi")
    assert rec["cooldown_until"] - time.time() <= 900


def test_provider_retry_at_wins_over_backoff(wt):
    """When the engine says when it will serve again, trust it over our guess."""
    _fail(wt)
    retry_at = time.time() + 30
    rec = _fail(wt, retry_at=retry_at)
    assert rec["consecutive"] == 2
    assert abs(rec["cooldown_until"] - retry_at) < 1


def test_stale_failure_record_does_not_inherit_a_streak(wt):
    """A queue that failed hard yesterday starts today at the default cooldown."""
    _fail(wt)
    _fail(wt)
    data = json.loads((wt.tmp / "launch-failures.json").read_text())
    data["Q:kimi"]["failed_at"] = time.time() - (
        wt.workers._LAUNCH_FAILURE_STREAK_WINDOW_S + 60
    )
    data["Q:kimi"]["cooldown_until"] = time.time() - 1
    (wt.tmp / "launch-failures.json").write_text(json.dumps(data))

    # Expired and outside the streak window -> dropped entirely.
    assert wt.workers.active_launch_failure_cooldown("Q", "kimi") is None
    assert "Q:kimi" not in json.loads(
        (wt.tmp / "launch-failures.json").read_text()
    )
    assert _fail(wt)["consecutive"] == 1


def test_sweep_drops_stale_records_for_engines_no_queue_asks_about(wt):
    """WATCHTOWER-8: a queue moved off Codex never re-checks its codex record,
    so the reconciler sweep must drop it once cooldown and streak window end,
    while keeping records that are still cooling or still inside the window."""
    now = time.time()
    old = now - (wt.workers._LAUNCH_FAILURE_STREAK_WINDOW_S + 60)
    data = {
        "OPS:codex": {"queue": "OPS", "engine": "codex", "consecutive": 17,
                      "failed_at": old, "cooldown_until": old + 3600},
        "WT:codex": {"queue": "WT", "engine": "codex", "consecutive": 2,
                     "failed_at": now - 600, "cooldown_until": now - 1},
        "BECKY:codex": {"queue": "BECKY", "engine": "codex", "consecutive": 5,
                        "failed_at": old, "cooldown_until": now + 3600},
    }
    (wt.tmp / "launch-failures.json").write_text(json.dumps(data))

    assert wt.workers.prune_stale_launch_failures(now=now) == ["OPS:codex"]
    left = json.loads((wt.tmp / "launch-failures.json").read_text())
    assert set(left) == {"WT:codex", "BECKY:codex"}
    assert wt.workers.prune_stale_launch_failures(now=now) == []


def test_reconcile_tick_sweeps_stale_launch_failures(wt):
    old = time.time() - (wt.workers._LAUNCH_FAILURE_STREAK_WINDOW_S + 60)
    (wt.tmp / "launch-failures.json").write_text(json.dumps({
        "OPS:codex": {"queue": "OPS", "engine": "codex", "consecutive": 17,
                      "failed_at": old, "cooldown_until": old + 3600},
    }))
    result = wt.workers.reconcile_once()
    assert result["launch_failures_pruned"] == ["OPS:codex"]
    assert json.loads((wt.tmp / "launch-failures.json").read_text()) == {}


def test_established_session_clears_the_failure_streak(wt):
    """A worker that reaches a session proves the engine works again."""
    _fail(wt)
    _fail(wt)
    log = wt.tmp / "good.log"
    sid = "22222222-2222-2222-2222-222222222222"
    log.write_text(f'{{"type":"system","subtype":"init","session_id":"{sid}"}}\n')
    (wt.tmp / "workers.json").write_text(json.dumps({"workers": [{
        "worker_id": "q-good", "pid": os.getpid(), "queue": "Q",
        "engine": "kimi", "repo_path": str(wt.tmp), "log": str(log),
        "started_at": "2099-01-01T00:00:00Z",
    }]}))

    wt.workers.list_workers(prune=True)

    assert "Q:kimi" not in json.loads(
        (wt.tmp / "launch-failures.json").read_text()
    )
    assert _fail(wt)["consecutive"] == 1


def test_spawn_workers_missing_binary_records_launch_failure(wt, monkeypatch):
    """A missing engine binary should not bubble out of Popen and kill the
    daemon; it becomes a launch failure with cooldown."""
    missing = str(wt.tmp / "missing-codex")
    monkeypatch.setattr(
        wt.workers,
        "build_drain_command",
        lambda *a, **k: [missing],
    )

    failures = []
    spawned = wt.workers.spawn_workers(
        "Q", engine="codex", repo_path=str(wt.tmp), launch_failures=failures
    )

    assert spawned == []
    assert len(failures) == 1
    assert "engine executable unavailable" in failures[0]["reason"]
    cooldown = wt.workers.active_launch_failure_cooldown("Q", "codex")
    assert cooldown and cooldown["worker_id"] == failures[0]["worker_id"]


def test_spawn_workers_strips_pytest_sandbox_env_vars(wt, monkeypatch):
    """Workers spawned from inside a pytest run must not inherit WATCHTOWER_*
    test-isolation variables that point at temporary fixtures (OPS-544)."""
    monkeypatch.setenv("WATCHTOWER_STORE", "/tmp/pytest-sandbox/queue.json")
    monkeypatch.setenv("WATCHTOWER_CONFIG_FILE", "/tmp/pytest-sandbox/config.json")
    monkeypatch.setenv("WATCHTOWER_CODEX_BIN", "/tmp/pytest-sandbox/fake-codex")
    captured_envs = []

    class FakeProc:
        pid = 999999

        def wait(self, timeout=None):
            return 0

    def fake_popen(argv, **kwargs):
        captured_envs.append((argv, kwargs.get("env")))
        return FakeProc()

    monkeypatch.setattr(wt.workers.subprocess, "Popen", fake_popen)
    monkeypatch.setattr(wt.workers, "write_to_worker_fifo", lambda *a, **k: True)

    wt.workers.spawn_workers("Q", engine="codex", repo_path=str(wt.tmp))

    # The first Popen is the worker spawn; later calls may be PID liveness probes.
    worker_env = captured_envs[0][1]
    assert worker_env is not None
    assert "WATCHTOWER_STORE" not in worker_env
    assert "WATCHTOWER_CONFIG_FILE" not in worker_env
    assert "WATCHTOWER_CODEX_BIN" not in worker_env
    # Non-WATCHTOWER variables like PATH are preserved.
    assert "PATH" in worker_env
    # The commit marker (VM-NEXT-8) is still set even when sandbox vars are stripped.
    assert worker_env["WT_WORKER_COMMIT"] == "1"


def test_spawn_workers_inherits_env_outside_pytest(wt, monkeypatch):
    """Outside pytest, workers inherit the parent's environment, plus the
    WT_WORKER_COMMIT=1 marker (VM-NEXT-8) a VM-side pre-commit hook uses to
    tell a WatchTower worker's commit apart from a human's over SSH."""
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.setenv("WATCHTOWER_STORE", "/custom/queue.json")
    captured_envs = []

    class FakeProc:
        pid = 999999

        def wait(self, timeout=None):
            return 0

    def fake_popen(argv, **kwargs):
        captured_envs.append((argv, kwargs.get("env")))
        return FakeProc()

    monkeypatch.setattr(wt.workers.subprocess, "Popen", fake_popen)
    monkeypatch.setattr(wt.workers, "write_to_worker_fifo", lambda *a, **k: True)

    wt.workers.spawn_workers("Q", engine="codex", repo_path=str(wt.tmp))

    # The first Popen is the worker spawn; later calls may be PID liveness probes.
    worker_env = captured_envs[0][1]
    assert worker_env is not None
    assert worker_env["WT_WORKER_COMMIT"] == "1"
    assert worker_env["GIT_AUTHOR_NAME"] == "Amir Fish (watchtower)"
    assert worker_env["GIT_COMMITTER_NAME"] == "Amir Fish (watchtower)"
    assert worker_env["AGENT_MACHINE"] == "watchtower"
    assert worker_env["WATCHTOWER_STORE"] == "/custom/queue.json"


def test_spawn_env_never_carries_the_spawners_session_identity(wt, monkeypatch):
    """`wt` run inside a Claude/Codex session can spawn workers. The child must
    not inherit that session's id: devin sets neither variable, so it claimed
    tickets under the spawner's session and `wt answer` went to the wrong
    session (CCC-1153)."""
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.setenv("CLAUDE_CODE_SESSION_ID", "spawner-claude-session")
    monkeypatch.setenv("CODEX_THREAD_ID", "spawner-codex-thread")
    monkeypatch.setenv("WATCHTOWER_STORE", "/custom/queue.json")

    env = wt.workers._spawn_env()

    assert "CLAUDE_CODE_SESSION_ID" not in env
    assert "CODEX_THREAD_ID" not in env
    # Everything else still inherits.
    assert env["WATCHTOWER_STORE"] == "/custom/queue.json"
    assert env["WT_WORKER_COMMIT"] == "1"


def test_engine_available_uses_codex_env_override(wt, monkeypatch):
    script = wt.tmp / "fake-codex"
    script.write_text("#!/bin/sh\nexit 0\n")
    script.chmod(0o755)
    monkeypatch.setenv("WATCHTOWER_CODEX_BIN", str(script))
    monkeypatch.setenv("PATH", "/usr/bin:/bin")

    assert wt.workers.engine_available("codex") is True


def test_reconcile_excess_workers_not_stopped(wt):
    """New contract: the reconciler no longer STOPs surplus workers — that call
    is made at claim time (live>desired) with REAP as the safety net. It only
    records the surplus as a skip reason and spawns nothing."""
    wt.config.set_auto_drain("Q", True)  # desired defaults to 1
    wt.q.enqueue(project="Q", note="work")
    _live_worker(wt, "Q")
    _live_worker(wt, "Q")  # two live, one too many
    r = wt.workers.reconcile_once(dry_run=True)
    assert not [s for s in r["stopped"] if s["queue"] == "Q"]  # no STOP pushed
    assert not r["spawned"]
    assert any(s["queue"] == "Q" and "surplus" in s["reason"] for s in r["skipped"])


def test_reconcile_empty_queue_does_not_wind_down_idle_worker(wt):
    """New contract: a drained (0 open) queue no longer STOPs its idle worker —
    it stays warm for the next ticket; REAP kills it if it stays cold."""
    wt.config.set_auto_drain("Q", True)  # drain on, but queue empty
    _live_worker(wt, "Q")
    r = wt.workers.reconcile_once(dry_run=True)
    assert not [s for s in r["stopped"] if s["queue"] == "Q"]


def test_reconcile_nudges_live_worker_on_orphan_requeue(wt):
    """WT-50: a ticket orphaned by its dead claimer and reopened by the sweep
    must nudge any OTHER already-live worker on that queue right away.

    Without this, pickup only happens if the spawn pass separately decides
    actual<desired (it won't when a same-queue worker is already live and
    just busy elsewhere) or whenever that worker's own next unrelated poll
    happens to occur — leaving a visibly "open" ticket unworked in between."""
    wt.config.set_auto_drain("Q", True)
    wt.config.set_desired_workers("Q", 1)
    item = wt.q.enqueue(project="Q", note="work")
    ref = item["ref"]
    dead = _dead_worker(wt, "Q")  # registered worker whose pid has since exited
    # Simulate the "worker was alive, claimed, then died" scenario by writing
    # the in_progress state directly (claim_next now rejects dead workers loudly).
    data = wt.q._load_unlocked()
    for it in data["items"]:
        if it["ref"] == ref:
            it["status"] = "in_progress"
            it["claimed_by"] = dead["worker_id"]
            it["claimed_at"] = "2000-01-01T00:00:00Z"  # past the orphan grace window
    wt.q._save_unlocked(data)

    rec = _live_worker(wt, "Q")
    _age_worker_log(wt, rec, wt.workers.WARM_TTL_S - 30)  # warm: nudge, don't reap

    r = wt.workers.reconcile_once(dry_run=False)
    assert ref in [x["ref"] for x in r["requeued"]]

    fd = wt._readers[-1]
    data = os.read(fd, 65536).decode()
    msg = json.loads(data.strip())
    assert "Q" in msg["message"]["content"][0]["text"]


def test_requeue_orphaned_tickets_wont_clobber_a_concurrent_close(wt, monkeypatch):
    """OPS-72 regression: the sweep decides which tickets are orphaned from a
    ``list_items()`` snapshot taken once up front, then writes "open" per item
    afterward. If the real worker closes its ticket for real in the gap
    between that snapshot and the sweep's write (worker finishes right as a
    reconcile tick starts), a plain reopen used to clobber the close back to
    open/in_progress -- reported live as a closed ticket briefly reappearing
    as open/in_progress right after `wt close`. Reproduce the race directly:
    the store already holds "closed" but list_items() still reports a stale
    "in_progress" snapshot, and assert the sweep's write becomes a no-op."""
    item = wt.q.enqueue(project="Q", note="work")
    ref = item["ref"]
    dead = _dead_worker(wt, "Q")  # registered worker whose pid has since exited
    # Write in_progress directly — dead workers are now rejected by claim_next.
    data = wt.q._load_unlocked()
    for it in data["items"]:
        if it["ref"] == ref:
            it["status"] = "in_progress"
            it["claimed_by"] = dead["worker_id"]
            it["claimed_at"] = "2000-01-01T00:00:00Z"
    wt.q._save_unlocked(data)
    claimed = wt.q.get(ref)
    stale_snapshot = dict(claimed, claimed_at="2000-01-01T00:00:00Z")  # past grace window

    wt.q.close(ref, session_id=dead["worker_id"], resolution="done")  # real close lands first
    monkeypatch.setattr(wt.q, "list_items", lambda *a, **k: [stale_snapshot])

    reopened = wt.workers.requeue_orphaned_tickets()
    assert ref not in [it["ref"] for it in reopened]
    assert wt.q.get(ref)["status"] == "closed"


def test_requeue_orphaned_tickets_leaves_unregistered_claimer_alone(wt):
    """OPS-104 regression: a `wt claim --worker <alias>` run from an ambient
    Claude session (not spawned via spawn_workers/spawn_run_once_worker) never
    gets a pid entry in the worker store. The old sweep read that absence the
    same as "the worker died" and reopened the ticket ~2 minutes after every
    such claim, handing it to a second worker while the original session was
    still working -- duplicate work. Such an id must be left alone; only a
    claimer that IS in the worker store (and is no longer alive) is orphaned."""
    item = wt.q.enqueue(project="Q", note="work")
    ref = item["ref"]
    wt.q.claim_next("claude-session-abc123", project="Q")  # never spawned by watchtower
    data = wt.q._load_unlocked()
    for it in data["items"]:
        if it["ref"] == ref:
            it["claimed_at"] = "2000-01-01T00:00:00Z"  # past the orphan grace window
    wt.q._save_unlocked(data)

    reopened = wt.workers.requeue_orphaned_tickets()
    assert ref not in [it["ref"] for it in reopened]
    assert wt.q.get(ref)["status"] == "in_progress"


def test_requeue_orphaned_tickets_survives_claimer_pruned_from_store(wt):
    """CCC-549: a worker's record in workers.json is pruned (list_workers'
    default prune=True runs on nearly every routine read -- `wt status`, the
    dashboard poll -- often within seconds of the worker dying) before the
    sweep ever inspects it. Before the worker_id ledger, that made a
    genuinely-dead spawned worker indistinguishable from the OPS-104
    "never spawned" case above, and the ticket was left orphaned forever.
    The ledger (populated at record_worker time, unaffected by pruning) must
    still let the sweep recognize the claimer as a known-dead worker."""
    item = wt.q.enqueue(project="Q", note="work")
    ref = item["ref"]
    dead = _dead_worker(wt, "Q")  # registered worker whose pid has since exited
    data = wt.q._load_unlocked()
    for it in data["items"]:
        if it["ref"] == ref:
            it["status"] = "in_progress"
            it["claimed_by"] = dead["worker_id"]
            it["claimed_at"] = "2000-01-01T00:00:00Z"  # past the orphan grace window
    wt.q._save_unlocked(data)

    # Simulate the eager prune a routine `wt status`/dashboard read triggers.
    wt.workers.list_workers(prune=True)
    assert dead["worker_id"] not in {
        w["worker_id"] for w in wt.workers._load()["workers"]
    }

    reopened = wt.workers.requeue_orphaned_tickets()
    assert ref in [it["ref"] for it in reopened]
    assert wt.q.get(ref)["status"] == "open"


def test_claim_next_rejects_dead_spawned_worker(wt):
    """WT-92: claim_next must fail loudly when the session_id is a registered
    spawned worker that is no longer alive, so the caller gets an immediate
    error instead of a silent requeue 2 minutes later."""
    _claude_registry_readable(wt)
    rec = _dead_worker(wt, "Q")
    dead_id = rec["worker_id"]  # "q-dead" — _dead_worker lowercases the queue name
    wt.q.enqueue(project="Q", note="work")
    import pytest
    with pytest.raises(ValueError, match="not currently alive"):
        wt.q.claim_next(dead_id, project="Q")
    # ticket must still be open — claim was rejected
    items = [it for it in wt.q._load_unlocked()["items"] if it.get("project") == "Q"]
    assert all(it["status"] == "open" for it in items)


def test_claim_by_ref_rejects_dead_spawned_worker(wt):
    """WT-92: claim_by_ref must also fail loudly for a dead registered worker."""
    _claude_registry_readable(wt)
    rec = _dead_worker(wt, "Q")
    dead_id = rec["worker_id"]  # "q-dead"
    item = wt.q.enqueue(project="Q", note="work")
    import pytest
    with pytest.raises(ValueError, match="not currently alive"):
        wt.q.claim_by_ref(item["ref"], dead_id)
    assert wt.q.get(item["ref"])["status"] == "open"


def test_dead_worker_rejection_message_guides_resumed_sessions(wt):
    """OPS-832: a stale resumed session retried the rejection 3x and filed a
    bug because the message read as transient. The message must name the
    recorded pid and tell the caller not to retry or file."""
    import pytest
    _claude_registry_readable(wt)
    rec = _dead_worker(wt, "Q")
    dead_id = rec["worker_id"]
    wt.q.enqueue(project="Q", note="work")
    with pytest.raises(ValueError) as excinfo:
        wt.q.claim_next(dead_id, project="Q")
    msg = str(excinfo.value)
    assert "not currently alive" in msg
    assert f"ps -p {rec['pid']}" in msg
    assert "do not retry" in msg


def test_claim_rebinds_continued_codex_worker_to_new_process(wt, monkeypatch, capsys):
    """A Codex goal continuation keeps its thread id but gets a new process.

    The matching logical session may reclaim its worker alias; an unrelated
    session must still hit the dead-worker guard.
    """
    cli = _reloaded_cli(wt)
    session_id = "11111111-1111-1111-1111-111111111111"
    worker_id = "q-codex-dead"
    wt.workers.record_worker(
        _dead_pid(),
        "Q",
        "codex",
        worker_id,
        str(wt.tmp),
        str(wt.tmp / f"{worker_id}.log"),
        session_id=session_id,
    )
    wt.workers.list_workers()  # routine read returns then prunes the dead PID
    assert wt.workers.list_workers() == []
    wt.q.enqueue(project="Q", note="continuation work")
    monkeypatch.setenv("CODEX_THREAD_ID", session_id)
    monkeypatch.setattr(
        cli.workers, "_find_engine_ancestor_pid", lambda engine: os.getpid()
    )

    rc = cli.cmd_claim(_claim_ns("Q", worker_id, json_out=True))

    assert rc == 0
    claimed = json.loads(capsys.readouterr().out)
    assert claimed["claimed_by"] == worker_id
    assert claimed["claimed_session_id"] == session_id
    rebound = next(
        worker for worker in wt.workers.list_workers(prune=False)
        if worker["worker_id"] == worker_id
    )
    assert rebound["pid"] == os.getpid()
    assert rebound["alive"] is True


def test_claim_rebinds_pruned_claude_worker_to_its_resumed_session(
    wt, monkeypatch, capsys
):
    """A resumed Claude session may reclaim its original worker alias.

    Claude's spawned process can finish before CCC resumes its exact cloud
    session.  The dead process is pruned, but the matching session plus a live
    Claude ancestor still proves a single safe continuation.
    """
    cli = _reloaded_cli(wt)
    session_id = "33333333-3333-3333-3333-333333333333"
    worker_id = "q-claude-dead"
    log_path = wt.tmp / "logs" / f"{worker_id}.log"
    log_path.parent.mkdir()
    log_path.write_text(json.dumps({"session_id": session_id}) + "\n")
    wt.workers.record_worker(
        _dead_pid(),
        "Q",
        "claude",
        worker_id,
        str(wt.tmp),
        str(log_path),
        session_id=session_id,
    )
    wt.workers.list_workers()  # ordinary dashboard/status reads prune the pid
    assert wt.workers.list_workers() == []
    wt.q.enqueue(project="Q", note="resumed continuation work")
    monkeypatch.delenv("CODEX_THREAD_ID", raising=False)
    monkeypatch.setenv("CLAUDE_CODE_SESSION_ID", session_id)
    monkeypatch.setattr(
        cli.workers,
        "_find_engine_ancestor_pid",
        lambda engine: os.getpid() if engine == "claude" else 0,
    )

    rc = cli.cmd_claim(_claim_ns("Q", worker_id, json_out=True))

    assert rc == 0
    claimed = json.loads(capsys.readouterr().out)
    assert claimed["claimed_by"] == worker_id
    assert claimed["claimed_session_id"] == session_id
    rebound = next(
        worker for worker in wt.workers.list_workers(prune=False)
        if worker["worker_id"] == worker_id
    )
    assert rebound["engine"] == "claude"
    assert rebound["pid"] == os.getpid()
    assert rebound["alive"] is True
    data = wt.workers._load()
    next(row for row in data["workers"] if row["worker_id"] == worker_id)["pid"] = _dead_pid()
    wt.workers._save(data)
    assert any(
        row["worker_id"] == worker_id
        for row in wt.workers.list_workers(prune=False)
    )
    with pytest.raises(ValueError, match="already continued once"):
        wt.workers.rebind_continued_worker(
            worker_id, session_id, os.getppid(), engine="claude"
        )


def test_claim_rebinds_legacy_pruned_claude_worker_from_its_log(
    wt, monkeypatch, capsys
):
    """Pre-continuity-ledger Claude workers may resume when their log proves it."""
    cli = _reloaded_cli(wt)
    session_id = "44444444-4444-4444-4444-444444444444"
    worker_id = "q-claude-legacy"
    log_path = wt.tmp / "logs" / f"{worker_id}.log"
    log_path.parent.mkdir()
    log_path.write_text(json.dumps({"session_id": session_id}) + "\n")
    wt.workers.record_worker(
        _dead_pid(), "Q", "claude", worker_id, str(wt.tmp), str(log_path),
        session_id=session_id,
    )
    wt.workers.list_workers()
    wt.config.set_auto_drain("Q", True)
    wt.q.enqueue(project="Q", note="legacy resumed continuation work")
    monkeypatch.delenv("CODEX_THREAD_ID", raising=False)
    monkeypatch.setenv("CLAUDE_CODE_SESSION_ID", session_id)
    monkeypatch.setattr(
        cli.workers,
        "_find_engine_ancestor_pid",
        lambda engine: os.getpid() if engine == "claude" else 0,
    )

    assert cli.cmd_claim(_claim_ns("Q", worker_id, json_out=True)) == 0
    claimed = json.loads(capsys.readouterr().out)
    assert claimed["claimed_by"] == worker_id
    assert claimed["claimed_session_id"] == session_id


def _unregistered_claude_log(wt, worker_id, session_id):
    log_path = wt.tmp / "logs" / f"{worker_id}.log"
    log_path.parent.mkdir(exist_ok=True)
    log_path.write_text(json.dumps({"session_id": session_id}) + "\n")
    return log_path


def test_first_claim_before_registration_never_reads_every_ticket(wt, monkeypatch):
    """WT-180: a fresh Claude worker claims before its launcher registers it.
    Naming its queue must not parse the whole ticket store."""
    session_id = "55555555-5555-5555-5555-555555555555"
    worker_id = "q-sub-0a1b2c3d"
    log_path = _unregistered_claude_log(wt, worker_id, session_id)
    wt.config.set_auto_drain("Q", True)
    wt.config.set_auto_drain("Q-SUB", True)

    # Count calls: the lookup swallows queue errors, so raising proves nothing.
    calls = []
    monkeypatch.setattr(wt.q, "queues", lambda: calls.append(1) or {})

    assert wt.workers.rebind_continued_worker(
        worker_id, session_id, os.getpid(), engine="claude") is True
    assert calls == []

    wt.workers.record_worker(os.getpid(), "Q-SUB", "claude", worker_id,
                             str(wt.tmp), str(log_path), fifo="/tmp/f", model="m")
    rows = [w for w in wt.workers._load()["workers"] if w["worker_id"] == worker_id]
    assert len(rows) == 1
    assert (rows[0]["queue"], rows[0]["fifo"], rows[0]["model"]) == ("Q-SUB", "/tmp/f", "m")


def test_unconfigured_queue_lookup_leaves_worker_registration_unblocked(wt, monkeypatch):
    """WT-180: the ticket-store fallback runs without the workers.json lock,
    and still prefers the longest queue name (OPS-563)."""
    import fcntl
    session_id = "66666666-6666-6666-6666-666666666666"
    worker_id = "q-late-0a1b2c3d"
    _unregistered_claude_log(wt, worker_id, session_id)
    wt.config.set_auto_drain("Q", True)
    reads = []

    def slow_read():
        with open(wt.workers.WORKERS_FILE.with_suffix(".lock"), "w") as probe:
            fcntl.flock(probe.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        reads.append(1)
        return {"Q-LATE": {}}

    monkeypatch.setattr(wt.q, "queues", slow_read)
    assert wt.workers.rebind_continued_worker(
        worker_id, session_id, os.getpid(), engine="claude") is True
    assert reads == [1]
    row = next(w for w in wt.workers._load()["workers"] if w["worker_id"] == worker_id)
    assert row["queue"] == "Q-LATE"


def test_claim_allows_hosted_codex_thread_after_worker_pid_exits(
    wt, monkeypatch, capsys
):
    """A hosted continuation may claim after its short-lived exec parent exits."""
    cli = _reloaded_cli(wt)
    session_id = "11111111-1111-1111-1111-111111111111"
    worker_id = "q-codex-hosted"
    wt.workers.record_worker(
        _dead_pid(),
        "Q",
        "codex",
        worker_id,
        str(wt.tmp),
        str(wt.tmp / f"{worker_id}.log"),
        session_id=session_id,
    )
    wt.workers.list_workers()  # routine reads prune the dead exec process
    wt.q.enqueue(project="Q", note="continuation work")
    monkeypatch.setenv("CODEX_THREAD_ID", session_id)
    monkeypatch.setattr(cli.workers, "_find_engine_ancestor_pid", lambda engine: 0)

    rc = cli.cmd_claim(_claim_ns("Q", worker_id, json_out=True))

    assert rc == 0
    claimed = json.loads(capsys.readouterr().out)
    assert claimed["claimed_by"] == worker_id
    assert claimed["claimed_session_id"] == session_id


def test_claim_rejects_concurrent_codex_process_for_same_thread(
    wt, monkeypatch, capsys
):
    """A continuation must not replace a different Codex PID that is still live."""
    cli = _reloaded_cli(wt)
    session_id = "11111111-1111-1111-1111-111111111111"
    worker_id = "q-codex-live"
    wt.workers.record_worker(
        os.getpid(),
        "Q",
        "codex",
        worker_id,
        str(wt.tmp),
        str(wt.tmp / f"{worker_id}.log"),
        session_id=session_id,
    )
    ticket = wt.q.enqueue(project="Q", note="must stay open")
    monkeypatch.setenv("CODEX_THREAD_ID", session_id)
    monkeypatch.setattr(
        cli.workers, "_find_engine_ancestor_pid", lambda engine: os.getppid()
    )

    rc = cli.cmd_claim(_claim_ns("Q", worker_id, json_out=True))

    assert rc == 1
    assert "still owned by live pid" in capsys.readouterr().err
    assert wt.q.get(ticket["ref"])["status"] == "open"
    recorded = next(
        worker for worker in wt.workers.list_workers(prune=False)
        if worker["worker_id"] == worker_id
    )
    assert recorded["pid"] == os.getpid()


def test_rebind_accepts_engine_child_of_recorded_launcher_pid(wt):
    """OPS-1396: the npm launcher (node) is recorded; the ancestor lookup
    lands on its native codex child. Same session, so no concurrent-rebind error."""
    session_id = "33333333-3333-3333-3333-333333333333"
    worker_id = "q-codex-wrapper"
    wt.workers.record_worker(
        os.getpid(), "Q", "codex", worker_id, str(wt.tmp),
        str(wt.tmp / f"{worker_id}.log"), session_id=session_id,
    )
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        assert wt.workers.rebind_continued_worker(
            worker_id, session_id, child.pid
        ) is True
        rec = next(w for w in wt.workers._load()["workers"] if w["worker_id"] == worker_id)
        assert rec["pid"] == os.getpid()
        assert not rec.get("rebound_at")
    finally:
        child.kill()
        child.wait()


def test_pruned_codex_alias_from_unrelated_session_claims_ambient(
    wt, monkeypatch, capsys
):
    """WT-31 (plan v6: ``_verify_worker_live`` -> resolver ``dead`` only).
    The alias's record is pruned, so nothing proves its process dead: the
    claim is not rejected, it is bound ``ambient`` (never dead, so the orphan
    sweep never requeues it). The unrelated session is still not rebound onto
    the old worker record (that stays the FEAT-NEXT-102 rebind guard)."""
    cli = _reloaded_cli(wt)
    worker_id = "q-codex-dead"
    wt.workers.record_worker(
        _dead_pid(),
        "Q",
        "codex",
        worker_id,
        str(wt.tmp),
        str(wt.tmp / f"{worker_id}.log"),
        session_id="11111111-1111-1111-1111-111111111111",
    )
    wt.workers.list_workers()
    assert wt.workers.list_workers() == []
    ticket = wt.q.enqueue(project="Q", note="must remain open")
    monkeypatch.setenv("CODEX_THREAD_ID", "22222222-2222-2222-2222-222222222222")
    monkeypatch.setattr(
        cli.workers, "_find_engine_ancestor_pid", lambda engine: os.getpid()
    )

    rc = cli.cmd_claim(_claim_ns("Q", worker_id, json_out=True))

    assert rc == 0
    assert "not currently alive" not in capsys.readouterr().err
    it = wt.q.get(ticket["ref"])
    assert it["status"] == "in_progress"
    assert it["claim_proc"]["bound"] == "ambient"
    assert all(w["worker_id"] != worker_id or w.get("session_id") != it["claimed_session_id"]
               for w in wt.workers._load()["workers"])


def test_rebind_continued_worker_refuses_a_second_continuation(wt):
    """FEAT-NEXT-102: a worker_id may be continued (rebound) at most once.

    The live-pid guard already blocks a CONCURRENT second continuation. This
    covers the SEQUENTIAL case: a worker_id handed off across an unbounded
    chain of non-overlapping sessions, each silently inheriting the prior
    session's self-attribution trust ("closed by <worker_id>") it didn't
    earn. A second continuation must claim with a fresh --worker id instead.
    """
    session_id = "11111111-1111-1111-1111-111111111111"
    worker_id = "q-codex-chain"
    wt.workers.record_worker(
        _dead_pid(), "Q", "codex", worker_id, str(wt.tmp),
        str(wt.tmp / f"{worker_id}.log"), session_id=session_id,
    )

    # First continuation: legitimate Codex process replacement, must succeed.
    assert wt.workers.rebind_continued_worker(
        worker_id, session_id, os.getpid()
    ) is True

    # A later, different process asking to continue the SAME worker_id and
    # thread must be refused, even though the currently-recorded pid is a
    # different (live) process than the one requesting the rebind.
    with pytest.raises(ValueError, match="already continued once"):
        wt.workers.rebind_continued_worker(worker_id, session_id, os.getppid())

    # The worker row must still reflect the first (legitimate) continuation,
    # not have been mutated by the refused second attempt.
    rebound = next(
        w for w in wt.workers.list_workers(prune=False)
        if w["worker_id"] == worker_id
    )
    assert rebound["pid"] == os.getpid()


def test_dead_rebound_rows_expire_after_the_retention_window(wt):
    """Dead rebound rows were kept forever (93 of them, up to 20 days old).
    They now survive only REBOUND_RETENTION_S past the later of rebound_at
    and released_at."""
    now = time.time()

    def iso(age_s):
        return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now - age_s))
    week = wt.workers.REBOUND_RETENTION_S
    for wid, rebound_age, released_age in (
        ("q-old", week + 3600, week + 60),        # both stamps past the window
        ("q-recent", 3600, None),                 # rebound an hour ago
        ("q-old-rebind-new-release", week + 3600, 3600),
    ):
        wt.workers.record_worker(_dead_pid(), "Q", "claude", wid, str(wt.tmp),
                                 str(wt.tmp / f"{wid}.log"))
        with wt.workers._WorkersFileLock():
            data = wt.workers._load()
            for row in data["workers"]:
                if row["worker_id"] == wid:
                    row["rebound_at"] = iso(rebound_age)
                    if released_age is not None:
                        row["released_at"] = iso(released_age)
            wt.workers._save(data)
    wt.workers.list_workers()
    kept = {w["worker_id"] for w in wt.workers.list_workers(prune=False)}
    assert kept == {"q-recent", "q-old-rebind-new-release"}


def test_rebind_continued_worker_refuses_a_second_continuation_after_pruning(wt):
    """FEAT-NEXT-102: the same one-continuation bound applies even when the
    worker row was pruned in between (routine reads prune dead pids) and the
    rebind falls back to the codex_registry-backed recreate path — that path
    must see the same rebound_at history, not silently reset it."""
    session_id = "22222222-2222-2222-2222-222222222222"
    worker_id = "q-codex-chain-pruned"
    wt.workers.record_worker(
        _dead_pid(), "Q", "codex", worker_id, str(wt.tmp),
        str(wt.tmp / f"{worker_id}.log"), session_id=session_id,
    )
    wt.workers.list_workers()  # routine read prunes the dead pid
    assert wt.workers.list_workers() == []

    assert wt.workers.rebind_continued_worker(
        worker_id, session_id, os.getpid()
    ) is True

    # Kill the just-rebound row off again so the second attempt is forced
    # through the codex_registry fallback (worker is None) path.
    with wt.workers._WorkersFileLock():
        data = wt.workers._load()
        data["workers"] = [
            w for w in data["workers"] if w.get("worker_id") != worker_id
        ]
        wt.workers._save(data)

    with pytest.raises(ValueError, match="already continued once"):
        wt.workers.rebind_continued_worker(worker_id, session_id, os.getppid())


def test_claim_next_allows_ambient_unregistered_worker(wt):
    """WT-92: an ambient session_id not in the spawn registry must be allowed
    through — this preserves the OPS-104 fix (unregistered claimer == unknown
    liveness == don't block)."""
    wt.q.enqueue(project="Q", note="work")
    item = wt.q.claim_next("some-ambient-claude-session", project="Q")
    assert item is not None
    assert item["status"] == "in_progress"


def test_reconcile_nudges_live_worker_on_stuck_queue(wt):
    """WT-53: a queue can be fully staffed (actual==desired, no crash, no
    orphan) yet make zero progress -- e.g. a live worker's turn errored out on
    a transient API/connectivity fault and it's sitting idle mid-session. The
    reconciler must detect this via the queue's own stuck ground truth (no
    close in stuck_minutes despite claimable work) and nudge the live
    worker(s) to retry, even though actual==desired would otherwise skip
    silently."""
    wt.config.set_auto_drain("Q", True)
    wt.config.set_desired_workers("Q", 1)
    item = wt.q.enqueue(project="Q", note="work")
    data = wt.q._load_unlocked()
    for it in data["items"]:
        if it["ref"] == item["ref"]:
            it["created_at"] = "2000-01-01T00:00:00Z"  # long past stuck_minutes
    wt.q._save_unlocked(data)

    rec = _live_worker(wt, "Q")
    _age_worker_log(wt, rec, wt.workers.WARM_TTL_S - 30)  # warm: nudge, don't reap

    r = wt.workers.reconcile_once(dry_run=False)
    assert not r["spawned"]  # actual==desired -- this isn't the spawn path

    fd = wt._readers[-1]
    data = os.read(fd, 65536).decode()
    msg = json.loads(data.strip())
    assert "Q" in msg["message"]["content"][0]["text"]


def test_reconcile_nudge_preserves_queue_claim_type_filter(wt):
    """A bug-only queue's retry instruction must not invite feature claims."""
    wt.config.set_auto_drain("Q", True)
    wt.config.set_claim_types("Q", ["bug"])
    item = wt.q.enqueue(project="Q", note="bug work", item_type="bug")
    data = wt.q._load_unlocked()
    for it in data["items"]:
        if it["ref"] == item["ref"]:
            it["created_at"] = "2000-01-01T00:00:00Z"
    wt.q._save_unlocked(data)

    rec = _live_worker(wt, "Q")
    _age_worker_log(wt, rec, wt.workers.WARM_TTL_S - 30)

    wt.workers.reconcile_once(dry_run=False)

    msg = json.loads(os.read(wt._readers[-1], 65536).decode().strip())
    assert "wt claim -q Q --worker <your-id> --type bug --json" in (
        msg["message"]["content"][0]["text"]
    )


def test_reconcile_does_not_nudge_freshly_spawned_worker(wt):
    """WT-101: a ticket that sat unclaimed for a long time (no live worker to
    claim it) reads `stuck=True` the instant the queue gets staffed -- before
    the fresh worker has had any chance to start up and run its first
    `wt claim`. A reconcile tick landing in that startup window must not
    nudge a worker that's had zero time to make progress."""
    wt.config.set_auto_drain("Q", True)
    wt.config.set_desired_workers("Q", 1)
    item = wt.q.enqueue(project="Q", note="work")
    data = wt.q._load_unlocked()
    for it in data["items"]:
        if it["ref"] == item["ref"]:
            it["created_at"] = "2000-01-01T00:00:00Z"  # long past stuck_minutes
    wt.q._save_unlocked(data)

    _live_worker(wt, "Q")  # freshly recorded -- log mtime is "now", not aged

    r = wt.workers.reconcile_once(dry_run=False)
    assert not r["spawned"]  # actual==desired -- this isn't the spawn path

    fd = wt._readers[-1]
    readable, _, _ = select.select([fd], [], [], 0.2)
    assert not readable  # no nudge -- worker hasn't had a fair chance yet


def test_reconcile_stuck_nudge_has_cooldown(wt):
    """A queue that stays stuck across many reconcile ticks must not be
    re-nudged every tick -- that would spam the worker's FIFO once per
    reconciler interval for as long as it stays stuck."""
    wt.config.set_auto_drain("Q", True)
    wt.config.set_desired_workers("Q", 1)
    item = wt.q.enqueue(project="Q", note="work")
    data = wt.q._load_unlocked()
    for it in data["items"]:
        if it["ref"] == item["ref"]:
            it["created_at"] = "2000-01-01T00:00:00Z"
    wt.q._save_unlocked(data)

    rec = _live_worker(wt, "Q")
    _age_worker_log(wt, rec, wt.workers.WARM_TTL_S - 30)

    wt.workers.reconcile_once(dry_run=False)
    fd = wt._readers[-1]
    first = os.read(fd, 65536)
    assert first  # first tick nudged

    _age_worker_log(wt, rec, wt.workers.WARM_TTL_S - 30)  # stays warm
    wt.workers.reconcile_once(dry_run=False)  # second tick, still stuck
    readable, _, _ = select.select([fd], [], [], 0.2)
    assert not readable  # nothing new written -- on cooldown


# =========================================================== claim-time surplus
def _claim_ns(queue, worker, *, json_out=False):
    """Build the argparse-shaped namespace cmd_claim reads for the empty-queue path."""
    class Ns:
        pass
    ns = Ns()
    ns.queue = queue
    ns.worker = worker
    ns.ref = ""
    ns.oldest = False
    ns.type = []
    ns.readiness = []
    ns.json = json_out
    return ns


def _reloaded_cli(wt):
    """Reload cli against the sandbox so its module-level workers/queue/config
    references point at the reloaded (env-bound) modules."""
    import watchtower.cli as cli
    importlib.reload(cli)
    return cli


@pytest.mark.parametrize("by_ref", [False, True])
def test_claim_timing_keeps_durable_claim_and_json_output(wt, monkeypatch, capsys, by_ref):
    cli = _reloaded_cli(wt)
    for name in ("CODEX_THREAD_ID", "CLAUDE_CODE_SESSION_ID"):
        monkeypatch.delenv(name, raising=False)
    from watchtower import related_cli
    monkeypatch.setattr(related_cli, "claim_context", lambda *a: {})
    monkeypatch.setattr(cli, "_rename_claiming_session", lambda *a: None)
    monkeypatch.setattr(cli, "_start_plan_stage", lambda item: item)
    item = wt.q.enqueue(project="Q", note="claim timing")
    args = _claim_ns("Q", "timing-worker", json_out=True)
    if by_ref:
        args.ref = item["ref"]
    assert cli.cmd_claim(args) == 0
    shown = json.loads(capsys.readouterr().out)
    assert shown["ref"] == item["ref"] and shown["claimed_by_you"]
    assert wt.q.get(item["ref"])["claimed_by"] == "timing-worker"
    log = Path(os.environ["WATCHTOWER_ACTIVITY_LOG"]).read_text()
    timings = [json.loads(line.split("STARTUP_TIMING", 1)[1])
               for line in log.splitlines() if "STARTUP_TIMING" in line]
    selection = next(row for row in timings if row["phase"] == "claim_select")
    assert selection["outcome"] == "ok" and selection["elapsed_s"] >= 0
    assert selection["ref"] == (item["ref"] if by_ref else "")
    assert log.index("CLAIM ") < log.index("STARTUP_TIMING")


def test_claim_rebind_failure_is_timed_without_claiming(wt, monkeypatch, capsys):
    cli = _reloaded_cli(wt)
    monkeypatch.setenv("CODEX_THREAD_ID", str(uuid.uuid4()))
    monkeypatch.setattr(wt.workers, "_find_engine_ancestor_pid", lambda *a: os.getpid())
    def refused(*a, **kw):
        raise ValueError("continuation refused")
    monkeypatch.setattr(wt.workers, "rebind_continued_worker", refused)
    monkeypatch.setattr(wt.q, "claim_next", lambda *a, **kw: pytest.fail("must not claim"))
    assert cli.cmd_claim(_claim_ns("Q", "timing-worker", json_out=True)) == 1
    assert "continuation refused" in capsys.readouterr().err
    log = Path(os.environ["WATCHTOWER_ACTIVITY_LOG"]).read_text()
    timing = json.loads(next(line.split("STARTUP_TIMING", 1)[1]
                            for line in log.splitlines() if "STARTUP_TIMING" in line))
    assert timing["phase"] == "claim_rebind" and timing["outcome"] == "error"


def test_claim_empty_queue_surplus_worker_stops(wt, capsys):
    """live>desired on an empty queue: the claiming worker is surplus -> stop."""
    cli = _reloaded_cli(wt)
    wt.config.set_auto_drain("Q", True)  # desired defaults to 1
    _live_worker(wt, "Q")
    _live_worker(wt, "Q")  # two live -> live(2) > desired(1)
    rc = cli.cmd_claim(_claim_ns("Q", "q-live-0", json_out=True))
    assert rc == 0
    out = capsys.readouterr().out.strip()
    assert json.loads(out) == {"stop": True}


def test_claim_surplus_stop_releases_worker(wt, capsys):
    """WT-17: a surplus STOP must detach the worker from queue staffing, like
    the reconciler and context-budget stops do. Otherwise the stopped worker
    stays counted live and keeps receiving new-ticket nudges it refuses, so
    fresh tickets sit unclaimed with nobody spawned to cover them."""
    cli = _reloaded_cli(wt)
    wt.config.set_auto_drain("Q", True)  # desired 1
    _live_worker(wt, "Q")
    _live_worker(wt, "Q")
    cli.cmd_claim(_claim_ns("Q", "q-live-0", json_out=True))
    assert json.loads(capsys.readouterr().out.strip()) == {"stop": True}
    assert wt.workers.live_worker_count("Q") == 1
    stopped = next(w for w in wt.workers.list_workers(prune=False)
                   if w.get("worker_id") == "q-live-0")
    assert wt.workers._worker_released(stopped)


def test_claim_empty_queue_surplus_worker_stops_text(wt, capsys):
    cli = _reloaded_cli(wt)
    wt.config.set_auto_drain("Q", True)
    _live_worker(wt, "Q")
    _live_worker(wt, "Q")
    rc = cli.cmd_claim(_claim_ns("Q", "q-live-0", json_out=False))
    assert rc == 0
    assert "STOP: surplus" in capsys.readouterr().out


def test_claim_empty_queue_at_desired_stays_warm(wt, capsys):
    """live<=desired: no surplus -> worker stays warm, no stop emitted."""
    cli = _reloaded_cli(wt)
    wt.config.set_auto_drain("Q", True)  # desired 1
    _live_worker(wt, "Q")  # exactly desired
    rc = cli.cmd_claim(_claim_ns("Q", "q-live-0", json_out=False))
    assert rc == 0
    out = capsys.readouterr().out
    assert "nothing open in Q" in out
    assert "STOP" not in out


def test_claim_empty_queue_at_desired_stays_warm_json(wt, capsys):
    """--json on a drained-but-warm queue must print nothing, per the
    documented claim contract (ticket JSON / empty / {"stop": true}) -- not
    the human-readable "(nothing open in Q)" sentinel (WT-73)."""
    cli = _reloaded_cli(wt)
    wt.config.set_auto_drain("Q", True)  # desired 1
    _live_worker(wt, "Q")  # exactly desired
    rc = cli.cmd_claim(_claim_ns("Q", "q-live-0", json_out=True))
    assert rc == 0
    out = capsys.readouterr().out.strip()
    assert out == ""


def test_claim_empty_queue_drain_off_stays_warm(wt, capsys):
    """auto_drain off -> desired 0, but a lone live worker is still not stopped
    unless it is actually surplus; here live(1)>desired(0) so it does stop."""
    cli = _reloaded_cli(wt)
    wt.config.set_auto_drain("Q", False)  # desired 0
    _live_worker(wt, "Q")  # live(1) > desired(0) -> surplus
    rc = cli.cmd_claim(_claim_ns("Q", "q-live-0", json_out=True))
    assert rc == 0
    assert json.loads(capsys.readouterr().out.strip()) == {"stop": True}


def test_claim_drain_off_stop_log_names_manual_run(wt, capsys):
    """WATCHTOWER-35: on a drain-off queue the STOP row must say the manual
    run is done, not "surplus (1>0 desired)" -- the SPAWN row for that same
    worker said "1 desired", so the bare count read as a contradiction."""
    cli = _reloaded_cli(wt)
    wt.config.set_auto_drain("Q", False)
    _live_worker(wt, "Q")
    cli.cmd_claim(_claim_ns("Q", "q-live-0", json_out=True))
    log = wt.q._resolve_activity_log_path().read_text()
    stop = [ln for ln in log.splitlines() if "STOP" in ln]
    assert stop and "manual run done" in stop[-1]
    assert "surplus" not in stop[-1]


# ====================================================================== FIFO push
def _unnonced(text):
    """A nudge is a verified delivery (WT-31 D4): its last line is the
    ``⟨wt:<delivery_id>⟩`` nonce. Return the text without it."""
    from watchtower import receipts
    nonce = receipts.nonce_of(text)
    assert nonce, f"no delivery nonce on the last line of {text!r}"
    return text.rstrip()[: -len(nonce)].rstrip("\n")


def test_notify_live_worker_delivers(wt):
    rec = _live_worker(wt, "Q")
    n = wt.workers.notify_workers("Q", "hello worker")
    assert n == 1
    # Read it back off the worker's FIFO reader.
    fd = wt._readers[-1]
    data = os.read(fd, 65536).decode()
    msg = json.loads(data.strip())
    assert msg["type"] == "user"
    assert _unnonced(msg["message"]["content"][0]["text"]) == "hello worker"


def test_notify_prefers_uds_over_raw_fifo(wt, monkeypatch):
    """The reconciler nudge must go over the peer socket when one exists.

    A raw FIFO write arrives as text indistinguishable from the user's own
    typing; UDS arrives as a cross-session message with sender attribution."""
    rec = _live_worker(wt, "Q")
    assert rec.get("fifo")
    calls = []
    monkeypatch.setattr(
        wt.workers, "deliver_via_uds",
        lambda sid, text, **kw: calls.append((sid, text, kw))
        or {"transport": "uds", "delivered": True, "error": ""},
    )
    written = []
    monkeypatch.setattr(
        wt.workers, "write_to_worker_fifo",
        lambda fifo, text, engine="claude": written.append(text) or True,
    )

    assert wt.workers.notify_workers("Q", "nudge") == 1

    assert [c[0] for c in calls] == [rec["session_id"]]
    assert _unnonced(calls[0][1]) == "nudge"
    assert calls[0][2]["from_name"] == "watchtower-reconciler"
    assert written == [], "FIFO must not be used when UDS delivered"


def test_notify_uses_uds_even_when_the_turn_is_open(wt, monkeypatch):
    """UDS is steer by construction -- priority `next` is injected into a
    running turn without aborting it -- so a mid-turn worker that would be
    skipped for a FIFO write is still reachable over the socket."""
    rec = _live_worker(wt, "Q")
    _write_log(wt, rec, [
        {"type": "result", "subtype": "success"},
        {"type": "assistant"},
    ])
    assert wt.workers.worker_turn_open(rec) is True
    monkeypatch.setattr(
        wt.workers, "deliver_via_uds",
        lambda sid, text, **kw: {"transport": "uds", "delivered": True, "error": ""},
    )
    monkeypatch.setattr(
        wt.workers, "write_to_worker_fifo",
        lambda fifo, text, engine="claude": pytest.fail("mid-turn FIFO write would truncate"),
    )

    assert wt.workers.notify_workers("Q", "nudge") == 1


def test_notify_falls_back_to_fifo_when_uds_declines(wt, monkeypatch):
    """No registry row, held frame, unconfirmed receipt -> None, and the
    existing FIFO path must still run unchanged."""
    _live_worker(wt, "Q")
    monkeypatch.setattr(wt.workers, "deliver_via_uds", lambda sid, text, **kw: None)
    written = []
    monkeypatch.setattr(
        wt.workers, "write_to_worker_fifo",
        lambda fifo, text, engine="claude": written.append(text) or True,
    )
    assert wt.workers.notify_workers("Q", "nudge") == 1
    assert [_unnonced(t) for t in written] == ["nudge"]


def test_notify_fifoless_worker_falls_back_to_adapter_chain(wt, monkeypatch):
    """WATCHTOWER-14: a worker with no FIFO used to get nothing at all.

    ``notify_workers`` was the one delivery path in WT with no fallback --
    it wrote the FIFO or gave up silently. It now routes those workers
    through the shared adapter chain (CCC-1000 Phase 3)."""
    rec = _live_worker(wt, "Q", with_fifo=False)
    assert not rec.get("fifo")
    from watchtower import messages
    calls = []
    monkeypatch.setattr(
        messages, "deliver_message",
        lambda target, text, **kw: calls.append((target, text, kw)) or {"ok": True},
    )

    assert wt.workers.notify_workers("Q", "wake up") == 1

    assert len(calls) == 1
    target, text, kw = calls[0]
    assert target == rec["session_id"]
    assert _unnonced(text) == "wake up"
    # A nudge is only useful before the turn it nudges about ends, and a
    # stale one is noise -- the next reconcile tick makes a fresh one.
    assert kw["verb"] == "steer"
    assert kw["expire"] == 30
    # notify_workers is called synchronously from dispatch_after_enqueue, so
    # this wait is on the `wt add` path: it must not inherit the generous
    # global delegate timeout, once per fifo-less worker on the queue.
    assert kw["delegate_timeout_s"] == wt.workers._NUDGE_DELEGATE_TIMEOUT_S
    assert wt.workers._NUDGE_DELEGATE_TIMEOUT_S < messages._delegate_timeout_s()


def test_notify_fifoless_worker_failure_is_not_counted(wt, monkeypatch):
    """A failed fallback must not inflate the delivered count."""
    _live_worker(wt, "Q", with_fifo=False)
    from watchtower import messages
    monkeypatch.setattr(
        messages, "deliver_message",
        lambda target, text, **kw: {"ok": False, "error": "nope"},
    )
    assert wt.workers.notify_workers("Q", "wake up") == 0


def test_notify_fallback_never_breaks_reconcile(wt, monkeypatch):
    """The nudge path runs inside the reconcile tick; an exception there must
    not take the tick down with it."""
    _live_worker(wt, "Q", with_fifo=False)
    from watchtower import messages

    def _boom(*a, **kw):
        raise RuntimeError("delegate exploded")

    monkeypatch.setattr(messages, "deliver_message", _boom)
    assert wt.workers.notify_workers("Q", "wake up") == 0


def test_release_uds_refuses_slash_commands(wt, monkeypatch):
    """CCC-1000 Phase 4: a slash command cannot execute over UDS in any
    framing, so WT must not dial the peer socket with one -- doing so returns
    a delivery receipt for text that lands inert in the target's context.

    Proven by making the first step *after* the guard explode: slash-shaped
    text returns None without reaching it, ordinary text does reach it. A bare
    "returns None" assertion would pass even with the guard deleted."""
    rec = _live_worker(wt, "Q")

    def _tripwire(session_id):
        raise AssertionError("guard did not fire; UDS lookup was reached")

    monkeypatch.setattr(wt.workers, "_find_claude_session_row", _tripwire)

    for text in ("/compact", "  /model sonnet", "/code-review ultra",
                 "/plugin:skill arg"):
        assert wt.workers._deliver_release_instruction_via_uds(rec, text) is None

    # Ordinary text must still take the normal path -- including text that
    # merely contains a slash somewhere other than the start.
    for text in ("hello", "see http://x/y", "use /compact later"):
        with pytest.raises(AssertionError, match="guard did not fire"):
            wt.workers._deliver_release_instruction_via_uds(rec, text)


def test_notify_dead_worker_zero(wt):
    _dead_worker(wt, "Q")
    assert wt.workers.notify_workers("Q", "nobody home") == 0


def test_notify_fans_out_to_all_live(wt):
    _live_worker(wt, "Q")
    _live_worker(wt, "Q")
    assert wt.workers.notify_workers("Q", "broadcast") == 2


def test_notify_is_queue_scoped(wt):
    _live_worker(wt, "Q")
    _live_worker(wt, "OTHER")
    assert wt.workers.notify_workers("Q", "only Q") == 1


def test_notify_mixed_live_and_dead(wt):
    _live_worker(wt, "Q")
    _dead_worker(wt, "Q")
    assert wt.workers.notify_workers("Q", "reach the living") == 1


# ============================================================ mid-turn guard
def _write_log(wt, rec, events):
    """Write stream-json lines to a worker's stdout log (its turn-state log)."""
    path = Path(rec["log"])
    path.write_text("".join(json.dumps(e) + "\n" for e in events))
    return path


def test_turn_open_true_when_log_ends_mid_turn(wt):
    rec = _live_worker(wt, "Q")
    _write_log(wt, rec, [
        {"type": "user"},
        {"type": "result", "subtype": "success"},
        {"type": "assistant"},  # next turn already generating
    ])
    assert wt.workers.worker_turn_open(rec) is True


def test_turn_open_false_when_log_ends_on_result(wt):
    rec = _live_worker(wt, "Q")
    _write_log(wt, rec, [
        {"type": "assistant"},
        {"type": "result", "subtype": "success"},
    ])
    assert wt.workers.worker_turn_open(rec) is False


def test_turn_open_ignores_benign_post_result_trailers(wt):
    """Events that can trail a completed result must not reopen the turn --
    otherwise a nudge is stranded forever."""
    rec = _live_worker(wt, "Q")
    _write_log(wt, rec, [
        {"type": "assistant"},
        {"type": "result", "subtype": "success"},
        {"type": "command_lifecycle"},
        {"type": "system", "subtype": "rate_limit"},
    ])
    assert wt.workers.worker_turn_open(rec) is False


def test_turn_open_fails_open_on_empty_or_missing_log(wt):
    rec = _live_worker(wt, "Q")  # log exists but is empty
    assert wt.workers.worker_turn_open(rec) is False
    assert wt.workers.worker_turn_open({"engine": "claude", "log": "/no/such/log"}) is False
    assert wt.workers.worker_turn_open({"engine": "claude"}) is False


def test_turn_open_only_applies_to_claude_workers(wt):
    rec = _live_worker(wt, "Q")
    _write_log(wt, rec, [{"type": "assistant"}])
    assert wt.workers.worker_turn_open(dict(rec, engine="codex")) is False


def test_notify_defers_worker_that_is_mid_turn(wt):
    """The warm-worker filter preferentially picks mid-turn workers; writing to
    one can steer/truncate its in-flight response, so it is skipped."""
    rec = _live_worker(wt, "Q")
    _write_log(wt, rec, [
        {"type": "result", "subtype": "success"},
        {"type": "assistant"},
    ])
    assert wt.workers.notify_workers("Q", "do not interrupt me") == 0
    # Nothing was pushed to the FIFO at all.
    fd = wt._readers[-1]
    os.set_blocking(fd, False)
    try:
        data = os.read(fd, 65536)
    except BlockingIOError:
        data = b""
    assert data == b""


def test_notify_delivers_once_the_turn_has_closed(wt):
    rec = _live_worker(wt, "Q")
    _write_log(wt, rec, [
        {"type": "assistant"},
        {"type": "result", "subtype": "success"},
    ])
    assert wt.workers.notify_workers("Q", "safe to deliver") == 1


def test_release_instruction_skips_fifo_while_turn_is_open(wt, monkeypatch):
    """The release fallback must not interrupt either -- it falls through to
    messages.send, which holds/queues on a busy target instead of steering."""
    rec = _live_worker(wt, "Q")
    _write_log(wt, rec, [
        {"type": "result", "subtype": "success"},
        {"type": "assistant"},
    ])
    monkeypatch.setattr(
        wt.workers, "_deliver_release_instruction_via_uds", lambda w, t: None
    )
    from watchtower import messages
    monkeypatch.setattr(
        messages, "send", lambda target, text, **kw: {"ok": True}
    )

    result = wt.workers._deliver_release_instruction(rec, "you are released")

    assert result["transport"] == "native_session"
    assert result["delivered"] is True


# ============================================================ session-id handle
def test_claim_with_worker_id_leaves_session_id_empty(wt):
    """The documented gap: claiming with a non-UUID worker id does NOT populate
    claimed_session_id."""
    wt.q.enqueue(project="Q", note="work")
    item = wt.q.claim_next("q-abc12345", project="Q")
    assert item["claimed_by"] == "q-abc12345"
    assert not item.get("claimed_session_id")


def test_claim_with_real_uuid_sets_session_id(wt):
    wt.q.enqueue(project="Q", note="work")
    uuid = "7f72634b-b0bd-4c78-b931-3d877ed84187"
    item = wt.q.claim_next("q-abc12345", project="Q", session_uuid=uuid)
    assert item["claimed_session_id"] == uuid


def test_close_preserves_session_id(wt):
    wt.q.enqueue(project="Q", note="work")
    uuid = "7f72634b-b0bd-4c78-b931-3d877ed84187"
    it = wt.q.claim_next("w1", project="Q", session_uuid=uuid)
    closed = wt.q.close(it["ref"], session_id="w1", resolution="done")
    assert closed["status"] == "closed"
    assert closed["claimed_session_id"] == uuid


def test_reopen_preserves_session_id_drops_lock(wt):
    wt.q.enqueue(project="Q", note="work")
    uuid = "7f72634b-b0bd-4c78-b931-3d877ed84187"
    it = wt.q.claim_next("w1", project="Q", session_uuid=uuid)
    wt.q.close(it["ref"], session_id="w1", resolution="done")
    reopened = wt.q.update_status(it["ref"], "open")
    assert reopened["status"] == "open"
    assert reopened["claimed_session_id"] == uuid       # resume handle kept
    assert reopened.get("claimed_by") in (None, "")      # claim lock dropped


# ================================================================== stop signal
def test_request_stop_makes_claim_return_stop(wt):
    wt.q.enqueue(project="Q", note="work")
    wt.workers.request_stop("w-stopme")
    assert wt.q.claim_next("w-stopme", project="Q") == {"stop": True}
    # A release wins over a racing enqueue. The ticket stays open for the
    # replacement worker; the released session cannot claim from Q again.
    assert not (wt.workers.STOP_SIGNALS_DIR / "w-stopme").exists()
    item = wt.q.claim_next("w-replacement", project="Q")
    assert item and item.get("ref") == "Q-1"


def test_explicit_cli_claim_honors_zombie_stop(wt, capsys):
    from watchtower import cli

    wt.config.set_auto_drain("Q", True)
    item = _make_queue_stuck(wt, "Q")
    rec = _live_worker(wt, "Q")
    worker_id = rec["worker_id"]
    _set_worker_started_at(wt, rec, "2000-01-01T00:00:00Z")
    assert wt.workers.release_zombie_workers(queue="Q")

    args = _claim_ns("Q", worker_id, json_out=True)
    args.ref = item["ref"]
    assert cli.cmd_claim(args) == 0
    assert json.loads(capsys.readouterr().out) == {"stop": True}
    assert wt.q.get(item["ref"])["status"] == "open"
    assert not (wt.workers.STOP_SIGNALS_DIR / worker_id).exists()


def test_release_workers_by_engine_keeps_active_ticket_for_worker(wt):
    """A requested engine rotation finishes the active ticket, then stops."""
    rec = _live_worker(wt, "Q")
    item = wt.q.enqueue(project="Q", note="finish this before rotating")
    wt.q.claim_next(rec["worker_id"], project="Q")

    released = wt.workers.release_workers(engine="claude")

    assert [row["worker_id"] for row in released] == [rec["worker_id"]]
    assert wt.q.get(item["ref"])["status"] == "in_progress"
    assert wt.q.claim_next(rec["worker_id"], project="Q") == {"stop": True}


def test_release_workers_retires_engine_or_model_mismatches(wt):
    rec = _live_worker(wt, "Q")
    wt.config.set_engine("Q", "kimi")
    wt.config.set_model("Q", "kimi-code/k3")

    released = wt.workers.release_workers(queue="Q", mismatched=True)

    assert [row["worker_id"] for row in released] == [rec["worker_id"]]
    assert rec["worker_id"] not in {
        row["worker_id"] for row in wt.workers.list_workers()
        if row.get("alive") and not row.get("released_at")
    }


# ============================================ GC released-but-alive (GH issue #1)
def _spawn_sleeper():
    """A real, long-lived child process to stand in for a released worker."""
    return subprocess.Popen(
        ["sleep", "60"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )


def _wait_gone(pid, timeout=5.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            os.waitpid(pid, os.WNOHANG)
        except ChildProcessError:
            pass
        if not wt_module_pid_alive(pid):
            return True
        time.sleep(0.05)
    return False


def wt_module_pid_alive(pid):
    import watchtower.workers as workers
    return workers._pid_alive(pid)


def _released_worker(wt, queue, *, released_age_s, kill_sent_age_s=None):
    """Record a real, alive worker and backdate its released_at (and
    optionally gc_kill_sent_at) so it looks like it was released long ago."""
    proc = _spawn_sleeper()
    rec = wt.workers.record_worker(
        proc.pid, queue, "claude", f"{queue.lower()}-released-{proc.pid}",
        str(wt.tmp), str(wt.tmp / f"{proc.pid}.log"),
    )
    now = time.time()
    released_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now - released_age_s))
    with wt.workers._WorkersFileLock():
        data = wt.workers._load()
        for row in data["workers"]:
            if row["worker_id"] == rec["worker_id"]:
                row["released_at"] = released_at
                if kill_sent_age_s is not None:
                    row["gc_kill_sent_at"] = time.strftime(
                        "%Y-%m-%dT%H:%M:%SZ", time.gmtime(now - kill_sent_age_s)
                    )
        wt.workers._save(data)
    (wt.workers.STOP_SIGNALS_DIR).mkdir(parents=True, exist_ok=True)
    (wt.workers.STOP_SIGNALS_DIR / rec["worker_id"]).touch()
    return rec, proc


def test_reap_released_workers_leaves_fresh_release_alone(wt):
    rec, proc = _released_worker(wt, "Q", released_age_s=10)
    try:
        actions = wt.workers.reap_released_workers(ttl_s=3600)
        assert actions == []
        assert wt.workers._pid_alive(proc.pid)
        assert (wt.workers.STOP_SIGNALS_DIR / rec["worker_id"]).exists()
    finally:
        proc.terminate()
        proc.wait()


def test_reap_released_workers_sigterms_past_ttl(wt):
    rec, proc = _released_worker(wt, "Q", released_age_s=7200)
    try:
        actions = wt.workers.reap_released_workers(ttl_s=3600, kill_grace_s=30)
        assert len(actions) == 1
        assert actions[0]["action"] == "sigterm"
        assert actions[0]["worker_id"] == rec["worker_id"]
        assert _wait_gone(proc.pid)
        # SIGTERM only, not yet SIGKILL -- the grace window hasn't elapsed, so
        # the sentinel (only dropped once the process is confirmed dead) and
        # the row's gc_kill_sent_at marker are both still in place.
        data = wt.workers._load()
        row = next(r for r in data["workers"] if r["worker_id"] == rec["worker_id"])
        assert row.get("gc_kill_sent_at")
    finally:
        try:
            proc.terminate()
            proc.wait()
        except Exception:
            pass


@pytest.fixture
def run_worker(wt, monkeypatch):
    """A worker launched by `wt run` with no service: a real child process,
    one ticket finished, its turn over. Never told to stop."""
    monkeypatch.setenv("WATCHTOWER_DAEMON_PID", str(wt.tmp / "no-daemon.pid"))
    wt.config.set_auto_drain("Q", False)
    proc = subprocess.Popen(["sleep", "30"])
    log = wt.tmp / "q-run.log"
    log.write_text('{"type":"result"}\n')
    wt.workers.record_worker(proc.pid, "Q", "claude", "q-run", str(wt.tmp),
                             str(log), fifo="stdin.fifo")
    wt.workers.note_ticket_done("q-run")

    def patch(**fields):
        with wt.workers._WorkersFileLock():
            data = wt.workers._load()
            data["workers"][0].update(fields)
            wt.workers._save(data)

    def end(*steps):
        """Run the helper; step N happens during its Nth wait. Returns its
        result and, per wait, (seconds asked for, process alive)."""
        real_sleep, seen = time.sleep, []

        def step(seconds):
            seen.append((seconds, wt.workers._pid_alive(proc.pid)))
            if len(seen) <= len(steps):
                steps[len(seen) - 1]()
            assert len(seen) < 60, "the helper never finished"
            real_sleep(0.05)
        with monkeypatch.context() as m:
            m.setattr(wt.workers.time, "sleep", step)
            result = wt.workers.end_unserviced_worker(
                "q-run", quiet_s=0, poll_s=1, held_poll_s=9)
        return result, seen
    yield SimpleNamespace(proc=proc, log=log, patch=patch, end=end,
                          alive=lambda: wt.workers._pid_alive(proc.pid))
    proc.kill()
    proc.wait()


def test_unserviced_worker_ends_after_its_turn_without_a_stop(wt, run_worker):
    """WT-197: the agent need not claim again to be told to stop; seen live,
    one finished without that claim and stayed open."""
    run_worker.log.write_text('{"type":"assistant"}\n')
    result, seen = run_worker.end(
        lambda: run_worker.log.write_text('{"type":"result"}\n'))
    assert result == "gone" and not run_worker.alive()
    assert seen[:2] == [(1, True), (1, True)]  # open turn, then detached first


def test_unserviced_worker_marked_rebound_by_its_first_claim_still_ends(wt, run_worker):
    run_worker.patch(rebound_at="2026-12-25T00:00:00Z")
    assert run_worker.end()[0] == "gone" and not run_worker.alive()


def test_unserviced_helper_spares_continued_and_serviced_workers(
    wt, run_worker, monkeypatch,
):
    run_worker.patch(launched_pid=1)  # continued under a pid we did not launch
    assert run_worker.end()[0] == "gone" and run_worker.alive()
    run_worker.patch(launched_pid=run_worker.proc.pid)
    from watchtower import stages
    monkeypatch.setattr(stages, "daemon_running", lambda: True)
    assert run_worker.end()[0] == "service" and run_worker.alive()


@pytest.mark.parametrize("origin", ["system", "worker"])
def test_unserviced_worker_keeps_a_question_for_an_hour_of_silence(
    wt, run_worker, monkeypatch, origin,
):
    """Held as a claim (GitHub queues) or parked (local): either way it waits,
    and the question outlives the process."""
    item = wt.q.enqueue(project="Q", note="needs a decision")
    wt.q.claim_by_ref(item["ref"], "q-run")
    wt.q.block(item["ref"], "q-run", "Which option?", "Investigated", origin=origin)
    old = time.time() - wt.workers.RELEASED_TTL_S - 60

    def an_hour_passes():
        os.utime(run_worker.log, (old, old))
        monkeypatch.setenv("WATCHTOWER_PARK_GRACE_S", "0")  # the park aged too
    result, seen = run_worker.end(lambda: None, an_hour_passes)
    assert result == "gone" and not run_worker.alive()
    assert seen[:2] == [(9, True), (9, True)]
    after = wt.q.get(item["ref"])
    assert after["needs_input"] and after["block_question"] == "Which option?"


def test_unserviced_run_not_over_while_starting_or_draining(wt, run_worker):
    row = wt.workers._load()["workers"][0]
    assert wt.workers._run_is_over(row)
    assert not wt.workers._run_is_over(dict(row, tickets_done=0))
    wt.config.set_auto_drain("Q", True)
    assert not wt.workers._run_is_over(row)
    assert wt.workers._run_is_over(dict(row, released_at="2026-12-25T00:00:00Z"))


@pytest.mark.parametrize("service", [False, True])
def test_launch_leaves_a_helper_only_without_a_service(wt, monkeypatch, service):
    from watchtower import stages
    monkeypatch.setenv("WATCHTOWER_UNSERVICED_EXIT", "on")
    monkeypatch.setattr(stages, "daemon_running", lambda: service)
    launched = []
    monkeypatch.setattr(wt.workers.subprocess, "Popen",
                        lambda argv, **kw: launched.append((argv, kw)))
    assert wt.workers.watch_unserviced_worker("q-run") is not service
    assert [a[-1] for a, _ in launched] == ([] if service else ["q-run"])
    assert all(kw["start_new_session"] for _, kw in launched)


@pytest.mark.parametrize("reason,quiet_s,spared", [
    ("silent_claim", 60, True),     # working again after the release
    ("silent_claim", 7200, False),  # really stuck
    ("", 60, False),                # other releases keep the plain TTL
])
def test_reaper_spares_a_silent_release_that_works_again(wt, reason, quiet_s, spared):
    """WT-202: SIGTERM landed 9 minutes into a resumed turn."""
    rec, proc = _released_worker(wt, "Q", released_age_s=7200)
    try:
        log = wt.tmp / f"{proc.pid}.log"
        log.write_text("{}")
        os.utime(log, (time.time() - quiet_s,) * 2)
        with wt.workers._WorkersFileLock():
            data = wt.workers._load()
            data["workers"][0]["release_reason"] = reason
            wt.workers._save(data)
        actions = wt.workers.reap_released_workers(ttl_s=3600, kill_grace_s=30)
        assert [a["action"] for a in actions] == ([] if spared else ["sigterm"])
        assert wt.workers._load()["workers"][0]["released_at"]
    finally:
        proc.terminate()
        proc.wait()


def test_reap_released_workers_signals_duplicate_rows_once(wt):
    """Two registry rows for one worker/pid must yield one SIGTERM and one
    action (the activity log showed every GC_RELEASED line twice)."""
    rec, proc = _released_worker(wt, "Q", released_age_s=7200)
    try:
        with wt.workers._WorkersFileLock():
            data = wt.workers._load()
            row = next(r for r in data["workers"]
                       if r["worker_id"] == rec["worker_id"])
            data["workers"].append(dict(row))
            wt.workers._save(data)
        actions = wt.workers.reap_released_workers(ttl_s=3600, kill_grace_s=30)
        assert len(actions) == 1
        rows = [r for r in wt.workers._load()["workers"]
                if r["worker_id"] == rec["worker_id"]]
        assert len(rows) == 2
        assert all(r.get("gc_kill_sent_at") for r in rows)
    finally:
        try:
            proc.terminate()
            proc.wait()
        except Exception:
            pass


def test_reap_released_workers_lists_park_owners_once_per_pass(wt, monkeypatch):
    """Each _fresh_park_owners call lists every ticket in every queue; calling
    it per released row under the workers lock pegged the daemon at 100% CPU
    (95 released rows, 2026-10-05). One call per pass, however many rows."""
    pairs = [_released_worker(wt, "Q", released_age_s=7200) for _ in range(3)]
    calls = []
    monkeypatch.setattr(
        wt.workers, "_fresh_park_owners",
        lambda now: calls.append(now) or {pairs[0][0]["worker_id"]})
    try:
        actions = wt.workers.reap_released_workers(ttl_s=3600, kill_grace_s=30)
        assert len(calls) == 1
        # The park owner is still spared; the other two are reaped.
        assert sorted(a["worker_id"] for a in actions) == sorted(
            rec["worker_id"] for rec, _ in pairs[1:])
    finally:
        for _, proc in pairs:
            try:
                proc.terminate()
                proc.wait()
            except Exception:
                pass


def test_reaper_queue_reads_leave_worker_lock_available(wt, monkeypatch):
    """OPS-436: queue readers must not invert defer's queue -> worker order."""
    import fcntl

    rec, proc = _released_worker(wt, "Q", released_age_s=7200)
    discover = wt.workers._fresh_park_owners

    def discover_without_worker_lock(now):
        with open(wt.workers.WORKERS_FILE.with_suffix(".lock"), "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            fcntl.flock(lock, fcntl.LOCK_UN)
        return discover(now)

    monkeypatch.setattr(wt.workers, "_fresh_park_owners", discover_without_worker_lock)
    try:
        actions = wt.workers.reap_released_workers(ttl_s=3600)
        assert [action["worker_id"] for action in actions] == [rec["worker_id"]]
    finally:
        proc.terminate()
        proc.wait()


def test_reap_released_workers_ignores_worker_released_gate(wt):
    """The GC pass must collect a released worker that every OTHER staffing
    path (live_worker_count, notify_workers, ...) correctly hides via
    _worker_released() -- gating the reaper the same way would mean it can
    never collect the workers it exists to collect (GH issue #1)."""
    rec, proc = _released_worker(wt, "Q", released_age_s=7200)
    try:
        assert wt.workers.live_worker_count("Q") == 0  # hidden everywhere else
        actions = wt.workers.reap_released_workers(ttl_s=3600)
        assert [a["worker_id"] for a in actions] == [rec["worker_id"]]
    finally:
        try:
            proc.terminate()
            proc.wait()
        except Exception:
            pass


def test_reap_released_workers_sigkills_after_grace(wt, monkeypatch):
    rec, proc = _released_worker(
        wt, "Q", released_age_s=7200, kill_sent_age_s=120,
    )
    # SIGTERM was "sent" (backdated) but the process ignored it (sleep does).
    try:
        actions = wt.workers.reap_released_workers(ttl_s=3600, kill_grace_s=30)
        assert len(actions) == 1
        assert actions[0]["action"] == "sigkill"
        assert _wait_gone(proc.pid)
        assert not (wt.workers.STOP_SIGNALS_DIR / rec["worker_id"]).exists()
    finally:
        try:
            proc.terminate()
            proc.wait()
        except Exception:
            pass


def test_reap_released_workers_cleans_up_already_dead(wt):
    """A released worker whose process already exited (no signal needed) still
    gets its orphaned sentinel swept -- via sweep_orphan_stop_signals(), which
    reap_released_workers() leaves to run right after it every reconcile tick."""
    dead = _dead_worker(wt, "Q")
    with wt.workers._WorkersFileLock():
        data = wt.workers._load()
        for row in data["workers"]:
            if row["worker_id"] == dead["worker_id"]:
                row["released_at"] = time.strftime(
                    "%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - 7200)
                )
        wt.workers._save(data)
    (wt.workers.STOP_SIGNALS_DIR).mkdir(parents=True, exist_ok=True)
    (wt.workers.STOP_SIGNALS_DIR / dead["worker_id"]).touch()

    actions = wt.workers.reap_released_workers(ttl_s=3600)
    assert actions == []  # nothing alive to signal
    swept = wt.workers.sweep_orphan_stop_signals()
    assert dead["worker_id"] in swept
    assert not (wt.workers.STOP_SIGNALS_DIR / dead["worker_id"]).exists()


def test_sweep_orphan_stop_signals_keeps_live_worker_sentinel(wt):
    rec, proc = _released_worker(wt, "Q", released_age_s=10)
    try:
        swept = wt.workers.sweep_orphan_stop_signals()
        assert rec["worker_id"] not in swept
        assert (wt.workers.STOP_SIGNALS_DIR / rec["worker_id"]).exists()
    finally:
        proc.terminate()
        proc.wait()


def test_reconcile_once_reaps_and_sweeps(wt):
    rec, proc = _released_worker(
        wt, "Q", released_age_s=wt.workers.RELEASED_TTL_S + 60,
    )
    try:
        result = wt.workers.reconcile_once()
        assert [a["worker_id"] for a in result["reaped"]] == [rec["worker_id"]]
        assert _wait_gone(proc.pid)
    finally:
        try:
            proc.terminate()
            proc.wait()
        except Exception:
            pass


def _set_row(wt, worker_id, **fields):
    with wt.workers._WorkersFileLock():
        data = wt.workers._load()
        for row in data["workers"]:
            if row["worker_id"] == worker_id:
                row.update(fields)
        wt.workers._save(data)


def _row(wt, worker_id):
    return next(
        r for r in wt.workers._load()["workers"] if r["worker_id"] == worker_id
    )


@pytest.mark.parametrize("released_age_s", [10, 7200])
def test_reap_recovers_release_time_from_legacy_sentinel(wt, released_age_s):
    """Pre-TTL releases (or a crash before the registry write) have only a
    sentinel. They still need a bounded lifetime, measured from that file."""
    rec, proc = _released_worker(wt, "Q", released_age_s=released_age_s)
    worker_id = rec["worker_id"]
    _set_row(wt, worker_id, released_at="")
    now = int(time.time())
    released_at = time.strftime(
        "%Y-%m-%dT%H:%M:%SZ", time.gmtime(now - released_age_s),
    )
    sentinel = wt.workers.STOP_SIGNALS_DIR / worker_id
    os.utime(sentinel, (now - released_age_s, now - released_age_s))
    try:
        actions = wt.workers.reap_released_workers(ttl_s=3600, now=now)
        assert _row(wt, worker_id)["released_at"] == released_at
        if released_age_s >= 3600:
            assert [a["action"] for a in actions] == ["sigterm"]
            assert _wait_gone(proc.pid)
        else:
            assert actions == []
            assert proc.poll() is None
    finally:
        proc.terminate()
        proc.wait()


def test_reap_legacy_release_survives_sentinel_consumption_and_honors_grace(wt, monkeypatch):
    rec, proc = _released_worker(wt, "Q", released_age_s=10)
    worker_id = rec["worker_id"]
    _set_row(wt, worker_id, released_at="")
    now = int(time.time())
    sentinel = wt.workers.STOP_SIGNALS_DIR / worker_id
    os.utime(sentinel, (now - 10, now - 10))
    signals = []
    monkeypatch.setattr(
        wt.workers, "_signal_worker",
        lambda pid, sig: signals.append((pid, sig)) or "pid",
    )
    try:
        assert wt.workers.reap_released_workers(ttl_s=3600, now=now) == []
        sentinel.unlink()  # the worker consumes its one-shot stop instruction
        term_at = now + 3600
        actions = wt.workers.reap_released_workers(ttl_s=3600, now=term_at)
        assert [a["action"] for a in actions] == ["sigterm"]
        assert wt.workers.reap_released_workers(
            ttl_s=3600, kill_grace_s=30, now=term_at + 29,
        ) == []
        actions = wt.workers.reap_released_workers(
            ttl_s=3600, kill_grace_s=30, now=term_at + 30,
        )
        assert [a["action"] for a in actions] == ["sigkill"]
        assert signals == [(proc.pid, 15), (proc.pid, 9)]
    finally:
        proc.terminate()
        proc.wait()


@pytest.mark.parametrize("sentinel_state", ["missing", "directory", "unreadable"])
def test_reap_never_invents_release_without_sentinel_evidence(wt, monkeypatch, sentinel_state):
    rec, proc = _released_worker(wt, "Q", released_age_s=7200)
    worker_id = rec["worker_id"]
    _set_row(wt, worker_id, released_at="")
    sentinel = wt.workers.STOP_SIGNALS_DIR / worker_id
    if sentinel_state == "unreadable":
        original_stat = Path.stat

        def stat(path, *args, **kwargs):
            if path == sentinel:
                raise PermissionError("unreadable sentinel")
            return original_stat(path, *args, **kwargs)

        monkeypatch.setattr(Path, "stat", stat)
    else:
        sentinel.unlink()
        if sentinel_state == "directory":
            sentinel.mkdir()
    try:
        assert wt.workers.reap_released_workers(ttl_s=3600) == []
        assert not _row(wt, worker_id).get("released_at")
        assert proc.poll() is None
    finally:
        proc.terminate()
        proc.wait()


def test_reap_sentinel_mtime_does_not_replace_durable_release_time(wt):
    rec, proc = _released_worker(wt, "Q", released_age_s=10)
    worker_id = rec["worker_id"]
    released_at = _row(wt, worker_id)["released_at"]
    sentinel = wt.workers.STOP_SIGNALS_DIR / worker_id
    old = time.time() - 7200
    os.utime(sentinel, (old, old))
    try:
        assert wt.workers.reap_released_workers(ttl_s=3600) == []
        assert _row(wt, worker_id)["released_at"] == released_at
        assert proc.poll() is None
    finally:
        proc.terminate()
        proc.wait()


@pytest.mark.parametrize("identity", ["mismatch", "unknown"])
def test_reap_legacy_sentinel_still_requires_pid_identity(wt, monkeypatch, identity):
    rec, proc = _released_worker(wt, "Q", released_age_s=7200)
    worker_id = rec["worker_id"]
    _set_row(wt, worker_id, released_at="")
    sentinel = wt.workers.STOP_SIGNALS_DIR / worker_id
    old = time.time() - 7200
    os.utime(sentinel, (old, old))
    monkeypatch.setattr(wt.workers, "_worker_pid_identity", lambda w, pid: identity)
    try:
        assert wt.workers.reap_released_workers(ttl_s=3600) == []
        assert _row(wt, worker_id)["released_at"]
        assert proc.poll() is None
        assert bool(_row(wt, worker_id).get("gc_skipped")) == (identity == "mismatch")
    finally:
        proc.terminate()
        proc.wait()


@pytest.mark.parametrize("kill_sent_age_s", [None, 120])
def test_reap_released_workers_never_signals_a_reused_pid(wt, kill_sent_age_s):
    """A record can outlive its process (rebound rows are kept forever), and
    Linux hosts wrap pid_max within days. Once the pid belongs to someone else
    the reaper must neither SIGTERM nor SIGKILL it -- the same pid-identity
    rule the release path already enforces."""
    rec, proc = _released_worker(
        wt, "Q", released_age_s=7200, kill_sent_age_s=kill_sent_age_s,
    )
    _set_row(wt, rec["worker_id"], pid_started="Mon Jan  1 00:00:00 2024")
    try:
        actions = wt.workers.reap_released_workers(ttl_s=3600, kill_grace_s=30)
        assert actions == []
        time.sleep(0.2)
        assert proc.poll() is None, "reaper signalled a process it did not own"
        assert _row(wt, rec["worker_id"]).get("gc_skipped") == "pid_reused"
        log = (wt.tmp / "activity.log").read_text()
        assert log.count("GC_SKIPPED") == 1
        # Marked once, never re-evaluated or re-logged on later ticks.
        wt.workers.reap_released_workers(ttl_s=3600, kill_grace_s=30)
        assert (wt.tmp / "activity.log").read_text().count("GC_SKIPPED") == 1
        assert proc.poll() is None
    finally:
        proc.terminate()
        proc.wait()


def test_reap_released_workers_legacy_row_without_start_token(wt):
    """Rows recorded before pid_started existed fall back to an argv check:
    a pid whose command is not the worker's engine is never signalled."""
    rec, proc = _released_worker(wt, "Q", released_age_s=7200)
    _set_row(wt, rec["worker_id"], pid_started="")  # argv is `sleep`, not claude
    try:
        assert wt.workers.reap_released_workers(ttl_s=3600) == []
        time.sleep(0.2)
        assert proc.poll() is None
    finally:
        proc.terminate()
        proc.wait()


def _group_members(pgid):
    out = subprocess.run(
        ["ps", "-Ao", "pid=,pgid=,stat="], capture_output=True, text=True,
    ).stdout
    members = []
    for line in out.splitlines():
        parts = line.split()
        if len(parts) >= 3 and int(parts[1]) == pgid and not parts[2].startswith("Z"):
            members.append(int(parts[0]))
    return members


def test_reap_released_workers_takes_the_whole_process_group(wt):
    """Workers are spawned as session leaders; an engine's MCP servers and tool
    subprocesses share its process group. Signalling only the leader orphans
    them -- the pile-up GH issue #1 is about -- so the reaper signals the group."""
    leader = subprocess.Popen(
        ["sh", "-c", "sleep 60 & sleep 60 & wait"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    try:
        deadline = time.time() + 5
        while len(_group_members(leader.pid)) < 3 and time.time() < deadline:
            time.sleep(0.05)
        assert len(_group_members(leader.pid)) >= 3
        rec = wt.workers.record_worker(
            leader.pid, "Q", "claude", f"q-group-{leader.pid}",
            str(wt.tmp), str(wt.tmp / "group.log"),
        )
        _set_row(
            wt, rec["worker_id"],
            released_at=time.strftime(
                "%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - 7200)
            ),
        )
        actions = wt.workers.reap_released_workers(ttl_s=3600)
        assert [a["action"] for a in actions] == ["sigterm"]
        assert actions[0]["scope"] == "group"
        leader.wait(timeout=5)
        deadline = time.time() + 5
        while _group_members(leader.pid) and time.time() < deadline:
            time.sleep(0.05)
        assert _group_members(leader.pid) == []
    finally:
        try:
            os.killpg(leader.pid, 9)
        except OSError:
            pass
        leader.wait()


def test_reap_released_workers_spares_a_shared_process_group(wt):
    """A worker that is NOT its own group leader (e.g. a rebound continuation
    living in someone's terminal) gets a pid-only signal, never killpg --
    the group belongs to someone else. Here that group is pytest's own."""
    rec, proc = _released_worker(wt, "Q", released_age_s=7200)
    try:
        actions = wt.workers.reap_released_workers(ttl_s=3600)
        assert actions[0]["scope"] == "pid"
        assert _wait_gone(proc.pid)
    finally:
        try:
            proc.terminate()
            proc.wait()
        except Exception:
            pass


def test_list_workers_dead_rebound_row_with_reused_pid_reads_dead(wt):
    """Rebound rows survive pruning. If the pid is later reused, the row must
    not read alive -- otherwise it counts toward staffing (and the reaper
    would treat an unrelated process as the worker)."""
    proc = _spawn_sleeper()
    try:
        rec = wt.workers.record_worker(
            proc.pid, "Q", "claude", "q-rebound", str(wt.tmp),
            str(wt.tmp / "rb.log"),
        )
        _set_row(
            wt, rec["worker_id"],
            rebound_at="2026-09-01T00:00:00Z",
            pid_started="Mon Jan  1 00:00:00 2024",
        )
        row = next(
            w for w in wt.workers.list_workers() if w["worker_id"] == "q-rebound"
        )
        assert row["alive"] is False
        assert wt.workers.live_worker_count("Q") == 0
    finally:
        proc.terminate()
        proc.wait()


# =========================================================== tracking & cleanup
def test_prune_drops_dead_and_unlinks_fifo(wt):
    dead = _dead_worker(wt, "Q")
    fifo = dead["fifo"]
    assert os.path.exists(fifo)
    wt.workers.list_workers(prune=True)  # prune removes dead from the store
    # A subsequent read no longer contains the dead worker, and its FIFO is gone.
    assert not any(r["worker_id"] == dead["worker_id"]
                   for r in wt.workers.list_workers())
    assert not os.path.exists(fifo)


def test_counts_accurate_mixed(wt):
    _live_worker(wt, "Q")
    _live_worker(wt, "Q")
    _dead_worker(wt, "Q")
    assert wt.workers.live_worker_count("Q") == 2
    counts = wt.workers.worker_counts(prune=False)
    assert counts["Q"]["live"] == 2


def test_record_worker_stores_fifo_and_session_id(wt):
    rec = wt.workers.record_worker(
        os.getpid(), "Q", "claude", "q-x", str(wt.tmp), "log.txt", fifo="/tmp/x.stdin",
    )
    assert rec["fifo"] == "/tmp/x.stdin"
    assert "fifo" in rec


# ================================================================= build / config
def test_build_claude_is_stream_json_no_goal(wt):
    argv = wt.workers.build_drain_command("Q", "claude", "q-1", "/repo")
    assert "stream-json" in argv
    assert "--input-format" in argv
    assert not any("Drain the Q" in a for a in argv)  # goal not in argv


def test_build_codex_passes_auto_compact_limit(wt, tmp_path, monkeypatch):
    f = tmp_path / "sd.json"
    f.write_text('{"worker_auto_compact_k": 200}')
    monkeypatch.setattr(wt.config, "CCC_SPAWN_DEFAULTS_FILE", f)
    wt.config.set_codex_transport("Q", "exec")
    argv = wt.workers.build_drain_command("Q", "codex", "q-1", "/repo")
    assert argv[argv.index("-c") + 1] == "model_auto_compact_token_limit=200000"
    f.write_text("{}")
    argv = wt.workers.build_drain_command("Q", "codex", "q-1", "/repo")
    assert "model_auto_compact_token_limit=250000" in argv


def test_build_codex_has_goal_in_argv(wt):
    wt.config.set_codex_transport("Q", "exec")
    argv = wt.workers.build_drain_command("Q", "codex", "q-1", "/repo")
    assert argv[:2] == ["codex", "exec"]
    assert "--dangerously-bypass-approvals-and-sandbox" in argv
    goal = argv[-1]
    assert "Drain the Q" in goal
    assert "live stdin" not in goal.lower()
    assert "full warm context" not in goal
    assert "whenever you wake" not in goal
    assert "released from queue staffing" not in goal
    assert "native codex thread goal" in goal.lower()
    assert "complete this queue's drain goal" not in goal.lower()
    assert "native goal control" not in goal.lower()
    assert "after the idle audit" in goal.lower()


def test_build_grok_uses_supported_one_shot_json_mode(wt):
    argv = wt.workers.build_drain_command("Q", "grok", "q-1", "/repo")

    assert argv[:2] == ["grok", "-p"]
    assert "--input-format" not in argv
    assert argv[argv.index("--output-format") + 1] == "streaming-json"
    assert "--always-approve" in argv
    assert "Drain the Q" in argv[2]
    assert "one-shot run (grok)" in argv[2]


def test_build_devin_is_one_shot_print_without_claude_flags(wt):
    """devin exits 2 on Claude's --input-format; it needs its own one-shot
    print command (the 2026-09-18 CCC devin fallback loop)."""
    argv = wt.workers.build_drain_command("Q", "devin", "q-1", "/repo", model="swe-2")

    assert argv[:2] == ["devin", "-p"]
    assert "Drain the Q" in argv[2]
    assert "--input-format" not in argv
    assert "--output-format" not in argv
    assert "--verbose" not in argv
    assert argv[argv.index("--permission-mode") + 1] == "dangerous"
    assert argv[argv.index("--respect-workspace-trust") + 1] == "false"
    assert argv[argv.index("--model") + 1] == "swe-2"
    assert "--effort" not in argv
    assert "devin" in wt.workers._ONE_SHOT_ENGINES
    assert "(devin -p)" in argv[2]


def _devin_store(wt, rows):
    """A minimal devin sessions.db with the prompt_history rows given as
    (session_id, content, timestamp)."""
    import sqlite3
    db = Path(os.environ["WATCHTOWER_DEVIN_SESSIONS_DB"])
    conn = sqlite3.connect(db)
    conn.execute(
        "CREATE TABLE prompt_history (id INTEGER PRIMARY KEY AUTOINCREMENT, "
        "content TEXT NOT NULL, timestamp INTEGER NOT NULL, "
        "session_id TEXT NOT NULL, is_shell INTEGER NOT NULL DEFAULT 0)"
    )
    conn.executemany(
        "INSERT INTO prompt_history (session_id, content, timestamp) "
        "VALUES (?, ?, ?)",
        rows,
    )
    conn.commit()
    conn.close()


def test_resolve_devin_session_id_matches_the_exact_worker(wt):
    """devin -p prints no session id (WATCHTOWER-32); the drain goal in
    devin's prompt_history links worker -> session. A worker id that is a
    prefix of another must not steal its session."""
    goal = wt.workers.drain_goal("Q", "q-devin-1", "/repo", engine="devin")
    other = wt.workers.drain_goal("Q", "q-devin-12", "/repo", engine="devin")
    _devin_store(wt, [
        ("patch-macadamia", goal, 100),
        ("elated-chalk", other, 200),
        ("user-chat", "what does Your worker id is mean?", 300),
    ])

    assert wt.workers.resolve_devin_session_id("q-devin-1") == "patch-macadamia"
    assert wt.workers.resolve_devin_session_id("q-devin-12") == "elated-chalk"
    assert wt.workers.resolve_devin_session_id("q-devin-9") == ""


def test_resolve_devin_session_id_without_a_store_is_empty(wt):
    assert wt.workers.resolve_devin_session_id("q-devin-1") == ""


def _devin_lock(wt, slug, pid):
    """Write devin's per-session lock file (it holds the owning pid)."""
    d = wt.workers._devin_cli_locks_dirs()[0]
    d.mkdir(parents=True, exist_ok=True)
    (d / f"{slug}.lock").write_text(f"{pid}\n")


def _fake_ps(wt, monkeypatch, procs):
    """Stand in for `ps`: ``{pid: (ppid, command)}``."""
    monkeypatch.setattr(wt.workers, "_ps_snapshot", lambda: dict(procs))


def test_current_devin_session_id_walks_up_the_parent_chain(wt, monkeypatch):
    """WATCHTOWER-33: devin exports no session env var, so a `wt add` from
    inside one had no submitter to notify. The lock file devin writes holds
    the session's pid, so our own ancestry names the session we're in --
    `wt` runs as devin's grandchild (devin -> shell -> wt), so a direct pid
    match is the exception, not the rule."""
    _devin_lock(wt, "patch-macadamia", 4001)
    _fake_ps(wt, monkeypatch, {
        5003: (5002, "python3"),
        5002: (4001, "zsh"),
        4001: (1, "/Users/x/.local/bin/devin"),
    })
    assert (
        wt.workers.current_devin_session_id(pid=5003)
        == "devincli-patch-macadamia"
    )


def test_current_devin_session_id_ignores_a_stale_lock(wt, monkeypatch):
    """Devin never prunes its lock files (199 of 201 on the dev machine held
    dead pids) and macOS recycles pids, so a bare pid match would eventually
    name a stranger's session as a ticket's filer. Only a pid that is still
    a live `devin` counts."""
    _devin_lock(wt, "long-gone", 4001)
    _fake_ps(wt, monkeypatch, {
        5003: (4001, "python3"),
        4001: (1, "Google Chrome Helper"),  # pid recycled away from devin
    })
    assert wt.workers.current_devin_session_id(pid=5003) == ""


def test_current_devin_session_id_outside_devin_is_empty(wt, monkeypatch):
    """The common case: not a devin session at all. A live devin exists, but
    it is not an ancestor of ours, so nothing is claimed."""
    assert wt.workers.current_devin_session_id() == ""  # no locks at all
    _devin_lock(wt, "someone-else", 4001)
    _fake_ps(wt, monkeypatch, {
        5003: (5002, "python3"), 5002: (1, "zsh"), 4001: (1, "devin"),
    })
    assert wt.workers.current_devin_session_id(pid=5003) == ""


def test_current_devin_session_id_survives_a_junk_lock(wt, monkeypatch):
    _devin_lock(wt, "empty", "")
    _devin_lock(wt, "not-a-pid", "banana")
    _devin_lock(wt, "real-one", 4001)
    _fake_ps(wt, monkeypatch, {5003: (4001, "python3"), 4001: (1, "devin")})
    assert (
        wt.workers.current_devin_session_id(pid=5003) == "devincli-real-one"
    )


def test_current_devin_session_id_stops_on_a_pid_cycle(wt, monkeypatch):
    """A malformed ps snapshot must not hang the walk."""
    _devin_lock(wt, "unreachable", 4001)
    _fake_ps(wt, monkeypatch, {
        5003: (5002, "python3"), 5002: (5003, "zsh"), 4001: (1, "devin"),
    })
    assert wt.workers.current_devin_session_id(pid=5003) == ""


def test_list_workers_backfills_a_devin_session_from_its_store(wt):
    log = wt.tmp / "q-devin-1.log"
    log.write_text("plain text, no session id line\n")
    wt.workers.record_worker(
        os.getpid(), "Q", "devin", "q-devin-1", str(wt.tmp), str(log),
    )
    goal = wt.workers.drain_goal("Q", "q-devin-1", "/repo", engine="devin")
    _devin_store(wt, [("patch-macadamia", goal, 100)])

    rows = wt.workers.list_workers(prune=False)

    assert [w["session_id"] for w in rows] == ["patch-macadamia"]


def test_resolve_target_finds_a_live_worker_by_devin_session_slug(wt):
    """A devin ticket's claimed_session_id is a slug, not a UUID; wt comment
    targets it first, so it must resolve to the live worker."""
    import watchtower.messages as messages
    log = wt.tmp / "q-devin-1.log"
    log.write_text("")
    wt.workers.record_worker(
        os.getpid(), "Q", "devin", "q-devin-1", str(wt.tmp), str(log),
        session_id="patch-macadamia",
    )

    resolved = messages.resolve_target("patch-macadamia", include_recent=False)

    assert resolved["kind"] == "worker"
    assert resolved["engine"] == "devin"
    assert resolved["worker"]["worker_id"] == "q-devin-1"


def test_comment_warns_when_queued_for_an_unsessioned_one_shot_worker(wt):
    import watchtower.cli as cli
    log = wt.tmp / "q-devin-1.log"
    log.write_text("")
    wt.workers.record_worker(
        os.getpid(), "Q", "devin", "q-devin-1", str(wt.tmp), str(log),
    )

    warning = cli._unsessioned_target_warning("q-devin-1")

    assert "one-shot devin worker with no session id" in warning
    assert "wt outbox ls" in warning


def test_build_antigravity_uses_its_stream_json_contract(wt):
    argv = wt.workers.build_drain_command("Q", "antigravity", "q-1", "/repo")

    assert argv[:2] == ["antigravity", "-p="]
    assert argv[argv.index("--input-format") + 1] == "stream-json"
    assert argv[argv.index("--output-format") + 1] == "stream-json"
    assert "--permission-mode" not in argv


def test_antigravity_fifo_payload_uses_its_event_schema(wt):
    payload = json.loads(
        wt.workers._stream_json_user_line("drain this queue", engine="antigravity")
    )

    assert payload == {
        "event": "user",
        "message": {"content": "drain this queue"},
    }


def test_drain_goal_content(wt):
    goal = wt.workers.drain_goal("Q", "q-7", "/repo")
    assert "Q" in goal and "q-7" in goal and "/repo" in goal
    assert "claim" in goal.lower()
    # New FIFO model: end-turn-on-empty, no sleep-loop.
    assert "end" in goal.lower()
    # Per-queue learnings: read at spawn, update at drain-completion.
    assert "learnings/Q.md" in goal
    # WT-101: Resume Check / Idle Protocol detail moved to the shared runbook
    # -- the prompt keeps only a one-line trigger pointing at it by path.
    assert "RESUME CHECK" in goal
    assert "IDLE" in goal
    assert "stdin is a live input channel" in goal
    assert "full warm context" in goal
    assert "whenever you wake" in goal
    assert "released from queue staffing" in goal
    assert "complete this queue's drain goal" not in goal.lower()
    runbook = str(wt.workers._WORKER_RUNBOOK_PATH)
    # One trigger each for Resume Check, Idle, and the STOP SIGNAL learnings
    # hand-off (WATCHTOWER-11: a recycle must update learnings before exit).
    assert goal.count(runbook) == 3
    # Push policy must not override queue-specific ticket instructions such as
    # a client queue's "commit and push main" workflow.
    assert "Do not push unless explicitly asked" not in goal
    assert "claimed ticket's worker instructions" in goal
    assert "git push origin HEAD" in goal
    assert "leave commits local" not in goal


def test_run_once_goal_uses_ticket_push_policy(wt):
    goal = wt.workers.run_once_goal("Q", "q-8", "Q-12", "/repo")
    assert "Q-12" in goal and "q-8" in goal and "/repo" in goal
    assert "Do not push unless explicitly asked" not in goal
    assert "claimed ticket's worker instructions" in goal
    assert "git push origin HEAD" in goal
    assert "leave commits local" not in goal


def test_worker_goals_preserve_remote_gates_and_document_local_deployment(wt):
    for goal in (
        wt.workers.drain_goal("OPS", "ops-1", "/repo"),
        wt.workers.run_once_goal("OPS", "ops-2", "OPS-12", "/repo"),
    ):
        assert "git push origin HEAD" in goal
        assert "SHA origin/BRANCH" in goal
        assert "intentionally local-only" in goal
        assert "no configured Git remote" in goal
        assert "installed service runs directly from that checkout" in goal
        assert "A missing or inaccessible remote alone is insufficient" in goal
        assert "verify live adoption before closing with the SHA" in goal


def test_goals_tell_worker_to_announce_the_ticket(wt):
    # WATCHTOWER-28: a transcript that jumps from claim JSON to tool calls is
    # unreadable; both goals must ask for a plain-language restatement first.
    for goal in (
        wt.workers.drain_goal("Q", "q-7", "/repo"),
        wt.workers.run_once_goal("Q", "q-8", "Q-12", "/repo"),
    ):
        assert "ANNOUNCE THE TICKET" in goal
        assert "in your own words" in goal


def test_worker_runbook_exists_and_covers_both_protocols(wt):
    text = wt.workers._WORKER_RUNBOOK_PATH.read_text()
    assert "## Resume Check" in text and "## Idle Protocol" in text
    assert "wt find" in text and "claimed_by" in text  # Resume Check detail
    assert "60 lines" in text or "~60" in text  # Idle Protocol detail


def test_config_is_reconcile_source_and_default_off(wt):
    # auto_drain defaults OFF (backlog until opt-in)
    assert wt.config.auto_drain("FRESH") is False
    # a queue only appears to reconcile once it has a config entry
    wt.config.set_auto_drain("Q", True)
    assert "Q" in wt.config.all_queues()


def test_peek_next_non_mutating(wt):
    wt.q.enqueue(project="Q", note="first")
    peeked = wt.q.peek_next(project="Q")
    assert peeked and peeked["status"] == "open"
    # peek must not claim — the item is still claimable.
    claimed = wt.q.claim_next("w1", project="Q")
    assert claimed["ref"] == peeked["ref"]


def test_scoped_first_staffing_reads_only_open_rows_and_named_blockers(wt, monkeypatch):
    wt.config.set_auto_drain("Q", True)
    blocker = wt.q.enqueue(project="OTHER", note="prerequisite")
    wt.q.enqueue(project="Q", note="depends", blocked_by=[blocker["ref"]],
                 repo_path="/ticket/repo")
    wt.q.enqueue(project="Q", note="closed history")
    wt.q.close("Q-2", resolution="done")

    def no_archive_read(*args, **kwargs):
        pytest.fail("scoped first staffing loaded the full store")

    with monkeypatch.context() as scoped:
        scoped.setattr(wt.q, "_load_unlocked", no_archive_read)
        waiting = wt.workers.reconcile_once(dry_run=True, only_queue="Q")
        assert not waiting["spawned"]
        assert wt.q.peek_next(project="Q") is None

    wt.q.close(blocker["ref"], resolution="done")
    with monkeypatch.context() as scoped:
        scoped.setattr(wt.q, "_load_unlocked", no_archive_read)
        ready = wt.workers.reconcile_once(dry_run=True, only_queue="Q")
        assert ready["spawn_plans"][0]["claimable_depth"] == 1
        assert [row["repo_path"] for row in ready["spawned"]] == ["/ticket/repo"]
    assert wt.q.claim_next("w1", project="Q")["ref"] == "Q-1"


def test_repo_path_config_priority(wt, monkeypatch):
    wt.config.set_auto_drain("Q", True)
    wt.config.set_repo_path("Q", "/configured/path")
    wt.q.enqueue(project="Q", note="work")
    monkeypatch.setattr(wt.q, "peek_next",
                        lambda **kwargs: pytest.fail("peeked past configured repo"))
    r = wt.workers.reconcile_once(dry_run=True)
    spawned = [s for s in r["spawned"] if s["queue"] == "Q"]
    assert spawned and spawned[0]["repo_path"] == "/configured/path"


# ============================================ fable-model guard (WT-89)
def test_is_fable_model_matches_variants(wt):
    f = wt.workers._is_fable_model
    assert f("fable")
    assert f("Fable")
    assert f("fable-5")
    assert f("claude-fable-5")
    assert f("CLAUDE-FABLE-5")
    assert not f("sonnet-5")
    assert not f("claude-sonnet-5")
    assert not f("opus")
    assert not f("")


def test_spawn_workers_rejects_fable_model(wt, capsys):
    """spawn_workers strips a fable model and warns on stderr."""
    wt.config.set_auto_drain("Q", True)
    wt.config.set_model("Q", "claude-fable-5")
    wt.q.enqueue(project="Q", note="work")
    r = wt.workers.reconcile_once(dry_run=True)
    spawned = [s for s in r["spawned"] if s["queue"] == "Q"]
    assert spawned
    assert spawned[0].get("model", "") == "", "fable model should be stripped from spawned record"
    assert "--model" not in spawned[0].get("argv", []), "fable model must not appear in argv"
    err = capsys.readouterr().err
    assert "fable" in err.lower() and "refusing" in err.lower()


def test_spawn_workers_includes_engine_and_model_in_record(wt):
    """spawn_workers dry-run records carry engine and model (when non-fable)."""
    wt.config.set_auto_drain("Q", True)
    # Explicit engine so this doesn't depend on whichever bare default
    # config.engine() resolves to (WT-105: that default is now
    # availability-guarded against codex being on PATH, which varies by
    # machine) -- this test only cares that engine/model land in the record.
    wt.config.set_engine("Q", "claude")
    wt.config.set_model("Q", "claude-sonnet-5")
    wt.q.enqueue(project="Q", note="work")
    r = wt.workers.reconcile_once(dry_run=True)
    spawned = [s for s in r["spawned"] if s["queue"] == "Q"]
    assert spawned
    rec = spawned[0]
    assert rec.get("engine") == "claude"
    assert rec.get("model") == "claude-sonnet-5"


def test_spawn_workers_resolves_claude_opus_5_alias(wt):
    """A user-friendly alias is expanded to the canonical id before spawning."""
    wt.config.set_auto_drain("Q", True)
    wt.config.set_engine("Q", "claude")
    wt.config.set_model("Q", "opus-5")
    wt.q.enqueue(project="Q", note="work")
    r = wt.workers.reconcile_once(dry_run=True)
    spawned = [s for s in r["spawned"] if s["queue"] == "Q"]
    assert spawned
    rec = spawned[0]
    assert rec.get("engine") == "claude"
    assert rec.get("model") == "claude-opus-5"
    argv = rec.get("argv", [])
    assert "--model" in argv
    assert argv[argv.index("--model") + 1] == "claude-opus-5"


def test_spawn_run_once_worker_logs_spawn(wt, monkeypatch):
    """WT-103: the "drain once" play button's spawn must land a SPAWN row in
    the activity log, same as a reconcile-driven spawn -- otherwise the
    action leaves no trace at all."""
    wt.config.set_auto_drain("Q", False)
    item = wt.q.enqueue(project="Q", note="work")
    ref = item["ref"]

    class FakeProc:
        pid = 999999

    monkeypatch.setattr(wt.workers.subprocess, "Popen", lambda *a, **k: FakeProc())
    monkeypatch.setattr(wt.workers, "write_to_worker_fifo", lambda *a, **k: True)

    rec = wt.workers.spawn_run_once_worker("Q", ref)
    assert rec["queue"] == "Q"
    assert rec["ref"] == ref

    log_content = (wt.tmp / "activity.log").read_text()
    assert "SPAWN" in log_content
    assert f"run-once for {ref}" in log_content
    assert "cause=manual_or_run_once" in log_content
    assert "reconcile_id=manual-" in log_content

    # WT-116 effort is queue-level policy, not a single-ticket override.
    with pytest.raises(TypeError):
        wt.workers.spawn_run_once_worker("Q", ref, effort="low")


def test_spawn_run_once_kimi_uses_resolved_binary_and_prompt_position(wt, monkeypatch):
    """Kimi needs its prompt immediately after ``-p`` and may not be on PATH."""
    wt.config.set_engine("Q", "kimi")
    item = wt.q.enqueue(project="Q", note="work")
    captured = []

    class FakeProc:
        pid = 999998

    def fake_popen(argv, **kwargs):
        captured.extend(argv)
        return FakeProc()

    monkeypatch.setattr(wt.workers.subprocess, "Popen", fake_popen)

    wt.workers.spawn_run_once_worker("Q", item["ref"])

    assert captured[0] == wt.workers._resolve_engine_bin("kimi")
    assert captured[captured.index("-p") + 1].startswith("Fix ticket Q-1")


# ============================================ cache-TTL staleness (warm vs cold)
def _age_worker_log(wt, rec, seconds):
    """Backdate a worker's log mtime so it reads as idle for `seconds`."""
    log = rec.get("log")
    old = time.time() - seconds
    os.utime(log, (old, old))
    test_activity = rec.get("_test_activity_path")
    if test_activity:
        os.utime(test_activity, (old, old))


def test_notify_pushes_to_warm_worker(wt):
    """A worker idle WITHIN the cache TTL is warm -> gets the FIFO push."""
    rec = _live_worker(wt, "Q")
    _age_worker_log(wt, rec, wt.workers.WARM_TTL_S - 30)  # warm
    assert wt.workers.notify_workers("Q", "wake warm") == 1


def test_notify_still_pushes_worker_after_cache_ttl(wt):
    """Cache coldness does not strand new queue work before release eligibility."""
    rec = _live_worker(wt, "Q")
    _age_worker_log(wt, rec, wt.workers.WARM_TTL_S + 60)  # cold
    assert wt.workers.notify_workers("Q", "new work") == 1


def test_notify_skips_worker_already_released_from_queue(wt):
    rec = _live_worker(wt, "Q")
    wt.workers.request_stop(rec["worker_id"])

    assert wt.workers.notify_workers("Q", "new work") == 0


def test_release_floor_is_30_minutes_for_claude(wt):
    """Losing Claude's five-minute cache is not permission to release it."""
    rec = _live_worker(wt, "Q")
    _age_worker_log(wt, rec, wt.workers.WARM_TTL_S + 60)

    assert wt.workers.release_idle_workers(queue="Q") == []
    assert not (wt.workers.STOP_SIGNALS_DIR / rec["worker_id"]).exists()


def test_release_idle_claude_worker_without_killing_session(
    wt, no_real_message_delivery
):
    rec = _live_worker(wt, "Q")
    _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)

    released = wt.workers.release_idle_workers(queue="Q")

    assert [row["worker_id"] for row in released] == [rec["worker_id"]]
    assert (wt.workers.STOP_SIGNALS_DIR / rec["worker_id"]).exists()
    assert wt.workers._pid_alive(os.getpid())
    assert wt.workers.live_worker_count("Q") == 0
    assert wt.workers.worker_counts()["Q"] == {"total": 1, "live": 0}
    # WATCHTOWER-31: release sends the worker nothing. Messaging a verified
    # idle (cache-cold) session would buy a full-price turn just to say stop.
    assert not _fifo_pending(wt._readers[-1])
    assert released[0]["_release_transport"] == "none"
    assert no_real_message_delivery == []
    assert wt.q.claim_next(rec["worker_id"], project="Q") == {"stop": True}
    assert not (wt.workers.STOP_SIGNALS_DIR / rec["worker_id"]).exists()
    # The one-shot signal is gone, but durable detachment keeps this live
    # conversation out of queue staffing while unrelated work continues.
    assert wt.workers.live_worker_count("Q") == 0
    assert wt.workers.worker_counts()["Q"] == {"total": 1, "live": 0}


def test_reconcile_replaces_released_staffing_without_killing_old_session(wt, monkeypatch):
    wt.config.set_auto_drain("Q", True)
    wt.config.set_desired_workers("Q", 1)
    wt.q.enqueue(project="Q", note="new work")
    rec = _live_worker(wt, "Q")
    _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)
    spawned = []

    def fake_spawn(queue, n=1, **kwargs):
        row = {
            "worker_id": "q-replacement", "queue": queue, "pid": 12345,
            "engine": kwargs.get("engine", "claude"),
        }
        spawned.append(row)
        return [row]

    monkeypatch.setattr(wt.workers, "spawn_workers", fake_spawn)

    result = wt.workers.reconcile_once()

    assert [row["worker_id"] for row in result["released"]] == [rec["worker_id"]]
    assert [row["worker_id"] for row in result["spawned"]] == ["q-replacement"]
    assert spawned and wt.workers._pid_alive(os.getpid())


def test_release_spares_claude_worker_with_fresh_transcript_activity(wt, monkeypatch):
    """A stale spawn log is not idle proof when Claude's transcript is live."""
    sid = "22222222-2222-2222-2222-222222222222"
    claude_home = wt.tmp / "claude-home"
    transcript_dir = claude_home / "projects" / "-tmp-project"
    transcript_dir.mkdir(parents=True)
    (transcript_dir / f"{sid}.jsonl").write_text('{"type":"user"}\n')
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(claude_home))
    log = wt.tmp / "claude-silent.log"
    log.write_text("")
    fifo, fd = wt.workers._make_stdin_fifo(log)
    wt._readers.append(fd)
    rec = wt.workers.record_worker(
        os.getpid(), "Q", "claude", "q-claude-silent", str(wt.tmp), str(log),
        fifo=fifo or "", session_id=sid,
    )
    _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)

    assert wt.workers.release_idle_workers(queue="Q") == []
    assert not (wt.workers.STOP_SIGNALS_DIR / rec["worker_id"]).exists()


def test_release_marks_idle_worker_without_killing_process(wt):
    """Lifecycle release preserves the conversation and operating process."""
    child = subprocess.Popen(["sleep", "30"])
    log = wt.tmp / "cold.log"
    log.write_text("")
    fifo, fd = wt.workers._make_stdin_fifo(log)
    wt._readers.append(fd)
    sid = "44444444-4444-4444-4444-444444444444"
    transcript_dir = wt.tmp / "claude-home" / "projects" / "-test-project"
    transcript_dir.mkdir(parents=True, exist_ok=True)
    transcript = transcript_dir / f"{sid}.jsonl"
    transcript.write_text('{"type":"user"}\n')
    rec = wt.workers.record_worker(
        child.pid, "Q", "claude", "q-cold", str(wt.tmp), str(log), fifo=fifo or "",
        session_id=sid,
    )
    rec["_test_activity_path"] = str(transcript)
    try:
        _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)
        released = wt.workers.release_idle_workers(queue="Q")
        assert any(r["worker_id"] == "q-cold" for r in released)
        assert child.poll() is None
        assert (wt.workers.STOP_SIGNALS_DIR / "q-cold").exists()
    finally:
        child.terminate()
        child.wait(timeout=5)


def test_reap_spares_warm_worker(wt):
    rec = _live_worker(wt, "Q")
    _age_worker_log(wt, rec, wt.workers.WARM_TTL_S - 30)  # warm
    assert wt.workers.reap_stale_workers(queue="Q") == []


def test_reap_spares_codex_worker_with_fresh_rollout_activity(wt, monkeypatch):
    """A stale WT log is not idle proof when the Codex rollout is active."""
    child = subprocess.Popen(["sleep", "30"])
    log = wt.tmp / "codex-silent.log"
    log.write_text("")
    sid = "11111111-1111-1111-1111-111111111111"
    codex_home = wt.tmp / "codex-home"
    rollout_dir = codex_home / "sessions" / "2026" / "07" / "16"
    rollout_dir.mkdir(parents=True)
    rollout = rollout_dir / f"rollout-2026-07-16T00-00-00-{sid}.jsonl"
    rollout.write_text('{"type":"event_msg"}\n')
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    rec = wt.workers.record_worker(
        child.pid, "Q", "codex", "q-codex-silent", str(wt.tmp), str(log),
        session_id=sid,
    )
    try:
        _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)

        assert wt.workers.reap_stale_workers(queue="Q") == []
        assert child.poll() is None
    finally:
        child.terminate()
        child.wait(timeout=5)


def test_release_sends_nothing_into_idle_codex_session(wt, monkeypatch):
    """WATCHTOWER-31: the stop sentinel is the whole release; a message into
    a cache-cold session costs a full uncached turn for nothing."""
    import watchtower.messages as messages

    sent = []
    monkeypatch.setattr(
        messages, "send",
        lambda target, text, **kw: sent.append((target, text)) or {"ok": True},
    )
    sid = "33333333-3333-3333-3333-333333333333"
    codex_home = wt.tmp / "codex-home"
    rollout_dir = codex_home / "sessions" / "2026" / "07" / "16"
    rollout_dir.mkdir(parents=True)
    rollout = rollout_dir / f"rollout-2026-07-16T00-00-00-{sid}.jsonl"
    rollout.write_text('{"type":"event_msg"}\n')
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    log = wt.tmp / "codex-idle.log"
    log.write_text("")
    rec = wt.workers.record_worker(
        os.getpid(), "Q", "codex", "q-codex-idle", str(wt.tmp), str(log),
        session_id=sid,
    )
    _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)
    old = time.time() - wt.workers.RELEASE_IDLE_S - 60
    os.utime(rollout, (old, old))

    released = wt.workers.release_idle_workers(queue="Q")

    assert [row["worker_id"] for row in released] == [rec["worker_id"]]
    assert sent == []
    assert (wt.workers.STOP_SIGNALS_DIR / rec["worker_id"]).exists()
    assert wt.workers._pid_alive(os.getpid())


def test_reap_spares_cold_worker_with_active_ticket(wt):
    """A stale log is not proof of idleness while the worker owns work."""
    child = subprocess.Popen(["sleep", "30"])
    log = wt.tmp / "active-cold.log"
    log.write_text("")
    rec = wt.workers.record_worker(
        child.pid, "Q", "codex", "q-active-cold", str(wt.tmp), str(log)
    )
    try:
        item = wt.q.enqueue(project="Q", note="long-running work")
        wt.q.claim_by_ref(item["ref"], rec["worker_id"])
        _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)

        assert wt.workers.reap_stale_workers(queue="Q") == []
        assert child.poll() is None
    finally:
        child.terminate()
        child.wait(timeout=5)


def test_reap_spares_worker_owned_by_claimed_session_id(wt):
    child = subprocess.Popen(["sleep", "30"])
    log = wt.tmp / "active-session-cold.log"
    log.write_text("")
    session_id = "11111111-1111-1111-1111-111111111111"
    rec = wt.workers.record_worker(
        child.pid, "Q", "codex", "q-session-owner", str(wt.tmp), str(log),
        session_id=session_id,
    )
    try:
        item = wt.q.enqueue(project="Q", note="session-owned work")
        wt.q.claim_by_ref(item["ref"], "old-worker-alias", session_uuid=session_id)
        _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)

        assert wt.workers.reap_stale_workers(queue="Q") == []
        assert child.poll() is None
    finally:
        child.terminate()
        child.wait(timeout=5)


def test_release_spares_worker_with_blocked_ticket(wt):
    child = subprocess.Popen(["sleep", "30"])
    log = wt.tmp / "blocked-cold.log"
    log.write_text("")
    rec = wt.workers.record_worker(
        child.pid, "Q", "codex", "q-blocked-cold", str(wt.tmp), str(log)
    )
    item = wt.q.enqueue(project="Q", note="needs a decision")
    wt.q.claim_by_ref(item["ref"], rec["worker_id"])
    wt.q.block(item["ref"], rec["worker_id"], "Which option?", "Investigated")
    try:
        _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)

        assert wt.workers.release_idle_workers(queue="Q") == []
        assert child.poll() is None
        assert not (wt.workers.STOP_SIGNALS_DIR / rec["worker_id"]).exists()
    finally:
        child.terminate()
        child.wait(timeout=5)


def _live_worker_with_real_child(wt, queue, wid, *, engine="claude"):
    """Like ``_live_worker``, but backed by a genuinely separate, killable
    child process instead of this test process's own pid -- needed to prove
    ``release_idle_workers`` never terminates the conversation. Still gives
    it a real session_id + transcript file so it clears the same
    authoritative-activity checks a real worker would, unlike a bare
    ``record_worker`` call (which leaves those reasons in play regardless
    of ticket-ownership state and would mask what's actually being tested).
    """
    log = wt.tmp / f"{wid}.log"
    log.write_text("")
    sid = f"22222222-2222-2222-2222-{abs(hash(wid)) % 10**12:012d}"
    transcript_dir = wt.tmp / "claude-home" / "projects" / "-test-project"
    transcript_dir.mkdir(parents=True, exist_ok=True)
    transcript = transcript_dir / f"{sid}.jsonl"
    transcript.write_text('{"type":"user"}\n')
    child = subprocess.Popen(["sleep", "30"])
    rec = wt.workers.record_worker(
        child.pid, queue, engine, wid, str(wt.tmp), str(log), session_id=sid,
    )
    rec["_test_activity_path"] = str(transcript)
    return child, rec


def test_release_reclaims_worker_blocked_past_the_ceiling(wt):
    """A worker holding ONLY blocked ticket(s) is spared indefinitely up to
    RELEASED_TTL_S, then released like any other idle worker -- `wt answer`
    still reaches the same session afterward via the headless resume fork
    (messages.deliver), so nothing is lost by letting this worker go."""
    child, rec = _live_worker_with_real_child(wt, "Q", "q-blocked-past-ceiling")
    item = wt.q.enqueue(project="Q", note="needs a decision")
    wt.q.claim_by_ref(item["ref"], rec["worker_id"])
    wt.q.block(item["ref"], rec["worker_id"], "Which option?", "Investigated")
    try:
        _age_worker_log(wt, rec, wt.workers.RELEASED_TTL_S + 60)

        released = wt.workers.release_idle_workers(queue="Q")
        assert [r["worker_id"] for r in released] == [rec["worker_id"]]
        # Release never terminates the conversation -- the process stays up
        # so a live FIFO nudge still works right up until the separate
        # reap_released_workers() TTL, and resume works even after that.
        assert child.poll() is None
    finally:
        child.terminate()
        child.wait(timeout=5)


def test_release_still_spares_worker_with_one_blocked_one_active_ticket(wt):
    """The ceiling only applies when EVERY owned ticket is blocked. A worker
    also holding a genuinely in-progress (non-blocked) ticket must stay
    preserved past the ceiling too -- releasing it would abandon real,
    unblocked work, not just an answerable question."""
    child, rec = _live_worker_with_real_child(wt, "Q", "q-mixed-blocked")
    blocked_item = wt.q.enqueue(project="Q", note="needs a decision")
    wt.q.claim_by_ref(blocked_item["ref"], rec["worker_id"])
    wt.q.block(blocked_item["ref"], rec["worker_id"], "Which option?", "Investigated")
    active_item = wt.q.enqueue(project="Q", note="still being worked")
    wt.q.claim_by_ref(active_item["ref"], rec["worker_id"])
    try:
        _age_worker_log(wt, rec, wt.workers.RELEASED_TTL_S + 60)

        assert wt.workers.release_idle_workers(queue="Q") == []
        assert child.poll() is None
    finally:
        child.terminate()
        child.wait(timeout=5)


def test_global_reap_fails_closed_per_queue(wt, monkeypatch):
    children = []
    records = []
    codex_home = wt.tmp / "codex-home"
    rollout_dir = codex_home / "sessions" / "2026" / "07" / "16"
    rollout_dir.mkdir(parents=True)
    monkeypatch.setenv("CODEX_HOME", str(codex_home))
    for index, queue in enumerate(("BROKEN", "HEALTHY"), start=1):
        child = subprocess.Popen(["sleep", "30"])
        children.append(child)
        log = wt.tmp / f"{queue.lower()}-cold.log"
        log.write_text("")
        sid = f"66666666-6666-6666-6666-{index:012d}"
        rollout = rollout_dir / f"rollout-{sid}.jsonl"
        rollout.write_text('{"type":"event_msg"}\n')
        rec = wt.workers.record_worker(
            child.pid, queue, "codex", f"{queue.lower()}-cold",
            str(wt.tmp), str(log), session_id=sid,
        )
        rec["_test_activity_path"] = str(rollout)
        records.append(rec)
        _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)
    warm = subprocess.Popen(["sleep", "30"])
    children.append(warm)
    warm_log = wt.tmp / "warm.log"
    warm_log.write_text("")
    wt.workers.record_worker(
        warm.pid, "WARM", "codex", "warm-worker", str(wt.tmp), str(warm_log)
    )

    calls = []

    def strict_items(*, project=None, fresh=False, strict=False, **kwargs):
        calls.append((project, fresh, strict))
        if project == "BROKEN":
            raise RuntimeError("backend unavailable")
        return []

    monkeypatch.setattr(wt.q, "list_items", strict_items)
    try:
        released = wt.workers.release_idle_workers()
        assert [row["worker_id"] for row in released] == ["healthy-cold"]
        assert children[0].poll() is None
        assert calls == [
            ("BROKEN", True, True),
            ("HEALTHY", True, True),
        ]
    finally:
        for child in children:
            if child.poll() is None:
                child.terminate()
            child.wait(timeout=5)


def test_reap_fails_closed_when_file_queue_is_corrupt(wt):
    child = subprocess.Popen(["sleep", "30"])
    log = wt.tmp / "corrupt-store-cold.log"
    log.write_text("")
    rec = wt.workers.record_worker(
        child.pid, "Q", "codex", "q-corrupt-store", str(wt.tmp), str(log)
    )
    _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)
    wt.q._resolve_store_path().write_text("{not-json")

    try:
        assert wt.workers.release_idle_workers(queue="Q") == []
        assert child.poll() is None
    finally:
        child.terminate()
        child.wait(timeout=5)


# ===================================== lifecycle audit + spawn causality (CCC-592)
def _activity_lines(wt, verb):
    path = wt.tmp / "activity.log"
    if not path.exists():
        return []
    return [line for line in path.read_text().splitlines() if f"  {verb}" in line]


def test_idle_threshold_crossing_logs_complete_correlated_bundle(wt):
    rec = _live_worker(wt, "Q")
    _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)

    released = wt.workers.release_idle_workers(queue="Q")

    assert [row["worker_id"] for row in released] == [rec["worker_id"]]
    candidate = _activity_lines(wt, "IDLE_CANDIDATE")
    signals = _activity_lines(wt, "IDLE_SIGNAL")
    decisions = _activity_lines(wt, "IDLE_DECISION")
    releases = _activity_lines(wt, "RELEASE")
    assert len(candidate) == 1
    assert "worker_id=" + rec["worker_id"] in candidate[0]
    assert "effective_source=watchtower_stdout" in candidate[0]
    assert "floor_s=1800" in candidate[0]
    evaluation_id = candidate[0].split("evaluation_id=", 1)[1].split()[0]
    assert signals
    assert all(f"evaluation_id={evaluation_id}" in line for line in signals)
    assert any("signal=pid_alive value=true" in line for line in signals)
    assert any("signal=queue_read value=success" in line for line in signals)
    assert any("signal=pid_signal_planned value=false" in line for line in signals)
    assert len(decisions) == 1
    assert f"evaluation_id={evaluation_id}" in decisions[0]
    assert "decision=RELEASE" in decisions[0]
    assert "release_id=" in decisions[0]
    assert len(releases) == 1
    assert f"evaluation_id={evaluation_id}" in releases[0]
    assert "pid_signalled=false" in releases[0]
    assert "stop_sentinel=true" in releases[0]
    assert "released_at=" in releases[0]


def test_identical_idle_preserve_evaluation_is_suppressed(wt):
    rec = _live_worker(wt, "Q")
    item = wt.q.enqueue(project="Q", note="still working")
    wt.q.claim_by_ref(item["ref"], rec["worker_id"])
    _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)

    assert wt.workers.release_idle_workers(queue="Q") == []
    assert wt.workers.release_idle_workers(queue="Q") == []

    assert len(_activity_lines(wt, "IDLE_CANDIDATE")) == 1
    decisions = _activity_lines(wt, "IDLE_DECISION")
    assert len(decisions) == 1
    assert "decision=PRESERVE" in decisions[0]
    assert "owned_by_worker" in decisions[0]


def test_changed_idle_evidence_emits_new_complete_bundle(wt):
    rec = _live_worker(wt, "Q")
    item = wt.q.enqueue(project="Q", note="still working")
    wt.q.claim_by_ref(item["ref"], rec["worker_id"])
    _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)
    assert wt.workers.release_idle_workers(queue="Q") == []

    wt.q.block(item["ref"], rec["worker_id"], "Need a decision", "Investigated")
    assert wt.workers.release_idle_workers(queue="Q") == []

    assert len(_activity_lines(wt, "IDLE_CANDIDATE")) == 2
    decisions = _activity_lines(wt, "IDLE_DECISION")
    assert len(decisions) == 2
    assert "blocked_ticket" not in decisions[0]
    assert "blocked_ticket" in decisions[1]


def test_idle_candidate_with_fresh_activity_logs_active_again(wt):
    rec = _live_worker(wt, "Q")
    item = wt.q.enqueue(project="Q", note="still working")
    wt.q.claim_by_ref(item["ref"], rec["worker_id"])
    _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)
    assert wt.workers.release_idle_workers(queue="Q") == []

    Path(rec["log"]).touch()
    assert wt.workers.release_idle_workers(queue="Q") == []

    active_again = _activity_lines(wt, "ACTIVE_AGAIN")
    assert len(active_again) == 1
    assert "worker_id=" + rec["worker_id"] in active_again[0]
    assert "effective_source=watchtower_stdout" in active_again[0]
    assert "staffing_attached=true" in active_again[0]


def test_idle_queue_read_failure_logs_all_fail_closed_evidence(wt, monkeypatch):
    rec = _live_worker(wt, "Q")
    _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)

    def fail_read(**kwargs):
        raise RuntimeError("backend unavailable")

    monkeypatch.setattr(wt.q, "list_items", fail_read)
    assert wt.workers.release_idle_workers(queue="Q") == []

    signals = _activity_lines(wt, "IDLE_SIGNAL")
    assert any(
        "signal=queue_read value=error" in line
        and "backend unavailable" in line
        for line in signals
    )
    decision = _activity_lines(wt, "IDLE_DECISION")[0]
    assert "decision=PRESERVE" in decision
    assert "queue_read_error" in decision


def test_missing_authoritative_activity_evidence_preserves_worker(wt):
    rec = _live_worker(wt, "Q")
    Path(rec["log"]).unlink()
    Path(rec["_test_activity_path"]).unlink()

    assert wt.workers.release_idle_workers(max_idle_s=0, queue="Q") == []

    decision = _activity_lines(wt, "IDLE_DECISION")[0]
    assert "decision=PRESERVE" in decision
    assert "activity_evidence_missing" in decision
    assert not (wt.workers.STOP_SIGNALS_DIR / rec["worker_id"]).exists()


def test_missing_session_identity_preserves_stale_worker(wt):
    log = wt.tmp / "sessionless.log"
    log.write_text("")
    rec = wt.workers.record_worker(
        os.getpid(), "Q", "claude", "q-sessionless",
        str(wt.tmp), str(log),
    )
    _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)

    assert wt.workers.release_idle_workers(queue="Q") == []

    decision = _activity_lines(wt, "IDLE_DECISION")[0]
    assert "decision=PRESERVE" in decision
    assert "session_identity_missing" in decision


def test_unknown_engine_preserves_stale_worker(wt):
    log = wt.tmp / "unknown-engine.log"
    log.write_text("")
    rec = wt.workers.record_worker(
        os.getpid(), "Q", "mystery", "q-unknown-engine",
        str(wt.tmp), str(log),
        session_id="55555555-5555-5555-5555-555555555555",
    )
    _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)

    assert wt.workers.release_idle_workers(queue="Q") == []

    decision = _activity_lines(wt, "IDLE_DECISION")[0]
    assert "decision=PRESERVE" in decision
    assert "authoritative_activity_unknown" in decision


def _antigravity_worker(wt, monkeypatch, wid):
    """An antigravity worker whose conversation store is the AGY CLI's
    per-session SQLite db (``conversations/<sid>.db`` + WAL sidecars)."""
    home = wt.tmp / "agy-home"
    monkeypatch.setenv("WATCHTOWER_ANTIGRAVITY_HOME", str(home))
    sid = "f67fcf91-e571-49cb-aa4d-38fb4d841d3f"
    conv = home / "conversations"
    conv.mkdir(parents=True, exist_ok=True)
    db = conv / f"{sid}.db"
    db.write_text("")
    (conv / f"{sid}.db-wal").write_text("")
    log = wt.tmp / f"{wid}.log"
    log.write_text("")
    rec = wt.workers.record_worker(
        os.getpid(), "Q", "antigravity", wid, str(wt.tmp), str(log),
        session_id=sid,
    )
    rec["_test_activity_path"] = str(db)
    old = time.time() - (wt.workers.RELEASE_IDLE_S + 60)
    os.utime(conv / f"{sid}.db-wal", (old, old))
    return rec, conv / f"{sid}.db-shm"


def test_stale_antigravity_worker_is_released(wt, monkeypatch):
    """WATCHTOWER-36: AGY workers were PRESERVEd forever with
    authoritative_activity_unknown, so the dashboard showed them working
    days after their last turn."""
    rec, shm = _antigravity_worker(wt, monkeypatch, "q-agy-stale")
    _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)
    # A reader (CCC, sqlite3) touches the shared-memory index without any
    # conversation activity; it must not count as the worker being busy.
    shm.write_text("")

    released = wt.workers.release_idle_workers(queue="Q")

    assert [w["worker_id"] for w in released] == [rec["worker_id"]]
    signal = [
        line for line in _activity_lines(wt, "IDLE_SIGNAL")
        if "signal=antigravity_conversation" in line
    ]
    assert signal and "exists=true" in signal[0]


def test_active_antigravity_conversation_keeps_worker(wt, monkeypatch):
    rec, _ = _antigravity_worker(wt, monkeypatch, "q-agy-busy")
    os.utime(rec["log"], (time.time() - 7200,) * 2)
    Path(rec["_test_activity_path"]).touch()

    assert wt.workers.release_idle_workers(queue="Q") == []
    assert not (wt.workers.STOP_SIGNALS_DIR / rec["worker_id"]).exists()


def test_unknown_pid_identity_preserves_worker(wt):
    rec = _live_worker(wt, "Q")
    _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)
    data = wt.workers._load()
    data["workers"][0].pop("pid_started", None)
    wt.workers._save(data)

    assert wt.workers.release_idle_workers(queue="Q") == []

    decision = _activity_lines(wt, "IDLE_DECISION")[0]
    assert "decision=PRESERVE" in decision
    assert "pid_identity_unknown" in decision
    assert not (wt.workers.STOP_SIGNALS_DIR / rec["worker_id"]).exists()


def test_audit_bundle_write_failure_fails_closed(wt, monkeypatch):
    rec = _live_worker(wt, "Q")
    _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)
    monkeypatch.setattr(wt.q, "_log_many", lambda events: False)

    assert wt.workers.release_idle_workers(queue="Q") == []
    assert not (wt.workers.STOP_SIGNALS_DIR / rec["worker_id"]).exists()
    stored = wt.workers._load()["workers"][0]
    assert "released_at" not in stored


def test_release_stop_failure_stays_attached_and_retries(wt, monkeypatch):
    rec = _live_worker(wt, "Q")
    _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)
    blocked_stop_dir = wt.tmp / "not-a-directory"
    blocked_stop_dir.write_text("occupied")
    monkeypatch.setattr(wt.workers, "STOP_SIGNALS_DIR", blocked_stop_dir)

    assert wt.workers.release_idle_workers(queue="Q") == []
    stored = wt.workers._load()["workers"][0]
    assert "released_at" not in stored
    assert stored["lifecycle_audit"]["decision"] == "RELEASE_FAILED"
    assert len(_activity_lines(wt, "RELEASE_FAIL")) == 1

    blocked_stop_dir.unlink()
    released = wt.workers.release_idle_workers(queue="Q")
    assert [row["worker_id"] for row in released] == [rec["worker_id"]]
    assert len(_activity_lines(wt, "IDLE_CANDIDATE")) == 2


def test_active_again_log_failure_keeps_transition_retryable(wt, monkeypatch):
    rec = _live_worker(wt, "Q")
    item = wt.q.enqueue(project="Q", note="still working")
    wt.q.claim_by_ref(item["ref"], rec["worker_id"])
    _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)
    assert wt.workers.release_idle_workers(queue="Q") == []
    Path(rec["log"]).touch()
    Path(rec["_test_activity_path"]).touch()
    real_log_many = wt.q._log_many

    monkeypatch.setattr(
        wt.q,
        "_log_many",
        lambda events: (
            False if events and events[0][0] == "ACTIVE_AGAIN"
            else real_log_many(events)
        ),
    )
    assert wt.workers.release_idle_workers(queue="Q") == []
    assert wt.workers._load()["workers"][0]["lifecycle_audit"]["candidate"] is True

    monkeypatch.setattr(wt.q, "_log_many", real_log_many)
    assert wt.workers.release_idle_workers(queue="Q") == []
    assert len(_activity_lines(wt, "ACTIVE_AGAIN")) == 1


def test_release_log_failure_is_persisted_and_replayed(wt, monkeypatch):
    rec = _live_worker(wt, "Q")
    _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)
    real_log_many = wt.q._log_many

    monkeypatch.setattr(
        wt.q,
        "_log_many",
        lambda events: (
            False if events and events[0][0] == "RELEASE"
            else real_log_many(events)
        ),
    )
    released = wt.workers.release_idle_workers(queue="Q")
    assert released and released[0]["_release_log_written"] is False
    state = wt.workers._load()["workers"][0]["lifecycle_audit"]
    assert state["release_log_pending"]["detail"]
    assert _activity_lines(wt, "RELEASE") == []

    monkeypatch.setattr(wt.q, "_log_many", real_log_many)
    assert wt.workers.release_idle_workers(queue="Q") == []
    assert len(_activity_lines(wt, "RELEASE")) == 1
    state = wt.workers._load()["workers"][0]["lifecycle_audit"]
    assert "release_log_pending" not in state


def test_dead_worker_with_pending_release_log_is_not_pruned(wt, monkeypatch):
    child = subprocess.Popen(["sleep", "30"])
    log = wt.tmp / "pending-release.log"
    log.write_text("")
    fifo, fd = wt.workers._make_stdin_fifo(log)
    wt._readers.append(fd)
    sid = "77777777-7777-7777-7777-777777777777"
    transcript_dir = wt.tmp / "claude-home" / "projects" / "-test-project"
    transcript_dir.mkdir(parents=True, exist_ok=True)
    transcript = transcript_dir / f"{sid}.jsonl"
    transcript.write_text('{"type":"user"}\n')
    rec = wt.workers.record_worker(
        child.pid, "Q", "claude", "q-pending-release",
        str(wt.tmp), str(log), fifo=fifo or "", session_id=sid,
    )
    rec["_test_activity_path"] = str(transcript)
    _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)
    real_log_many = wt.q._log_many
    monkeypatch.setattr(
        wt.q,
        "_log_many",
        lambda events: (
            False if events and events[0][0] == "RELEASE"
            else real_log_many(events)
        ),
    )
    try:
        assert wt.workers.release_idle_workers(queue="Q")
        child.terminate()
        child.wait(timeout=5)
        rows = wt.workers.list_workers(prune=True)
        assert [row["worker_id"] for row in rows] == ["q-pending-release"]
        assert wt.workers._load()["workers"]

        monkeypatch.setattr(wt.q, "_log_many", real_log_many)
        wt.workers.release_idle_workers(queue="Q")
        wt.workers.list_workers(prune=True)
        assert wt.workers._load()["workers"] == []
    finally:
        if child.poll() is None:
            child.terminate()
            child.wait(timeout=5)


def test_normal_idle_release_never_signals_worker_pid(wt, monkeypatch):
    rec = _live_worker(wt, "Q")
    _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)
    real_kill = os.kill
    observed_signals = []

    def observing_kill(pid, sig):
        observed_signals.append(sig)
        return real_kill(pid, sig)

    monkeypatch.setattr(wt.workers.os, "kill", observing_kill)
    assert wt.workers.release_idle_workers(queue="Q")
    assert observed_signals
    assert set(observed_signals) == {0}


def test_reconcile_logs_correlated_release_replacement_plan_and_spawn(wt, monkeypatch):
    wt.config.set_auto_drain("Q", True)
    wt.config.set_desired_workers("Q", 1)
    wt.q.enqueue(project="Q", note="new work")
    rec = _live_worker(wt, "Q")
    _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)

    monkeypatch.setattr(
        wt.workers,
        "spawn_workers",
        lambda queue, n=1, **kwargs: [
            {
                "worker_id": "q-replacement",
                "queue": queue,
                "pid": 12345,
                "engine": kwargs.get("engine", "claude"),
            }
        ],
    )

    result = wt.workers.reconcile_once()

    assert [row["worker_id"] for row in result["released"]] == [rec["worker_id"]]
    plan = _activity_lines(wt, "SPAWN_PLAN")[0]
    spawn = next(
        line for line in _activity_lines(wt, "SPAWN")
        if "worker_id=q-replacement" in line
    )
    reconcile_id = plan.split("reconcile_id=", 1)[1].split()[0]
    release_id = result["released"][0]["_release_id"]
    assert "cause=release_replacement" in plan
    assert "requested=1" in plan
    assert f"release_ids=[\"{release_id}\"]" in plan
    assert f"reconcile_id={reconcile_id}" in spawn
    assert "cause=release_replacement" in spawn
    assert f"release_ids=[\"{release_id}\"]" in spawn
    assert f"previous_worker_ids=[\"{rec['worker_id']}\"]" in spawn


def test_release_without_claimable_work_logs_zero_spawn_plan(wt):
    wt.config.set_auto_drain("Q", True)
    wt.config.set_desired_workers("Q", 1)
    rec = _live_worker(wt, "Q")
    _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)

    result = wt.workers.reconcile_once()

    assert [row["worker_id"] for row in result["released"]] == [rec["worker_id"]]
    assert result["spawned"] == []
    plan = _activity_lines(wt, "SPAWN_PLAN")[0]
    assert "cause=release_replacement" in plan
    assert "claimable_depth=0" in plan
    assert "requested=0" in plan
    assert "zero_spawn_reason=no_claimable_work" in plan


def test_release_on_auto_drain_off_queue_logs_zero_spawn_plan(wt):
    wt.config.set_auto_drain("Q", False)
    rec = _live_worker(wt, "Q")
    _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)

    result = wt.workers.reconcile_once()

    assert result["released"]
    plan = _activity_lines(wt, "SPAWN_PLAN")[0]
    assert "requested=0" in plan
    assert "zero_spawn_reason=auto_drain_off" in plan


def test_release_with_remaining_staffing_logs_zero_spawn_plan(wt):
    wt.config.set_auto_drain("Q", True)
    wt.config.set_desired_workers("Q", 1)
    wt.q.enqueue(project="Q", note="work one")
    wt.q.enqueue(project="Q", note="work two")
    cold = _live_worker(wt, "Q")
    _live_worker(wt, "Q")
    _age_worker_log(wt, cold, wt.workers.RELEASE_IDLE_S + 60)

    result = wt.workers.reconcile_once()

    assert [row["worker_id"] for row in result["released"]] == [cold["worker_id"]]
    assert result["spawned"] == []
    plan = _activity_lines(wt, "SPAWN_PLAN")[0]
    assert "requested=0" in plan
    assert "zero_spawn_reason=staffing_sufficient_after_release" in plan


def test_mixed_deficit_links_only_incremental_replacement_spawn(wt, monkeypatch):
    wt.config.set_auto_drain("Q", True)
    wt.config.set_desired_workers("Q", 3)
    for number in range(3):
        wt.q.enqueue(project="Q", note=f"work {number}")
    cold = _live_worker(wt, "Q")
    _age_worker_log(wt, cold, wt.workers.RELEASE_IDLE_S + 60)

    def fake_spawn(queue, n=1, **kwargs):
        return [
            {
                "worker_id": f"q-new-{index}",
                "queue": queue,
                "pid": 12000 + index,
                "engine": "claude",
                "_spawn_index": index,
            }
            for index in range(n)
        ]

    monkeypatch.setattr(wt.workers, "spawn_workers", fake_spawn)
    result = wt.workers.reconcile_once()

    assert len(result["spawned"]) == 3
    assert [row["_spawn_cause"] for row in result["spawned"]] == [
        "release_replacement",
        "scale_up",
        "scale_up",
    ]
    assert result["spawned"][0]["_related_release_ids"]
    assert result["spawned"][1]["_related_release_ids"] == []
    assert result["spawned"][2]["_related_release_ids"] == []
    plan = result["spawn_plans"][0]
    assert plan["replacement_slots"] == 1
    assert plan["base_cause"] == "scale_up"


def test_spawn_plan_log_failure_is_reported_without_dropping_work(
    wt, monkeypatch, capsys
):
    wt.config.set_auto_drain("Q", True)
    wt.q.enqueue(project="Q", note="work")
    real_log = wt.q._log

    def selective_log(verb, detail, queue=""):
        if verb == "SPAWN_PLAN":
            return False
        return real_log(verb, detail, queue)

    monkeypatch.setattr(wt.q, "_log", selective_log)
    result = wt.workers.reconcile_once(dry_run=True)

    assert result["spawned"]
    assert result["spawn_plans"][0]["logged"] is False
    assert "failed to log SPAWN_PLAN for Q" in capsys.readouterr().err


def test_release_replacement_waits_for_plan_log_and_keeps_correlation(
    wt, monkeypatch
):
    wt.config.set_auto_drain("Q", True)
    wt.config.set_desired_workers("Q", 1)
    wt.q.enqueue(project="Q", note="work")
    cold = _live_worker(wt, "Q")
    _age_worker_log(wt, cold, wt.workers.RELEASE_IDLE_S + 60)
    real_log = wt.q._log
    spawn_calls = []

    def fake_spawn(queue, n=1, **kwargs):
        spawn_calls.append(n)
        return [
            {
                "worker_id": "q-replacement",
                "queue": queue,
                "pid": 12345,
                "engine": "claude",
                "_spawn_index": 0,
            }
        ]

    monkeypatch.setattr(wt.workers, "spawn_workers", fake_spawn)
    monkeypatch.setattr(
        wt.q,
        "_log",
        lambda verb, detail, queue="": (
            False if verb == "SPAWN_PLAN" else real_log(verb, detail, queue)
        ),
    )
    first = wt.workers.reconcile_once()
    assert first["released"]
    assert first["spawned"] == []
    assert spawn_calls == []
    state = wt.workers._load()["workers"][0]["lifecycle_audit"]
    assert state["spawn_plan_pending"]["replacement"] is True

    monkeypatch.setattr(wt.q, "_log", real_log)
    second = wt.workers.reconcile_once()
    assert spawn_calls == [1]
    assert second["spawned"][0]["_spawn_cause"] == "release_replacement"
    assert second["spawned"][0]["_related_release_ids"] == [
        first["released"][0]["_release_id"]
    ]


def test_mixed_dead_recovery_still_defers_unlogged_replacement_plan(
    wt, monkeypatch
):
    wt.config.set_auto_drain("Q", True)
    wt.config.set_desired_workers("Q", 2)
    wt.q.enqueue(project="Q", note="work one")
    wt.q.enqueue(project="Q", note="work two")
    cold = _live_worker(wt, "Q")
    _dead_worker(wt, "Q")
    _age_worker_log(wt, cold, wt.workers.RELEASE_IDLE_S + 60)
    real_log = wt.q._log
    spawn_calls = []
    monkeypatch.setattr(
        wt.workers,
        "spawn_workers",
        lambda queue, n=1, **kwargs: spawn_calls.append(n) or [],
    )
    monkeypatch.setattr(
        wt.q,
        "_log",
        lambda verb, detail, queue="": (
            False if verb == "SPAWN_PLAN" else real_log(verb, detail, queue)
        ),
    )

    result = wt.workers.reconcile_once()

    assert result["spawned"] == []
    assert spawn_calls == []
    assert result["spawn_plans"][0]["base_cause"] == "dead_worker_recovery"
    assert result["spawn_plans"][0]["replacement_slots"] == 1


def test_engine_activity_lookup_error_is_logged_and_preserved(wt, monkeypatch):
    rec = _live_worker(wt, "Q")
    _age_worker_log(wt, rec, wt.workers.RELEASE_IDLE_S + 60)
    monkeypatch.setattr(
        wt.workers,
        "_newest_matching_path",
        lambda paths: (None, "PermissionError: denied"),
    )

    assert wt.workers.release_idle_workers(queue="Q") == []

    signal = next(
        line for line in _activity_lines(wt, "IDLE_SIGNAL")
        if "signal=claude_transcript" in line
    )
    assert "PermissionError: denied" in signal
    decision = _activity_lines(wt, "IDLE_DECISION")[0]
    assert "authoritative_activity_unreadable" in decision


def test_partial_usage_fallback_preserves_failed_slot_causality(
    wt, monkeypatch
):
    wt.config.set_auto_drain("Q", True)
    wt.config.set_desired_workers("Q", 2)
    wt.config.set_engine("Q", "codex")
    wt.config.set_fallback_to_default_worker("Q", True)
    wt.q.enqueue(project="Q", note="work one")
    wt.q.enqueue(project="Q", note="work two")
    cold = _live_worker(wt, "Q")
    _age_worker_log(wt, cold, wt.workers.RELEASE_IDLE_S + 60)
    calls = []

    def fake_spawn(queue, n=1, engine="claude", launch_failures=None, **kwargs):
        calls.append((engine, n))
        if engine == "codex":
            launch_failures.append(
                {
                    "worker_id": "q-primary-failed",
                    "queue": queue,
                    "reason": "engine usage limit",
                    "_spawn_index": 1,
                }
            )
            return [
                {
                    "worker_id": "q-primary-ok",
                    "queue": queue,
                    "pid": 12000,
                    "engine": engine,
                    "_spawn_index": 0,
                }
            ]
        return [
            {
                "worker_id": "q-fallback-ok",
                "queue": queue,
                "pid": 12001,
                "engine": engine,
                "_spawn_index": 0,
            }
        ]

    monkeypatch.setattr(wt.workers, "spawn_workers", fake_spawn)
    result = wt.workers.reconcile_once()

    assert calls == [("codex", 2), ("claude", 1)]
    assert [row["_spawn_cause"] for row in result["spawned"]] == [
        "release_replacement",
        "scale_up",
    ]
    assert result["spawned"][0]["_related_release_ids"]
    assert result["spawned"][1]["_related_release_ids"] == []


@pytest.mark.parametrize(
    ("setup", "expected_cause"),
    [
        ("initial", "initial_staffing"),
        ("scale", "scale_up"),
        ("dead", "dead_worker_recovery"),
        ("manual", "manual_or_run_once"),
    ],
)
def test_reconcile_spawn_cause_classification(wt, setup, expected_cause):
    wt.config.set_auto_drain("Q", setup != "manual")
    wt.config.set_desired_workers("Q", 2 if setup == "scale" else 1)
    first = wt.q.enqueue(project="Q", note="work one")
    if setup == "scale":
        wt.q.enqueue(project="Q", note="work two")
        _live_worker(wt, "Q")
    elif setup == "dead":
        _dead_worker(wt, "Q")
    elif setup == "manual":
        wt.q.mark_runnable(first["ref"])

    wt.workers.reconcile_once(dry_run=True)

    plan = _activity_lines(wt, "SPAWN_PLAN")[0]
    spawn = _activity_lines(wt, "SPAWN")[0]
    assert f"cause={expected_cause}" in plan
    assert f"cause={expected_cause}" in spawn


# ===================================== cloud session-id resolution (WT-38)
def test_resolve_session_id_from_log(wt):
    """The cloud UUID is parsed from the stream-json init event in the log."""
    log = wt.tmp / "w.log"
    log.write_text(
        '{"type":"system","subtype":"init",'
        '"session_id":"c44f96bc-d720-49d3-a5e6-115426939f82"}\n'
        '{"type":"assistant","message":{}}\n'
    )
    assert (wt.workers.resolve_session_id_from_log(str(log))
            == "c44f96bc-d720-49d3-a5e6-115426939f82")


def test_resolve_session_id_from_codex_exec_log(wt):
    """Codex exec logs print the session id as text, not stream JSON."""
    log = wt.tmp / "codex.log"
    log.write_text(
        "OpenAI Codex v0.142.5\n"
        "--------\n"
        "session id: 019f23e3-ba0e-7ec1-949d-d72d3f590ad2\n"
        "--------\n"
    )
    assert (wt.workers.resolve_session_id_from_log(str(log))
            == "019f23e3-ba0e-7ec1-949d-d72d3f590ad2")


def test_resolve_session_id_from_kimi_log(wt):
    """kimi -p stream-json logs close with a session.resume_hint meta line;
    the session_-prefixed id is returned as-is (CCC indexes kimi that way)."""
    log = wt.tmp / "kimi.log"
    log.write_text(
        '{"role":"assistant","content":"done"}\n'
        '{"role":"meta","type":"session.resume_hint",'
        '"session_id":"session_86aa9848-9a2d-4bf7-8aa6-ce55b6e1ff61",'
        '"command":"kimi -r session_86aa9848-9a2d-4bf7-8aa6-ce55b6e1ff61"}\n'
    )
    assert (wt.workers.resolve_session_id_from_log(str(log))
            == "session_86aa9848-9a2d-4bf7-8aa6-ce55b6e1ff61")


def test_resolve_session_id_from_antigravity_log(wt):
    """antigravity/agy opens with an init event carrying conversation_id at
    top level, not session_id -- a distinct key for the same UUID CCC needs
    to link the worker to its transcript row."""
    log = wt.tmp / "agy.log"
    log.write_text(
        '{"event":"init","conversation_id":'
        '"c4060331-4a45-4395-a116-b87067afa337","init":{"model":"gemini-3.8-flash-high"}}\n'
        '{"event":"step_update","step_update":{'
        '"conversation_id":"c4060331-4a45-4395-a116-b87067afa337","step_index":0}}\n'
    )
    assert (wt.workers.resolve_session_id_from_log(str(log))
            == "c4060331-4a45-4395-a116-b87067afa337")


def test_resolve_session_id_absent_returns_empty(wt):
    log = wt.tmp / "noinit.log"
    log.write_text('{"type":"assistant","message":{}}\n')
    assert wt.workers.resolve_session_id_from_log(str(log)) == ""


def test_resolve_session_id_skips_bare_json_scalars(wt):
    """A worker can echo a bare JSON scalar (a quoted sentence) into its log.
    json.loads succeeds but yields a str -- it must be skipped, not crash the
    reconciler (which launchd then respawns into a crash loop)."""
    log = wt.tmp / "scalar.log"
    log.write_text(
        '"You have got 0 sessions left on your Private Class for now."\n'
        '42\n'
        'true\n'
        '{"type":"system","subtype":"init",'
        '"session_id":"86aa9848-9a2d-4bf7-8aa6-ce55b6e1ff61"}\n'
    )
    assert (wt.workers.resolve_session_id_from_log(str(log))
            == "86aa9848-9a2d-4bf7-8aa6-ce55b6e1ff61")


def test_list_workers_backfills_and_persists_session_id(wt):
    """list_workers parses the log, stamps session_id on the record, persists it
    so CCC can resolve worker -> session and link to its conversation."""
    log = wt.tmp / "bf.log"
    log.write_text(
        '{"type":"system","session_id":"c44f96bc-d720-49d3-a5e6-115426939f82"}\n'
    )
    rec = wt.workers.record_worker(
        os.getpid(), "Q", "claude", "q-bf", str(wt.tmp), str(log), fifo="",
    )
    assert not rec.get("session_id")  # not known at spawn
    rows = wt.workers.list_workers(prune=False)
    row = next(r for r in rows if r["worker_id"] == "q-bf")
    assert row["session_id"] == "c44f96bc-d720-49d3-a5e6-115426939f82"
    # persisted: a fresh read still has it (no re-parse needed)
    again = next(r for r in wt.workers.list_workers(prune=False)
                 if r["worker_id"] == "q-bf")
    assert again["session_id"] == "c44f96bc-d720-49d3-a5e6-115426939f82"


def test_backfill_claimed_session_id_from_codex_worker_log(wt):
    """Codex WT workers claim with worker_id, then expose the real UUID in logs."""
    sid = "019f23e3-ba0e-7ec1-949d-d72d3f590ad2"
    worker_id = "throughput-eb3f49da"
    log = wt.tmp / f"{worker_id}.log"
    log.write_text(f"session id: {sid}\n")
    wt.workers.record_worker(
        os.getpid(), "THROUGHPUT", "codex", worker_id, str(wt.tmp), str(log), fifo="",
    )
    item = wt.q.enqueue(
        project="THROUGHPUT", title="Native Codex usage", note="usage work",
    )
    wt.q.claim_next(worker_id, project="THROUGHPUT")

    wt.workers.list_workers(prune=False)
    assert wt.workers.backfill_claimed_session_ids() == [item["ref"]]
    found = wt.q.get(item["ref"])
    assert found["claimed_session_id"] == sid
    reg = wt.codex_registry.entry(sid)
    assert reg["thread_id"] == sid
    assert reg["engine"] == "codex"
    assert reg["visibility"] == "worker"
    assert reg["transport_owner"] == "wt-codex-exec"
    assert reg["transport"] == "codex-exec"
    assert reg["cwd"] == str(wt.tmp)
    assert reg["worker_id"] == worker_id
    assert reg["queue"] == "THROUGHPUT"
    assert reg["ref"] == item["ref"]
    assert reg["wt"]["worker_id"] == worker_id
    assert reg["wt"]["ref"] == item["ref"]


# ============================== persistent worker-session ledger (survives prune)
def test_ledger_records_session_id_on_backfill(wt):
    """Resolving a worker's session_id from its log appends it to the persistent
    ledger, which survives the worker being pruned from workers.json."""
    sid = "c44f96bc-d720-49d3-a5e6-115426939f82"
    log = wt.tmp / "led.log"
    log.write_text('{"type":"system","session_id":"%s"}\n' % sid)
    wt.workers.record_worker(
        os.getpid(), "Q", "claude", "q-led", str(wt.tmp), str(log), fifo="",
    )
    # Backfill resolves + ledgers the id.
    wt.workers.list_workers(prune=False)
    assert sid in wt.workers._load_worker_session_ledger()

    # Survives prune: even after the worker is gone from workers.json, the
    # ledger still holds its session_id. Simulate by clearing the live store.
    wt.workers._save({"workers": []})
    assert wt.workers.list_workers(prune=True) == []
    assert sid in wt.workers._load_worker_session_ledger()


def test_ledger_records_session_id_on_record_worker(wt):
    """record_worker with a known session_id ledgers it immediately."""
    sid = "a1b2c3d4-e5f6-7890-abcd-ef0123456789"
    wt.workers.record_worker(
        os.getpid(), "Q", "claude", "q-rec", str(wt.tmp), log="", fifo="",
        session_id=sid,
    )
    assert sid in wt.workers._load_worker_session_ledger()


def test_ledger_dedupes_and_caps(wt):
    """The ledger de-dupes and caps growth to the most recent entries."""
    sid = "a1b2c3d4-e5f6-7890-abcd-ef0123456789"
    wt.workers._add_worker_session_id(sid)
    wt.workers._add_worker_session_id(sid)  # duplicate -> no-op
    assert wt.workers._load_worker_session_ledger().count(sid) == 1
    # Push past the cap with synthetic UUIDs; oldest drops, newest kept.
    import uuid as _uuid
    last = ""
    for _ in range(wt.workers._WORKER_SESSIONS_CAP + 10):
        last = str(_uuid.uuid4())
        wt.workers._add_worker_session_id(last)
    ids = wt.workers._load_worker_session_ledger()
    assert len(ids) == wt.workers._WORKER_SESSIONS_CAP
    assert last in ids
    assert sid not in ids  # the very first id was evicted


# ==================================================== enqueue-and-claim (add --claim / take)
def _add_ns(queue, *, claim=False, worker="", note="work"):
    """Build the argparse-shaped namespace cmd_add reads."""
    class Ns:
        pass
    ns = Ns()
    ns.queue = queue
    ns.title = ""
    ns.note = note
    ns.text = ""
    ns.url = ""
    ns.lane = "normal"
    ns.type = ""
    ns.readiness = ""
    ns.priority = ""
    ns.value = ""
    ns.confidence = ""
    ns.worker = worker
    ns.claim = claim
    return ns


def _spy_dispatch(wt, monkeypatch):
    """Replace dispatch_after_enqueue with a call-counting spy; return the list of
    calls so a test can assert it was (not) invoked."""
    calls = []
    monkeypatch.setattr(
        wt.workers, "dispatch_after_enqueue",
        lambda queue, ref: calls.append((queue, ref)) or "",
    )
    return calls


def _only_item(wt, queue):
    items = wt.q.list_items(project=queue)
    assert len(items) == 1
    return items[0]


def test_add_claim_marks_in_progress_and_skips_dispatch(wt, monkeypatch):
    """`add --claim` (no --worker): item is in_progress, claimed by the default
    shell-stable wt-cli-<shell> worker (WATCHTOWER-9), and dispatch_after_enqueue
    is NOT called."""
    cli = _reloaded_cli(wt)
    calls = _spy_dispatch(wt, monkeypatch)
    rc = cli.cmd_add(_add_ns("Q", claim=True))
    assert rc == 0
    it = _only_item(wt, "Q")
    assert it["status"] == "in_progress"
    assert it["claimed_by"] == cli._default_worker_id()
    assert calls == []  # already claimed -> no worker nudged/spawned


def test_add_claim_explicit_worker(wt, monkeypatch):
    """`add --claim --worker amir`: claimed_by is the explicit worker id."""
    cli = _reloaded_cli(wt)
    calls = _spy_dispatch(wt, monkeypatch)
    rc = cli.cmd_add(_add_ns("Q", claim=True, worker="amir"))
    assert rc == 0
    it = _only_item(wt, "Q")
    assert it["status"] == "in_progress"
    assert it["claimed_by"] == "amir"
    assert calls == []


def test_add_without_claim_stays_open_and_dispatches(wt, monkeypatch):
    """Regression: plain `add` leaves the item open and DOES dispatch."""
    cli = _reloaded_cli(wt)
    calls = _spy_dispatch(wt, monkeypatch)
    rc = cli.cmd_add(_add_ns("Q", claim=False))
    assert rc == 0
    it = _only_item(wt, "Q")
    assert it["status"] == "open"
    assert not it.get("claimed_by")
    assert len(calls) == 1  # existing contract: worker disposition runs


def test_take_is_add_with_claim(wt, monkeypatch):
    """`take` behaves exactly like `add --claim`: in_progress, claimed, no dispatch.
    The namespace has no `claim` attr (take doesn't register --claim); cmd_take
    must set it."""
    cli = _reloaded_cli(wt)
    calls = _spy_dispatch(wt, monkeypatch)
    ns = _add_ns("Q", worker="amir")
    del ns.claim  # take's subparser never registers --claim
    rc = cli.cmd_take(ns)
    assert rc == 0
    it = _only_item(wt, "Q")
    assert it["status"] == "in_progress"
    assert it["claimed_by"] == "amir"
    assert calls == []


# --- kimi worker session-id recovery (session_<uuid> shape) -----------------


KIMI_SID = "session_019f83df-284b-7d20-9b72-4e60f3c9b535"


def _kimi_log(tmp_path, lines_before=200):
    """A kimi -p stream-json log: tool chatter, resume_hint only at the END."""
    log = tmp_path / "kimi-worker.log"
    body = "".join(
        '{"role":"assistant","content":"working step %d"}\n' % i
        for i in range(lines_before)
    )
    body += (
        '{"role":"meta","type":"session.resume_hint","session_id":"%s",'
        '"command":"kimi -r %s"}\n' % (KIMI_SID, KIMI_SID)
    )
    log.write_text(body)
    return log


def test_resolve_session_id_tail_scans_kimi_resume_hint(wt, tmp_path):
    """kimi's session id sits past the 80-line head window — the tail scan
    must still find it, in the prefixed session_<uuid> form."""
    log = _kimi_log(tmp_path)
    assert wt.workers.resolve_session_id_from_log(str(log)) == KIMI_SID


def test_resolve_session_id_ignores_quoted_resume_hint(wt, tmp_path):
    """A log that merely *quotes* a resume_hint inside another engine's
    content must not be misattributed."""
    log = tmp_path / "codex.log"
    log.write_text(
        'some preamble\nthinking: {"role":"meta","type":"session.resume_hint",'
        '"session_id":"%s"} trailing\n' % KIMI_SID
    )
    assert wt.workers.resolve_session_id_from_log(str(log)) == ""


def test_worker_session_ledger_accepts_kimi_prefixed_ids(wt):
    wt.workers._add_worker_session_id(KIMI_SID)
    wt.workers._add_worker_session_id("not-a-session-id")
    wt.workers._add_worker_session_id("session_also-not-a-uuid")
    assert wt.workers._load_worker_session_ledger() == [KIMI_SID]


def test_backfill_worker_session_ledger_recovers_kimi(wt, tmp_path, monkeypatch):
    """Log-tail path: a pruned kimi worker's id joins the ledger via the log."""
    log_dir = tmp_path / "logs"
    log_dir.mkdir()
    monkeypatch.setattr(wt.workers, "WORKERS_FILE", tmp_path / "workers.json")
    _kimi_log(log_dir)
    added = wt.workers.backfill_worker_session_ledger()
    assert added == [KIMI_SID]
    assert KIMI_SID in wt.workers._load_worker_session_ledger()


def test_kimi_worker_session_ids_from_kimi_store(wt, tmp_path, monkeypatch):
    """Kimi-store path: a worker that died before its resume_hint (quota
    failure) is recovered from the drain-goal prompt in its own wire.jsonl."""
    worker_id = "bym-deep-fixes-e4b58d49"
    wt.workers._add_worker_id(worker_id)
    wire = (
        tmp_path / "kimi-home" / "sessions" / "wd_repo" / KIMI_SID
        / "agents" / "main" / "wire.jsonl"
    )
    wire.parent.mkdir(parents=True)
    wire.write_text(
        '{"type":"metadata"}\n'
        '{"type":"turn.prompt","input":[{"type":"text","text":"Drain the '
        'BYM-DEEP-FIXES WatchTower queue. Your worker id is %s. FIRST, read '
        'the learnings file."}]}\n' % worker_id
    )
    monkeypatch.setenv("KIMI_CODE_HOME", str(tmp_path / "kimi-home"))
    assert wt.workers._kimi_worker_session_ids(0) == [KIMI_SID]
    # A session quoting the phrase with an unknown worker id is ignored.
    wire.write_text(
        '{"type":"turn.prompt","input":[{"type":"text","text":"Your worker id '
        'is not-a-real-worker."}]}\n'
    )
    assert wt.workers._kimi_worker_session_ids(0) == []


def test_coerce_session_uuid_preserves_kimi_prefix(wt):
    assert wt.q._coerce_session_uuid(KIMI_SID) == KIMI_SID
    bare = "019f83df-284b-7d20-9b72-4e60f3c9b535"
    assert wt.q._coerce_session_uuid(bare) == bare
    # Embedded bare UUID in prose still extracts (claude/codex path).
    assert wt.q._coerce_session_uuid("session is " + bare) == bare


# ===================================================== zombie-worker escape hatch
def _set_worker_started_at(wt, rec, iso):
    """Backdate a worker's started_at in workers.json."""
    with wt.workers._WorkersFileLock():
        data = wt.workers._load()
        for row in data["workers"]:
            if row.get("worker_id") == rec["worker_id"]:
                row["started_at"] = iso
        wt.workers._save(data)


def _make_queue_stuck(wt, queue):
    """Enqueue a ticket and backdate it so the queue reads stuck."""
    item = wt.q.enqueue(project=queue, note="stuck work")
    data = wt.q._load_unlocked()
    for it in data["items"]:
        if it["ref"] == item["ref"]:
            it["created_at"] = "2000-01-01T00:00:00Z"
    wt.q._save_unlocked(data)
    return item


def test_release_zombie_detects_unproductive_worker(wt):
    wt.config.set_auto_drain("Q", True)
    _make_queue_stuck(wt, "Q")
    rec = _live_worker(wt, "Q")
    _set_worker_started_at(wt, rec, "2000-01-01T00:00:00Z")

    released = wt.workers.release_zombie_workers(queue="Q")

    assert [w["worker_id"] for w in released] == [rec["worker_id"]]
    assert (wt.workers.STOP_SIGNALS_DIR / rec["worker_id"]).exists()
    assert len(_activity_lines(wt, "ZOMBIE_RELEASE")) == 1


def test_release_zombie_skips_worker_holding_ticket(wt):
    wt.config.set_auto_drain("Q", True)
    _make_queue_stuck(wt, "Q")
    rec = _live_worker(wt, "Q")
    _set_worker_started_at(wt, rec, "2000-01-01T00:00:00Z")
    wt.q.claim_by_ref(wt.q.list_items(project="Q")[0]["ref"], rec["worker_id"])

    assert wt.workers.release_zombie_workers(queue="Q") == []


@pytest.mark.parametrize("claim_by_ref", [False, True])
def test_zombie_sweep_skips_worker_publishing_claim(wt, monkeypatch, claim_by_ref):
    wt.config.set_auto_drain("Q", True)
    item = _make_queue_stuck(wt, "Q")
    rec = _live_worker(wt, "Q")
    worker_id = rec["worker_id"]
    _set_worker_started_at(wt, rec, "2000-01-01T00:00:00Z")
    save = wt.q._save_unlocked
    sweep_results = []

    def sweep_before_claim_is_visible(data):
        sweep_results.append(wt.workers.release_zombie_workers(queue="Q"))
        save(data)

    monkeypatch.setattr(wt.q, "_save_unlocked", sweep_before_claim_is_visible)
    if claim_by_ref:
        claim = wt.q.claim_by_ref(item["ref"], worker_id)
    else:
        claim = wt.q.claim_next(worker_id, project="Q")

    assert claim["ref"] == item["ref"]
    assert sweep_results == [[]]
    assert not wt.workers._released_at(worker_id)
    assert not (wt.workers.STOP_SIGNALS_DIR / worker_id).exists()
    assert not _activity_lines(wt, "ZOMBIE_RELEASE")


@pytest.mark.parametrize("live_read", ["active_claim", "uncertain", "empty"])
def test_zombie_sweep_checks_github_when_snapshot_has_no_claim(wt, monkeypatch, live_read):
    wt.config.set_auto_drain("Q", True)
    _make_queue_stuck(wt, "Q")
    rec = _live_worker(wt, "Q")
    worker_id = rec["worker_id"]
    _set_worker_started_at(wt, rec, "2000-01-01T00:00:00Z")
    claim = {"project": "Q", "status": "in_progress", "claimed_session_id": rec["session_id"]}
    def list_items(*, fresh=False, strict=False, **_):
        if not (fresh and strict):
            return []
        if live_read == "uncertain":
            raise OSError("live listing failed")
        return [claim] if live_read == "active_claim" else []

    backend = SimpleNamespace(list_items=list_items)
    monkeypatch.setattr(wt.health, "all_status", lambda: [{"queue": "Q", "stuck": True}])
    monkeypatch.setattr(wt.q, "_github_projects", lambda: ["Q"])
    monkeypatch.setattr(wt.q, "_github_backend_for_project", lambda _: backend)

    released = wt.workers.release_zombie_workers(queue="Q")

    should_release = live_read == "empty"
    assert bool(released) == should_release
    assert bool(wt.workers._released_at(worker_id)) == should_release
    assert (wt.workers.STOP_SIGNALS_DIR / worker_id).exists() == should_release


def test_zombie_candidates_share_one_fresh_github_read(wt, monkeypatch):
    from watchtower.github_backend import GitHubIssuesBackend, _body_with_metadata

    wt.config.set_auto_drain("Q", True)
    stopped = _live_worker(wt, "Q")
    active = _live_worker(wt, "Q")
    for worker in (stopped, active):
        _set_worker_started_at(wt, worker, "2000-01-01T00:00:00Z")
    backend = GitHubIssuesBackend("Q", repo="owner/repo", partition_by_label=False)
    fresh_reads = []

    def list_issues(state, *, fresh=False, strict=False, snapshot_only=False):
        if snapshot_only:
            return []
        assert fresh and strict
        fresh_reads.append(state)
        if state == "closed":
            return []
        return [{
            "number": 1, "title": "Active work", "state": "OPEN",
            "body": _body_with_metadata("", {"claimed_by": active["worker_id"]}),
        }]

    monkeypatch.setattr(backend, "_list_issues", list_issues)
    monkeypatch.setattr(wt.health, "all_status", lambda: [{"queue": "Q", "stuck": True}])
    monkeypatch.setattr(wt.q, "_github_backend_for_project", lambda _: backend)

    # A capped open listing cannot establish that the other worker is idle.
    monkeypatch.setenv("WATCHTOWER_GH_LIST_LIMIT", "1")
    assert wt.workers.release_zombie_workers(queue="Q") == []
    assert fresh_reads == ["open"]

    monkeypatch.setenv("WATCHTOWER_GH_LIST_LIMIT", "2")
    fresh_reads.clear()
    released = wt.workers.release_zombie_workers(queue="Q")
    assert [worker["worker_id"] for worker in released] == [stopped["worker_id"]]
    assert fresh_reads == ["open", "closed"]


def test_release_zombie_skips_unstuck_queue(wt):
    wt.config.set_auto_drain("Q", True)
    # Fresh ticket -> queue is not stuck.
    wt.q.enqueue(project="Q", note="fresh work")
    rec = _live_worker(wt, "Q")
    _set_worker_started_at(wt, rec, "2000-01-01T00:00:00Z")

    assert wt.workers.release_zombie_workers(queue="Q") == []


def test_release_zombie_skips_fresh_worker(wt):
    wt.config.set_auto_drain("Q", True)
    _make_queue_stuck(wt, "Q")
    rec = _live_worker(wt, "Q")
    # started_at is "now" by default, so the worker is too fresh to be a zombie.

    assert wt.workers.release_zombie_workers(queue="Q") == []


def test_release_zombie_records_launch_failure_on_model_errors(wt):
    wt.config.set_auto_drain("Q", True)
    _make_queue_stuck(wt, "Q")
    rec = _live_worker(wt, "Q")
    _set_worker_started_at(wt, rec, "2000-01-01T00:00:00Z")
    log = Path(rec["log"])
    log.write_text(
        "init\n"
        '{"error":"model_not_found"}\n'
        '{"error":"model_not_found"}\n'
        '{"error":"model_not_found"}\n'
    )

    released = wt.workers.release_zombie_workers(queue="Q")

    assert [w["worker_id"] for w in released] == [rec["worker_id"]]
    assert len(_activity_lines(wt, "ZOMBIE_RELEASE")) == 1
    cooldown = wt.workers.active_launch_failure_cooldown("Q", "claude")
    assert cooldown is not None
    assert "model_not_found" in cooldown["reason"]


def test_release_zombie_ignores_worker_that_closed_ticket(wt):
    wt.config.set_auto_drain("Q", True)
    _make_queue_stuck(wt, "Q")
    rec = _live_worker(wt, "Q")
    _set_worker_started_at(wt, rec, "2000-01-01T00:00:00Z")
    # Manually close a ticket by this worker after its start time.
    item = wt.q.enqueue(project="Q", note="closed work")
    wt.q.close(item["ref"], session_id=rec["worker_id"], resolution={"summary": "done"})

    assert wt.workers.release_zombie_workers(queue="Q") == []


def test_reconcile_logs_zombie_release(wt):
    wt.config.set_auto_drain("Q", True)
    wt.config.set_desired_workers("Q", 1)
    _make_queue_stuck(wt, "Q")
    rec = _live_worker(wt, "Q")
    _set_worker_started_at(wt, rec, "2000-01-01T00:00:00Z")

    r = wt.workers.reconcile_once(dry_run=False)

    assert any(w["worker_id"] == rec["worker_id"] for w in r["zombies_released"])
    zombie_logs = _activity_lines(wt, "ZOMBIE_RELEASE")
    assert len(zombie_logs) == 1
    assert rec["worker_id"] in zombie_logs[0]
    assert wt.q._coerce_session_uuid("garbage") is None


def test_find_claude_session_row_matches_by_session_id(wt, monkeypatch, tmp_path):
    claude_home = tmp_path / "claude-home"
    sessions_dir = claude_home / "sessions"
    sessions_dir.mkdir(parents=True)
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(claude_home))
    row = {
        "pid": 55555,
        "sessionId": "sess-abc",
        "messagingSocketPath": "/tmp/cc-socks/55555.sock",
        "peerProtocol": 1,
        "version": "2.1.251",
    }
    (sessions_dir / "55555.json").write_text(json.dumps(row))

    found = wt.workers._find_claude_session_row("sess-abc")
    assert found == row
    assert wt.workers._find_claude_session_row("no-such-session") is None
    assert wt.workers._find_claude_session_row("") is None


@pytest.mark.parametrize("case", [
    "terminal_529", "unconfirmed_delivery", "tool_error", "open_turn", "pending_permission",
    "unconfirmed_tool", "background_task", "changed_claim", "owner_wait", "turn_raced",
    "new_native_turn",
    "quota_reset", "quota_unconfirmed_delivery", "quota_future_reset", "quota_no_event",
    "quota_stale_event", "quota_expired_at_failure", "quota_warning", "quota_unknown_window",
    "quota_secondary_reset", "quota_pending_permission", "quota_unconfirmed_tool",
    "quota_inherited_task", "quota_changed_claim", "quota_turn_raced", "quota_new_native_turn",
    "quota_new_transcript",
])
def test_reconcile_recovers_only_the_current_claude_provider_failure(wt, monkeypatch, case):
    from datetime import datetime, timezone

    from watchtower import liveness, peer_uds

    quota = case.startswith("quota_")
    case = case.removeprefix("quota_")
    wt.config.set_auto_drain("Q", True)
    rec = _live_worker(wt, "Q")
    sid, wid = rec["session_id"], rec["worker_id"]
    ref = wt.q.enqueue(project="Q", note="claimed work")["ref"]
    wt.q.claim_by_ref(ref, wid, session_uuid=sid)
    before = datetime.fromtimestamp(time.time() - 90, tz=timezone.utc).isoformat()
    failed_at = datetime.fromtimestamp(time.time() - 60, tz=timezone.utc)
    _set_worker_started_at(wt, rec, before)
    with wt.q._FileLock(wt.q._lock_path()):
        data = wt.q._load_unlocked()
        item = next(it for it in data["items"] if it["ref"] == ref)
        item.update(claimed_at=before, claim_heartbeat={"at": wt.q._now_iso()})
        wt.q._save_unlocked(data)

    failed = {
        "type": "result", "subtype": "success", "is_error": True,
        "api_error_status": 529, "terminal_reason": "api_error", "uuid": "failed-turn",
        "result": "API Error: 529 Overloaded", "written_at": failed_at.isoformat(),
        "queued_turn_count": 0, "safety_stops": 0, "permission_denials": [],
    }
    newer = {"type": "assistant", "message": {"content": [{"type": "text", "text": "working"}]}}
    events = []
    if quota:
        # OPS-1852 finished a background check from the prior successful turn.
        tasks = [{"task_id": "ci-check", "task_type": "local_bash"}]
        events.extend([
            {"type": "system", "subtype": "background_tasks_changed", "tasks": tasks},
            {"type": "result", "subtype": "success", "is_error": False},
        ])
        if case != "inherited_task":
            events.extend([
                {"type": "system", "subtype": "task_notification",
                 "task_id": "ci-check", "status": "completed"},
                {"type": "system", "subtype": "background_tasks_changed", "tasks": []},
            ])
    events.append({"type": "system", "subtype": "init"})
    if case == "pending_permission":
        events.append({"type": "control_request", "request": {"subtype": "can_use_tool"}})
    if case == "background_task":
        events.append({"type": "system", "subtype": "task_started", "task_id": "running"})
    if case == "unconfirmed_tool":
        events.append({"type": "assistant", "message": {"content": [
            {"type": "tool_use", "id": "interrupted-tool", "name": "Bash"},
        ]}})
    if case == "terminal_529":
        # The real incident had a settled safety denial before the 529.
        use = {"type": "tool_use", "id": "denied-tool", "name": "Bash"}
        events.extend([
            {"type": "assistant", "message": {"content": [use]}},
            {"type": "system", "subtype": "permission_denied", "tool_use_id": "denied-tool"},
            {"type": "user", "message": {"content": [
                {"type": "tool_result", "tool_use_id": "denied-tool", "is_error": True},
            ]}},
        ])
        failed["permission_denials"] = [{"tool_use_id": "denied-tool"}]
    if quota:
        reset = int(failed_at.timestamp()) + {
            "future_reset": 3600, "expired_at_failure": -1,
        }.get(case, 40)
        week = {"status": "allowed_warning", "resetsAt": reset + 7200}
        if case == "secondary_reset":
            week["status"] = "rejected"
        rate_limit = {
            "type": "rate_limit_event", "uuid": "quota-status", "written_at": failed_at.isoformat(),
            "rate_limit_info": {
                "status": "allowed_warning" if case == "warning" else "rejected",
                "rateLimitType": "unknown" if case == "unknown_window" else "five_hour",
                "resetsAt": reset, "overageStatus": "rejected",
                "overageDisabledReason": "out_of_credits", "isUsingOverage": False,
                "unifiedWindows": {
                    "five_hour": {"status": "rejected", "resetsAt": reset}, "seven_day": week,
                },
            },
        }
        if case == "stale_event":
            events.insert(0, rate_limit)
        elif case != "no_event":
            events.append(rate_limit)
        events.append({"type": "assistant", "api_error_status": 429})
        failed.update(api_error_status=429, result="Usage limit reached")
    if case == "tool_error":
        failed = {"type": "user", "message": {"content": [
            {"type": "tool_result", "is_error": True, "content": "API Error: 529 Overloaded"},
        ]}}
    events.append(failed)
    if case == "open_turn":
        events.append(newer)

    def wire(event):
        return json.dumps(dict(event, session_id=sid)) + "\n"

    log = Path(rec["log"])
    log.write_text("".join(map(wire, events)))
    transcript = Path(rec["_test_activity_path"])
    if quota and case != "new_transcript":
        os.utime(transcript, (failed_at.timestamp(), failed_at.timestamp()))
    monkeypatch.setenv("WATCHTOWER_CLAUDE_PROJECTS_DIR", str(transcript.parent.parent))
    monkeypatch.setenv("WATCHTOWER_DELIVERIES_FILE", str(wt.tmp / "deliveries.json"))
    noop_socket = wt.tmp / "peer"
    noop_socket.touch()
    native = {
        "pid": os.getpid(), "sessionId": sid,
        "status": "idle" if quota and case != "new_native_turn" else "busy",
        "statusUpdatedAt": (failed_at.timestamp() + (0.002 if quota else -1)
                            + (2 if case == "new_native_turn" else 0)) * 1000,
        "messagingSocketPath": str(noop_socket), "peerProtocol": 1, "version": "2.1.251",
    }
    monkeypatch.setattr(wt.workers, "_find_claude_session_row", lambda _: native)
    monkeypatch.setattr(peer_uds, "load_peer_token", lambda *_: "test-peer-token")
    frames = []

    def send(path, lines):
        assert path == str(noop_socket)
        frames.append(json.loads(lines[-1]))
        if case != "unconfirmed_delivery":
            with transcript.open("a") as f:
                f.write(json.dumps(frames[-1]) + "\n")
        return {"ok": True}

    monkeypatch.setattr(peer_uds, "send_lines", send)
    get = wt.q.get

    def fresh_claim(ident):
        current = get(ident)
        if ident == ref:
            if case == "changed_claim":
                current["claimed_at"] = wt.q._now_iso()
            if case == "owner_wait":
                current["needs_input"] = True
            if case == "turn_raced":
                with log.open("a") as f:
                    f.write(wire(newer))
        return current

    monkeypatch.setattr(wt.q, "get", fresh_claim)
    wt.workers.reconcile_once(dry_run=False)
    wt.workers.reconcile_once(dry_run=False)
    current = get(ref)
    assert current["status"] == "in_progress" and current["claimed_by"] == wid
    assert current["claim_heartbeat"] == item["claim_heartbeat"]
    assert wt.workers._load()["workers"][0]["repo_path"] == rec["repo_path"]
    if case == "unconfirmed_delivery":
        swept = liveness.sweep_deliveries(now=time.time() + 2 * liveness._receipt_window_s() + 5)
        assert [r["state"] for r in swept] == ["lost"]
        assert get(ref).get("resume") == current.get("resume")
        wt.workers.reconcile_once(dry_run=False)
        assert len(frames) == 1
        return
    if case not in {"terminal_529", "reset"}:
        assert frames == []
        return
    assert len(frames) == 1
    assert frames[0]["priority"] == "later"
    body = frames[0]["message"]["content"]
    assert ref in body and "Never repeat a denied command" in body
    if quota:
        assert "reported reset time has passed" in body
    assert [r["state"] for r in liveness.sweep_deliveries()] == ["confirmed"]


def test_deliver_release_instruction_uses_uds_when_worker_is_dialable(
    wt, monkeypatch, tmp_path
):
    claude_home = tmp_path / "claude-home"
    sessions_dir = claude_home / "sessions"
    sessions_dir.mkdir(parents=True)
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(claude_home))

    # macOS caps AF_UNIX sun_path at 108 bytes; pytest's default tmp_path
    # nests too deep to stay under it (found the hard way in Task 1's
    # review). Bind under a short, fixed path instead.
    sock_path = f"/tmp/wt-peer-uds-test-{uuid.uuid4().hex[:8]}.sock"
    srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    srv.bind(sock_path)
    srv.listen(1)
    received = {}

    def accept_once():
        conn, _ = srv.accept()
        data = b""
        conn.settimeout(2.0)
        try:
            while True:
                chunk = conn.recv(4096)
                if not chunk:
                    break
                data += chunk
        except socket.timeout:
            pass
        received["lines"] = data.splitlines()
        conn.close()

    t = threading.Thread(target=accept_once, daemon=True)
    t.start()

    (sessions_dir / "55555.json").write_text(json.dumps({
        "pid": 55555,
        "sessionId": "sess-worker-1",
        "messagingSocketPath": sock_path,
        "peerProtocol": 1,
        "version": "2.1.251",
    }))

    # A successful socket write alone is not proof of delivery (Claude Code
    # silently holds an unattested cross-session message to a bypass-mode
    # receiver) -- the real gate is a transcript receipt. Stub that check so
    # this test isn't racing the receipt's sleep-loop/timeout.
    monkeypatch.setattr(wt.workers, "_uds_delivery_receipt", lambda *a, **kw: "delivered")

    w = {"engine": "claude", "session_id": "sess-worker-1", "queue": "Q", "fifo": ""}
    try:
        result = wt.workers._deliver_release_instruction(w, "you are released")
        t.join(timeout=2.0)
    finally:
        srv.close()
        try:
            os.unlink(sock_path)
        except FileNotFoundError:
            pass

    assert result == {"transport": "uds", "delivered": True, "error": ""}
    user_frame = json.loads(received["lines"][-1])
    assert "you are released" in user_frame["message"]["content"]
    assert "<cross-session-message" in user_frame["message"]["content"]
    assert 'from-mode="bypass"' in user_frame["message"]["content"]


def test_deliver_release_instruction_falls_back_when_uds_receipt_is_held(
    wt, monkeypatch, tmp_path
):
    claude_home = tmp_path / "claude-home"
    sessions_dir = claude_home / "sessions"
    sessions_dir.mkdir(parents=True)
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(claude_home))

    sock_path = f"/tmp/wt-peer-uds-test-{uuid.uuid4().hex[:8]}.sock"
    srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    srv.bind(sock_path)
    srv.listen(1)
    received = {}

    def accept_once():
        conn, _ = srv.accept()
        data = b""
        conn.settimeout(2.0)
        try:
            while True:
                chunk = conn.recv(4096)
                if not chunk:
                    break
                data += chunk
        except socket.timeout:
            pass
        received["lines"] = data.splitlines()
        conn.close()

    t = threading.Thread(target=accept_once, daemon=True)
    t.start()

    (sessions_dir / "55555.json").write_text(json.dumps({
        "pid": 55555,
        "sessionId": "sess-worker-1",
        "messagingSocketPath": sock_path,
        "peerProtocol": 1,
        "version": "2.1.251",
    }))

    # The socket write succeeds, but the receiving Claude session held the
    # unattested-looking (or otherwise unconfirmed) message -- the code must
    # not report "uds" success and must fall through to the legacy path.
    monkeypatch.setattr(wt.workers, "_uds_delivery_receipt", lambda *a, **kw: "held")

    w = {"engine": "claude", "session_id": "sess-worker-1", "queue": "Q", "fifo": ""}
    try:
        result = wt.workers._deliver_release_instruction(w, "you are released")
        t.join(timeout=2.0)
    finally:
        srv.close()
        try:
            os.unlink(sock_path)
        except FileNotFoundError:
            pass

    assert result["transport"] != "uds"


def test_find_claude_session_row_returns_none_for_ambiguous_match(
    wt, monkeypatch, tmp_path
):
    claude_home = tmp_path / "claude-home"
    sessions_dir = claude_home / "sessions"
    sessions_dir.mkdir(parents=True)
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(claude_home))

    row_a = {
        "pid": 11111,
        "sessionId": "sess-dup",
        "messagingSocketPath": "/tmp/cc-socks/11111.sock",
        "peerProtocol": 1,
        "version": "2.1.251",
    }
    row_b = {
        "pid": 22222,
        "sessionId": "sess-dup",
        "messagingSocketPath": "/tmp/cc-socks/22222.sock",
        "peerProtocol": 1,
        "version": "2.1.251",
    }
    (sessions_dir / "11111.json").write_text(json.dumps(row_a))
    (sessions_dir / "22222.json").write_text(json.dumps(row_b))

    assert wt.workers._find_claude_session_row("sess-dup") is None


def test_deliver_release_instruction_falls_back_when_no_registry_row(
    wt, monkeypatch, tmp_path
):
    claude_home = tmp_path / "claude-home"
    (claude_home / "sessions").mkdir(parents=True)
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(claude_home))

    w = {"engine": "claude", "session_id": "sess-no-row", "queue": "Q", "fifo": ""}
    result = wt.workers._deliver_release_instruction(w, "you are released")

    assert result["transport"] != "uds"


# ============================================== no self-echo on dispatch (WT-25)
def _fifo_pending(fd) -> bool:
    """Is anything waiting on this worker's FIFO? The reader fd is a blocking
    O_RDWR handle, so a bare os.read() on an empty FIFO hangs the test."""
    return bool(select.select([fd], [], [], 0.05)[0])


def test_dispatch_does_not_nudge_anyone_about_an_already_claimed_ticket(wt):
    """WATCHTOWER-25: ▶ pressed seconds after a claim landed broadcast
    "New ticket X filed. Claim it" to every live worker on the queue --
    including the worker holding X, which read its own claim back as an
    instruction to claim again, mid-turn."""
    wt.config.set_auto_drain("Q", True)
    holder = _live_worker(wt, "Q")
    _live_worker(wt, "Q")  # a second live worker: it can't claim it either
    item = wt.q.enqueue(project="Q", note="already mine")
    wt.q.claim_by_ref(item["ref"], holder["worker_id"])

    reason = wt.workers.dispatch_after_enqueue("Q", item["ref"])

    assert reason == f"already claimed by {holder['worker_id']} — no nudge"
    assert [_fifo_pending(fd) for fd in wt._readers] == [False, False]


def test_dispatch_still_nudges_for_an_unclaimed_ticket(wt):
    """The guard is about claimed tickets only -- a fresh one still dispatches."""
    wt.config.set_auto_drain("Q", True)
    _live_worker(wt, "Q")
    item = wt.q.enqueue(project="Q", note="up for grabs")

    reason = wt.workers.dispatch_after_enqueue("Q", item["ref"])

    assert reason == "nudged 1 live worker(s) — immediate pickup"
    msg = json.loads(os.read(wt._readers[-1], 65536).decode().strip())
    assert item["ref"] in msg["message"]["content"][0]["text"]


def test_dispatch_never_announces_a_finished_ticket(wt):
    """WT-1 notices: a CCC test dispatched a long-closed ref through the live
    install, and an idle worker was told 'New ticket WT-1 filed'."""
    wt.config.set_auto_drain("Q", True)
    _live_worker(wt, "Q")
    item = wt.q.enqueue(project="Q", note="done long ago")
    wt.q.close(item["ref"], resolution="done")

    reason = wt.workers.dispatch_after_enqueue("Q", item["ref"])

    assert reason == f"no action — {item['ref']} is closed"
    assert [_fifo_pending(fd) for fd in wt._readers] == [False]


def test_dispatch_nudges_idle_workers_not_ones_holding_a_ticket(wt):
    """WT-15: a worker mid-ticket is not disturbed by a new ticket while
    another worker is idle and can take it."""
    wt.config.set_auto_drain("Q", True)
    busy = _live_worker(wt, "Q")
    _live_worker(wt, "Q")  # idle
    held = wt.q.enqueue(project="Q", note="in flight")
    wt.q.claim_by_ref(held["ref"], busy["worker_id"])
    item = wt.q.enqueue(project="Q", note="new")

    reason = wt.workers.dispatch_after_enqueue("Q", item["ref"])

    assert reason == "nudged 1 live worker(s) — immediate pickup"
    assert [_fifo_pending(fd) for fd in wt._readers] == [False, True]


def test_dispatch_does_not_nudge_the_session_that_filed_the_ticket(wt, monkeypatch):
    """Telling a session about its own `wt add` is never news -- and it lands
    as a steer mid-turn (same class as WATCHTOWER-21's comment echo)."""
    wt.config.set_auto_drain("Q", True)
    filer = _live_worker(wt, "Q")
    monkeypatch.setenv("CLAUDE_CODE_SESSION_ID", str(filer["session_id"]))
    item = wt.q.enqueue(project="Q", note="filed by the only live worker")

    reason = wt.workers.dispatch_after_enqueue("Q", item["ref"])

    assert "nudged" not in reason
    assert _fifo_pending(wt._readers[-1]) is False


def test_notify_workers_exclude_skips_by_worker_id_and_session_id(wt):
    by_worker = _live_worker(wt, "Q")
    by_session = _live_worker(wt, "Q")
    other = _live_worker(wt, "Q")

    delivered = wt.workers.notify_workers(
        "Q", "nudge",
        exclude={by_worker["worker_id"], str(by_session["session_id"])},
    )

    assert delivered == 1
    msg = json.loads(os.read(wt._readers[-1], 65536).decode().strip())
    assert _unnonced(msg["message"]["content"][0]["text"]) == "nudge"
    assert other["worker_id"] not in {by_worker["worker_id"],
                                      by_session["worker_id"]}


def test_spawn_env_marks_worker_and_verifier(wt, monkeypatch):
    """WT-23: repos key off WT_WORKER_ID / WT_VERIFY to refuse production side
    effects; stale values from the spawner never leak to an ordinary worker."""
    monkeypatch.setenv("WT_VERIFY", "1")
    monkeypatch.setenv("WT_WORKER_ID", "spawner")

    plain = wt.workers._spawn_env("q-abc123")
    assert plain["WT_WORKER_ID"] == "q-abc123"
    assert "WT_VERIFY" not in plain

    ver = wt.workers._spawn_env("verify-q-1-codex-deadbeef", verify=True)
    assert ver["WT_VERIFY"] == "1"
    assert ver["WT_WORKER_ID"] == "verify-q-1-codex-deadbeef"

    assert "WT_VERIFY" not in wt.workers._spawn_env()
    assert "WT_WORKER_ID" not in wt.workers._spawn_env()


def test_spawn_adhoc_verify_sets_marker(wt, monkeypatch):
    captured = {}

    class _P:
        pid = 4242

    def fake_popen(argv, **kw):
        captured["env"] = kw.get("env")
        return _P()

    monkeypatch.setattr(wt.workers.subprocess, "Popen", fake_popen)
    monkeypatch.setattr(wt.workers, "record_worker", lambda *a, **k: {"worker_id": a[3]})
    monkeypatch.setattr(wt.workers, "WORKERS_FILE", wt.tmp / "workers.json")
    rec = wt.workers.spawn_adhoc("check", "codex", repo_path=str(wt.tmp), name="verify-X-1", verify=True)
    assert captured["env"]["WT_VERIFY"] == "1"
    assert captured["env"]["WT_WORKER_ID"] == rec["worker_id"]


def test_verifier_goal_forbids_production_side_effects(wt):
    from watchtower import cli
    goal = cli._verifier_goal({"ref": "X-1", "text": "it works"})
    assert "paid APIs" in goal and "WT_VERIFY=1" in goal


def test_spawn_adhoc_claude_ledgers_pinned_session_id(wt, monkeypatch):
    """CCC-1241: `claude -p` text logs never name the session, so stage-role
    sessions (planner/reviewer/verifier) missed the worker-session ledger and
    CCC showed them under Coding. spawn_adhoc pins the id and ledgers it."""
    class _P:
        pid = 4243

    monkeypatch.setattr(wt.workers.shutil, "which", lambda b: "/usr/bin/" + b)
    monkeypatch.setattr(wt.workers.subprocess, "Popen", lambda argv, **kw: _P())
    monkeypatch.setattr(wt.workers, "WORKERS_FILE", wt.tmp / "workers.json")
    rec = wt.workers.spawn_adhoc("check", "claude", repo_path=str(wt.tmp), name="verify-X-1", verify=True)
    sid = rec["session_id"]
    argv = rec["argv"]
    assert argv[argv.index("--session-id") + 1] == sid
    assert sid in wt.workers._load_worker_session_ledger()
    codex = wt.workers.spawn_adhoc("check", "codex", repo_path=str(wt.tmp), name="verify-X-1", dry_run=True)
    assert "session_id" not in codex and "--session-id" not in codex["argv"]


def test_retained_parked_worker_does_not_consume_spawn_budget(wt, monkeypatch):
    """WT-28: an idle worker retaining a parked ticket waits for its answer; it
    must not cover the queue's spawn budget, so claimable work still staffs."""
    wt.config.set_auto_drain("Q", True)  # desired_workers defaults to 1
    parked = wt.q.enqueue(project="Q", note="needs a human call")
    wt.q.enqueue(project="Q", note="unrelated claimable work")
    worker = _live_worker(wt, "Q")
    claimed = wt.q.claim_next(worker["worker_id"], project="Q",
                              session_uuid=worker["session_id"])
    assert claimed["ref"] == parked["ref"]
    blocked = wt.q.block(parked["ref"], question="fix or dismiss?",
                         session_id=worker["worker_id"], origin="worker")
    assert blocked["status"] == "awaiting_answer"
    assert worker["worker_id"] in wt.workers.retained_parked_ids("Q")

    r = wt.workers.reconcile_once(dry_run=False)
    assert len([s for s in r["spawned"] if s["queue"] == "Q"]) == 1
    # The retained worker is excluded from the live count the claim-time STOP uses.
    assert wt.workers.live_worker_count(
        "Q", exclude=wt.workers.retained_parked_ids("Q")) <= 1


def test_every_codex_spawn_carries_the_compact_limit(wt, tmp_path, monkeypatch):
    f = tmp_path / "sd.json"
    f.write_text('{"worker_auto_compact_k": 200}')
    monkeypatch.setattr(wt.config, "CCC_SPAWN_DEFAULTS_FILE", f)
    monkeypatch.setattr(wt.workers.shutil, "which", lambda b: "/usr/bin/" + b)
    argv = wt.workers.build_adhoc_command("codex", "do it", model="m")
    assert argv[argv.index("-c") + 1] == "model_auto_compact_token_limit=200000"
    assert argv[-1] == "do it"
    f.write_text('{"worker_auto_compact_k": 0}')
    assert "-c" not in wt.workers.build_adhoc_command("codex", "do it")


def test_claude_spawns_get_the_compact_window_env(wt, tmp_path, monkeypatch):
    f = tmp_path / "sd.json"
    f.write_text('{"worker_auto_compact_k": 200}')
    monkeypatch.setattr(wt.config, "CCC_SPAWN_DEFAULTS_FILE", f)
    monkeypatch.delenv("CLAUDE_CODE_AUTO_COMPACT_WINDOW", raising=False)
    assert wt.workers._spawn_env("w")["CLAUDE_CODE_AUTO_COMPACT_WINDOW"] == "200000"
    assert wt.workers.compact_env()["CLAUDE_CODE_AUTO_COMPACT_WINDOW"] == "200000"
    monkeypatch.setenv("CLAUDE_CODE_AUTO_COMPACT_WINDOW", "123")  # operator wins
    assert wt.workers._spawn_env("w")["CLAUDE_CODE_AUTO_COMPACT_WINDOW"] == "123"


def test_headless_resume_carries_the_compact_settings(wt, tmp_path, monkeypatch):
    f = tmp_path / "sd.json"
    f.write_text('{"worker_auto_compact_k": 200}')
    monkeypatch.setattr(wt.config, "CCC_SPAWN_DEFAULTS_FILE", f)
    monkeypatch.delenv("CLAUDE_CODE_AUTO_COMPACT_WINDOW", raising=False)
    monkeypatch.setenv("HOME", str(tmp_path))
    import watchtower.cli as cli
    wt.cli = cli
    seen = []

    class P:
        pid = 1

    monkeypatch.setattr(wt.cli.subprocess, "Popen",
                        lambda argv, **kw: seen.append((argv, kw.get("env"))) or P())
    monkeypatch.setattr(wt.cli.resume_verify, "verify_resume_child", lambda p: (False, ""))
    assert wt.cli._resume_session_headless("sid1", "", "go", "codex")
    assert wt.cli._resume_session_headless("sid2", "", "go", "claude")
    codex, claude = seen
    assert "model_auto_compact_token_limit=200000" in codex[0]
    assert codex[0].index("-c") < codex[0].index("sid1")
    assert claude[1]["CLAUDE_CODE_AUTO_COMPACT_WINDOW"] == "200000"


@pytest.mark.parametrize("event", [
    {"type": "result", "is_error": True, "api_error_status": 429,
     "result": "You've hit your monthly spend limit"},
    {"type": "assistant", "is_api_error_message": True, "error": "rate_limit"},
    {"type": "error", "error": {"code": "insufficient_quota"}},
])
def test_quota_errors_detected_at_launch_and_in_live_tail(wt, event):
    log = wt.tmp / "quota.log"
    log.write_text(json.dumps(event) + "\n")
    assert wt.workers._classify_launch_failure_log(log)["reason"] == "engine usage limit"
    assert wt.workers._classify_zombie_log(str(log)) == "engine usage limit"


def test_quoted_quota_error_is_not_provider_failure(wt):
    log = wt.tmp / "quote.log"
    log.write_text(json.dumps({"type": "assistant", "message": {
        "content": [{"type": "text", "text": "monthly spend limit / insufficient_quota"}]
    }}) + "\n")
    assert wt.workers._classify_launch_failure_log(log) is None
    assert wt.workers._classify_zombie_log(str(log)) is None


def test_fallback_skips_exhausted_candidates_in_existing_order(wt, monkeypatch):
    wt.config.set_fallback_to_default_worker("Q", True)
    monkeypatch.setattr(wt.workers, "engine_available", lambda e: True)
    monkeypatch.setattr(wt.workers, "active_launch_failure_cooldown",
                        lambda q, e: {"reason": "engine usage limit"} if e == "codex" else None)
    assert wt.workers._launch_substitute("Q", "claude") == "kimi"
    assert wt.workers._launch_substitute("Q", "claude", attempted={"kimi"}) == ""


@pytest.mark.parametrize("all_exhausted", [False, True])
def test_fallback_chain_is_bounded_and_replaces_only_failed_slots(wt, monkeypatch, all_exhausted):
    wt.config.set_auto_drain("Q", True)
    wt.config.set_engine("Q", "claude")
    wt.config.set_fallback_to_default_worker("Q", True)
    wt.config.set_desired_workers("Q", 2)
    for i in range(2):
        wt.q.enqueue(project="Q", note=f"work {i}")
    monkeypatch.setattr(wt.workers, "engine_available", lambda e: e in {"claude", "codex", "kimi"})
    calls = []
    def spawn(queue, n=1, engine="claude", launch_failures=None, **kw):
        calls.append((engine, n))
        if engine == "claude":
            launch_failures.append({"reason": "engine usage limit", "_spawn_index": 1})
            return [{"worker_id": "successful-primary", "queue": queue, "engine": engine, "_spawn_index": 0}]
        if engine == "codex" or all_exhausted:
            launch_failures.append({"reason": "engine usage limit", "_spawn_index": 0})
            return []
        return [{"worker_id": "successful-fallback", "queue": queue, "engine": engine, "_spawn_index": 0}]
    monkeypatch.setattr(wt.workers, "spawn_workers", spawn)
    result = wt.workers.reconcile_once(dry_run=False)
    assert calls == [("claude", 2), ("codex", 1), ("kimi", 1)]
    assert len(result["spawned"]) == (1 if all_exhausted else 2)
    if not all_exhausted:
        assert result["spawned"][-1]["_spawn_index"] == 1
    assert wt.config.engine("Q") == "claude"


@pytest.mark.parametrize("holds_claim", [False, True])
def test_live_quota_worker_retires_promptly_without_replaying_claim(wt, holds_claim):
    wt.config.set_auto_drain("Q", True)
    item = wt.q.enqueue(project="Q", note="fresh work")
    rec = _live_worker(wt, "Q")
    Path(rec["log"]).write_text(json.dumps({
        "type": "result", "is_error": True, "api_error_status": 429,
        "result": "You've hit your monthly spend limit",
    }) + "\n")
    if holds_claim:
        wt.q.claim_by_ref(item["ref"], rec["worker_id"])
    released = wt.workers.release_zombie_workers(queue="Q")
    assert len(released) == (0 if holds_claim else 1)
    if not holds_claim:
        cooldown = wt.workers.active_launch_failure_cooldown("Q", "claude")
        assert cooldown["reason"] == "engine usage limit"
    else:
        assert wt.q.list_items(project="Q")[0]["status"] == "in_progress"


def test_stale_idle_worker_without_claim_does_not_count_as_staffed(wt, monkeypatch):
    """An alive worker with no claim and no activity past STALE_IDLE_S is not
    draining, so it must not hold the spawn budget: claimable work spawns a
    fresh worker. A recently active one still counts as staffed."""
    wt.config.set_auto_drain("Q", True)  # desired_workers defaults to 1
    wt.q.enqueue(project="Q", note="claimable work")
    worker = _live_worker(wt, "Q")

    r = wt.workers.reconcile_once(dry_run=True)
    assert not [s for s in r["spawned"] if s["queue"] == "Q"]

    old = time.time() - wt.workers.STALE_IDLE_S - 60
    for path in (worker["log"], worker["_test_activity_path"]):
        os.utime(path, (old, old))
    monkeypatch.setattr(wt.workers, "_worker_idle_s",
                        lambda w: wt.workers.STALE_IDLE_S + 60)
    r = wt.workers.reconcile_once(dry_run=True)
    assert len([s for s in r["spawned"] if s["queue"] == "Q"]) == 1


def test_wt_workers_table_hides_retained_dead_rows_unless_all(wt, capsys):
    """Dead rebound rows are kept for REBOUND_RETENTION_S by design; a week of
    rebinds left ~100 of them in `wt workers` reading as stale workers. The
    table now shows live workers only (with a count), --all shows the rest,
    and --json keeps every row for programmatic callers (CCC)."""
    cli = _reloaded_cli(wt)
    now_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    wt.workers.record_worker(os.getpid(), "Q", "claude", "q-live", str(wt.tmp),
                             str(wt.tmp / "q-live.log"))
    wt.workers.record_worker(_dead_pid(), "Q", "claude", "q-tomb", str(wt.tmp),
                             str(wt.tmp / "q-tomb.log"))
    with wt.workers._WorkersFileLock():
        data = wt.workers._load()
        for row in data["workers"]:
            if row["worker_id"] == "q-tomb":
                row["rebound_at"] = now_iso
        wt.workers._save(data)

    assert cli.cmd_workers(SimpleNamespace(json=False, all=False)) == 0
    out = capsys.readouterr().out
    assert "q-live" in out and "q-tomb" not in out
    assert "1 dead record(s) retained" in out

    assert cli.cmd_workers(SimpleNamespace(json=False, all=True)) == 0
    out = capsys.readouterr().out
    assert "q-live" in out and "q-tomb" in out and "retained" not in out

    assert cli.cmd_workers(SimpleNamespace(json=True, all=False)) == 0
    ids = {w["worker_id"] for w in json.loads(capsys.readouterr().out)}
    assert ids == {"q-live", "q-tomb"}


def test_record_worker_merges_rebind_stub_instead_of_duplicating(wt):
    """A rebind stub that beat record_worker to the file must not leave two
    rows for one process (double-counted as two live workers)."""
    wid = "dup-w1"
    with wt.workers._WorkersFileLock():
        data = wt.workers._load()
        data["workers"].append({
            "worker_id": wid, "queue": "Q", "engine": "claude", "fifo": "",
            "started_at": "", "pid": os.getpid(), "rebound_at": "2026-01-01T00:00:00Z",
        })
        wt.workers._save(data)
    wt.workers.record_worker(
        pid=os.getpid(), queue="Q", engine="claude", worker_id=wid,
        fifo="/tmp/x.stdin", model="m",
    )
    rows = [r for r in wt.workers._load()["workers"] if r["worker_id"] == wid]
    assert len(rows) == 1
    assert rows[0]["fifo"] == "/tmp/x.stdin"
    assert rows[0]["rebound_at"] == "2026-01-01T00:00:00Z"


def test_live_worker_count_ignores_duplicate_rows(wt):
    for fifo in ("", "/tmp/a.stdin"):
        with wt.workers._WorkersFileLock():
            data = wt.workers._load()
            data["workers"].append({"worker_id": "dw", "queue": "Q", "engine": "claude",
                                    "pid": os.getpid(), "fifo": fifo})
            wt.workers._save(data)
    assert wt.workers.live_worker_count("Q") == 1
    assert wt.workers.worker_counts()["Q"]["live"] == 1


def test_renudge_idle_workers_rate_limited(wt, monkeypatch):
    sent = []
    monkeypatch.setattr(wt.workers, "notify_workers",
                        lambda q, text, **kw: sent.append(kw["only"]) or 1)
    monkeypatch.setattr(wt.workers, "_idle_renudged_at", {})
    live = [{"worker_id": "idle1"}, {"worker_id": "busy1"}]
    assert wt.workers._renudge_idle_workers("Q", live, {"busy1"}, now=1000.0) == 1
    assert sent == [{"idle1"}]
    assert wt.workers._renudge_idle_workers("Q", live, {"busy1"}, now=1010.0) == 0
    assert wt.workers._renudge_idle_workers("Q", live, {"busy1"}, now=1200.0) == 1
    assert wt.workers._renudge_idle_workers("Q", live, {"busy1", "idle1"}, now=2000.0) == 0


def test_reconcile_spawns_second_worker_when_only_live_worker_is_busy(wt):
    """A worker mid-ticket cannot take the claimable ticket now, so it must not
    'cover' it: a 2-worker queue with one busy worker spawns the other."""
    wt.config.set_auto_drain("Q", True)
    wt.config.set_desired_workers("Q", 2)
    busy = _live_worker(wt, "Q")
    held = wt.q.enqueue(project="Q", note="held")
    data = wt.q._load_unlocked()
    for it in data["items"]:
        if it["ref"] == held["ref"]:
            it["status"] = "in_progress"
            it["claimed_by"] = busy["worker_id"]
    wt.q._save_unlocked(data)
    wt.q.enqueue(project="Q", note="waiting")
    r = wt.workers.reconcile_once(dry_run=True)
    assert [s["queue"] for s in r["spawned"]] == ["Q"]


def test_session_active_age_flags_dead_pid_row_whose_session_still_writes(wt, tmp_path):
    """WT-17: a resumed session outliving its exec PID reads as active, not
    just DEAD, while alive stays PID-based; a live owner of the session wins."""
    import watchtower.workers as workers
    sid = "ab1aebae-36c3-4fda-b872-caa3c3f32318"
    row = {"worker_id": "ccc-x", "engine": "claude", "session_id": sid, "alive": False}
    assert workers.session_active_age_s(row, [row]) is None  # no transcript
    t = tmp_path / "claude-home" / "projects" / "-p" / f"{sid}.jsonl"
    t.parent.mkdir(parents=True)
    t.write_text("{}\n")
    now = time.time()
    os.utime(t, (now - 30, now - 30))
    age = workers.session_active_age_s(row, [row], now=now)
    assert age is not None and 29 <= age <= 31
    owner = {"worker_id": "ccc-y", "session_id": sid, "alive": True}
    assert workers.session_active_age_s(row, [row, owner], now=now) is None
    os.utime(t, (now - 3600, now - 3600))
    assert workers.session_active_age_s(row, [row], now=now) is None  # quiet


def test_claude_transcript_mtime_reads_live_mtimes_across_project_dirs(wt, tmp_path):
    """OPS-1153: the indexed lookup must agree with a fresh glob: newest of every
    project dir's copy, current mtimes (not ones cached with the index), and a
    transcript created after the index was built is still found."""
    import watchtower.workers as workers
    sid = "0d5e7c1a-2b4f-4c6d-8e9f-0a1b2c3d4e5f"
    row = {"worker_id": "ccc-x", "engine": "claude", "session_id": sid}
    projects = tmp_path / "claude-home" / "projects"
    older, newer = projects / "-a" / f"{sid}.jsonl", projects / "-b" / f"{sid}.jsonl"
    for t in (older, newer):
        t.parent.mkdir(parents=True)
        t.write_text("{}\n")
    (projects / "-c").mkdir()
    now = time.time()
    os.utime(older, (now - 300, now - 300))
    os.utime(newer, (now - 100, now - 100))
    assert workers._claude_transcript_mtime(row) == pytest.approx(now - 100)
    os.utime(older, (now - 10, now - 10))  # same index, newer write
    assert workers._claude_transcript_mtime(row) == pytest.approx(now - 10)
    late = "9f8e7d6c-5b4a-4321-8fed-cba987654321"
    (projects / "-c" / f"{late}.jsonl").write_text("{}\n")
    assert workers._claude_transcript_mtime({**row, "session_id": late}) > 0


@pytest.mark.skipif(sys.platform != "linux", reason="numeric process tokens require Linux /proc")
def test_session_liveness_accepts_numeric_and_asctime_tokens(wt,monkeypatch):
    w=wt.workers
    pid=os.getpid()
    token=Path(f'/proc/{pid}/stat').read_text().rsplit(')',1)[1].split()[19]
    assert w.claude_session_row_liveness({'pid':pid,'procStart':token})[0]=='alive'
    date=w._pid_start_token(pid,utc=True)
    assert w.claude_session_row_liveness({'pid':pid,'procStart':date})[0]=='alive'
    assert w.claude_session_row_liveness({'pid':pid,'procStart':str(int(token)+1)})[0]=='dead'
    assert w.claude_session_row_liveness({'pid':pid,'procStart':token,'started_at':'2000-01-01T00:00:00Z'})[0]=='dead'


def test_spawn_drops_one_shot_envelope(wt,monkeypatch):
    monkeypatch.setenv('WT_MESSAGE_ENVELOPE','parent-envelope')
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID','parent-session')
    monkeypatch.setenv('CODEX_THREAD_ID','parent-codex')
    env=wt.workers._spawn_env('new-child')
    assert not any(k in env for k in ('WT_MESSAGE_ENVELOPE','CLAUDE_CODE_SESSION_ID','CODEX_THREAD_ID'))


@pytest.mark.parametrize("engine", ["claude", "codex"])
def test_spawn_adhoc_stage_delivers_a_prompt_over_the_argv_string_limit(wt, monkeypatch, engine):
    """OPS-239: a supplement review goal (ticket + accepted plan + supplements)
    passed Linux's 128 KiB per-argument cap and Popen raised E2BIG. The real
    spawn path (_exitwrap included) must hand the engine the whole goal."""
    out = wt.tmp / "received.json"
    fake = wt.tmp / f"fake-{engine}"
    fake.write_text(
        "#!" + sys.executable + "\n"
        "import json, os, sys\n"
        f"json.dump({{'argv': sys.argv[1:], 'stdin': sys.stdin.read()}}, open({str(out)!r} + '.tmp', 'w'))\n"
        f"os.replace({str(out)!r} + '.tmp', {str(out)!r})\n")
    fake.chmod(0o755)
    monkeypatch.setitem(wt.workers._ENGINE_BIN, engine, str(fake))
    monkeypatch.setenv("WATCHTOWER_SPAWN_STAGGER_S", "0")
    monkeypatch.setenv("WATCHTOWER_STAGE_LAUNCH_GRACE_S", "0")
    monkeypatch.setattr(wt.workers, "WORKERS_FILE", wt.tmp / "workers.json")
    prompt = "REVIEW THIS\n" + "x" * (200 * 1024) + "\nEND-OF-GOAL"
    wt.workers.spawn_adhoc(prompt, engine, repo_path=str(wt.tmp),
                           name="plan-supplement-review-x-1-s1", stage="plan_reviewer",
                           ticket_ref="X-1", ticket_queue="X")
    deadline = time.time() + 20
    while not out.exists() and time.time() < deadline:
        time.sleep(0.05)
    got = json.loads(out.read_text())
    assert prompt in [got["stdin"]] + got["argv"]


def test_spawn_goal_over_fifo_buffer_waits_for_slow_reader(wt, tmp_path):
    """A drain goal larger than the 8 KiB macOS FIFO buffer blocks until the
    engine starts reading stdin, which claude only does after its SessionStart
    hooks finish. The old 1 s deadline expired first and the spawner SIGTERMed
    its own worker (exit 143 on every claude spawn once the goal hit ~9 KiB)."""
    fifo, rdwr = wt.workers._make_stdin_fifo(tmp_path / "w.log")
    assert fifo
    goal = "x" * 20000
    got = bytearray()

    def slow_reader():
        time.sleep(1.5)  # the engine is still running startup hooks
        while b"\n" not in got:
            got.extend(os.read(rdwr, 65536))

    t = threading.Thread(target=slow_reader)
    t.start()
    try:
        assert wt.workers._goal_write_timeout_s() >= 10
        assert wt.workers.write_to_worker_fifo(
            fifo, goal, timeout_s=wt.workers._goal_write_timeout_s(),
        )
        t.join(10)
        assert json.loads(bytes(got).decode()).get("type") == "user"
    finally:
        t.join(10)
        os.close(rdwr)


# ============================================ one ticket, one wake (WT-129)
def test_single_ticket_worker_only_receives_its_own_notice(wt, monkeypatch):
    wt.config.set_auto_drain("Q", True)
    single = _live_worker(wt, "Q", ref="Q-224")
    _live_worker(wt, "Q")
    item = wt.q.enqueue(project="Q", note="new work")
    wt.workers.dispatch_after_enqueue("Q", item["ref"])
    assert [_fifo_pending(fd) for fd in wt._readers] == [False, True]
    os.read(wt._readers[1], 65536)

    monkeypatch.setattr(wt.workers, "_idle_renudged_at", {})
    wt.workers._renudge_idle_workers("Q", wt.workers.list_workers(), set(),
                                     now=time.time() + 3600, depth=2)
    assert [_fifo_pending(fd) for fd in wt._readers] == [False, True]
    assert wt.workers.notify_workers("Q", "sent back", only={single["worker_id"]},
                                     ticket_ref="Q-224") == 1
    assert _fifo_pending(wt._readers[0])


def test_single_ticket_worker_leaves_drain_slot_available(wt):
    wt.config.set_auto_drain("Q", True)
    wt.config.set_desired_workers("Q", 1)
    _live_worker(wt, "Q", ref="Q-224")
    wt.q.enqueue(project="Q", note="unrelated work")
    result = wt.workers.reconcile_once(dry_run=True)
    assert [s["queue"] for s in result["spawned"]] == ["Q"]
    _live_worker(wt, "Q")
    assert wt.workers.live_worker_count("Q") == 1


def test_dispatch_wakes_exactly_one_of_several_idle_workers(wt):
    """WT-129: filing one ticket woke every idle worker on CCC; all but the
    claim winner spent a model turn on an empty `wt claim`."""
    wt.config.set_auto_drain("Q", True)
    for _ in range(3):
        _live_worker(wt, "Q")
    item = wt.q.enqueue(project="Q", note="one ticket")

    reason = wt.workers.dispatch_after_enqueue("Q", item["ref"])

    assert reason == "nudged 1 live worker(s) — immediate pickup"
    assert sum(_fifo_pending(fd) for fd in wt._readers) == 1


def test_back_to_back_filings_rotate_across_idle_workers(wt):
    """Least-recently-woken first: three filings reach three different
    workers instead of re-waking the first one three times."""
    wt.config.set_auto_drain("Q", True)
    for _ in range(3):
        _live_worker(wt, "Q")
    reached = []
    for i in range(3):
        item = wt.q.enqueue(project="Q", note=f"t{i}")
        wt.workers.dispatch_after_enqueue("Q", item["ref"])
        hit = [j for j, fd in enumerate(wt._readers) if _fifo_pending(fd)]
        assert len(hit) == 1
        os.read(wt._readers[hit[0]], 65536)  # drain it
        reached.append(hit[0])
    assert sorted(reached) == [0, 1, 2]


def test_notify_limit_counts_freshly_woken_idle_workers_as_told(wt):
    a = _live_worker(wt, "Q")
    _live_worker(wt, "Q")
    wt.workers._stamp_woken([a["worker_id"]], 1000.0)

    # depth 1, and `a` was woken 30 s ago: nobody else is woken yet.
    assert wt.workers.notify_workers("Q", "work", limit=1, fresh_wake_s=120,
                                     now=1030.0) == 0
    assert [_fifo_pending(fd) for fd in wt._readers] == [False, False]
    # Window passed without a claim: fan out to the other worker.
    assert wt.workers.notify_workers("Q", "work", limit=1, fresh_wake_s=120,
                                     now=1200.0) == 1
    assert [_fifo_pending(fd) for fd in wt._readers] == [False, True]


def test_renudge_wakes_at_most_depth_workers(wt, monkeypatch):
    calls = []
    monkeypatch.setattr(wt.workers, "notify_workers",
                        lambda q, text, **kw: calls.append(kw) or 1)
    monkeypatch.setattr(wt.workers, "_idle_renudged_at", {})
    live = [{"worker_id": f"w{i}"} for i in range(4)]
    wt.workers._renudge_idle_workers("Q", live, set(), now=1000.0, depth=2)
    assert calls[-1]["limit"] == 2
    assert calls[-1]["fresh_wake_s"] == wt.workers._IDLE_RENUDGE_S


def test_renudge_rechecks_depth_before_delivery(wt, monkeypatch):
    """A worker claimed the ticket while the tick ran: nobody is woken."""
    calls = []
    monkeypatch.setattr(wt.workers, "notify_workers",
                        lambda q, text, **kw: calls.append(kw) or 1)
    monkeypatch.setattr(wt.workers, "_idle_renudged_at", {})
    live = [{"worker_id": "w0"}]
    assert wt.workers._renudge_idle_workers(
        "Q", live, set(), now=1000.0, depth=1, depth_fn=lambda: 0) == 0
    assert calls == []


# --- one-off run workers end once their ticket leaves their hands ----------

def _run_once_worker(wt, ref, *, kind=""):
    proc = _spawn_sleeper()
    rec = wt.workers.record_worker(
        proc.pid, "Q", "claude", f"q-once-{proc.pid}",
        str(wt.tmp), str(wt.tmp / f"{proc.pid}.log"), ref=ref, kind=kind,
    )
    return rec, proc


def _stop(proc):
    try:
        proc.terminate()
        proc.wait()
    except Exception:
        pass


def test_finished_run_once_worker_is_ended(wt):
    ref = wt.q.enqueue(project="Q", note="one-off")["ref"]
    rec, proc = _run_once_worker(wt, ref)
    try:
        wt.q.claim_by_ref(ref, rec["worker_id"])
        # Still holding its claim: stays up.
        assert wt.workers.end_finished_run_once_workers(quiet_s=0) == []
        wt.q.close(ref, rec["worker_id"], resolution={"summary": "done"})
        actions = wt.workers.end_finished_run_once_workers(quiet_s=0)
        assert [(a["worker_id"], a["action"]) for a in actions] == [
            (rec["worker_id"], "sigterm")]
        assert actions[0]["ref"] == ref
        assert _wait_gone(proc.pid)
    finally:
        _stop(proc)


def test_run_once_worker_waits_for_quiet_period(wt):
    ref = wt.q.enqueue(project="Q", note="one-off")["ref"]
    rec, proc = _run_once_worker(wt, ref)
    try:
        wt.q.claim_by_ref(ref, rec["worker_id"])
        wt.q.close(ref, rec["worker_id"], resolution={"summary": "done"})
        assert wt.workers.end_finished_run_once_workers(quiet_s=3600) == []
        assert wt.workers._pid_alive(proc.pid)
    finally:
        _stop(proc)


def test_unclaimed_open_ticket_keeps_run_once_worker(wt):
    """Not yet claimed (or sent back): the run may still need to claim it."""
    ref = wt.q.enqueue(project="Q", note="one-off")["ref"]
    rec, proc = _run_once_worker(wt, ref)
    try:
        assert wt.workers.end_finished_run_once_workers(quiet_s=0) == []
        assert wt.workers._pid_alive(proc.pid)
    finally:
        _stop(proc)


def test_taken_over_ticket_ends_run_once_worker(wt):
    ref = wt.q.enqueue(project="Q", note="one-off")["ref"]
    rec, proc = _run_once_worker(wt, ref)
    try:
        wt.q.claim_by_ref(ref, "someone-else")
        actions = wt.workers.end_finished_run_once_workers(quiet_s=0)
        assert [a["reason"] for a in actions] == ["taken_over"]
        assert _wait_gone(proc.pid)
    finally:
        _stop(proc)


def test_adhoc_stage_session_is_not_ended_by_run_once_sweep(wt):
    ref = wt.q.enqueue(project="Q", note="one-off")["ref"]
    rec, proc = _run_once_worker(wt, ref, kind="adhoc")
    try:
        wt.q.claim_by_ref(ref, "w1")
        wt.q.close(ref, "w1", resolution={"summary": "done"})
        assert wt.workers.end_finished_run_once_workers(quiet_s=0) == []
        assert wt.workers._pid_alive(proc.pid)
    finally:
        _stop(proc)


def test_run_once_sweep_collects_children_it_ended(wt):
    """The daemon is the ended run's parent: no zombie may be left behind."""
    ref = wt.q.enqueue(project="Q", note="one-off")["ref"]
    rec, proc = _run_once_worker(wt, ref)
    wt.q.claim_by_ref(ref, rec["worker_id"])
    wt.q.close(ref, rec["worker_id"], resolution={"summary": "done"})
    assert wt.workers.end_finished_run_once_workers(quiet_s=0)
    deadline = time.time() + 5
    while proc.pid in wt.workers._ENDED_RUN_ONCE_PIDS and time.time() < deadline:
        time.sleep(0.05)
        wt.workers.end_finished_run_once_workers(quiet_s=0)
    assert proc.pid not in wt.workers._ENDED_RUN_ONCE_PIDS
    with pytest.raises(ChildProcessError):
        os.waitpid(proc.pid, os.WNOHANG)


@pytest.mark.skipif(not os.path.isdir("/proc"), reason="needs /proc")
def test_run_once_sweep_collects_zombies_inherited_across_reexec(wt, monkeypatch):
    """After the daemon re-execs, children it spawned earlier have no Popen;
    once they exit they must still be collected, not left as zombies."""
    proc = _spawn_sleeper()
    monkeypatch.setattr(
        wt.workers, "_INHERITED_CHILDREN", wt.workers._children_at_import())
    assert proc.pid in wt.workers._INHERITED_CHILDREN
    wt.workers._collect_ended_run_once_children()  # still running: kept
    assert proc.pid in wt.workers._INHERITED_CHILDREN
    os.kill(proc.pid, 9)
    deadline = time.time() + 5
    while not wt.workers._proc_zombie_start(proc.pid) and time.time() < deadline:
        time.sleep(0.05)
    wt.workers._collect_ended_run_once_children()
    assert proc.pid not in wt.workers._INHERITED_CHILDREN
    assert not os.path.exists(f"/proc/{proc.pid}")


def test_eve_ready_request_preempts_internal_work_and_gets_one_overflow_slot(wt):
    wt.config.set_auto_drain("Q", True)
    wt.config.set_desired_workers("Q", 2)
    for i in range(2):
        worker = _live_worker(wt, "Q", with_fifo=True)
        held = wt.q.enqueue(project="Q", note=f"held {i}")
        wt.q.claim_by_ref(held["ref"], worker["worker_id"])
    wt.q.enqueue(project="Q", note="internal", lane="express")
    def file(key, **options):
        return wt.q.enqueue(project="Q", note=key, client_id="example",
                            submitter="site-agent-pilot", dedupe_key="site-request:example:" + key,
                            **options)
    def planned():
        return [s["queue"] for s in wt.workers.reconcile_once(dry_run=True)["spawned"]]
    file("held", readiness="needs-spec")
    file("staff", text="Request from Amir (team) in a chat")
    assert planned() == []
    request = file("client")
    assert planned() == ["Q"]
    extra = _live_worker(wt, "Q", with_fifo=True)
    assert planned() == []
    assert wt.q.claim_next(project="Q", session_id=extra["worker_id"])["ref"] == request["ref"]
