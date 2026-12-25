"""Warm-process indexes over the read memo, and the shared roster snapshot."""

from __future__ import annotations

import os


def _seed(q):
    a = q.enqueue(project="HOT", note="a")
    b = q.enqueue(project="COLD", note="b")
    c = q.enqueue(project="HOT", note="c")
    q.claim_by_ref(c["ref"], "w-1")
    q._load_unlocked(readonly=True)
    return a, b, c


def test_warm_scoped_reads_match_a_scan_and_keep_order(wt_env):
    a, b, c = _seed(wt_env.queue)
    assert [i["ref"] for i in wt_env.queue.list_items(project="hot", readonly=True)] == [a["ref"], c["ref"]]
    assert [i["ref"] for i in wt_env.queue.list_items(project="HOT", status="open", readonly=True)] == [a["ref"]]
    assert [i["ref"] for i in wt_env.queue.list_items(status="open", readonly=True)] == [a["ref"], b["ref"]]
    assert wt_env.queue.list_items(project="NONE", readonly=True) == []
    for ident in (c["ref"], c["ref"].lower(), c["number"], str(c["number"])):
        assert wt_env.queue.get(ident)["ref"] == c["ref"]
    assert wt_env.queue.get("HOT-999") is None


def test_returned_lists_and_private_copies_cannot_corrupt_the_index(wt_env):
    a, _, c = _seed(wt_env.queue)
    shared = wt_env.queue.list_items(project="HOT", readonly=True)
    shared.append({"ref": "junk"})
    shared.pop(0)
    wt_env.queue.list_items(project="HOT")[0]["note"] = "mutated"
    wt_env.queue.get(a["ref"])["status"] = "closed"
    again = wt_env.queue.list_items(project="HOT", readonly=True)
    assert [i["ref"] for i in again] == [a["ref"], c["ref"]]
    assert again[0]["note"] == "a" and again[0]["status"] == "open"


def test_write_and_cleared_memo_rebuild_the_index(wt_env):
    a, _, _ = _seed(wt_env.queue)
    assert wt_env.queue.list_items(project="HOT", blocked_only=True, readonly=True) == []
    wt_env.queue.claim_by_ref(a["ref"], "w-2")
    wt_env.queue.block(a["ref"], "w-2", question="which?")
    assert [i["ref"] for i in wt_env.queue.list_items(blocked_only=True, readonly=True)] == [a["ref"]]
    assert [i["ref"] for i in wt_env.queue.list_blocked("HOT")] == [a["ref"]]
    assert wt_env.queue.get(a["ref"])["needs_input"]
    new = wt_env.queue.enqueue(project="HOT", note="d")
    assert wt_env.queue.list_items(project="HOT", readonly=True)[-1]["ref"] == new["ref"]
    wt_env.queue._READ_DB_MEMO.clear()
    assert wt_env.queue.get(new["ref"])["note"] == "d"


def test_stamp_only_change_keeps_the_snapshot(wt_env, monkeypatch):
    _seed(wt_env.queue)
    before = wt_env.queue._load_unlocked(readonly=True)
    db = wt_env.queue._db_path()
    os.utime(db, ns=(1, 1))
    monkeypatch.setattr(wt_env.queue, "_normalize_items", lambda *a, **k: (_ for _ in ()).throw(
        AssertionError("unchanged store renormalized")))
    assert wt_env.queue._load_unlocked(readonly=True) is before


def test_roster_snapshot_rereads_only_when_workers_file_changes(wt_env, monkeypatch):
    w = wt_env.workers
    calls = []
    monkeypatch.setattr(w, "list_workers", lambda **_: calls.append(1) or [{"worker_id": "x"}])
    w.WORKERS_FILE.write_text('{"workers": []}')
    roster = w._RosterSnapshot()
    roster()[0]["worker_id"] = "mutated"
    assert roster() == [{"worker_id": "x"}] and len(calls) == 1
    w.WORKERS_FILE.write_text('{"workers": [] }')
    roster()
    assert len(calls) == 2


def test_fleet_pass_reads_the_roster_once_for_idle_queues(wt_env, monkeypatch):
    for name in ("AAA", "BBB", "CCC", "DDD"):
        wt_env.queue.enqueue(project=name, note="x", source="test")
    w = wt_env.workers
    calls = []
    real = w.list_workers
    monkeypatch.setattr(w, "list_workers", lambda *a, **k: calls.append(1) or real(*a, **k))
    w.reconcile_once(dry_run=True)
    assert len(calls) <= 3  # staffing_before, the shared snapshot, one spare
