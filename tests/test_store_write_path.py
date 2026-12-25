"""One-ticket writes touch one row: same stored result, none of the archive."""
from __future__ import annotations

import copy
import json
import sqlite3

import pytest

import watchtower.eve_delivery as eve
import watchtower.queue as q
import watchtower.takeover as takeover

ARCHIVE = 60


@pytest.fixture(params=["cold", "warm"])
def store(request, tmp_path, monkeypatch):
    """A store with an archive; ``cold`` forgets every cache before each write."""
    monkeypatch.setenv("WATCHTOWER_STORE", str(tmp_path / "queue.json"))
    monkeypatch.setenv("WATCHTOWER_ACTIVITY_LOG", str(tmp_path / "activity.log"))
    monkeypatch.setenv("WATCHTOWER_CONFIG_FILE", str(tmp_path / "queue-config.json"))
    q.enqueue(project="W", note="live")
    data = q._load_unlocked()
    for n in range(2, ARCHIVE + 2):
        data["items"].append({"number": n, "seq": n, "ref": f"W-{n}", "project": "W", "note": "old",
                              "status": "closed", "closed_at": "2026-01-01T00:00:00Z", "history": []})
    data["counter"] = ARCHIVE + 1
    q._save_unlocked(data)

    def ready():
        if request.param == "cold":
            forget()
        else:
            q._load_unlocked(readonly=True)

    ready()
    return ready


def forget():
    q._READ_DB_MEMO.clear()
    q._READ_DB_ROWS.clear()


def sql(query, *args):
    conn = sqlite3.connect(str(q._db_path()))
    try:
        return conn.execute(query, args).fetchall()
    finally:
        conn.close()


def revs():
    return dict(sql("SELECT number, rev FROM items"))


def revision():
    return int(sql("SELECT value FROM meta WHERE key = 'revision'")[0][0])


def edit(ref, **fields):
    data = q._load_unlocked()
    next(i for i in data["items"] if i["ref"] == ref).update(fields)
    q._save_unlocked(data)


@pytest.fixture()
def cost(monkeypatch):
    """Count rows serialized and whole-store SELECTs of item_json."""
    seen = {"canon": 0, "scans": []}
    canon, connect = q._canon, q._connect

    def count(it):
        seen["canon"] += 1
        return canon(it)

    def trace(statement):
        if "item_json FROM items" in statement and "WHERE" not in statement:
            seen["scans"].append(statement)

    def traced(*args, **kwargs):
        conn = connect(*args, **kwargs)
        conn.set_trace_callback(trace)
        return conn

    monkeypatch.setattr(q, "_canon", count)
    monkeypatch.setattr(q, "_connect", traced)
    return seen


def supervised(it, sup):
    sup["note"] = "seen"


@pytest.mark.parametrize("write,event", [
    (lambda: q.comment("W-1", "hello", by="t"), "comment"),
    (lambda: q.claim_by_ref("W-1", "worker-1"), "claim"),
    (lambda: q.close("W-1", resolution={"summary": "done"}), "close"),
    (lambda: takeover._update("W-1", 7, supervised), None),
])
def test_one_ticket_write_leaves_the_archive_alone(store, cost, write, event):
    if event is None:
        edit("W-1", supervision={"generation": 7})
    store()
    before, rev0 = revs(), revision()
    cost["canon"], cost["scans"][:] = 0, []
    write()
    assert cost["scans"] == []
    assert cost["canon"] < 12
    after = revs()
    assert {n for n in after if after[n] != before.get(n)} == {1}
    assert revision() > rev0
    if event:
        assert q.get("W-1")["history"][-1]["event"] == event or event in [
            h["event"] for h in q.get("W-1")["history"]]
    # The incremental result is what a full rebuild would have stored.
    raw = dict(sql("SELECT number, item_json FROM items"))
    forget()
    for it in q._load_unlocked()["items"]:
        assert json.loads(raw[it["number"]]) == it


def test_block_writes_one_row_and_its_events(store, cost):
    q.claim_by_ref("W-1", "worker-1")
    store()
    before = revs()
    events = sql("SELECT count(*) FROM item_events WHERE number = 1")[0][0]
    cost["canon"], cost["scans"][:] = 0, []
    q.block("W-1", "worker-1", "Vendor has to reply")
    assert cost["scans"] == [] and cost["canon"] < 12
    after = revs()
    assert {n for n in after if after[n] != before[n]} == {1}
    assert sql("SELECT count(*) FROM item_events WHERE number = 1")[0][0] > events


def test_takeover_update_without_a_change_does_not_save(store):
    edit("W-1", supervision={"generation": 7})
    store()
    before, rev0 = revs(), revision()
    out = takeover._update("W-1", 7, lambda it, sup: None)
    assert out["ref"] == "W-1"
    assert (revs(), revision()) == (before, rev0)
    assert takeover._update("W-1", 8, supervised) is None


def test_close_still_runs_the_delivery_check(store, monkeypatch):
    calls = []
    monkeypatch.setattr(eve, "check_close", lambda db, old, new: calls.append(
        (old["ref"], old["status"], new["status"])))
    store()
    q.close("W-1", resolution={"summary": "done"})
    assert calls == [("W-1", "open", "closed")]


def test_refused_delivery_check_stores_nothing(store, monkeypatch):
    def refuse(db, old, new):
        raise ValueError("no delivery")
    monkeypatch.setattr(eve, "check_close", refuse)
    store()
    rev0 = revision()
    with pytest.raises(ValueError, match="no delivery"):
        q.close("W-1", resolution={"summary": "done"})
    assert q.get("W-1")["status"] == "open"
    assert revision() == rev0
    forget()
    assert q.get("W-1")["status"] == "open"


def test_closing_an_original_updates_its_closed_and_open_followers(store):
    follower = q.enqueue(project="W", note="same thing")["ref"]
    edit(follower, duplicate_of="W-1")
    edit("W-5", duplicate_of="W-1")
    store()
    before = revs()
    q.close("W-1", resolution={"summary": "fixed once"})
    forget()
    for ref in (follower, "W-5"):
        it = q.get(ref)
        assert it["duplicate_result"]["status"] == "closed", ref
    changed = {n for n, rev in revs().items() if rev != before[n]}
    assert changed == {1, 5, q.get(follower)["number"]}


def test_saving_twice_and_reverting_stores_the_last_state(store):
    with q._FileLock(q._lock_path()):
        data = q._load_ticket_unlocked("W-1")
        it = next(i for i in data["items"] if i["ref"] == "W-1")
        original = it["note"]
        it["note"] = "changed"
        q._save_unlocked(data)
        it["note"] = original
        q._save_unlocked(data)
    forget()
    assert q.get("W-1")["note"] == original


def test_full_load_still_saves_type_only_edits_and_deletes(store):
    edit("W-1", flag=1)
    edit("W-1", flag=True)
    assert json.loads(sql("SELECT item_json FROM items WHERE number = 1")[0][0])["flag"] is True
    data = q._load_unlocked()
    data["items"] = [i for i in data["items"] if i["number"] != 9]
    q._save_unlocked(data)
    assert sql("SELECT 1 FROM items WHERE number = 9") == []
    assert len(revs()) == ARCHIVE


def test_a_loaded_store_is_still_plain_json(store):
    data = q._load_unlocked()
    assert json.loads(json.dumps(data)) == data
    clone = copy.deepcopy(data)
    clone["items"][0]["note"] = "from the clone"
    assert data["items"][0]["note"] == "live"
    q._save_unlocked(clone)
    assert q.get("W-1")["note"] == "from the clone"


def test_partial_load_refuses_a_replaced_store(store):
    forget()
    with q._FileLock(q._lock_path()):
        data = q._load_ticket_unlocked("W-1")
        assert data.base.partial and len(data["items"]) == 1
        db = q._db_path()
        other = db.with_suffix(".new")
        other.write_bytes(db.read_bytes())
        other.replace(db)
        with pytest.raises(RuntimeError, match="replaced"):
            q._save_unlocked(data)


LEGACY = {"status": "in_progress", "needs_input": True, "claimed_by": "w-1",
          "block_question": "Which?",
          "history": [{"event": "block", "at": "2026-01-01T00:00:00Z",
                       "by": {"kind": "worker", "id": "w-1"}}]}


@pytest.mark.parametrize("almost", [
    {},                                                     # nothing blocked at all
    {**LEGACY, "claimed_by": None},
    {**LEGACY, "stage_session": {"escalated": True}},
    {**LEGACY, "plan": {"status": "blocked"}},
    {**LEGACY, "history": [{"event": "block", "by": {"kind": "system"}}]},
])
def test_migrate_legacy_blocks_loads_nothing_when_none_qualify(store, monkeypatch, almost):
    edit("W-1", **almost)
    store()

    def forbidden(*args, **kwargs):
        raise AssertionError("took the lock or a mutable load")
    ops = []
    monkeypatch.setattr(q, "_record_store_op", lambda op, *args: ops.append(op))
    monkeypatch.setattr(q, "_load_shared_unlocked", forbidden)
    monkeypatch.setattr(q, "_FileLock", forbidden)
    assert q.migrate_legacy_blocks() == []
    assert not {"mutable_load", "shared_load", "save"} & set(ops)


def test_migrate_legacy_blocks_still_parks_a_real_one(store):
    edit("W-1", **LEGACY)
    store()
    before = revs()
    assert q.migrate_legacy_blocks(dry_run=True) == ["W-1"]
    assert revs() == before
    assert q.migrate_legacy_blocks() == ["W-1"]
    forget()
    assert q.get("W-1")["status"] == q.PARKED_STATUS
    assert {n for n, rev in revs().items() if rev != before[n]} == {1}
    assert q.migrate_legacy_blocks() == []
