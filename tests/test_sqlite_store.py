"""SQLite queue store: the .db beside the legacy JSON path is authoritative
once it exists; JSON is a migration source and an export format only.

Design: docs/superpowers/specs/2026-08-20-sqlite-store-design.md
"""

from __future__ import annotations

import importlib
import json
import sqlite3

import pytest


@pytest.fixture()
def wt(tmp_path, monkeypatch):
    monkeypatch.setenv("WATCHTOWER_STORE", str(tmp_path / "queue.json"))
    monkeypatch.setenv("WATCHTOWER_ACTIVITY_LOG", str(tmp_path / "activity.log"))
    monkeypatch.setenv("WATCHTOWER_CONFIG_FILE", str(tmp_path / "queue-config.json"))
    monkeypatch.setenv("WATCHTOWER_GH_LIST_CACHE_FILE", str(tmp_path / "gh-list-cache.json"))

    import watchtower.cli as cli
    import watchtower.queue as q

    importlib.reload(q)
    importlib.reload(cli)

    class Ns:
        pass

    ns = Ns()
    ns.json_store = tmp_path / "queue.json"
    ns.db = tmp_path / "queue.db"
    ns.q = q
    ns.cli = cli
    return ns


def _db_rows(db):
    conn = sqlite3.connect(str(db))
    try:
        return dict(conn.execute("SELECT number, item_json FROM items").fetchall())
    finally:
        conn.close()


def _seed_legacy_json(ns, counter=0, items=()):
    ns.json_store.write_text(json.dumps({"counter": counter, "items": list(items)}))


# ---------------------------------------------------------------- fresh stores


def test_first_mutation_creates_db_not_json(wt):
    it = wt.q.enqueue(project="NEW", note="first")
    assert wt.db.exists()
    assert not wt.json_store.exists()
    assert it["ref"] == "NEW-1"
    assert wt.q.store_path() == wt.db


def test_store_path_is_json_until_db_exists(wt):
    assert wt.q.store_path() == wt.json_store
    wt.q.enqueue(project="P", note="x")
    assert wt.q.store_path() == wt.db


def test_roundtrip_through_public_api(wt):
    it = wt.q.enqueue(project="RT", note="hello", text="full prompt")
    claimed = wt.q.claim_by_ref(it["ref"], "worker-1")
    assert claimed["status"] == "in_progress"
    closed = wt.q.close(it["ref"], session_id="worker-1", resolution="done")
    assert closed["status"] == "closed"
    again = wt.q.get(it["ref"])
    assert again["resolution"]["summary"] == "done"
    assert [e["event"] for e in again["history"]] == ["filed", "claim", "close"]


# ------------------------------------------------------------------- migration


def test_json_store_migrates_on_first_mutation(wt):
    _seed_legacy_json(
        wt,
        counter=7,
        items=[
            {
                "number": 5,
                "project": "OLD",
                "seq": 1,
                "ref": "OLD-1",
                "status": "closed",
                "note": "legacy closed",
            },
            {
                "number": 7,
                "project": "OLD",
                "seq": 2,
                "ref": "OLD-2",
                "status": "open",
                "note": "legacy open",
            },
        ],
    )
    # Readers see the JSON before any migration happens (and create no DB).
    assert {it["ref"] for it in wt.q.list_items(project="OLD")} == {"OLD-1", "OLD-2"}
    assert not wt.db.exists()

    it = wt.q.enqueue(project="OLD", note="post-migration ticket")
    assert wt.db.exists()
    # Refs and the counter survive: the new ticket continues the sequence.
    assert it["number"] == 8
    assert it["ref"] == "OLD-3"
    rows = _db_rows(wt.db)
    assert set(rows) == {5, 7, 8}
    # The JSON file is left in place, frozen: mutations no longer touch it.
    frozen = json.loads(wt.json_store.read_text())
    assert {i["ref"] for i in frozen["items"]} == {"OLD-1", "OLD-2"}


def test_json_edits_after_migration_are_ignored(wt):
    wt.q.enqueue(project="A", note="in db")
    _seed_legacy_json(wt, counter=99, items=[{"number": 50, "project": "B", "ref": "B-1", "status": "open"}])
    assert [it["note"] for it in wt.q.list_items(project="A")] == ["in db"]
    assert wt.q.get("B-1") is None
    # The stale JSON counter must not leak into new numbering either.
    assert wt.q.enqueue(project="A", note="two")["number"] == 2


def test_migrate_store_cli(wt, capsys):
    _seed_legacy_json(wt, counter=3, items=[{"number": 3, "project": "M", "seq": 1, "ref": "M-1", "status": "open", "note": "x"}])
    assert wt.cli.main(["migrate-store"]) == 0
    out = capsys.readouterr().out
    assert "1 item" in out
    assert wt.db.exists()
    assert wt.q.get("M-1")["note"] == "x"
    # Second run is a no-op, not an error.
    assert wt.cli.main(["migrate-store"]) == 0


def test_migration_renumbers_duplicate_numbers_instead_of_collapsing(wt):
    # The CCC/WT dual-writer era left real stores with distinct tickets
    # sharing a number (e.g. CCC-236 and OPS-4 both number 346). Migration
    # must keep every ticket: refs are the human-facing ids and stay
    # untouched; the later duplicate gets a fresh internal number.
    _seed_legacy_json(
        wt,
        counter=10,
        items=[
            {"number": 4, "project": "CCC", "seq": 1, "ref": "CCC-1", "status": "closed", "note": "first"},
            {"number": 4, "project": "OPS", "seq": 1, "ref": "OPS-1", "status": "closed", "note": "second"},
            {"number": 10, "project": "CCC", "seq": 2, "ref": "CCC-2", "status": "open", "note": "third"},
        ],
    )
    assert wt.cli.main(["migrate-store"]) == 0
    rows = _db_rows(wt.db)
    assert len(rows) == 3
    assert wt.q.get("CCC-1")["number"] == 4
    assert wt.q.get("OPS-1")["number"] == 11
    assert wt.q.get("CCC-2")["number"] == 10
    # Counter cleared the renumbered range so new tickets stay unique.
    assert wt.q.enqueue(project="CCC", note="fresh")["number"] == 12


# ------------------------------------------------------------------ diff saves


def test_mutation_touches_only_its_row(wt):
    a = wt.q.enqueue(project="D", note="a")
    b = wt.q.enqueue(project="D", note="b")
    before = _db_rows(wt.db)
    wt.q.claim_by_ref(b["ref"], "w-1")
    after = _db_rows(wt.db)
    assert after[a["number"]] == before[a["number"]]
    assert after[b["number"]] != before[b["number"]]


def test_deleted_items_are_removed_from_db(wt):
    a = wt.q.enqueue(project="DEL", note="keep")
    b = wt.q.enqueue(project="DEL", note="drop")
    with wt.q._FileLock(wt.q._lock_path()):
        data = wt.q._load_unlocked()
        data["items"] = [it for it in data["items"] if it["number"] != b["number"]]
        wt.q._save_unlocked(data)
    assert set(_db_rows(wt.db)) == {a["number"]}
    assert wt.q.get(b["ref"]) is None


def test_revision_bumps_on_every_save(wt):
    assert wt.q.revision() == 0
    wt.q.enqueue(project="R", note="one")
    r1 = wt.q.revision()
    assert r1 >= 1
    wt.q.enqueue(project="R", note="two")
    assert wt.q.revision() > r1


def test_counter_guard_still_applies(wt):
    # A stored counter behind the max item number gets bumped on load (WT-2).
    _seed_legacy_json(wt, counter=1, items=[{"number": 9, "project": "G", "seq": 1, "ref": "G-1", "status": "open"}])
    it = wt.q.enqueue(project="G", note="new")
    assert it["number"] == 10


# -------------------------------------------------------------- failure modes


def test_corrupt_json_without_db_fails_closed(wt):
    wt.json_store.write_text("{not-json")
    with pytest.raises(Exception):
        wt.q._load_unlocked(strict=True)
    assert wt.q._load_unlocked() == {"counter": 0, "items": []}
    # A corrupt source must never silently become an empty authoritative DB.
    assert not wt.db.exists()


def test_corrupt_db_fails_closed(wt):
    wt.q.enqueue(project="C", note="x")
    wt.db.write_bytes(b"garbage not a database file")
    with pytest.raises(Exception):
        wt.q._load_unlocked(strict=True)
    assert wt.q._load_unlocked() == {"counter": 0, "items": []}


# ---------------------------------------------------------------- json export


def test_export_json_roundtrip(wt, tmp_path, capsys):
    wt.q.enqueue(project="EX", note="ticket one")
    wt.q.enqueue(project="EX", note="ticket two")
    out_path = tmp_path / "dump.json"
    assert wt.cli.main(["export-json", "-o", str(out_path)]) == 0
    capsys.readouterr()
    dumped = json.loads(out_path.read_text())
    assert dumped["counter"] == 2
    assert [i["note"] for i in dumped["items"]] == ["ticket one", "ticket two"]
    # No -o prints to stdout.
    assert wt.cli.main(["export-json"]) == 0
    assert json.loads(capsys.readouterr().out)["counter"] == 2


def test_scoped_listing_isolates_nested_results_and_observes_writes(wt):
    first = wt.q.enqueue(project="HOT", note="first")
    wt.q.enqueue(project="OTHER", note="outside scope")
    page = wt.q.list_items(project="HOT")
    page[0]["history"][0]["event"] = "caller mutation"
    page[0]["note"] = "caller mutation"
    assert wt.q.list_items(project="HOT")[0]["note"] == "first"
    assert wt.q.list_items(project="HOT")[0]["history"][0]["event"] == "filed"
    wt.q.claim_by_ref(first["ref"], "worker")
    assert wt.q.list_items(status="open", project="HOT") == []
    assert wt.q.list_items(status="in_progress", project="HOT")[0]["claimed_by"] == "worker"


def test_scoped_listing_does_not_copy_unrelated_archive(wt):
    wt.q.enqueue(project="HOT", note="first")
    wt.q.enqueue(project="OTHER", note="archive")
    snapshot = wt.q._load_unlocked(readonly=True)

    class CannotCopy:
        def __deepcopy__(self, memo):
            raise AssertionError("unrelated archive copied")

        def __reduce__(self):
            raise AssertionError("unrelated archive serialized")

    other = next(it for it in snapshot["items"] if it["project"] == "OTHER")
    other["archive_probe"] = CannotCopy()
    assert wt.q.list_items(project="HOT")[0]["note"] == "first"
    assert wt.q.list_items(status="in_progress") == []


def test_readonly_store_does_not_serialize_archive_and_mutable_read_is_private(wt, monkeypatch):
    wt.q.enqueue(project="HOT", note="first")
    wt.q._READ_DB_MEMO.clear()
    import pickle

    def forbidden(*args, **kwargs):
        raise AssertionError("read-only store serialized the archive")

    with monkeypatch.context() as m:
        m.setattr(pickle, "dumps", forbidden)
        snapshot = wt.q._load_unlocked(readonly=True)
        assert snapshot["items"][0]["note"] == "first"
        assert wt.q._load_unlocked(readonly=True) == snapshot
    writable = wt.q._load_unlocked()
    writable["items"][0]["history"][0]["event"] = "caller mutation"
    assert snapshot["items"][0]["history"][0]["event"] == "filed"
    assert wt.q._load_unlocked()["items"][0]["history"][0]["event"] == "filed"


def test_scoped_candidates_do_not_evaluate_other_queues_but_keep_dependencies(wt, monkeypatch):
    target = wt.q.enqueue(project="HOT", note="ready")
    foreign = wt.q.enqueue(project="OTHER", note="unrelated")
    from watchtower import config

    def meets_floor(model, floor):
        assert floor != "foreign-probe", "evaluated a different queue's model policy"
        return True

    foreign["model_floor"] = "foreign-probe"
    target["blocked_by"] = [foreign["ref"]]
    foreign["status"] = "closed"
    monkeypatch.setattr(config, "model_meets_floor", meets_floor)
    items = [target, foreign, dict(foreign, ref="OTHER-2", status="open")]
    assert wt.q._claim_candidates(items, all_items=items, project="HOT", worker_model="test") == [target]


def test_reread_after_write_decodes_only_changed_rows(wt, monkeypatch):
    # Workers write the store about once a second; a reread must not
    # re-decode the unchanged archive (it pinned the daemon's CPU).
    a = wt.q.enqueue(project="RR", note="a")
    b = wt.q.enqueue(project="RR", note="b")
    c = wt.q.enqueue(project="RR", note="c")
    wt.q._load_unlocked(readonly=True)
    wt.q.claim_by_ref(b["ref"], "w-1")

    decoded = []
    real_loads = wt.q.json.loads

    def counting_loads(s, *args, **kwargs):
        decoded.append(s)
        return real_loads(s, *args, **kwargs)

    monkeypatch.setattr(wt.q.json, "loads", counting_loads)
    items = {it["ref"]: it for it in wt.q._load_unlocked(readonly=True)["items"]}
    item_rows = [s for s in decoded if '"note"' in s]
    assert len(item_rows) == 1 and '"b"' in item_rows[0]
    assert items[b["ref"]]["status"] == "in_progress"
    assert items[a["ref"]]["note"] == "a" and items[c["ref"]]["note"] == "c"
    # Mutable reads stay private copies of the reused rows.
    writable = wt.q._load_unlocked()
    writable["items"][0]["note"] = "caller mutation"
    assert wt.q._load_unlocked(readonly=True)["items"][0]["note"] == "a"


def test_readonly_list_items_skips_store_copy_and_keeps_memo_list(wt, monkeypatch):
    wt.q.enqueue(project="RO", note="one")
    wt.q.enqueue(project="RO", note="two")
    wt.q._load_unlocked(readonly=True)
    import pickle

    def forbidden(*args, **kwargs):
        raise AssertionError("read-only listing copied the store")

    with monkeypatch.context() as m:
        m.setattr(pickle, "loads", forbidden)
        m.setattr(pickle, "dumps", forbidden)
        listed = wt.q.list_items(readonly=True)
        assert [it["note"] for it in listed] == ["one", "two"]
        listed.append({"ref": "GH-1"})  # what the GitHub merge does
        assert len(wt.q.list_items(readonly=True)) == 2
        assert [it["note"] for it in wt.q.list_items(project="RO", readonly=True)] == ["one", "two"]


def test_unmemoized_mutable_read_does_not_leak_into_row_cache(wt, monkeypatch):
    # When the store moves mid-read the snapshot is not memoized; a mutating
    # caller that never saves (takeover dry-run cancel) must still get
    # private items, not the shared parsed rows.
    wt.q.enqueue(project="LK", note="orig")
    wt.q._load_unlocked(readonly=True)
    wt.q.enqueue(project="LK", note="other")
    stamps = iter(range(1000))
    monkeypatch.setattr(wt.q, "_db_stamp", lambda db: (next(stamps),))
    data = wt.q._load_unlocked()
    shared = {id(row[1]) for rows in wt.q._READ_DB_ROWS.values() for row in rows.values()}
    assert shared and not any(id(it) in shared for it in data["items"])


# ------------------------------------------------- incremental refresh (WT-122)


def _decodes(monkeypatch, q):
    """Count json.loads calls made while refreshing the store."""
    calls = []
    real = q.json.loads

    def counting(raw, *a, **k):
        calls.append(raw)
        return real(raw, *a, **k)

    monkeypatch.setattr(q.json, "loads", counting)
    return calls


def test_refresh_decodes_only_changed_rows(wt, monkeypatch):
    for i in range(6):
        wt.q.enqueue(project="RV", note=f"n{i}")
    conn = sqlite3.connect(str(wt.db))
    cols = {r[1] for r in conn.execute("PRAGMA table_info(items)")}
    conn.close()
    assert "rev" in cols
    before = {it["number"]: it for it in wt.q._load_unlocked(readonly=True)["items"]}
    wt.q.update_status("RV-3", "in_progress", "w1")
    calls = _decodes(monkeypatch, wt.q)
    after = {it["number"]: it for it in wt.q._load_unlocked(readonly=True)["items"]}
    assert len(calls) == 1
    changed = [n for n in after if after[n] is not before[n]]
    assert [after[n]["ref"] for n in changed] == ["RV-3"]
    assert after[changed[0]]["status"] == "in_progress"


def test_refresh_sees_direct_sql_writes(wt):
    # Older binaries and direct SQL (owner_wait_init) bypass _save_store; the
    # triggers still move the row's rev, so readers never serve stale rows.
    a = wt.q.enqueue(project="RV", note="orig")
    wt.q.enqueue(project="RV", note="other")
    wt.q._load_unlocked(readonly=True)
    item = dict(a, note="edited")
    conn = sqlite3.connect(str(wt.db))
    with conn:
        conn.execute("UPDATE items SET item_json=? WHERE number=?",
                     (wt.q._canon(item), a["number"]))
    conn.close()
    wt.q._READ_DB_MEMO.clear()  # same-second write: the stamp may not move
    notes = {it["ref"]: it["note"] for it in wt.q._load_unlocked(readonly=True)["items"]}
    assert notes == {a["ref"]: "edited", "RV-2": "other"}


def test_store_without_rev_column_reads_and_upgrades(wt):
    wt.q.enqueue(project="OLD", note="one")
    conn = sqlite3.connect(str(wt.db))
    with conn:
        for name in wt.q._REV_TRIGGERS:
            conn.execute(f"DROP TRIGGER {name}")
        conn.execute("DROP INDEX idx_items_rev")
        conn.execute("ALTER TABLE items DROP COLUMN rev")
    conn.close()
    wt.q._READ_DB_MEMO.clear()
    wt.q._READ_DB_ROWS.clear()
    assert [it["note"] for it in wt.q._load_unlocked(readonly=True)["items"]] == ["one"]
    wt.q.enqueue(project="OLD", note="two")  # a save adds the column back
    conn = sqlite3.connect(str(wt.db))
    assert "rev" in {r[1] for r in conn.execute("PRAGMA table_info(items)")}
    conn.close()
    assert [it["note"] for it in wt.q._load_unlocked(readonly=True)["items"]] == ["one", "two"]


def test_cold_sqlite_queries_skip_closed_archive_decode(wt, monkeypatch):
    from watchtower import takeover

    for i in range(40):
        closed = wt.q.enqueue(project="ARCH", note=f"archived {i}")
        wt.q.close(closed["ref"], resolution="done", force=True)
    open_item = wt.q.enqueue(project="LIVE", note="active work")
    blocked_item = wt.q.enqueue(project="LIVE", note="needs decision")
    wt.q.block(blocked_item["ref"], question="Proceed?", force=True)

    def clear_warm_caches():
        wt.q._READ_DB_MEMO.clear()
        wt.q._READ_DB_ROWS.clear()

    real_loads = json.loads
    decoded = []
    monkeypatch.setattr(wt.q.json, "loads", lambda s, *a, **kw: decoded.append(1) or real_loads(s, *a, **kw))

    clear_warm_caches()
    decoded.clear()
    got = wt.q.get(f"{open_item['ref'].lower()}:stale-slug")
    assert got is not None and got["ref"] == open_item["ref"]
    assert len(decoded) == 1
    assert wt.q.get("LIVE-999") is None

    clear_warm_caches()
    decoded.clear()
    live_rows = wt.q.list_items(project="LIVE")
    assert {r["ref"] for r in live_rows} == {open_item["ref"], blocked_item["ref"]}
    assert len(decoded) == 2

    clear_warm_caches()
    decoded.clear()
    blocked_rows = wt.q.list_blocked()
    assert [r["ref"] for r in blocked_rows] == [blocked_item["ref"]]
    assert len(decoded) == 1

    clear_warm_caches()
    decoded.clear()
    assert takeover.status_all()["supervisions"] == []
    assert len(decoded) == 0
