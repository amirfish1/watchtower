import json
import argparse
import sqlite3
import time
import zlib
from datetime import datetime, timezone

import pytest

from watchtower import cli, related, related_cli, queue as q, config, github_backend as gh


def iso(ts):
    return datetime.fromtimestamp(ts, timezone.utc).isoformat()


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    monkeypatch.setenv("WATCHTOWER_DATA_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("WATCHTOWER_STORE", str(tmp_path / "queue.json"))
    monkeypatch.setenv("WATCHTOWER_SHIP_GRAPH", str(tmp_path / "missing-ccc.db"))
    monkeypatch.setattr(gh, "_GH_LIST_CACHE_FILE", tmp_path / "gh.json")


def item(ref, text, **kw):
    return dict(ref=ref, title="reporter=unknown-session", text=text,
                created_at=iso(time.time()-3600), updated_at=iso(time.time()-30),
                status="open", **kw)


def insert(conn, it):
    related.upsert(conn, it["ref"], "ticket", related.instant(it["created_at"]),
                   related.instant(it["updated_at"]), it["title"], related.full_text(it), it)


def test_full_text_search_cross_queue_comments_resolution_and_empty_title(tmp_path):
    a = item("A-1", "The booking recovery flow cannot find vouchers")
    b = item("B-1", "irrelevant", comments=[{"body": "booking recovery vouchers"}],
             resolution={"summary": "Restored vouchers after booking recovery"})
    b["title"] = ""
    with related.connect(tmp_path / "recall.db") as conn:
        insert(conn, a); insert(conn, b)
        hits = related.search(conn, a)
    assert [h["ref"] for h in hits] == ["B-1"]
    assert "vouchers" in hits[0]["excerpt"]


def test_excludes_future_and_old_includes_recently_updated_old_ticket(tmp_path):
    now = time.time()
    a = item("A-1", "payment voucher")
    future = item("B-1", "payment voucher")
    future["created_at"] = iso(now+100)
    old = item("B-2", "payment voucher")
    old["updated_at"] = iso(now-31*related.DAY)
    recent = item("B-3", "payment voucher")
    recent["created_at"] = iso(now-60*related.DAY)
    with related.connect(tmp_path / "recall.db") as conn:
        for it in (a, future, old, recent): insert(conn, it)
        assert [h["ref"] for h in related.search(conn, a, at=now)] == ["B-3"]


def test_asof_no_future_comments_or_resolution():
    now = time.time()
    it = item("A-1", "voucher", closed_at=iso(now+10),
              resolution={"summary": "future answer"}, history=[
                  {"at": iso(now-20), "text": "earlier evidence"},
                  {"at": iso(now+20), "text": "future answer"}])
    before = related.as_of(it, now)
    assert "future answer" not in related.full_text(before)
    assert "earlier evidence" in related.full_text(before)
    assert before["status"] == "open"


def test_fts_escaping_stemming_no_reference_leak(tmp_path):
    assert "987" not in related.query_text('OPS-987 "booking" OR NEAR(foo)')
    with related.connect(tmp_path / "recall.db") as conn:
        insert(conn, item("B-1", "Cancelling bookings"))
        assert related.search(conn, item("A-1", 'cancel booking " OR * --'))


def test_local_cache_refresh_never_runs_subprocess(tmp_path, monkeypatch):
    import subprocess
    monkeypatch.setattr(subprocess, "run", lambda *a, **kw: pytest.fail("network or subprocess"))
    q.enqueue(project="A", title="voucher repair", note="voucher recovery")
    it = q.enqueue(project="B", title="voucher missing", note="voucher recovery")
    result = related.lookup(it, worker="w")
    assert result["hits"][0]["ref"] == "A-1"
    with related.connect() as conn:
        assert conn.execute("SELECT count(*) FROM exposures").fetchone()[0] == 1
    assert related.index_path().stat().st_mode & 0o077 == 0


def test_confirmation_works_with_search_index_writer_and_does_not_duplicate(capsys):
    a = q.enqueue(project="A", title="voucher repair", note="voucher recovery")
    b = q.enqueue(project="B", title="voucher failure", note="voucher recovery")
    related.lookup(a)
    with related.connect() as index:
        index.execute("UPDATE meta SET value='0' WHERE key='refreshed_at'")
        index.execute("DELETE FROM meta WHERE key='sources'")
    args = argparse.Namespace(refresh_github=False, feedback_report=False,
                              ref=a['ref'], confirm=b['ref'], kind='in-progress',
                              evidence='Verified shared voucher recovery work',
                              worker='w', json=True, replace_kind='')
    with related.connect() as writer:
        writer.execute('BEGIN IMMEDIATE')
        writer.execute("INSERT OR REPLACE INTO meta VALUES('held-writer','1')")
        assert related_cli.command(args) == 0
        assert 'Confirmed in-progress' in capsys.readouterr().out
        assert related_cli.command(args) == 0
        assert 'Link already recorded' in capsys.readouterr().out
        writer.rollback()
    links = related.links(q.get(a['ref']))
    assert len(links) == 1
    assert links[0]['ref'] == b['ref']


def test_triage_uses_committed_snapshot_during_index_refresh_lock(capsys, monkeypatch):
    saved = q.enqueue(project="A", note="voucher recovery")
    query = q.enqueue(project="B", note="voucher recovery failure")
    assert [hit["ref"] for hit in related.lookup(query)["hits"]] == [saved["ref"]]
    newer = q.enqueue(project="C", note="voucher recovery failure")
    monkeypatch.setattr(related, "triage", lambda item, hits: {
        "reviewed": [hit["ref"] for hit in hits],
    })
    args = ["related", query["ref"], "--triage", "--json"]
    with related.connect() as writer:
        writer.execute("UPDATE meta SET value=? WHERE key='refreshed_at'",
                       (str(time.time() - 61),))
        writer.commit()
        writer.execute("BEGIN IMMEDIATE")
        assert cli.main(args) == 0
        receipt = json.loads(capsys.readouterr().out)
        assert receipt["triage"]["reviewed"] == [saved["ref"]]
        assert "busy" in receipt["refresh_warning"]
        assert receipt["refresh_warning"] in related_cli.render(receipt)
        writer.rollback()

    assert cli.main(args) == 0
    receipt = json.loads(capsys.readouterr().out)
    assert set(receipt["triage"]["reviewed"]) == {saved["ref"], newer["ref"]}
    assert "refresh_warning" not in receipt


def test_triage_reports_index_lock_when_no_snapshot_exists(capsys):
    query = q.enqueue(project="A", note="voucher recovery")
    with related.connect() as writer:
        writer.execute("BEGIN IMMEDIATE")
        assert cli.main(["related", query["ref"], "--triage", "--json"]) == 1
        assert "database is locked" in capsys.readouterr().err
        writer.rollback()


def test_raw_github_full_body_and_metadata_resolution_not_clipped(tmp_path, monkeypatch):
    config.set_backend("GH", "github")
    config.set_github_repo("GH", "fixture/tickets")
    raw = dict(number=7, body="x"*25000 + "\nvoucher\n<!-- watchtower\nresolution_summary: \"recovered bookings\"\n-->",
               comments=[{"body": "valuable comment"}], state="CLOSED", title="", labels=[],
               createdAt=iso(time.time()-100), updatedAt=iso(time.time()), closedAt=iso(time.time()))
    gh._GH_LIST_CACHE_FILE.write_text(json.dumps({"fixture/tickets:closed": {"at": time.time(), "data": [raw]}}))
    items, coverage = related.cached_tickets()
    it = next(i for i in items if i["ref"] == "GH-7")
    assert "valuable comment" in related.full_text(it)
    assert "recovered bookings" in related.full_text(it)
    assert len(related.full_text(it)) > 25000
    assert any(c["missing"] for c in coverage)


def test_claim_failure_is_visible_and_nonfatal(monkeypatch):
    monkeypatch.setattr(related, "lookup", lambda *a, **kw: (_ for _ in ()).throw(sqlite3.OperationalError("locked")))
    result = related_cli.claim_context(item("A-1", "a"), "w")
    assert "locked" in related_cli.render(result)
    assert "Do not interpret" in result["instructions"]


def test_jev_explicit_missing_key(monkeypatch):
    monkeypatch.delenv("TYPESAFE_API_KEY", raising=False)
    monkeypatch.delenv("JEV_API_KEY", raising=False)
    with pytest.raises(ValueError, match="API_KEY"):
        related.triage(item("A-1", "a"), [])


def test_jev_uses_current_contract_and_does_not_confirm(monkeypatch):
    monkeypatch.setenv("JEV_API_KEY", "fixture-key")
    seen = []
    class Response:
        def __enter__(self): return self
        def __exit__(self, *a): pass
        def read(self): return json.dumps({"answers": {"c0": {"choice": "earlier-attempt", "confidence": .9}}, "usage": {"input_tokens": 10}}).encode()
    def request(req, timeout):
        seen.append(json.loads(req.data)); assert timeout == 20
        return Response()
    monkeypatch.setattr(related.urllib.request, "urlopen", request)
    hits = [dict(ref="B-1", status="closed", item=item("B-1", "voucher earlier repair"))]
    related.triage(item("A-1", "voucher recurrence"), hits)
    assert seen[0]["questions"]["c0"]["type"] == "choice"
    assert hits[0]["judgment"]["choice"] == "earlier-attempt"
    assert related.links(hits[0]["item"]) == []


def test_confirm_repeat_is_durable_deep_and_idempotent():
    a = q.enqueue(project="A", title="voucher failed again", note="voucher failed")
    b = item("B-1", "voucher repaired")
    b["status"] = "closed"
    message = related.confirm(a, b, "earlier-attempt", "Same voucher job failed again after its logged repair", "w")
    assert "did not hold" in message
    saved = q.get(a["ref"])
    assert saved["depth"] == "deep"
    assert related.links(saved)[0]["ref"] == "B-1"
    assert related.confirm(saved, b, "earlier-attempt", "evidence", "w") == "Link already recorded"


def test_completed_precursor_cli_keeps_quick_depth(capsys):
    earlier = q.enqueue(project="A", note="origin/next landing recheck")
    q.close(earlier["ref"], resolution="Verified the origin/next landing.")
    later = q.enqueue(project="A", note="origin/main landing recheck")

    assert cli.main(["related", later["ref"], "--confirm", earlier["ref"],
                     "--kind", "completed-precursor", "--evidence",
                     "The earlier recheck passed for origin/next. This is a new origin/main landing.",
                     "--json"]) == 0
    assert json.loads(capsys.readouterr().out) == {
        "confirmation": f"Confirmed completed-precursor: {earlier['ref']}"}
    assert q.get(later["ref"]).get("depth", "quick") == "quick"
    assert cli.main(["related", later["ref"], "--json"]) == 0
    [link] = json.loads(capsys.readouterr().out)["links"]
    assert (link["ref"], link["kind"], link["warning"]) == (
        earlier["ref"], "completed-precursor", "")


def test_correction_replaces_only_the_named_kind_and_removes_fragile_job(capsys):
    earlier = q.enqueue(project="A", note="origin/next landing recheck")
    later = q.enqueue(project="A", note="origin/main landing recheck")
    recurrence = q.enqueue(project="A", note="A later failure")
    q.close(earlier["ref"], resolution="Verified the origin/next landing.")
    earlier = q.get(earlier["ref"])
    assert "did not hold" in related.confirm(later, earlier, "earlier-attempt", "Old assessment", "w")
    related.confirm(q.get(later["ref"]), earlier, "already-shipped", "Independent link", "w")
    related.confirm(recurrence, q.get(later["ref"]), "earlier-attempt", "Recurrence evidence", "w")
    assert len(related.fragile_jobs(q.list_items())) == 1
    q.update(later["ref"], depth="quick")
    q.close(later["ref"], resolution="Verified the origin/main landing.")

    correction = ["related", later["ref"], "--confirm", earlier["ref"], "--kind",
                  "completed-precursor", "--replace-kind", "earlier-attempt",
                  "--evidence", "The successful earlier landing was on origin/next.", "--json"]
    assert cli.main(correction) == 0
    assert "Replaced earlier-attempt" in json.loads(capsys.readouterr().out)["confirmation"]
    assert cli.main(correction) == 0
    assert json.loads(capsys.readouterr().out)["confirmation"] == "Link already recorded"
    saved = q.get(later["ref"])
    assert saved["status"] == "closed"
    assert saved.get("depth", "quick") == "quick"
    assert any("did not hold" in event.get("text", "") for event in saved["history"])
    assert {link["kind"] for link in related.links(saved)} == {"already-shipped", "completed-precursor"}
    assert related.fragile_jobs(q.list_items()) == []


def test_correction_replays_github_comments_and_history_in_event_order():
    old = related.LINK_MARKER + json.dumps(dict(ref="B-1", kind="earlier-attempt",
                                                warning="Earlier repair did not hold"))
    correction = related.LINK_MARKER + json.dumps(dict(ref="B-1", kind="completed-precursor",
                                                       replaces_kind="earlier-attempt"))
    earlier = iso(time.time() - 10)
    later = iso(time.time())
    ticket = item("A-1", "follow-on",
                  history=[{"at": later, "text": correction}],
                  comments=[{"createdAt": earlier, "body": old},
                            {"createdAt": later, "body": correction}])

    assert [link["kind"] for link in related.links(ticket)] == ["completed-precursor"]
    assert "did not hold" not in related.full_text(ticket)


def test_fragile_jobs_only_confirmed_same_job_three_in_seven_days():
    its = [item(f"OPS-{n}", "voucher job") for n in (1,2,3)]
    for a,b in zip(its[1:],its):
        a["history"] = [dict(text=related.LINK_MARKER+json.dumps(dict(ref=b["ref"],kind="earlier-attempt")), at=iso(time.time()))]
    rows = related.fragile_jobs(its)
    assert len(rows) == 1 and len(rows[0]["refs"]) == 3
    its[0]["created_at"] = iso(time.time()-8*related.DAY)
    assert related.fragile_jobs(its) == []


def test_historical_hosted_ci_observations_do_not_affect_fragile_jobs():
    originals = [item(f"OPS-{n}", "prior CI repair") for n in (1, 2)]
    now = iso(time.time())
    history = [dict(at=now, text=related.LINK_MARKER + json.dumps(dict(
        ref=prior["ref"], kind="earlier-attempt", worker="watchtower-watch",
        evidence="Registered check full-ci failed: {'url': 'https://github.com/owner/repo/actions/runs/42'}")))
        for prior in originals]
    current = item("OPS-3", "CI failed again", history=history)
    assert related.links(current) == []
    assert related.fragile_jobs([*originals, current]) == []
    for prior in originals:
        history.append(dict(at=now, text=related.LINK_MARKER + json.dumps(dict(
            ref=prior["ref"], kind="earlier-attempt", worker="verified-worker",
            evidence="Both runs failed the same test assertion."))))
    assert {link["ref"] for link in related.links(current)} == {prior["ref"] for prior in originals}
    assert len(related.fragile_jobs([*originals, current])) == 1


def test_feedback_ratio_no_retry_inflation():
    a = q.enqueue(project="A", title="voucher", note="voucher")
    related.feedback(a["ref"], "w", "useful")
    related.feedback(a["ref"], "w", "useful")
    report = related.feedback_report([q.get(a["ref"])])
    assert report["rated"] == 1 and report["useful_ratio"] == 1


def test_fragile_job_reaches_existing_digest_warning_channel(monkeypatch):
    from watchtower import owner_view
    its = [item(f"OPS-{n}", "voucher job") for n in (1,2,3)]
    for a,b in zip(its[1:],its):
        a["history"] = [dict(text=related.LINK_MARKER+json.dumps(dict(ref=b["ref"],kind="earlier-attempt")), at=iso(time.time()))]
    monkeypatch.setattr(q, "list_items", lambda **kw: its)
    view = owner_view.snapshot()
    assert len(view["fragile_jobs"]) == 1
    assert sum("Fragile job:" in w for w in view["warnings"]) == 1


def test_full_detail_retention_enriches_shallow_list(tmp_path):
    from watchtower import related_snapshots
    config.set_backend("GH", "github")
    config.set_github_repo("GH", "fixture/tickets")
    raw = dict(number=7, title="", body="voucher", state="CLOSED", labels=[],
               createdAt=iso(time.time()-100), updatedAt=iso(time.time()-10), closedAt=iso(time.time()-10))
    gh._GH_LIST_CACHE_FILE.write_text(json.dumps({"fixture/tickets:closed": {"at": time.time(), "data": [raw]}}))
    related_snapshots.remember("fixture/tickets", dict(raw, comments=[{"body": "comments-only booking recovery"}]))
    items, _ = related.cached_tickets()
    assert "comments-only booking recovery" in related.full_text(items[0])
    # Newer body supersedes detail, retaining known discussion without false freshness.
    raw["updatedAt"] = iso(time.time())
    raw["body"] = "newer body"
    gh._GH_LIST_CACHE_FILE.write_text(json.dumps({"fixture/tickets:closed": {"at": time.time(), "data": [raw]}}))
    items, coverage = related.cached_tickets()
    assert items[0]["text"] == "newer body"
    assert "comments-only booking recovery" in related.full_text(items[0])
    assert not next(c for c in coverage if c["source"].endswith(":closed"))["comments_complete"]


def test_shared_commit_index_prefers_default_branch_and_skips_stale_hits(tmp_path, monkeypatch):
    p = tmp_path / "ship.db"
    monkeypatch.setenv("WATCHTOWER_SHIP_GRAPH", str(p))
    with sqlite3.connect(p) as conn:
        conn.executescript("""
            CREATE TABLE commit_index(id INTEGER PRIMARY KEY, hash TEXT, subject TEXT, ts REAL);
            CREATE VIRTUAL TABLE commit_index_fts USING fts5(subject);
            CREATE VIRTUAL TABLE commit_index_vocab USING fts5vocab(commit_index_fts,'row');
            CREATE TABLE repos(name TEXT, commit_marks BLOB, indexed_at REAL);
        """)
        for n, age in [(1, 40), (2, 0), (3, 0), (4, 0)]:
            conn.execute("INSERT INTO commit_index VALUES(?,?,?,?)",
                         (n, str(n)*40, "voucher", time.time()-age*related.DAY))
            conn.execute("INSERT INTO commit_index_fts(rowid, subject) VALUES(?, 'voucher')", (n,))
        conn.executemany("INSERT INTO repos VALUES(?,?,?)", [
            ("fork", zlib.compress(bytes([2, 1, 1])), 1),
            ("home", zlib.compress(bytes([2, 2])), 2),
        ])
    hits = related.commit_hits(item("A-1", "voucher recovery"))["hits"]
    assert sorted((h["commit"], h["repo"], h["on_main"]) for h in hits) == [
        ("2"*40, "home", True), ("3"*40, "fork", False)]


def test_recent_commit_search_uses_existing_fts_and_deduplicates_clones(tmp_path, monkeypatch):
    p = tmp_path / "ship.db"
    monkeypatch.setenv("WATCHTOWER_SHIP_GRAPH", str(p))
    with sqlite3.connect(p) as conn:
        conn.executescript("""CREATE TABLE commits(commit_id TEXT PRIMARY KEY,repo TEXT,hash TEXT,
            subject TEXT,on_main INTEGER,ts REAL);
            CREATE VIRTUAL TABLE commits_fts USING fts5(commit_id UNINDEXED,subject,tokenize='porter unicode61');
            CREATE VIRTUAL TABLE commits_vocab USING fts5vocab(commits_fts,'row');""")
        for n,ts in ((1,time.time()),(2,time.time()),(3,time.time()-40*related.DAY)):
            sha = "a"*40 if n<3 else "b"*40
            conn.execute("INSERT INTO commits VALUES(?,?,?,?,?,?)", (str(n),f"repo{n}",sha,"Voucher recovery",1,ts))
            conn.execute("INSERT INTO commits_fts VALUES(?,?)", (str(n),"Voucher recovery"))
    hits = related.commit_hits(item("A-1", "voucher recovery"))["hits"]
    assert len(hits) == 1 and hits[0]["commit"] == "a"*40


def test_jev_large_default_list_batches_and_labels_partial_context(monkeypatch):
    monkeypatch.setenv("TYPESAFE_API_KEY", "fixture-key")
    sizes = []
    class Response:
        def __init__(self, answers): self.answers=answers
        def __enter__(self): return self
        def __exit__(self, *a): pass
        def read(self): return json.dumps(dict(answers=self.answers,usage={"input_tokens": 1})).encode()
    def request(req, timeout):
        sizes.append(len(req.data))
        data=json.loads(req.data)
        assert len(req.data) < 32000
        return Response({k: {"choice": "unrelated", "confidence": .7} for k in data["questions"]})
    monkeypatch.setattr(related.urllib.request,"urlopen",request)
    hits=[dict(ref=f"B-{n}", status="closed", excerpt="matching voucher evidence",
               item=item(f"B-{n}", "voucher "*18000 + "שלום "*18000)) for n in range(10)]
    result=related.triage(item("A-1","voucher "*3000),hits)
    assert len(sizes)>1 and result["requests"]==len(sizes)
    assert all(h["judgment"]["partial_context"] for h in hits)


def test_shared_github_repo_custom_labels_and_catchall():
    for name in ("A", "B"):
        config.set_backend(name,"github")
        config.set_github_repo(name,"fixture/tickets")
    config.set_queue_label("A","priority-fixes")
    config.set_queue_label("B", config.CATCH_ALL_LABEL)
    base=dict(body="voucher",state="OPEN",title="",createdAt=iso(time.time()),updatedAt=iso(time.time()))
    rows=[dict(base,number=1,labels=[{"name":"priority-fixes"}]),dict(base,number=2,labels=[])]
    gh._GH_LIST_CACHE_FILE.write_text(json.dumps({"fixture/tickets:open":{"data":rows}}))
    items,_=related.cached_tickets()
    assert {i["ref"] for i in items} == {"A-1", "B-2"}


@pytest.fixture
def github_confirmation_target(monkeypatch):
    for queue in ("GH", "GH-LANE"):
        config.set_backend(queue, "github")
        config.set_github_repo(queue, "fixture/tickets")
    config.set_queue_label("GH", config.CATCH_ALL_LABEL)
    config.set_queue_label("GH-LANE", "lane")
    issue = dict(number=7, title="Voucher repair", body="Verified repair", state="CLOSED",
                 labels=[{"name": "lane"}], url="https://github.com/fixture/tickets/issues/7",
                 createdAt=iso(time.time()-100), updatedAt=iso(time.time()), closedAt=iso(time.time()))
    requests = []

    def issue_view(backend, args):
        assert backend.repo == "fixture/tickets"
        assert args[:3] == ["issue", "view", "7"]
        requests.append(args)
        return json.dumps(issue)

    monkeypatch.setattr(gh.GitHubIssuesBackend, "_run", issue_view)
    return requests


def test_confirmation_resolves_exact_github_ref_excluded_by_local_partition(github_confirmation_target, capsys):
    current = q.enqueue(project="A", note="recheck voucher behavior")
    assert q.get("GH-7")["status"] == "closed"
    requests = github_confirmation_target
    requests.clear()
    assert cli.main(["related", current["ref"], "--json"]) == 0
    assert requests == []
    capsys.readouterr()

    assert cli.main(["related", current["ref"], "--confirm", "gh-7:old-title",
                     "--kind", "already-shipped", "--evidence", "Verified the live voucher repair",
                     "--json"]) == 0
    assert json.loads(capsys.readouterr().out) == {"confirmation": "Confirmed already-shipped: GH-7"}
    assert len(requests) == 1
    assert [link["ref"] for link in related.links(q.get(current["ref"]))] == ["GH-7"]


def test_confirmation_does_not_link_a_github_issue_to_its_other_queue_alias(github_confirmation_target, capsys):
    assert q.get("GH-LANE-7")["status"] == "closed"
    assert cli.main(["related", "GH-LANE-7", "--confirm", "GH-7", "--kind", "already-shipped",
                     "--evidence", "Same issue across aliases"]) == 1
    assert "cannot link to itself" in capsys.readouterr().err


def test_parser_and_json_claim_include_related(wt_env, monkeypatch, capsys):
    from watchtower import cli
    monkeypatch.setattr(cli, "_rename_claiming_session", lambda *a: None)
    monkeypatch.setattr(cli, "_start_plan_stage", lambda i: i)
    q.enqueue(project="A", title="vouchers", note="voucher recovery")
    it = q.enqueue(project="B", title="vouchers fail", note="voucher recovery")
    assert cli.main(["claim", "-q", "B", it["ref"], "--worker", "test-worker", "--json"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["related"]["hits"][0]["ref"] == "A-1"
    assert "item" not in out["related"]["hits"][0]


def parked_voucher(origin="worker"):
    ticket = q.enqueue(project="A", title="Voucher recovery", note="missing voucher")
    q.claim_by_ref(ticket["ref"], "first")
    return q.block(ticket["ref"], session_id="first", question="Allow recovery?", wait_on="owner", origin=origin)


def test_add_warns_without_refresh_or_duplicate_rejection(capsys, monkeypatch):
    monkeypatch.setattr(related, "refresh", lambda *_: pytest.fail("no archive refresh"))
    parked = parked_voucher()
    args = ["add", "-q", "A", "--title", "Voucher recovery failure",
            "--dedupe-key", "voucher", "--no-dispatch", "--json"]
    for _ in range(2):
        assert cli.main(args) == 0
        output = capsys.readouterr()
        result = json.loads(output.out)
        assert result["ref"] == "A-2"
        assert result["related_warnings"] == [
            {key: parked[key] for key in ("ref", "title", "status")}]
        assert "A-1 [awaiting_answer] Voucher recovery" in output.err
    assert "related_warnings" not in q.get("A-2")


@pytest.mark.parametrize("confirmed", [False, True])
def test_close_flags_wait_once_and_preserves_owner_question(confirmed):
    parked = parked_voucher("system" if confirmed else "worker")
    ticket = q.enqueue(project="A", title="Voucher recovery failure", note="missing voucher")
    current = q.claim_by_ref(ticket["ref"], "second")
    if confirmed:
        related.confirm(current, parked, "in-progress", "same voucher", "second")
    else:
        related.lookup(current, worker="second")
    for attempt in range(2):
        if attempt:
            q.reopen(ticket["ref"], reason="more work")
            current = q.claim_by_ref(ticket["ref"], "second")
            if not confirmed:
                related.lookup(current, worker="second")
        q.close(ticket["ref"], session_id="second",
                resolution={"summary": "Restored vouchers", "commit": "abc1234"})
        after = q.get(parked["ref"])
        for field in ("needs_input", "status", "wait", "block_question", "answers", "blocked_at"):
            assert after.get(field) == parked.get(field)
        notes = [h for h in after["history"] if h.get("related_close") == ticket["ref"]]
        assert len(notes) == 1
        note = notes[0]
        assert note["event"] == "comment" and note["by"]["kind"] == "system"
        assert note["recheck"] and "Restored vouchers" in note["text"]
        assert "abc1234" in note["text"] and ticket["ref"] in note["text"]


def test_add_survives_recall_failure(monkeypatch, capsys):
    def broken(_):
        raise sqlite3.OperationalError("busy")
    monkeypatch.setattr(related, "filing_matches", broken)
    assert cli.main(["add", "-q", "A", "--title", "Recovery", "--json", "--no-dispatch"]) == 0
    output = capsys.readouterr()
    assert json.loads(output.out)["ref"] == "A-1"
    assert "duplicate check unavailable" in output.err
    assert not any(h["event"] == "filing_hint" for h in q.get("A-1")["history"])


def test_github_match_and_private_recheck_timeline(monkeypatch):
    config.set_backend("GH", "github")
    config.set_github_repo("GH", "fixture/tickets")
    raw = dict(number=7, body="voucher", state="OPEN", title="Voucher recovery", labels=[],
               createdAt=iso(time.time()-100), updatedAt=iso(time.time()))
    gh._GH_LIST_CACHE_FILE.write_text(json.dumps({"fixture/tickets:open": {"at": time.time(), "data": [raw]}}))
    source = item("A-1", "Voucher recovery")
    related.lookup(source, worker="w")
    assert related.filing_matches(source)[0]["ref"] == "GH-7"
    sibling = dict(ref="GH-7", github_repo="fixture/tickets", status="open",
                   needs_input=True, wait={"on": "owner"})
    monkeypatch.setattr(q, "get", lambda ref: sibling)
    source["history"] = [{"text": related.LINK_MARKER + json.dumps(dict(ref="GH-7", kind="in-progress"))}]
    source.update(status="closed", resolution={"summary": "Recovered vouchers"})
    for _ in range(2):
        related.flag_waiting_siblings(source)
    assert [h.get("related_close") for h in q.timeline(sibling) if h.get("recheck")] == ["A-1"]


def test_related_feedback_waits_for_review_and_skips_resolved_questions(monkeypatch):
    monkeypatch.setattr(q, "_notify_review", lambda *args: None)
    parked = parked_voucher()
    other = parked_voucher()
    ticket = q.enqueue(project="A", title="Voucher recovery", note="missing voucher", gates=["review"])
    current = q.claim_by_ref(ticket["ref"], "second")
    related.lookup(current, worker="second")
    assert cli.main(["close", ticket["ref"], "--worker", "second", "--no-code",
                     "--summary", "Recovered vouchers", "--related-feedback", "useful"]) == 0
    assert q.get(ticket["ref"])["status"] == "in_review"
    assert not any(h.get("recheck") for h in q.get(parked["ref"])["history"])
    q.close(other["ref"], force=True)
    q.accept(ticket["ref"], by="reviewer")
    assert any(h.get("recheck") for h in q.get(parked["ref"])["history"])
    assert not any(h.get("recheck") for h in q.get(other["ref"])["history"])


def test_filing_hints_count_once_per_new_ticket(capsys):
    for project in ("A", "B"):
        q.enqueue(project=project, title="Audit BYM Vercel crons", note="Vercel crons")
    args = ["add", "-q", "OPS", "--title", "Audit BYM Vercel crons",
            "--note", "Check apps/bookyourmat/vercel.json",
            "--dedupe-key", "cron-audit", "--no-dispatch", "--json"]
    for _ in range(2):
        assert cli.main(args) == 0
        output = capsys.readouterr()
        result = json.loads(output.out)
        refs = [hit["ref"] for hit in result["related_warnings"]]
        assert set(refs) == {"A-1", "B-1"}
        assert output.err.count("Possible duplicate:") == 2
        assert "BYMOPS" in output.err
        saved = q.get(result["ref"])
        hints = [h for h in saved["history"] if h["event"] == "filing_hint"]
        assert [(h["kind"], h["refs"]) for h in hints] == [
            ("ops_scope", []), ("duplicate", refs)]
        assert all(h["at"] == saved["created_at"] and h["by"] == {"kind": "system"}
                   for h in hints)
        plain = dict(saved, history=[h for h in saved["history"] if h not in hints])
        assert q.exact_duplicate_key(saved) == q.exact_duplicate_key(plain) != ""
