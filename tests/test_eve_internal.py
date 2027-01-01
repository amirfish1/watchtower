"""WT-208: a lapsed internal question is never evidence of a customer delivery."""
import json
import sys

import pytest

from watchtower import eve_delivery as eve


@pytest.fixture
def tracking(wt_env, monkeypatch):
    q = wt_env.queue
    root = wt_env.tmp
    t = q.enqueue(project="TEST", title="Assign practitioner", note="Assign practitioner",
                  text="Coordinator session owns this; no worker needed. Check assignment.",
                  client_id="sample", submitter="2cdb6244-4ff0-4521-b81a-829434c5d650")
    q._db_path().with_suffix(".eve-delivery.json").write_text(
        json.dumps(dict(data=str(root), clients=["sample"])))
    (root / "requests.jsonl").write_text("")
    for name in ("WT_ROLE", "WT_WORKER_ID", "WT_WORKER", "CODEX_THREAD_ID",
                 "CLAUDE_CODE_SESSION_ID", "CLAUDECODE", "CODEX_CI"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(sys.stdin, "isatty", lambda: True)
    replies = iter(["Verified cancellation and no replacement.",
                    t["ref"] + " internal only, no customer request, no outreach"])
    monkeypatch.setattr("builtins.input", lambda prompt: next(replies))
    return q, t["ref"], root


def test_authority_and_close(tracking, run_cli, monkeypatch):
    q, ref, _ = tracking
    q.comment(ref, "Cancelled. Settle privately. No outreach.", by="human")
    q.answer(ref, "Verified. Settle privately. No outreach.", by_kind="worker")
    assert run_cli("authorize-private", ref, "--check").code == 0
    with pytest.raises(ValueError, match="missing confirmed"):
        q.close(ref, force=True)
    with monkeypatch.context() as m:
        m.setenv("WT_WORKER_ID", "worker")
        assert run_cli("authorize-private", ref).code != 0
        assert run_cli("authorize-private", ref, "--by", "human").code != 0
    with monkeypatch.context() as m:
        m.setattr(sys.stdin, "isatty", lambda: False)
        assert run_cli("authorize-private", ref).code != 0
    assert not eve.close_basis(q._db_path(), q.get(ref))
    result = run_cli("authorize-private", ref)
    assert result.code == 0, result.output
    t = q.get(ref)
    assert t["history"][-1]["text"].startswith("Verified cancellation")
    assert eve.close_basis(q._db_path(), t) == "internal-private"
    assert q.close(ref, resolution="Verified cancellation")["status"] == "closed"


def test_stale_forged_and_overridden(tracking, run_cli):
    q, ref, _ = tracking
    assert run_cli("authorize-private", ref).code == 0
    t = q.get(ref)
    event = t["history"][-1]
    for change in (dict(by=dict(kind="worker")), dict(by=dict(kind="human", worker="w")),
                   dict(scope="other"), dict(text=""), dict(event="answer"), dict(event="comment")):
        bad = dict(t, history=t["history"][:-1] + [dict(event, **change)])
        assert not eve.close_basis(q._db_path(), bad)
    for kind in ("answer", "comment", "reopen", "block", "edit"):
        bad = dict(t, history=t["history"] + [dict(event=kind, by=dict(kind="human"), text="Wait")])
        assert not eve.close_basis(q._db_path(), bad)
    for change in (dict(dedupe_key="site-request:5"), dict(submitter="site-agent-pilot"),
                   dict(submitter_explicit=True), dict(source="other"), dict(text="Need a reply"),
                   dict(text="Send ONE follow-up " + t["text"])):
        bad = dict(t, **change)
        assert not eve._internal_tracking(bad)
    assert not eve.close_basis(q._db_path(), dict(t, title="Changed task"))
    q.comment(ref, "Wait")
    with pytest.raises(ValueError, match="changed"):
        q.authorize_private(ref, t, "Stale approval")
    with pytest.raises(ValueError, match="missing confirmed"):
        q.close(ref, force=True)


@pytest.mark.parametrize("seed", [True, False])
def test_intake_after_approval(tracking, run_cli, seed):
    q, ref, root = tracking
    assert run_cli("authorize-private", ref).code == 0
    request = dict(tenantId="sample", ticketRef=ref + ":slug", transport="whatsapp", chatId="123")
    if seed:
        (root / "intake-seeds").mkdir()
        (root / "intake-seeds/sample.json").write_text(json.dumps(dict(requests=[request])))
    else:
        (root / "requests.jsonl").write_text(json.dumps(request))
    assert run_cli("authorize-private", ref, "--check").code != 0
    assert not eve.close_basis(q._db_path(), q.get(ref))
    with pytest.raises(ValueError, match="missing confirmed"):
        q.close(ref, force=True)


@pytest.fixture
def build(tracking):
    import sqlite3

    q, _, root = tracking
    original = "TEST-1"
    mid = "ABCDEF12345678901234"
    result = "The automatic check is still switched off for everyone."
    t = q.enqueue(project="TEST", title="Build", note="Build",
                  text="Build (TEST-1, already answered; the clinic needs no further message).\n"
                       "- No activation or clinic message.",
                  dedupe_key="test1-disabled-build", client_id="sample",
                  submitter="2cdb6244-4ff0-4521-b81a-829434c5d650")
    q.answer(t["ref"], f'Message {mid} covers this ticket. TEST-1 (#1) says "{result}"',
             by_kind="worker")
    route = dict(tenantId="sample", chatId="chat", ticketRef=original)
    (root / "whatsapp-links.json").write_text(json.dumps({"chat": "sample"}))
    (root / "requests.jsonl").write_text(json.dumps(dict(
        route, id="REQ-123456", transport="whatsapp", createdAt="2024-01-01T00:00:00Z")))
    at = "2024-01-02T00:00:00Z"
    post = dict(route, messageIds=[mid], receiptId="receipt", live=True, delivery=True,
                finalReply=True, at=at, publicText=result)
    (root / "whatsapp-outbox.jsonl").write_text(json.dumps(post))
    receipt = dict(ok=True, live=True, chatId="chat", confirmedAt=eve._ms(at), messageIds=[mid],
                   finalDelivery=dict(tenantId="sample", transport="whatsapp", ref=original))
    with sqlite3.connect(root / "worker-updates.sqlite") as db:
        db.execute("CREATE TABLE worker_updates(result TEXT)")
        db.execute("INSERT INTO worker_updates VALUES (?)", (json.dumps(receipt),))
    db.close()
    return q, t["ref"], root


def test_linked_build_human_only(build, run_cli, monkeypatch):
    q, ref, root = build
    assert run_cli("authorize-private", ref, "--check").code == 0
    with pytest.raises(ValueError, match="missing confirmed private"):
        q.close(ref, force=True)
    with monkeypatch.context() as m:
        m.setenv("WT_WORKER_ID", "agent")
        assert run_cli("authorize-private", ref).code != 0
    replies = iter(["Reviewed original reply and disabled implementation.",
                    f"{ref} internal build only, TEST-1 answered, no outreach"])
    monkeypatch.setattr("builtins.input", lambda prompt: next(replies))
    assert run_cli("authorize-private", ref).code == 0
    t = q.get(ref)
    assert t["history"][-1]["link"]["original"] == "TEST-1"
    assert eve.close_basis(q._db_path(), t) == "internal-private"
    path = root / "whatsapp-outbox.jsonl"
    raw = path.read_text()
    path.write_text(json.dumps(dict(json.loads(raw), receiptId="other")))
    assert not eve.close_basis(q._db_path(), t)
    path.write_text(raw)
    assert q.close(ref, resolution="Verified build")["status"] == "closed"


def test_linked_build_rejects_unrelated_evidence(build):
    q, ref, root = build
    policy = q._db_path().with_suffix(".eve-delivery.json")
    t = q.get(ref)
    assert eve.internal_candidate(policy, dict(t, text=(
        "Internal build for TEST-1. Already answered. No customer outreach.")))
    for change in (dict(dedupe_key="test9-disabled-build"), dict(submitter_explicit=True),
                   dict(text="Send ONE follow-up " + t["text"]), dict(text="Build TEST-1")):
        assert not eve.internal_candidate(policy, dict(t, **change))
    for word in ("TEST-1", "automatic", "ABCDEF"):
        answer = t["history"][-1]
        bad = dict(answer, text=answer["text"].replace(word, "wrong"))
        assert not eve.internal_candidate(policy, dict(t, history=t["history"][:-1] + [bad]))
    for filename, changes in [
        ("requests", [dict(fromTeam=True), dict(tenantId="other"), dict(chatId="other")]),
        ("whatsapp-outbox", [dict(held=True), dict(ticketRef="TEST-9"), dict(finalReply=False),
                             dict(chatId="other"), dict(at="2099-01-01T00:00:00Z")]),
    ]:
        path = root / (filename + ".jsonl")
        raw = path.read_text()
        for change in changes:
            path.write_text(json.dumps(dict(json.loads(raw), **change)))
            assert not eve.internal_candidate(policy, t)
        path.write_text(raw + "\n" + raw)
        assert not eve.internal_candidate(policy, t)
        path.write_text(raw)
    (root / "worker-updates.sqlite").unlink()
    assert not eve.internal_candidate(policy, t)


@pytest.fixture
def lookup(tracking):
    q, _, root = tracking
    rid = "REQ-abcdef"
    title = "Verify current operation for " + rid
    key = "live-check:" + "a" * 64
    details = ("Check current records and report evidence privately. No changes or outreach "
               "authorized. Client question follows.\nIs this live?")
    t = q.enqueue(project="TEST", title=title, note=title, client_id="sample",
                  submitter="site-agent-pilot", submitter_explicit=True, dedupe_key=key,
                  text="Request from A at B (kind: other), filed by their assistant.\n\nRequest\n"
                       + details + "\n\nWorker instructions\n- Deliver a reply.\n\nRequest: " + rid)
    row = dict(id=rid, tenantId="sample", ticketRef=t["ref"], title=title, kind="other",
               details=details, idempotencyKey=key, transport="whatsapp", chatId="123",
               status="open", createdAt=t["created_at"])
    (root / "whatsapp-links.json").write_text(json.dumps({"123": "sample"}))
    (root / "requests.jsonl").write_text(json.dumps(row))
    return q, t["ref"], root, row


def approve_lookup(run_cli, monkeypatch, ref):
    answers = iter(["Verified the private report.",
                    ref + " REQ-abcdef private evidence verified, no changes or outreach"])
    monkeypatch.setattr("builtins.input", lambda prompt: next(answers))
    result = run_cli("authorize-private", ref)
    assert result.code == 0, result.output


def test_lookup_requires_human_and_current_evidence(lookup, run_cli, monkeypatch):
    q, ref, root, row = lookup
    q.comment(ref, "Private evidence for REQ-abcdef. Verified.", by="worker")
    check = run_cli("authorize-private", ref, "--check")
    assert check.code == 0 and "Current close basis: none" in check.output
    with monkeypatch.context() as m:
        m.setenv("WT_WORKER_ID", "worker")
        assert run_cli("authorize-private", ref).code != 0
    with pytest.raises(ValueError, match="missing confirmed private"):
        q.close(ref, force=True)
    approve_lookup(run_cli, monkeypatch, ref)
    store = q._db_path()
    t = q.get(ref)
    assert eve.close_basis(store, t) == "internal-private"
    for kind in ("answer", "comment", "edit", "block", "reopen"):
        assert not eve.close_basis(store, dict(t, history=t["history"] + [dict(event=kind)]))
    assert not eve.close_basis(store, dict(t, text=t["text"] + " Follow up"))
    path = root / "requests.jsonl"
    path.write_text(json.dumps(dict(row, createdAt="2001-01-01T00:00:00Z")))
    with pytest.raises(ValueError, match="missing confirmed private"):
        q.close(ref, force=True)
    path.write_text(json.dumps(row))
    assert q.close(ref, resolution="Private evidence verified")["status"] == "closed"


def test_lookup_rejects_spoofs_and_conflicting_intake(lookup):
    q, ref, root, row = lookup
    t = q.get(ref)
    policy = q._db_path().with_suffix(".eve-delivery.json")
    for change in (dict(submitter="other"), dict(dedupe_key="ordinary"),
                   dict(text=t["text"].replace("Is this live?", "Send a message")),
                   dict(history=t["history"][1:]), dict(source="other")):
        assert eve.internal_review(policy, dict(t, **change)) is None
    path = root / "requests.jsonl"
    path.write_text("")
    assert eve.internal_review(policy, t) is None
    for change in (dict(tenantId="wrong"), dict(ticketRef="TEST-3"), dict(kind="change"),
                   dict(chatId="456"), dict(fromTeam=True), dict(id="REQ-000000"),
                   dict(idempotencyKey="ordinary"), dict(details="Please send a reply")):
        path.write_text(json.dumps(dict(row, **change)))
        assert eve.internal_review(policy, t) is None
    other = dict(row, idempotencyKey="ordinary", ticketRef=ref + ":slug")
    path.write_text(json.dumps(row) + "\n" + json.dumps(other))
    assert eve.internal_review(policy, t) is None
    path.write_text(json.dumps(row))
    (root / "intake-seeds").mkdir()
    (root / "intake-seeds/sample.json").write_text(json.dumps(dict(requests=[other])))
    assert eve.internal_review(policy, t) is None


def park_private(q, ref):
    q.block(ref, session_id="worker-test", question=f"Authorize private closure of {ref}?",
            origin="worker", wait_on="owner")
    assert q.get(ref)["status"] == q.PARKED_STATUS


def test_answer_wait_private_atomic(tracking, run_cli, monkeypatch):
    q, ref, _ = tracking
    park_private(q, ref)
    assert run_cli("authorize-private", "--answer-wait", "--check", ref).code == 0
    before = q.get(ref)
    with monkeypatch.context() as m:
        m.setenv("CODEX_THREAD_ID", "worker")
        m.setattr("builtins.input", lambda prompt: pytest.fail("Agent prompted"))
        assert run_cli("authorize-private", "--answer-wait", ref).code != 0
    assert q.get(ref)["history"] == before["history"]
    replies = iter(["Private cancellation proof.",
                    ref + " internal only, no customer request, no outreach, answer this wait"])
    monkeypatch.setattr("builtins.input", lambda prompt: next(replies))
    result = run_cli("authorize-private", "--answer-wait", ref, ref.lower() + ":alias")
    assert result.code == 0, result.output
    item = q.get(ref)
    assert [e["event"] for e in item["history"][-2:]] == ["answer", "authorize_private"]
    assert not item["needs_input"] and item["status"] == q.PARKED_STATUS
    assert item["answer_dispatch"]["state"] == "pending"
    assert "cancellation proof" not in item["pending_answer"]["answer"]
    assert eve.close_basis(q._db_path(), item) == "internal-private"
    replay = run_cli("authorize-private", "--answer-wait", ref)
    assert replay.code != 0 and "no eligible parked owner question" in replay.output
    assert q.get(ref)["history"] == item["history"]
    q.comment(ref, "Later instruction", by="human")
    assert not eve.close_basis(q._db_path(), q.get(ref))


def test_private_wait_refuses_changed_question(tracking):
    q, ref, _ = tracking
    park_private(q, ref)
    snapshot = q.get(ref)
    snapshot["block_question"] = "Not the current question"
    with pytest.raises(ValueError, match="Owner wait changed"):
        q.authorize_private(ref, snapshot, "evidence", answer_wait=True)
    assert q.get(ref)["needs_input"]
    assert not eve.close_basis(q._db_path(), q.get(ref))


def test_each_private_wait_requires_own_confirmation(tracking, run_cli, monkeypatch):
    q, ref, _ = tracking
    second = q.enqueue(project="TEST", title="Second review", note="Second review",
                       text="Coordinator session owns this; no worker needed. Check assignment.",
                       client_id="sample", submitter="2cdb6244-4ff0-4521-b81a-829434c5d650")["ref"]
    for current in (ref, second):
        park_private(q, current)
    phrase = ref + " internal only, no customer request, no outreach, answer this wait"
    replies = iter(["Verified first.", phrase, "Second.", phrase])
    monkeypatch.setattr("builtins.input", lambda prompt: next(replies))
    assert run_cli("authorize-private", "--answer-wait", ref, second).code != 0
    assert eve.close_basis(q._db_path(), q.get(ref)) == "internal-private"
    assert q.get(second)["needs_input"]
    assert not eve.close_basis(q._db_path(), q.get(second))


def test_lookup_answer_wait_keeps_link_and_route(lookup, run_cli, monkeypatch):
    q, ref, _, _ = lookup
    park_private(q, ref)
    replies = iter(["Checked private result.",
                    ref + " REQ-abcdef private evidence verified, no changes or outreach, answer this wait"])
    monkeypatch.setattr("builtins.input", lambda prompt: next(replies))
    result = run_cli("authorize-private", ref, "--answer-wait")
    assert result.code == 0, result.output
    item = q.get(ref)
    assert item["history"][-1]["link"]["lookup"] == "REQ-abcdef"
    assert item["answer_dispatch"]["text"] == item["pending_answer"]["answer"]
    resumed = q.resume_claim(ref, item["pending_answer"]["gen"])
    assert resumed and eve.close_basis(q._db_path(), resumed) == "internal-private"


def test_private_answer_does_not_persist_if_final_check_fails(tracking, monkeypatch):
    q, ref, _ = tracking
    park_private(q, ref)
    before = q.get(ref)
    monkeypatch.setattr(eve, "close_basis", lambda *_: "")
    with pytest.raises(ValueError, match="Private evidence changed"):
        q.authorize_private(ref, before, "Checked", answer_wait=True)
    assert q.get(ref) == before


def test_private_answer_refuses_stale_revision_and_linked_build(tracking):
    q, ref, _ = tracking
    park_private(q, ref)
    old = q.get(ref)
    assert not q.private_wait_ready(old, {"original": "TEST-999"})
    old["wait"]["revision"] = "superseded"
    with pytest.raises(ValueError, match="Owner wait changed"):
        q.authorize_private(ref, old, "Evidence", answer_wait=True)
    assert q.get(ref)["needs_input"]


def test_private_answer_ignores_other_decisions_and_inflight_dispatch(tracking):
    q, ref, _ = tracking
    park_private(q, ref)
    item = q.get(ref)
    assert q.private_wait_ready(item, {})
    for state in ("pending", "dispatching"):
        assert not q.private_wait_ready(dict(item, answer_dispatch={"state": state}), {})
    for question in ("Send a message?", "Authorize private closure of TEST-999?",
                     f"Authorize private closure of {ref} or contact staff?"):
        assert not q.private_wait_ready(dict(item, block_question=question), {})


@pytest.mark.parametrize("as_block", [False, True])
def test_worker_finishes_private_suggestion_without_owner(lookup, run_cli, as_block):
    q, ref, _, row = lookup
    q.claim_by_ref(ref, "reviewer")
    result = "Private check complete REQ-abcdef. No reply owed. Blog is live, no changes requested."
    if as_block:
        out = run_cli("block", ref, "--worker", "reviewer", "--wait-on", "owner",
                      "--progress", result, "--question", f"Authorize private closure of {ref}?")
    else:
        out = run_cli("close", ref, "--worker", "reviewer", "--no-code", "--summary", result)
    assert out.code == 0, out.output
    item = q.get(ref)
    assert item["status"] == "closed" and not item.get("needs_input")
    assert not item.get("answer_dispatch")
    review = item["history"][-2]
    assert review["event"] == "private_review" and review["by"]["kind"] == "worker"
    assert review["proof"]["link"]["lookup"] == row["id"]


def test_private_suggestion_rejects_mismatch_and_hold(lookup, run_cli):
    q, ref, _, _ = lookup
    q.claim_by_ref(ref, "reviewer")
    def attempt(worker, rid):
        return run_cli("close", ref, "--worker", worker, "--no-code", "--summary",
                       f"Private check complete {rid}. No reply owed. Verified blog.")
    assert attempt("stranger", "REQ-abcdef").code != 0
    assert attempt("reviewer", "REQ-111111").code != 0
    q.comment(ref, "Keep open for a promised response.", by="human")
    assert attempt("reviewer", "REQ-abcdef").code != 0
    assert q.get(ref)["status"] == "in_progress"


def test_private_wait_reviewer_never_acts_as_human(lookup, run_cli):
    q, ref, _, _ = lookup
    q.block(ref, session_id="worker-test", question=f"Authorize private closure of {ref}?",
            origin="worker", wait_on="owner", progress="Verified REQ-abcdef on the live site.")
    revision = q.get(ref)["wait"]["revision"]
    def attempt(key):
        return run_cli("close", ref, "--worker", "reviewer", "--private-review", key,
                       "--no-code", "--summary", "REQ-abcdef private check verified.")
    assert attempt("stale").code != 0
    assert q.get(ref)["needs_input"]
    out = attempt(revision)
    assert out.code == 0, out.output
    item = q.get(ref)
    assert item["status"] == "closed" and not item.get("wait")
    assert not any(e["event"] in ("authorize_private", "answer") for e in item["history"])


def test_private_cancel_only_after_evidence(tracking, run_cli):
    q, ref, _ = tracking
    q.block(ref, session_id="worker-test", question=f"Authorize private closure of {ref} for the cancelled visit?",
            origin="worker", wait_on="owner", progress="Verified cancellation in clinic records.")
    key = q.get(ref)["wait"]["revision"]
    out = run_cli("close", ref, "--worker", "reviewer", "--private-review", key,
                  "--no-code", "--summary", "Cancellation verified in records.")
    assert out.code == 0, out.output
    assert q.get(ref)["status"] == "closed"


def test_private_review_rechecks_intake_at_write(lookup, monkeypatch):
    q, ref, root, row = lookup
    q.claim_by_ref(ref, "reviewer")
    original = eve.check_close

    def changed(store, before, after):
        (root / "requests.jsonl").write_text(json.dumps(dict(row, status="changed")))
        original(store, before, after)

    monkeypatch.setattr(eve, "check_close", changed)
    with pytest.raises(ValueError, match="cannot verify"):
        q.close(ref, "reviewer", private_review=row["id"], resolution=dict(
            summary="Private check complete REQ-abcdef. No reply owed. Confirmed blog page.", no_code=True))
    item = q.get(ref)
    assert item["status"] == "in_progress"
    assert not any(h["event"] == "private_review" for h in item["history"])


def test_private_wait_missing_evidence_or_new_instruction(lookup):
    q, ref, _, _ = lookup
    park_private(q, ref)
    key = q.get(ref)["wait"]["revision"]
    for instruction in ("", "Wait for an updated response."):
        if instruction:
            q.comment(ref, instruction, by="human")
        with pytest.raises(ValueError, match="progress evidence"):
            q.close(ref, "reviewer", private_review=key,
                    resolution=dict(no_code=True, summary="REQ-abcdef checked"))
    assert q.get(ref)["needs_input"]
