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
