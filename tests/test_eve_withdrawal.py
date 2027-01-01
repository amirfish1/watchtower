import hashlib
import json
import sqlite3

import pytest

from watchtower import eve_delivery as eve


def digest(values):
    return hashlib.sha256(json.dumps(values, separators=(",", ":")).encode()).hexdigest()


def database(path, schema, rows):
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE " + schema)
        db.executemany("INSERT INTO " + schema.split("(")[0] + " VALUES (" +
                       ",".join("?" * len(rows[0])) + ")", rows)


@pytest.fixture
def withdrawal(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    store = tmp_path / "queues.db"
    store.with_suffix(".eve-delivery.json").write_text(json.dumps(
        {"data": str(tmp_path), "clients": ["tenant"]}))
    filed = "2027-01-01T00:00:20Z"
    t = 1798761600000
    body = "never mind. I figured it out."
    ticket = dict(ref="EX-1", project="EX", client_id="tenant", title="Photo", note="Photo",
                  text="Header\n\nRequest\nNeed link\n\nRequest: REQ-abcdef", created_at=filed,
                  submitter="site-agent-pilot", source="wt", submitter_explicit=True, status="in_progress",
                  history=[
                      dict(event="filed", by=dict(kind="system"), project="EX", at=filed,
                           source="wt", submitter="site-agent-pilot"),
                      dict(event="claim", by=dict(kind="worker", worker="ex-12345678")),
                      dict(event="comment", by=dict(kind="human", worker="eve-client-reply"),
                           at="2027-01-01T00:01:10Z", text="Client follow-up\n" + body),
                      dict(event="comment", by=dict(kind="human", worker="ex-12345678"), text="Progress"),
                      dict(event="reopen", by=dict(kind="system"), reason="waiting on ticket dependencies"),
                      dict(event="edit", fields={"blocked_by": ["WT-1"]}),
                      dict(event="claim", by=dict(kind="worker", worker="ex-22222222")),
                  ])
    request = dict(id="REQ-abcdef", tenantId="tenant", chatId="chat", transport="whatsapp",
                   title="Photo", details="Need link", kind="photos", ticketRef="EX-1", status="open",
                   idempotencyKey="wrun_a:turn_1:Photo", createdAt="2027-01-01T00:00:21Z")
    (tmp_path / "requests.jsonl").write_text(json.dumps(request))
    (tmp_path / "whatsapp-links.json").write_text('{"chat":"tenant"}')
    (tmp_path / "whatsapp-outbox.jsonl").write_text(json.dumps(dict(
        at="2027-01-01T00:00:22Z", chatId="chat", tenantId="tenant", ticketRefs=["EX-1"],
        handoffRefs=["EX-1"], silentAck=True, live=False, handoff="wrun_a")))
    ids = ['["chat","A"]', '["chat","B"]']
    database(tmp_path / "whatsapp-seen.json.sqlite", "events(id,batch,received,tenant,phase,chat)",
             [(mid, digest([mid]), t + ms, "tenant", "done", "chat")
              for mid, ms in zip(ids, [10000, 60000])])
    notice = digest(["EX-1", "tenant", "whatsapp", "chat", "burst:" + digest([ids[1]])])
    database(tmp_path / "worker-notices.sqlite", "notices(id,ref,state,created)",
             [(notice, "EX-1", "wt_accepted", t + 71000)])
    archive = tmp_path / ".local/share/becky-whatsapp/conversations.sqlite3"
    archive.parent.mkdir(parents=True)
    database(archive, "messages(message_id,ts,sender_id,body,kind,source,from_me,chat_id)",
             [(mid, t / 1000 + sec, "sender", msg, "conversation", "gcp-live", 0, "chat")
              for mid, sec, msg in [("A", 10, "Link please"), ("B", 60, body)]])
    return store, ticket, archive


def test_verified_withdrawal(withdrawal):
    store, ticket, archive = withdrawal
    with sqlite3.connect(archive) as db:
        db.execute("INSERT INTO messages VALUES ('C',1798761661,'other','','reactionMessage','gcp-live',0,'chat')")
    assert eve.close_basis(store, ticket) == "withdrawn"
    eve.check_close(store, ticket, dict(ticket, status="closed"))
    assert not eve.internal_candidate(store.with_suffix(".eve-delivery.json"), ticket)


@pytest.mark.parametrize("change", [
    "worker", "partial", "answer", "reopen", "new-comment", "duplicate", "route", "handoff",
    "notice", "pending", "sender", "outbound", "chat", "missing", "later", "forged",
])
def test_unverified_withdrawal_stays_gated(withdrawal, tmp_path, change):
    store, ticket, archive = withdrawal
    reply = ticket["history"][2]
    if change == "worker":
        reply["by"]["kind"] = "worker"
    elif change in ("answer", "reopen", "new-comment"):
        ticket["history"].append(dict(event="comment" if change == "new-comment" else change,
                                      by=dict(kind="human", worker="eve-client-reply"), text="Resume"))
    elif change == "duplicate":
        path = tmp_path / "requests.jsonl"
        path.write_text(path.read_text() + "\n" + path.read_text())
    elif change == "route":
        (tmp_path / "whatsapp-links.json").write_text('{"chat":"other"}')
    elif change == "handoff":
        (tmp_path / "whatsapp-outbox.jsonl").write_text("")
    elif change == "notice":
        with sqlite3.connect(tmp_path / "worker-notices.sqlite") as db:
            db.execute("UPDATE notices SET id='unrelated'")
    elif change == "pending":
        with sqlite3.connect(tmp_path / "whatsapp-seen.json.sqlite") as db:
            db.execute("INSERT INTO events VALUES ('C','new',1798761672000,'tenant','queued','chat')")
    else:
        if change == "partial":
            reply["text"] += " Still send the link."
        with sqlite3.connect(archive) as db:
            db.execute({
                "sender": "UPDATE messages SET sender_id='other' WHERE message_id='B'",
                "outbound": "UPDATE messages SET from_me=1 WHERE message_id='B'",
                "chat": "UPDATE messages SET chat_id='other' WHERE message_id='B'",
                "missing": "DELETE FROM messages",
                "later": "INSERT INTO messages VALUES ('C',1798761672,'sender','resume','conversation','gcp-live',0,'chat')",
                "partial": "UPDATE messages SET body=body || ' Still send the link.' WHERE message_id='B'",
                "forged": "UPDATE messages SET body='Please proceed' WHERE message_id='B'",
            }[change])
    assert not eve.close_basis(store, ticket)
    with pytest.raises(ValueError, match="missing confirmed final"):
        eve.check_close(store, ticket, dict(ticket, status="closed"))
