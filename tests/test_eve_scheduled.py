"""Scheduled follow-ups must earn their own receipt even with an explicit origin."""
import json

import pytest

from watchtower.eve_delivery import check_close, close_basis


@pytest.fixture
def followup(tmp_path):
    store = tmp_path / "queues.db"
    store.with_suffix(".eve-delivery.json").write_text(json.dumps(
        dict(data=str(tmp_path), clients=["sample"])))
    chat = "123@g.us"
    (tmp_path / "whatsapp-links.json").write_text(json.dumps({chat: "sample"}))
    request = dict(id="REQ-abc123", ticketRef="TEST-1", tenantId="sample",
                   transport="whatsapp", chatId=chat, createdAt="2026-12-19T20:00:00Z")
    quote = "Which inbox should receive the daily report?"
    mid = "ABCDEF12345678901234"
    receipt = dict(tenantId="sample", chatId=chat, ticketRef="TEST-1", live=True,
                   delivery=True, approvedOnCard=True, messageIds=[mid], receiptId="receipt",
                   at="2026-12-22T01:00:00Z", publicText="#1\n" + quote)
    answer = dict(event="answer", at="2026-12-22T01:01:00Z",
                  text=f'Message {mid} covers this ticket. Tagged TEST-1, it says "{quote}"')
    ticket = dict(ref="TEST-2", client_id="sample", dedupe_key="monday",
                  created_at="2026-12-21T12:45:03Z", history=[answer],
                  text="Send ONE follow-up in the WhatsApp group, today (Monday, Dec 21, 2026, ET) only.\n"
                       "Origin: TEST-1 / REQ-abc123. Scheduled.\n"
                       "WT_TICKET_REF=TEST-1 TOKEN_FILE=file PILOT_DELIVERY_CHAT='123@g.us' deliver")

    def verify(ok=False, *, requests=None, receipts=None):
        for name, rows in [("requests", [request] if requests is None else requests),
                           ("whatsapp-outbox", [receipt] if receipts is None else receipts)]:
            (tmp_path / (name + ".jsonl")).write_text("".join(json.dumps(r) + "\n" for r in rows))
        assert close_basis(store, ticket) == ("receipt" if ok else "")
        if ok:
            check_close(store, ticket, dict(ticket, status="closed"))
        else:
            with pytest.raises(ValueError, match="missing confirmed"):
                check_close(store, ticket, dict(ticket, status="closed"))

    return verify, ticket, request, receipt, answer


def test_scheduled_receipt_same_eastern_day(followup):
    verify, ticket, request, receipt, answer = followup
    verify(ok=True)
    verify(requests=[])
    verify(requests=[request, request])
    verify(receipts=[receipt, dict(receipt, messageIds=["OTHER12345678901234"])])
    ticket["history"].append(dict(event="reopen", by=dict(kind="human"), at=answer["at"]))
    verify()


@pytest.mark.parametrize("change", [
    dict(live=False), dict(delivery=False), dict(approvedOnCard=False), dict(messageIds=[]),
    dict(tenantId="other"), dict(chatId="456@g.us"), dict(ticketRef="TEST-10"),
    dict(ticketRefs=["TEST-2"]), dict(handoff=True), dict(publicText="#1\nDifferent"),
    dict(at="2026-12-21T12:45:02Z"), dict(at="2026-12-22T05:00:00Z"),
])
def test_scheduled_rejects_invalid_delivery(followup, change):
    verify, _, _, receipt, answer = followup
    answer["at"] = "2026-12-22T06:00:00Z"
    receipt.update(change)
    verify()


@pytest.mark.parametrize("change", [
    dict(id="REQ-def456"), dict(ticketRef="TEST-10"), dict(tenantId="other"),
    dict(transport="telegram"), dict(chatId="456@g.us"), dict(fromTeam=True),
])
def test_scheduled_rejects_invalid_origin(followup, change):
    verify, _, request, _, _ = followup
    request.update(change)
    verify()


@pytest.mark.parametrize("part", ["Origin:", "WT_TICKET_REF=", "123@g.us", "Dec 21", "REQ-abc123"])
def test_scheduled_requires_explicit_instructions(followup, part):
    verify, ticket, *_ = followup
    ticket["text"] = ticket["text"].replace(part, "")
    verify()


def test_scheduled_requires_one_complete_answer(followup):
    verify, ticket, _, _, answer = followup
    verify_text = answer["text"]
    for change in [dict(event="comment"), dict(at="2026-12-21T23:00:00Z"),
                   dict(text=verify_text.replace("TEST-1", "TEST-10")),
                   dict(text=verify_text.replace("daily", "weekly"))]:
        ticket["history"] = [dict(answer, **change)]
        verify()
    ticket["history"] = [dict(answer, text=part) for part in verify_text.split(" Tagged ")]
    verify()
