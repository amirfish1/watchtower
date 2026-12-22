"""Worker-filed client tickets have no intake row, so they need a stricter cited receipt (WT-177)."""
import json

import pytest

from watchtower.eve_delivery import check_close, close_basis

CHAT = "123@g.us"
MID = "ABCDEF12345678901234"
RESULT = "The two-year rule is active. Recent clients can tap “Book a single session.” Everyone else calls first."


class Case:
    def __init__(self, root):
        self.root = root
        self.store = root / "queues.db"
        self.store.with_suffix(".eve-delivery.json").write_text(
            json.dumps(dict(data=str(root), clients=["sample"])))
        self.links = dict(whatsapp={CHAT: "sample", "999@g.us": "other"})
        self.request = dict(id="REQ-abc123", ticketRef="TEST-9", tenantId="sample",
                            transport="whatsapp", chatId=CHAT, createdAt="2026-12-21T15:00:00Z")
        self.requests = [self.request]
        self.receipt = dict(tenantId="sample", chatId=CHAT, ticketRef="TEST-9", live=True, delivery=True,
                            approvedOnCard=True, finalReply=True, messageIds=[MID], receiptId="receipt",
                            at="2026-12-22T00:41:58Z", message="#9\n" + RESULT, publicText="#9\n" + RESULT)
        self.receipts = [self.receipt]
        self.answer = dict(event="answer", at="2026-12-22T00:51:00Z", by=dict(kind="worker", worker="w1"),
                           text=f'Message {MID} covers this ticket. Tagged #9 (TEST-9). Result: "{RESULT}"')
        self.ticket = dict(ref="TEST-5", client_id="sample", dedupe_key="sample:call-rule",
                           submitter="2cdb6244-4ff0-4521-b81a-829434c5d650", title="Require a call",
                           created_at="2026-12-19T16:13:15Z", history=[self.answer], text="Require a call.")

    def verify(self, ok=False):
        for channel, links in self.links.items():
            (self.root / (channel + "-links.json")).write_text(json.dumps(links))
        for name, rows in (("requests", self.requests), ("whatsapp-outbox", self.receipts)):
            (self.root / (name + ".jsonl")).write_text("".join(json.dumps(r) + "\n" for r in rows))
        assert close_basis(self.store, self.ticket) == ("receipt" if ok else "")
        closed = dict(self.ticket, status="closed")
        if ok:
            check_close(self.store, self.ticket, closed)
        else:
            with pytest.raises(ValueError, match="missing confirmed"):
                check_close(self.store, self.ticket, closed)


@pytest.fixture
def case(tmp_path):
    return Case(tmp_path)


def test_combined_final_reply_closes_worker_filed_ticket(case):
    case.verify(ok=True)
    # Dependency reopens are administrative.
    case.ticket["history"].append(dict(event="reopen", by=dict(kind="system"), at="2026-12-22T00:53:39Z"))
    case.verify(ok=True)


@pytest.mark.parametrize("change", [
    dict(tenantId="other"), dict(chatId="999@g.us"), dict(live=False), dict(delivery=False),
    dict(approvedOnCard=None), dict(receiptId=None), dict(messageIds=[MID, "OTHER12345678901234"]),
    dict(finalReply=None),  # acknowledgment or progress note
    dict(expectsAnswer=True), dict(handoff=True), dict(delayNotice=True), dict(held=True),
    dict(ticketRef=None), dict(ticketRefs=["TEST-9", "TEST-10"]),  # untagged; a tag the answer omits
    dict(publicText="#9\nSomething else entirely was finished."),
    dict(at="2026-12-19T16:13:15Z"),  # not after filing
    dict(at="2026-12-22T00:52:00Z"),  # after the answer that cites it
])
def test_rejects_receipt(case, change):
    case.receipt.update(change)
    case.verify()


@pytest.mark.parametrize("old,new", [
    ("TEST-9", "TEST-90"), ("(TEST-9)", ""), ("two-year", "one-year"), ('"', ""),
    ("covers this ticket", "was sent"), (MID, "OTHER12345678901234"),
    ("Result", "Also OTHER12345678901234. Result"),
])
def test_rejects_incomplete_citation(case, old, new):
    case.answer["text"] = case.answer["text"].replace(old, new)
    case.verify()


def test_rejects_split_or_superseded_answer(case):
    whole = case.answer["text"]
    case.ticket["history"] = [dict(case.answer, text=part) for part in whole.split(" Result: ")]
    case.verify()
    case.ticket["history"] = [case.answer, dict(case.answer, text="Not delivered yet, keep working.")]
    case.verify()
    for change in (dict(event="comment"), dict(by=dict(kind="system"))):
        case.ticket["history"] = [dict(case.answer, **change)]
        case.verify()


@pytest.mark.parametrize("links", [
    dict(whatsapp={CHAT: "sample", "456@g.us": "sample"}), dict(imessage={"chat": "sample"}),
    dict(telegram={"tg:1": "sample"}), dict(whatsapp={CHAT: "other"}),
])
def test_rejects_ambiguous_or_missing_route(case, links):
    case.links.update(links)
    case.verify()


@pytest.mark.parametrize("change", [
    dict(tenantId="other"), dict(chatId="999@g.us"), dict(transport="telegram"), dict(fromTeam=True),
    dict(ticketRef="TEST-10"), dict(createdAt="2026-12-22T00:42:00Z"),
])
def test_rejects_tag_without_genuine_request(case, change):
    case.request.update(change)
    case.verify()


def test_rejects_conflicting_rows(case):
    case.requests.append(dict(case.request, ticketRef="TEST-5", tenantId="other"))
    case.verify()
    case.requests.pop()
    case.receipts.append(dict(case.receipt, chatId="999@g.us"))
    case.verify()


@pytest.mark.parametrize("change", [
    dict(submitter="site-agent-pilot"), dict(submitter=None), dict(dedupe_key="site-request:sample:x"),
    dict(text="Send ONE follow-up in the WhatsApp group."),
])
def test_rejects_ticket_a_worker_did_not_file(case, change):
    case.ticket.update(change)
    case.verify()


def test_rejects_later_reopen_or_handoff(case):
    case.ticket["history"].append(dict(event="reopen", by=dict(kind="human"), at="2026-12-22T01:00:00Z"))
    case.verify()
    case.ticket["history"].pop()
    case.receipts.append(dict(tenantId="sample", chatId=CHAT, ticketRef="TEST-5", live=True, handoff=True,
                              at="2026-12-22T01:00:00Z"))
    case.verify()
