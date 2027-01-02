"""Worker-filed client tickets on iMessage: several chats, no approval card (WT-220)."""
import json
import sqlite3

import pytest

from watchtower.eve_delivery import check_close, close_basis

GROUP, DM = "iMessage;+;chat123", "iMessage;-;+15550100"
MID = "02D0D927-C806-48F3-BA67-06478F4F255D"
OTHER = "E9FA326C-C806-48F3-BA67-06478F4F255D"
RESULT = "The daily check-offs are on, and your clients can start marking January now."


class Case:
    def __init__(self, root):
        self.root = root
        self.store = root / "queues.db"
        self.store.with_suffix(".eve-delivery.json").write_text(
            json.dumps(dict(data=str(root), clients=["sample"])))
        self.links = dict(imessage={GROUP: "sample", DM: "sample", "iMessage;+;chat9": "other"})
        # A teammate asked in the client's chat, as with LCPP-21.
        self.requests = [dict(id="REQ-abc123", ticketRef="TEST-21", tenantId="sample", transport="imessage",
                              chatId=GROUP, fromTeam=True, createdAt="2027-01-01T18:21:37.732Z")]
        self.receipt = dict(tenantId="sample", chatId=GROUP, ticketRef="TEST-21", live=True, delivery=True,
                            finalReply=True, messageIds=[MID], receiptId="receipt",
                            at="2027-01-02T05:04:35.206Z", message="#21\n" + RESULT, publicText="#21\n" + RESULT)
        self.receipts = [self.receipt]
        self.update = dict(ok=True, live=True, chatId=GROUP, messageIds=[MID], confirmedAt=1798866275206,
                           finalDelivery=dict(tenantId="sample", transport="imessage", ref="TEST-21"))
        self.updates = [self.update]
        self.answer = dict(event="answer", at="2027-01-02T05:06:40Z", by=dict(kind="worker"),
                           text=f'Message {MID} covers this ticket. It is tagged for TEST-21 and says "{RESULT}"')
        self.claim = dict(event="claim", at="2027-01-02T04:53:34Z", by=dict(kind="worker", worker="w1"))
        self.ticket = dict(ref="TEST-22", client_id="sample", dedupe_key="challenge",
                           submitter="8fb8e580-3871-4657-8511-1c0c8b5e9801", title="Turn it on",
                           created_at="2027-01-01T18:46:44Z", text="Go-live half of TEST-21.",
                           history=[self.claim, self.answer])

    def verify(self, ok=False):
        for channel, links in self.links.items():
            (self.root / (channel + "-links.json")).write_text(json.dumps(links))
        for name, rows in (("requests", self.requests), ("imessage-outbox", self.receipts)):
            (self.root / (name + ".jsonl")).write_text("".join(json.dumps(r) + "\n" for r in rows))
        path = self.root / "worker-updates.sqlite"
        path.unlink(missing_ok=True)
        if self.updates is not None:
            db = sqlite3.connect(path)
            db.execute("CREATE TABLE worker_updates (id TEXT, result TEXT)")
            db.executemany("INSERT INTO worker_updates VALUES (?,?)",
                           [(str(i), json.dumps(u)) for i, u in enumerate(self.updates)])
            db.commit()
            db.close()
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


def test_direct_final_reply_closes_worker_filed_ticket(case):
    case.verify(ok=True)
    del case.requests[0]["fromTeam"]
    case.verify(ok=True)
    # A card-approved send leaves the same gateway receipt.
    case.receipt["approvedOnCard"] = case.update["approvedOnCard"] = True
    case.verify(ok=True)


@pytest.mark.parametrize("change", [
    dict(tenantId="other"), dict(chatId="iMessage;+;chat9"), dict(chatId=DM), dict(live=False),
    dict(delivery=False), dict(finalReply=None), dict(receiptId=None), dict(messageIds=[MID, OTHER]),
    dict(expectsAnswer=True), dict(handoff=True), dict(delayNotice=True), dict(held=True),
    dict(ticketRef=None), dict(ticketRef="TEST-22"), dict(ticketRefs=["TEST-21", "TEST-22"]),
    dict(publicText="#21\nSomething else entirely was finished."),
    dict(at="2027-01-01T18:46:44Z"), dict(at="2027-01-02T05:07:00Z"),
])
def test_rejects_post(case, change):
    case.receipt.update(change)
    case.verify()


@pytest.mark.parametrize("change", [
    dict(ok=False), dict(live=False), dict(chatId=DM), dict(messageIds=[MID, OTHER]),
    dict(confirmedAt=1798866275207), dict(finalDelivery=None),
    dict(finalDelivery=dict(tenantId="sample", transport="imessage", ref="TEST-20")),
    dict(finalDelivery=dict(tenantId="other", transport="imessage", ref="TEST-21")),
    dict(finalDelivery=dict(tenantId="sample", transport="whatsapp", ref="TEST-21")),
])
def test_rejects_gateway_receipt(case, change):
    case.update.update(change)
    case.verify()


def test_card_approval_does_not_replace_gateway_receipt(case):
    case.receipt["approvedOnCard"] = True
    for updates in (None, [], [case.update, case.update]):
        case.updates = updates
        case.verify()


@pytest.mark.parametrize("old,new", [
    ("TEST-21", "TEST-210"), ("daily", "weekly"), ('"', ""), ("covers this ticket", "was sent"),
    (MID, OTHER), ("It is", f"Also {OTHER}. It is"),
])
def test_rejects_incomplete_citation(case, old, new):
    case.answer["text"] = case.answer["text"].replace(old, new)
    case.verify()


@pytest.mark.parametrize("change", [
    dict(tenantId="other"), dict(chatId=DM), dict(transport="whatsapp"), dict(ticketRef="TEST-20"),
    dict(createdAt="2027-01-02T05:05:00Z"),
])
def test_rejects_tag_requested_elsewhere(case, change):
    case.requests[0].update(change)
    case.verify()


def test_rejects_other_channels_and_unlinked_chat(case):
    case.links["whatsapp"] = {"123@g.us": "sample"}
    case.verify()
    case.links["whatsapp"] = {}
    del case.links["imessage"][GROUP]
    case.verify()


def test_rejects_ticket_eve_filed(case):
    case.ticket["submitter"] = "site-agent-pilot"
    case.verify()


@pytest.mark.parametrize("chat", [GROUP, DM])
def test_rejects_later_handoff_in_any_linked_chat(case, chat):
    case.receipts.append(dict(tenantId="sample", chatId=chat, ticketRef="TEST-22", live=True, handoff=True,
                              at="2027-01-02T05:10:00Z"))
    case.verify()


def reopen(worker="w1", reason="released", kind="worker"):
    return dict(event="reopen", reason=reason, at="2027-01-02T05:07:38Z", by=dict(kind=kind, worker=worker))


def test_releasing_the_claim_keeps_the_receipt(case):
    case.ticket["history"].append(reopen())
    case.verify(ok=True)


@pytest.mark.parametrize("event", [
    reopen(worker="w2"), reopen(reason="client says it is broken"), reopen(kind="human"), reopen(worker=None),
])
def test_rejects_real_reopen(case, event):
    case.ticket["history"].append(event)
    case.verify()


def test_rejects_reopen_after_close_labelled_as_release(case):
    case.ticket["history"] += [dict(event="close", at="2027-01-02T05:07:00Z", by=dict(kind="worker", worker="w1")),
                               reopen()]
    case.verify()
