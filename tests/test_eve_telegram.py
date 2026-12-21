"""Telegram IDs are local to a chat and cannot establish delivery alone."""
from contextlib import closing
import json
import sqlite3

import pytest

from watchtower.eve_delivery import close_basis, check_close


TAL = "tal-hayat-e49e0c"
GROUP = "tg:-5438178402"
ORIGINAL = "120363430683147571@g.us"
REF = "SITE-TAL-E49E0C-63"


def fixture_data(data, tenant=TAL, ref=REF, channel="telegram", chat=GROUP):
    store = data / "queue.db"
    ticket = dict(client_id=tenant, ref=ref, created_at="2026-12-21T00:00:00Z",
                  history=[dict(event="answer", text="Message 17 covers this ticket.")])
    store.with_suffix(".eve-delivery.json").write_text(json.dumps(dict(data=str(data), clients=[tenant])))
    request = dict(tenantId=tenant, ticketRef=ref, transport=channel, chatId=chat)
    (data / "requests.jsonl").write_text(json.dumps(request))
    (data / (channel + "-links.json")).write_text(json.dumps({chat: tenant}))
    (data / "telegram-links.json").write_text(json.dumps({GROUP: tenant}))
    final = dict(tenantId=tenant, ref=ref, transport="telegram", previewSha="a"*64, messageId="17")
    result = dict(ok=True, live=True, chatId=GROUP, messageIds=["17"], sent=1,
                  confirmedAt=1797811201000, previewSha="a"*64, finalDelivery=final)

    def basis(**changes):
        with closing(sqlite3.connect(data / "worker-updates.sqlite")) as db, db:
            db.execute("CREATE TABLE IF NOT EXISTS worker_updates(result TEXT)")
            db.execute("DELETE FROM worker_updates")
            db.execute("INSERT INTO worker_updates VALUES (?)", (json.dumps(dict(result, **changes)),))
        return close_basis(store, ticket)

    return store, ticket, final, basis


def test_linked_telegram_final(tmp_path):
    store, ticket, final, basis = fixture_data(tmp_path)
    assert basis() == "final"
    check_close(store, ticket, dict(status="closed"))
    for patch in (dict(tenantId="other"), dict(ref="OTHER-1"), dict(transport="whatsapp"),
                  dict(messageId="18"), dict(previewSha="b"*64)):
        assert not basis(finalDelivery=dict(final, **patch))
    for patch in (dict(chatId="tg:-1"), dict(ok=False), dict(live=False), dict(sent=2),
                  dict(messageIds=["17", "18"]), dict(confirmedAt=1797811200000),
                  dict(previewSha="bad", finalDelivery=dict(final, previewSha="bad")),
                  dict(messageIds=["0"], finalDelivery=dict(final, messageId="0")),
                  dict(finalDelivery=None)):
        assert not basis(**patch)
    with pytest.raises(ValueError, match="missing confirmed"):
        check_close(store, ticket, dict(status="closed"))
    ticket["history"].append(dict(event="reopened", at="2026-12-21T00:00:02Z", by=dict(kind="human")))
    assert not basis()


@pytest.mark.parametrize("tenant,ref,chat", [
    (TAL, REF, ORIGINAL), ("other", REF, ORIGINAL), (TAL, "OTHER-1", ORIGINAL),
    (TAL, REF, "other@g.us"),
])
def test_ticket_only_override(tmp_path, tenant, ref, chat):
    _, _, _, basis = fixture_data(tmp_path, tenant, ref, "whatsapp", chat)
    assert not basis()
    preference = tmp_path / "tal-ticket-route"
    preference.write_text("tg:-1")
    assert not basis()
    preference.write_text(GROUP)
    if (tenant, ref, chat) != (TAL, REF, ORIGINAL):
        assert not basis()
        return
    assert basis() == "final"
    for channel, group in (("whatsapp", ORIGINAL), ("telegram", GROUP)):
        links = tmp_path / (channel + "-links.json")
        links.write_text(json.dumps({group: "other"}))
        assert not basis()
        links.write_text(json.dumps({group: TAL}))
        outbox = tmp_path / (channel + "-outbox.jsonl")
        outbox.write_text(json.dumps(dict(chatId=group, tenantId=TAL, ticketRef=REF, handoff=True,
                                          live=True, at="2026-12-21T00:00:02Z")))
        assert not basis()
        outbox.unlink()


def test_original_telegram_requires_explicit_link_and_never_uses_cited_numbers(tmp_path):
    _, ticket, _, basis = fixture_data(tmp_path, "sample", "TEST-1")
    assert basis() == "final"
    (tmp_path / "telegram-outbox.jsonl").write_text(json.dumps(dict(
        tenantId="sample", ticketRef="TEST-1", chatId=GROUP, live=True, delivery=True,
        sentIds=["17"], messageIds=["17"], at="2026-12-21T00:00:01Z")))
    assert not basis(finalDelivery=None)
    links = tmp_path / "telegram-links.json"
    links.write_text(json.dumps({GROUP: "another"}))
    assert not basis()
    links.write_text(json.dumps({GROUP: "sample"}))
    (tmp_path / "requests.jsonl").write_text(json.dumps(dict(tenantId="sample", ticketRef=ticket["ref"])))
    assert not basis()
