"""CCC commit-compaction trial: Claude messages are offered to CCC first."""
from __future__ import annotations

import pytest

from watchtower import messages


def _resolved(engine="claude"):
    return {"session_id": "sid-1", "engine": engine}


def test_taken_offer_skips_native_transports(monkeypatch):
    posted = {}

    def _post(url, payload, timeout_s):
        posted.update(url=url, payload=payload)
        return {"ok": True, "taken": True, "queued": True}

    monkeypatch.setattr(messages, "_delegate_base", lambda: "http://ccc")
    monkeypatch.setattr(messages, "_post_json", _post)
    monkeypatch.setattr(messages, "_deliver_fifo", lambda r, t: pytest.fail("must not use fifo"))
    res = messages._deliver_unreceipted(_resolved(), "next ticket")
    assert res == {"ok": True, "transport": "commit_compact"}
    assert posted["url"] == "http://ccc/api/commit-compact/offer"
    assert posted["payload"] == {"session_id": "sid-1", "text": "next ticket"}


@pytest.mark.parametrize("reply", [{"ok": True, "taken": False, "reason": "flag_off"}, RuntimeError("down")])
def test_declined_or_failed_offer_delivers_as_usual(monkeypatch, reply):
    def _post(url, payload, timeout_s):
        if isinstance(reply, Exception):
            raise reply
        return reply

    monkeypatch.setattr(messages, "_delegate_base", lambda: "http://ccc")
    monkeypatch.setattr(messages, "_post_json", _post)
    monkeypatch.setattr(messages, "_deliver_fifo", lambda r, t: {"ok": True, "transport": "fifo"})
    assert messages._deliver_unreceipted(_resolved(), "hi")["transport"] == "fifo"


def test_only_claude_is_offered(monkeypatch):
    monkeypatch.setattr(messages, "_delegate_base", lambda: "http://ccc")
    monkeypatch.setattr(messages, "_post_json", lambda *a, **k: pytest.fail("codex must not be offered"))
    assert messages._offer_commit_compact(_resolved("codex"), "hi") is None
