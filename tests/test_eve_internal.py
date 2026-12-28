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
