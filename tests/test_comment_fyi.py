"""Informational comments are saved without starting a turn (WT-195)."""

import pytest

from tests.test_owner_view import env  # noqa: F401

from watchtower import answers, cli, fyi, landing_rechecks, messages

HOLDER_SESSION = "11111111-2222-3333-4444-555555555555"


@pytest.fixture
def held(env, monkeypatch):  # noqa: F811
    q, _, _, _, project = env
    for name in ("CLAUDE_CODE_SESSION_ID", "CODEX_THREAD_ID", "WT_WORKER", "WT_WORKER_ID"):
        monkeypatch.delenv(name, raising=False)
    sent = []
    monkeypatch.setattr(messages, "send", lambda target, text, **kw: sent.append((target, text))
                        or {"ok": True, "transport": "fifo"})
    item = q.enqueue(project=project, title="Repair booking", note="Fixture")
    q.claim_by_ref(item["ref"], "holder", session_uuid=HOLDER_SESSION)
    return q, item["ref"], sent


def comment(ref, text, *flags, worker="reviewer"):
    return cli.main(["comment", ref, text, "--by", "worker", "--worker", worker, *flags])


def recheck(q, ref, worker="reviewer"):
    job = q.enqueue(project="REPO-FIXER", source=landing_rechecks.SOURCE,
                    title=f"Recheck {ref} after abcdef123456 landed", note="Fixture")
    q.claim_by_ref(job["ref"], worker)
    return job["ref"]


def test_fyi_is_saved_then_shown_once_with_the_next_real_comment(held, capsys):
    q, ref, sent = held
    assert comment(ref, "The wait stands.", "--fyi") == 0
    assert sent == []
    assert "not injected" in capsys.readouterr().out
    event = q.get(ref)["history"][-1]
    assert (event["text"], event["fyi"]) == ("The wait stands.", True)

    assert comment(ref, "Use the other parser.") == 0
    assert [target for target, _ in sent] == [HOLDER_SESSION]
    assert "Use the other parser." in sent[0][1] and "The wait stands." in sent[0][1]

    assert comment(ref, "And rename it.") == 0
    assert "The wait stands." not in sent[1][1]


def test_ordinary_comment_records_no_marker(held):
    q, ref, sent = held
    assert comment(ref, "Please act.") == 0
    assert len(sent) == 1 and "for information only" not in sent[0][1]
    assert "fyi" not in q.get(ref)["history"][-1]


def test_landing_recheck_must_say_whether_the_holder_acts(held, capsys):
    q, ref, sent = held
    job = recheck(q, ref)
    before = len(q.get(ref)["history"])
    assert comment(ref, "Landed; wait stands.") == 2
    assert "Nothing was saved" in capsys.readouterr().err
    assert len(q.get(ref)["history"]) == before and sent == []

    assert comment(ref, "Landed; wait stands.", "--fyi") == 0
    assert sent == []
    assert comment(ref, "Landed; the question is moot.", "--wake") == 0
    assert len(sent) == 1

    # Someone else's comment, and one after the recheck closed, wake as before.
    assert comment(ref, "Unrelated.", worker="other") == 0
    q.close(job, session_id="reviewer", resolution={"summary": "done", "no_code": True})
    assert comment(ref, "Later.") == 0
    assert len(sent) == 3


def test_recheck_of_another_ticket_does_not_need_a_choice(held):
    q, ref, sent = held
    recheck(q, ref + "9")
    assert comment(ref, "Please act.") == 0
    assert len(sent) == 1


def test_answer_prompt_carries_saved_comments(held):
    q, ref, _ = held
    assert comment(ref, "The fix is live.", "--fyi") == 0
    item = q.get(ref)
    item["history"].append({"event": "answer", "text": "yes", "by": {"kind": "human"}})
    prompt = answers.answer_prompt(item, {"gen": 1, "answer": "yes", "by_kind": "human"})
    assert "The fix is live." in prompt


@pytest.mark.parametrize("flat", [False, True])
def test_pending_follows_history(flat):
    def event(name, worker="", kind="worker", **extra):
        actor = {"kind": kind, "worker": worker}
        return {"event": name, **(actor if flat else {"by": actor}), **extra}

    note = event("comment", "reviewer", fyi=True, text="a")
    item = {"ref": "T-1", "claimed_by": "holder", "history": [event("claim", "holder"), note]}
    assert fyi.pending(item, trigger_recorded=False) == [note]
    # The holder's own comments and system comments woke nobody.
    item["history"] += [event("comment", "holder"), event("comment", kind="system")]
    assert fyi.pending(item) == [note]
    item["history"].append(event("answer", kind="human"))
    assert fyi.pending(item) == [note]
    assert fyi.pending(item, trigger_recorded=False) == []
    item["history"].append(event("claim", "holder"))
    assert fyi.pending(item) == []


def test_notice_is_bounded():
    history = [{"event": "comment", "fyi": True, "text": "x" * 5000} for _ in range(20)]
    text = fyi.notice({"ref": "T-1", "history": history})
    assert "latest 5 of 20" in text and len(text) < 4000
