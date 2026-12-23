"""A gateway reply can consume one exact local closure."""

import json
import subprocess
import sys

import pytest


CLIENT = "client-a"
WORKER = "eve-client-reply"
SESSION = "77777777-8888-9999-aaaa-bbbbbbbbbbbb"
TEXT = "--help\nPrivate synthetic follow-up"


@pytest.fixture
def closed(wt_env, monkeypatch):
    q = wt_env.queue
    # Both close events intentionally get the same timestamp.
    monkeypatch.setattr(q, "_now_iso", lambda: "2026-12-11T03:00:00Z")
    ref = q.enqueue(project="CLIENT", note="Prior work", client_id=CLIENT)["ref"]
    q.claim_by_ref(ref, "builder", session_uuid=SESSION)
    return q.update_status(ref, "closed", "builder", resolution={"summary": "done"})


def args_for(q, closed, *, ref=None, client=CLIENT):
    return ["reopen-client", ref or closed["ref"], TEXT, "--worker", WORKER,
            "--client-id", client, "--close-revision", q.client_close_revision(closed)]


def test_concurrent_cli_replays_deliver_once(wt_env, closed):
    q = wt_env.queue
    deliveries = wt_env.tmp / "deliveries"
    runner = """
import json
import sys
from watchtower import cli

def fake_delivery(item, text, prompt, engine, worker):
    with open(sys.argv[1], "a") as f:
        print(json.dumps([item["status"], item["claimed_by"], item["claimed_session_id"],
                          text, prompt, worker]), file=f)
    return 0

cli._deliver_to_blocked_session = fake_delivery
raise SystemExit(cli.main(sys.argv[2:]))
"""
    procs = []
    try:
        for _ in range(2):
            procs.append(subprocess.Popen(
                [sys.executable, "-c", runner, str(deliveries), *args_for(q, closed)],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True))
        results = [proc.communicate(timeout=15) for proc in procs]
        assert sorted(proc.returncode for proc in procs) == [0, 3], results
    finally:
        for proc in procs:
            if proc.poll() is None:
                proc.kill()
                proc.communicate()

    [(status, claimant, sid, text, prompt, actor)] = map(
        json.loads, deliveries.read_text().splitlines())
    assert (status, claimant, sid, text, actor) == ("in_progress", "builder", SESSION, TEXT, WORKER)
    assert TEXT in prompt
    item = q.get(closed["ref"])
    events = [event for event in item["history"] if event["event"] == "reopen"]
    assert len(events) == 1
    assert events[0]["text"] == TEXT and events[0]["by"]["kind"] == "human"


@pytest.mark.parametrize("change", ["same-second reclose", "wrong tenant", "wrong ref",
                                   "manual reopen", "owner block", "missing ref"])
def test_stale_close_is_a_silent_no_write(wt_env, closed, change, monkeypatch, capsys):
    q, cli = wt_env.queue, wt_env.cli
    ref = closed["ref"]
    argv = args_for(q, closed)
    if change == "same-second reclose":
        q.reopen(ref)
        q.claim_by_ref(ref, "builder", session_uuid=SESSION)
        fresh = q.update_status(ref, "closed", "builder", resolution=closed["resolution"])
        assert fresh["closed_at"] == closed["closed_at"]
        assert q.client_close_revision(fresh) != q.client_close_revision(closed)
    elif change == "wrong tenant":
        argv = args_for(q, closed, client="client-b")
    elif change == "wrong ref":
        ref = q.enqueue(project="CLIENT", note="Other ticket", client_id=CLIENT)["ref"]
        q.claim_by_ref(ref, "builder", session_uuid=SESSION)
        other = q.update_status(ref, "closed", "builder")
        assert other["closed_at"] == closed["closed_at"]
        argv = args_for(q, closed, ref=ref)
    elif change == "manual reopen":
        q.reopen_and_claim(ref, "builder", session_uuid=SESSION)
    elif change == "owner block":
        q.reopen(ref)
        q.claim_by_ref(ref, "builder", session_uuid=SESSION)
        q.block(ref, session_id="builder", question="Approve the change?", wait_on="owner")
    else:
        argv = args_for(q, closed, ref="CLIENT-99")
    before = q.get(ref)
    rev = q.revision()
    monkeypatch.setattr(cli, "_deliver_to_blocked_session", lambda *a: pytest.fail("delivered"))
    assert cli.main(argv) == 3
    assert q.revision() == rev and q.get(ref) == before
    assert capsys.readouterr() == ("", "")


def test_fresh_claim_gets_reply_when_closed_ticket_has_no_session(wt_env, monkeypatch, capsys):
    q, cli = wt_env.queue, wt_env.cli
    ref = q.enqueue(project="CLIENT", note="Prior work", client_id=CLIENT)["ref"]
    closed = q.update_status(ref, "closed", resolution={"summary": "done"})
    assert cli.main(["find", ref, "--json"]) == 0
    snapshot = json.loads(capsys.readouterr().out)
    assert snapshot["close_revision"] == q.client_close_revision(closed)
    argv = args_for(q, closed)
    monkeypatch.setattr(cli, "_deliver_to_blocked_session", lambda *a: pytest.fail("delivered"))
    assert cli.main(argv) == 0
    assert cli.main(argv) == 3
    assert "for a fresh claim" in capsys.readouterr().out
    claimed = q.claim_by_ref(ref, "next")
    assert claimed["text"] == f"Prior work\n\nClient follow-up after closure:\n{TEXT}"


def test_oversized_session_hands_the_reply_over_in_one_write(wt_env, closed, monkeypatch):
    """OPS-2298: a killed command must not leave the reply on an idle claim."""
    from watchtower import workers

    q, cli = wt_env.queue, wt_env.cli
    monkeypatch.setenv("WATCHTOWER_ANSWER_REQUEUE_BYTES", "1000")
    monkeypatch.setattr(workers, "_claude_transcript_bytes", lambda sid: 1000 if sid == SESSION else 0)
    # Everything after the reopen write is lost, as when the caller times out.
    monkeypatch.setattr(cli, "_deliver_to_blocked_session", lambda *a: pytest.fail("delivered"))
    assert cli.main(args_for(q, closed)) == 0
    item = q.get(closed["ref"])
    assert (item["status"], item["claimed_by"]) == ("open", None)
    assert TEXT in q.claim_by_ref(closed["ref"], "next")["text"]


def test_unreachable_session_releases_the_claim_with_the_reply(wt_env, closed, monkeypatch):
    from watchtower import liveness

    q, cli = wt_env.queue, wt_env.cli
    attempted = []

    def unreachable(target, prompt, **options):
        attempted.append((target, options["dedupe_key"]))
        return {"ok": False, "state": "failed", "error": "synthetic failure"}

    monkeypatch.setenv("WATCHTOWER_ANSWER_REQUEUE_BYTES", "0")
    monkeypatch.setattr(cli, "_answer_engine", lambda *a: "claude")
    monkeypatch.setattr(liveness, "deliver", unreachable)
    monkeypatch.setattr(liveness, "settle_failed", lambda *a: None)
    argv = args_for(q, closed)
    assert cli.main(argv) == 0
    assert cli.main(argv) == 3
    assert attempted == [(SESSION, f"resume:{closed['ref']}:{SESSION}:{argv[-1]}")]
    claimed = q.claim_by_ref(closed["ref"], "next")
    assert TEXT in claimed["text"]


def test_block_winning_after_reopen_prevents_resume(wt_env, closed, monkeypatch):
    q, cli = wt_env.queue, wt_env.cli
    reopen = q.reopen_client

    def reopen_then_block(*args, **kwargs):
        item = reopen(*args, **kwargs)
        q.block(item["ref"], session_id="builder", question="Approve the change?", wait_on="owner")
        return item

    monkeypatch.setattr(q, "reopen_client", reopen_then_block)
    monkeypatch.setattr(cli, "_deliver_to_blocked_session", lambda *a: pytest.fail("delivered"))
    assert cli.main(args_for(q, closed)) == 0
    final = q.get(closed["ref"])
    assert final["needs_input"]
    assert final["block_question"] == "Approve the change?"
    assert any(event["event"] == "reopen" and event["text"] == TEXT for event in final["history"])


def test_remote_and_unlocked_stores_refuse_conditional_reopen(wt_env, closed, monkeypatch, capsys):
    q, cli = wt_env.queue, wt_env.cli
    argv = args_for(q, closed)
    with pytest.raises(SystemExit) as exc:
        cli.main([*argv, "extra private text"])
    assert exc.value.code == 2
    assert "private text" not in capsys.readouterr().err

    wt_env.config.set_backend("CLIENT", "github")
    assert cli.main(argv) == 2
    wt_env.config.set_backend("CLIENT", "file")
    monkeypatch.setattr(q, "fcntl", None)
    assert cli.main(argv) == 2
    assert q.get(closed["ref"]) == closed
