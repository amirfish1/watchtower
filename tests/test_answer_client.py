"""The gateway submits against an observed local wait, using the ordinary answer route."""

import os
import subprocess
import sys

import pytest


CLIENT_ID = "client-a"
WORKER = "eve-client-reply"
PRIVATE_FRAGMENT = "Private synthetic client reply"
REPLY = f"--help\n{PRIVATE_FRAGMENT}"


@pytest.fixture
def blocked(wt_env):
    q = wt_env.queue
    ref = q.enqueue(project="CLIENT", note="Confirm timing", client_id=CLIENT_ID)["ref"]
    q.claim_by_ref(ref, "builder")
    return q.block(ref, session_id="builder", question="Does Tuesday work?",
                   origin="worker", kind="awaiting-client", wait_on="external", wait_actor="Client A")


def _args(blocked, *, text=REPLY, client_id=CLIENT_ID, revision=None, ref=None):
    if revision is None:
        revision = blocked["wait"]["revision"]
    return ["answer-client", ref or blocked["ref"], text, "--worker", WORKER,
            "--client-id", client_id, "--blocked-at", blocked["blocked_at"],
            "--wait-revision", revision]


def _change(q, ref, **fields):
    with q._FileLock(q._lock_path()):
        data = q._load_unlocked()
        item = next(item for item in data["items"] if item["ref"] == ref)
        item.update(fields)
        q._save_unlocked(data)


def test_concurrent_client_answers_are_recorded_once_and_routed(wt_env, blocked, capsys):
    from watchtower import answers

    ref = blocked["ref"]
    candidates = (REPLY, "Second private synthetic reply")
    procs = []
    try:
        for text in candidates:
            procs.append(subprocess.Popen(
                [sys.executable, "-m", "watchtower.cli", *_args(blocked, text=text)],
                env={**os.environ, "WT_WORKER_ID": WORKER},
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True))
        results = [proc.communicate(timeout=15) for proc in procs]
        codes = [proc.returncode for proc in procs]
        assert sorted(codes) == [0, 3], results
    finally:
        for proc in procs:
            if proc.poll() is None:
                proc.kill()
                proc.communicate()
    for out, err in results:
        assert PRIVATE_FRAGMENT not in out + err and candidates[1] not in out + err
    winning_text = candidates[codes.index(0)]
    saved = wt_env.queue.get(ref)
    assert not saved["needs_input"]
    entries = [event for event in saved["history"] if event["event"] == "answer"]
    assert len(entries) == 1 and entries[0]["text"] == winning_text
    assert entries[0]["by"]["kind"] == "human"
    assert saved["answer_dispatch"]["state"] == "pending"
    assert saved["answer_dispatch"]["worker"] == WORKER
    assert saved["pending_answer"]["answer"] == winning_text
    activity = (wt_env.tmp / "activity.log").read_text()
    assert PRIVATE_FRAGMENT not in activity and candidates[1] not in activity

    assert f"{ref}:dispatch" in answers.route_pending_answers()
    routed = wt_env.queue.get(ref)
    assert routed["status"] == "open"
    assert routed["answer_dispatch"]["state"] == "done"
    assert routed["pending_answer"]["state"] == "handed_off"
    assert winning_text not in capsys.readouterr().out
    assert f"{ref}:dispatch" not in answers.route_pending_answers()


@pytest.mark.parametrize("change", ["owner-reblock", "owner-wait", "actor", "client",
                                   "dependency", "closed", "release", "reopened", "missing"])
def test_stale_observations_leave_the_source_untouched(wt_env, blocked, change, capsys):
    q = wt_env.queue
    ref = blocked["ref"]
    args = _args(blocked)
    if change == "owner-reblock":
        # Keeping the legacy marker must not make a newer owner block eligible.
        q.block(ref, question="Approve this?", kind="awaiting-client", wait_on="owner")
    elif change == "owner-wait":
        q.set_wait(ref, "owner")
    elif change == "actor":
        latest = q.set_wait(ref, "external", actor="Client B")
        assert latest["blocked_at"] == blocked["blocked_at"]
        assert latest["wait"]["revision"] != blocked["wait"]["revision"]
    elif change == "client":
        args = _args(blocked, client_id="client-b")
    elif change == "dependency":
        _change(q, ref, wait={**blocked["wait"], "on": "dependency", "ref": "CLIENT-2"})
    elif change in ("closed", "release"):
        _change(q, ref, status="closed" if change == "closed" else "awaiting_release")
    elif change == "reopened":
        q.update_status(ref, "closed")
        q.update_status(ref, "open")
        q.block(ref, question="Does Tuesday work?", kind="awaiting-client",
                wait_on="external", wait_actor="Client A")
    else:
        args = _args(blocked, ref="CLIENT-99")

    before = q.get(ref)
    assert wt_env.cli.main(args) == 3
    assert q.get(ref) == before
    assert capsys.readouterr() == ("", "")


@pytest.mark.parametrize("current_wait", ["legacy", "untyped", "external", "owner"])
def test_empty_revision_only_accepts_legacy_client_blocks(wt_env, blocked, current_wait):
    q = wt_env.queue
    ref = blocked["ref"]
    if current_wait == "legacy":
        _change(q, ref, wait=None)
    elif current_wait == "untyped":
        _change(q, ref, wait=None, block_kind="input")
    elif current_wait == "owner":
        q.set_wait(ref, "owner")
    before = q.get(ref)
    code = wt_env.cli.main(_args(blocked, revision=""))
    if current_wait == "legacy":
        assert code == 0
        dispatch = q.get(ref)["answer_dispatch"]
        assert dispatch["state"] == "pending" and dispatch["text"] == REPLY
    else:
        assert code == 3
        assert q.get(ref) == before


def test_invalid_invocation_and_remote_queue_do_not_echo_reply(wt_env, blocked, capsys):
    args = _args(blocked)
    with pytest.raises(SystemExit) as exc:
        wt_env.cli.main([*args, "another private fragment"])
    assert exc.value.code == 2
    err = capsys.readouterr().err
    assert "invalid client answer arguments" in err
    assert PRIVATE_FRAGMENT not in err and "another private fragment" not in err

    before = wt_env.queue.get(blocked["ref"])
    wt_env.config.set_backend("CLIENT", "github")
    assert wt_env.cli.main(args) == 2
    assert PRIVATE_FRAGMENT not in capsys.readouterr().err
    wt_env.config.set_backend("CLIENT", "file")
    assert wt_env.queue.get(blocked["ref"]) == before
