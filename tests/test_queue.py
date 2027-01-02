from __future__ import annotations

import importlib
import json

import pytest


@pytest.fixture()
def wt(tmp_path, monkeypatch):
    monkeypatch.setenv("WATCHTOWER_STORE", str(tmp_path / "queue.json"))
    monkeypatch.setenv("WATCHTOWER_ACTIVITY_LOG", str(tmp_path / "activity.log"))
    monkeypatch.delenv("WATCHTOWER_MACHINE", raising=False)

    import watchtower.queue as q
    import watchtower.cli as cli

    importlib.reload(q)
    importlib.reload(cli)

    class Ns:
        pass

    ns = Ns()
    ns.store = tmp_path / "queue.json"
    ns.q = q
    ns.cli = cli
    return ns


def _events(timeline):
    return [event["event"] for event in timeline]


def test_notify_ticket_event_forwards_submitter_through_ccc(wt, monkeypatch):
    """MEMORY-5: a ticket's submitter that CCC has since forwarded (a manual
    `ccc rebind-report-to` or a spawned continuation) gets the notice at its
    successor, not at the stale sid recorded on the ticket."""
    import watchtower.messages as messages
    monkeypatch.setenv("WATCHTOWER_DELEGATE_URL", "off")
    monkeypatch.setattr(
        messages, "ccc_forward_target",
        lambda sid, timeout_s=1.5: "new-sid" if sid == "old-sid" else None,
    )
    sent = []
    monkeypatch.setattr(
        messages, "send",
        lambda target, text, **kw: sent.append(target) or {"ok": True},
    )
    item = {
        "project": "MEMORY", "ref": "MEMORY-1", "number": 1,
        "submitter": "old-sid", "submitter_subscribed": True,
    }
    wt.q._notify_ticket_event(item, "closed", detail="done")
    assert sent == ["new-sid"]


def test_notify_ticket_event_no_forward_uses_target_unchanged(wt, monkeypatch):
    import watchtower.messages as messages
    monkeypatch.setenv("WATCHTOWER_DELEGATE_URL", "off")
    monkeypatch.setattr(messages, "ccc_forward_target", lambda sid, timeout_s=1.5: None)
    sent = []
    monkeypatch.setattr(
        messages, "send",
        lambda target, text, **kw: sent.append(target) or {"ok": True},
    )
    item = {
        "project": "MEMORY", "ref": "MEMORY-1", "number": 1,
        "submitter": "still-here-sid", "submitter_subscribed": True,
    }
    wt.q._notify_ticket_event(item, "closed", detail="done")
    assert sent == ["still-here-sid"]


def test_mutations_append_canonical_history_and_stop_legacy_lists(wt):
    item = wt.q.enqueue(project="EVT", note="canonical log", source="test")
    assert _events(item["history"]) == ["filed"]
    assert item["history"][0]["by"] == {"kind": "system"}
    assert item["history"][0]["source"] == "test"
    assert item["history"][0]["project"] == "EVT"

    claimed = wt.q.claim_by_ref(item["ref"], "worker-a", session_uuid="11111111-2222-3333-4444-555555555555")
    assert claimed["history"][-1]["event"] == "claim"
    assert claimed["history"][-1]["by"] == {
        "kind": "worker",
        "worker": "worker-a",
        "session_id": "11111111-2222-3333-4444-555555555555",
        "machine": wt.q.machine_tag(),
    }

    blocked = wt.q.block(claimed["ref"], session_id="worker-a", question="ship it?", progress="ready except decision")
    assert "progress_notes" not in blocked
    assert _events(blocked["history"])[-2:] == ["progress", "block"]
    assert blocked["history"][-2]["text"] == "ready except decision"
    assert blocked["history"][-1]["question"] == "ship it?"

    answered = wt.q.answer(claimed["ref"], "yes", session_id="human-a")
    assert "answers" not in answered
    assert answered["history"][-1]["event"] == "answer"
    assert answered["history"][-1]["by"] == {"kind": "human", "worker": "human-a"}
    assert answered["history"][-1]["text"] == "yes"

    commented = wt.q.comment(claimed["ref"], "leaving a status note", by="human", session_id="human-a")
    assert commented["history"][-1]["event"] == "comment"
    assert commented["history"][-1]["text"] == "leaving a status note"

    edited = wt.q.update(claimed["ref"], priority="p1", value="H")
    assert edited["history"][-1]["event"] == "edit"
    assert edited["history"][-1]["fields"] == {"priority": "p1", "value": "H"}

    closed = wt.q.close(claimed["ref"], "worker-a", resolution={"summary": "done"})
    assert closed["history"][-1]["event"] == "close"
    # Auto-filled from the earlier claim's session_uuid (S8a: close records
    # who did the work so ccc shipped/brief can attribute it).
    assert closed["history"][-1]["resolution"] == {
        "summary": "done",
        "machine": wt.q.machine_tag(),
        "session_id": "11111111-2222-3333-4444-555555555555",
    }


def test_ticket_updates_appear_in_activity_log(wt):
    item = wt.q.enqueue(project="EVT", note="activity log", source="test")
    wt.q.claim_by_ref(item["ref"], "worker-a")
    wt.q.block(
        item["ref"],
        session_id="worker-a",
        question="Which option?",
        progress="Investigated both options.",
    )
    wt.q.comment(item["ref"], "Use option A.")
    wt.q.answer(item["ref"], "Approved.")

    log = (wt.store.parent / "activity.log").read_text()
    assert f"PROGRESS {item['ref']} — Investigated both options." in log
    assert f"BLOCK    {item['ref']} — Which option?" in log
    assert f"COMMENT  {item['ref']} — Use option A." in log
    assert f"ANSWER   {item['ref']} — Approved." in log


def test_cli_edit_text_replaces_file_backed_ticket_body(wt, capsys):
    item = wt.q.enqueue(
        project="EDIT",
        note="short summary",
        text="original body",
        source="test",
    )

    assert wt.cli.main(["edit", item["ref"], "--text", "replacement body"]) == 0
    capsys.readouterr()

    edited = wt.q.get(item["ref"])
    assert edited["text"] == "replacement body"
    assert edited["note"] == "short summary"
    assert edited["history"][-1]["event"] == "edit"
    assert edited["history"][-1]["fields"] == {"text": "replacement body"}


def test_cli_block_json_returns_the_blocked_ticket(wt, capsys):
    item = wt.q.enqueue(project="BLOCK", note="needs a decision", source="test")
    wt.q.claim_by_ref(item["ref"], "worker-a")

    question = "Approve the rollout?\nWhy it needs you: This changes the booking window for every studio."
    assert wt.cli.main([
        "block", item["ref"], "--worker", "worker-a",
        "--question", question, "--progress", "verified the options",
        "--json",
    ]) == 0

    blocked = json.loads(capsys.readouterr().out)
    assert blocked["ref"] == item["ref"]
    assert blocked["status"] == "awaiting_answer"  # WT-28: a worker block parks
    assert blocked["block_question"] == question


@pytest.mark.parametrize("author", ["human", "worker"])
def test_cli_comment_injects_guidance_into_claimed_worker(wt, monkeypatch, capsys, author):
    item = wt.q.enqueue(project="EVT", note="canonical log", source="test")
    sid = "11111111-2222-3333-4444-555555555555"
    claimed = wt.q.claim_by_ref(item["ref"], "worker-a", session_uuid=sid)
    calls = []

    import watchtower.messages as messages

    monkeypatch.setattr(
        messages,
        "send",
        lambda target, text, **kwargs: calls.append((target, text, kwargs))
        or {"ok": True, "transport": "fifo"},
    )

    assert wt.cli.main([
        "comment", claimed["ref"], "Use the safer parser.",
        "--by", author, "--worker", "reviewer",
    ]) == 0

    assert len(calls) == 1
    target, text, kwargs = calls[0]
    assert target == sid
    assert text == (
        f"[WATCHTOWER] A new comment was added to your claimed ticket "
        f"{claimed['ref']}:canonical-log:\n\nUse the safer parser."
    )
    # A comment must not cost the worker its in-flight turn: the steer verb
    # prefers the peer socket, which cannot truncate one (CCC-1000).
    assert kwargs["prefer_uds"] is True
    assert kwargs["mode"] == "steer"
    assert kwargs["force_queue"] is False
    assert "injected into claimed worker via fifo" in capsys.readouterr().out


@pytest.mark.parametrize("with_session", [True, False])
def test_cli_system_comment_is_recorded_without_waking_claimant(wt, monkeypatch, capsys, with_session):
    import watchtower.messages as messages

    monkeypatch.setattr(
        messages, "deliver_message",
        lambda *a, **kw: pytest.fail("system comments must never enter delivery"),
    )
    item = wt.q.enqueue(project="EVT", note="lineage", source="test")
    wt.q.claim_by_ref(
        item["ref"], "worker-a",
        session_uuid="11111111-2222-3333-4444-555555555555" if with_session else None,
    )
    text = "Child session helper spawned by builder"
    assert wt.cli.main([
        "comment", item["ref"], text, "--by", "system", "--worker", "ccc",
    ]) == 0
    assert "system comment; not injected" in capsys.readouterr().out
    event = wt.q.get(item["ref"])["history"][-1]
    assert event["event"] == "comment"
    assert event["text"] == text
    assert event["by"]["kind"] == "system"


def test_cli_comment_by_claimant_is_not_echoed_back(wt, monkeypatch, capsys):
    """A session's own comment must not be steered back into that session
    (WATCHTOWER-21). Matches on either the worker id or the harness session id."""
    import watchtower.messages as messages

    monkeypatch.setattr(
        messages,
        "send",
        lambda *a, **kw: pytest.fail("author must not be injected with own comment"),
    )
    monkeypatch.delenv("CLAUDE_CODE_SESSION_ID", raising=False)
    monkeypatch.delenv("CODEX_THREAD_ID", raising=False)

    by_worker = wt.q.enqueue(project="EVT", note="worker id match", source="test")
    wt.q.claim_by_ref(by_worker["ref"], "worker-a")
    assert wt.cli.main(
        ["comment", by_worker["ref"], "ready for gate", "--worker", "worker-a"]
    ) == 0
    assert "not injected back at you" in capsys.readouterr().out

    sid = "11111111-2222-3333-4444-555555555555"
    by_session = wt.q.enqueue(project="EVT", note="session id match", source="test")
    wt.q.claim_by_ref(by_session["ref"], "worker-b", session_uuid=sid)
    monkeypatch.setenv("CLAUDE_CODE_SESSION_ID", sid)
    assert wt.cli.main(["comment", by_session["ref"], "ready for gate"]) == 0
    assert "not injected back at you" in capsys.readouterr().out

    # The comment is still durably recorded — only the echo is suppressed.
    events = [e for e in wt.q.get(by_session["ref"])["history"]
              if e.get("event") == "comment"]
    assert [e["text"] for e in events] == ["ready for gate"]


def test_cli_comment_from_another_session_still_injects(wt, monkeypatch, capsys):
    """The guard is author-scoped: a coordinator commenting on someone else's
    claimed ticket must still reach the worker."""
    item = wt.q.enqueue(project="EVT", note="canonical log", source="test")
    sid = "11111111-2222-3333-4444-555555555555"
    claimed = wt.q.claim_by_ref(item["ref"], "worker-a", session_uuid=sid)
    calls = []

    import watchtower.messages as messages

    monkeypatch.setattr(
        messages,
        "send",
        lambda target, text, **kwargs: calls.append(target)
        or {"ok": True, "transport": "fifo"},
    )
    monkeypatch.setenv("CLAUDE_CODE_SESSION_ID",
                       "99999999-8888-7777-6666-555555555555")

    assert wt.cli.main(
        ["comment", claimed["ref"], "Use the safer parser.", "--worker", "coordinator"]
    ) == 0
    assert calls == [sid]
    assert "injected into claimed worker via fifo" in capsys.readouterr().out


def test_cli_comment_on_unclaimed_ticket_does_not_send(wt, monkeypatch, capsys):
    item = wt.q.enqueue(project="EVT", note="canonical log", source="test")

    import watchtower.messages as messages

    monkeypatch.setattr(
        messages,
        "send",
        lambda *args, **kwargs: pytest.fail("unclaimed comment must not send"),
    )

    assert wt.cli.main(["comment", item["ref"], "For later."]) == 0
    assert capsys.readouterr().out.strip() == f"COMMENTED: {item['ref']}:canonical-log"


def test_close_ownership_guard_blocks_reap_duplicate(wt):
    """A worker reaped mid-ticket, whose claim was re-drained + closed by a
    fresh worker, must NOT be able to silently re-close and clobber the real
    resolution (CCC-502 double-close)."""
    item = wt.q.enqueue(project="OWN", note="dropdown bug", source="test")
    wt.q.claim_by_ref(item["ref"], "worker-a")
    # worker-a is reaped; the reconciler reopens and worker-b re-drains + closes.
    wt.q.update_status(item["ref"], "open", reason="worker gone")
    wt.q.claim_by_ref(item["ref"], "worker-b")
    real = wt.q.close(item["ref"], "worker-b", resolution={"summary": "real fix"})
    assert real["resolution"] == {"summary": "real fix", "machine": wt.q.machine_tag()}

    # worker-a resumes from stale context and tries to close it too -> rejected.
    with pytest.raises(ValueError, match="already closed"):
        wt.q.close(item["ref"], "worker-a", resolution={"summary": "duplicate fix"})
    # The real resolution is untouched.
    assert wt.q.get(item["ref"])["resolution"] == {"summary": "real fix", "machine": wt.q.machine_tag()}
    # A close event was NOT appended for the rejected attempt.
    assert _events(wt.q.get(item["ref"])["history"]).count("close") == 1


def test_close_guard_rejects_crosscloser_but_allows_force_and_unclaimed(wt):
    """Only the claimant may close an in-progress ticket without --force."""
    # A different worker must not close a still-open claim.
    x = wt.q.enqueue(project="OWN", note="crossclose", source="test")
    wt.q.claim_by_ref(x["ref"], "worker-a")
    with pytest.raises(ValueError, match="claimed by worker-a"):
        wt.q.close(x["ref"], "worker-b", resolution="closed by b")
    assert wt.q.get(x["ref"])["status"] == "in_progress"

    # Own in_progress ticket closes normally.
    # (WT-28: one active claim per worker, so the own-ticket case uses worker-c.)
    a = wt.q.enqueue(project="OWN", note="mine", source="test")
    wt.q.claim_by_ref(a["ref"], "worker-c")
    assert wt.q.close(a["ref"], "worker-c", resolution="ok")["status"] == "closed"

    # force lets a human re-close an already-closed ticket.
    forced = wt.q.close(a["ref"], "human-x", resolution="override", force=True)
    assert forced["status"] == "closed"

    # dedup-close by ref (no session_id -> expect_owner empty) is unguarded.
    b = wt.q.enqueue(project="OWN", note="dupe", source="test")
    assert wt.q.close(b["ref"], resolution="duplicate of OWN-1")["status"] == "closed"


def test_cli_close_records_session_engine_and_transcript(wt, monkeypatch, tmp_path, capsys):
    """S8a: `wt close` records machine/session_id/engine/transcript_path in
    the resolution so `ccc shipped`/`ccc brief` can attribute a closed
    ticket to a session even when the transcript is on a different node."""
    monkeypatch.delenv("CODEX_THREAD_ID", raising=False)
    monkeypatch.setenv(
        "WATCHTOWER_CLAUDE_PROJECTS_DIR", str(tmp_path / "claude-projects")
    )
    sid = "11111111-2222-3333-4444-555555555555"
    monkeypatch.setenv("CLAUDE_CODE_SESSION_ID", sid)
    transcript_dir = tmp_path / "claude-projects" / "some-project"
    transcript_dir.mkdir(parents=True)
    transcript_path = transcript_dir / f"{sid}.jsonl"
    transcript_path.write_text('{"type":"user"}\n')

    item = wt.q.enqueue(project="EVT", note="attribute this close", source="test")
    assert wt.cli.main(
        ["close", item["ref"], "--summary", "fixed it", "--no-code", "--worker", "worker-a"]
    ) == 0
    capsys.readouterr()

    res = wt.q.get(item["ref"])["resolution"]
    assert res["session_id"] == sid
    assert res["engine"] == "claude"
    assert res["transcript_path"] == str(transcript_path)
    assert res["machine"] == wt.q.machine_tag()


def test_cli_close_without_session_env_omits_engine_and_transcript(wt, monkeypatch, capsys):
    """No session id (a human closing from a plain shell, or a Grok worker
    whose own WT_GROK_SESSION_ID is cleared) must not fabricate attribution."""
    monkeypatch.delenv("CLAUDE_CODE_SESSION_ID", raising=False)
    monkeypatch.delenv("CODEX_THREAD_ID", raising=False)
    monkeypatch.delenv("WT_GROK_SESSION_ID", raising=False)

    item = wt.q.enqueue(project="EVT", note="no session env", source="test")
    assert wt.cli.main(
        ["close", item["ref"], "--summary", "fixed it", "--no-code", "--worker", "worker-a"]
    ) == 0
    capsys.readouterr()

    res = wt.q.get(item["ref"])["resolution"]
    assert "engine" not in res
    assert "transcript_path" not in res
    assert "session_id" not in res
    assert res["machine"] == wt.q.machine_tag()


def test_cli_ready_reopens_a_closed_file_backed_ticket(wt, capsys):
    """`wt ready` must make a previously closed local ticket claimable again."""
    item = wt.q.enqueue(project="LOCAL", note="retry this", source="test")
    wt.q.close(item["ref"], "worker-a", resolution={"summary": "first attempt"})

    assert wt.cli.main(["ready", item["ref"], "--no-dispatch"]) == 0
    reopened = wt.q.get(item["ref"])

    assert reopened["status"] == "open"
    assert reopened["claimed_by"] is None
    assert reopened["closed_at"] is None
    # Reopened AND marked run_requested: `wt ready` is the ▶ path, so it leaves
    # the same request behind on a file-backed ticket as on a GitHub one.
    assert [h["event"] for h in reopened["history"]][-2:] == ["reopen", "run_requested"]
    assert reopened["run_requested"] is True
    assert "RUNNABLE: LOCAL-1" in capsys.readouterr().out


def test_reopen_returns_closed_ticket_to_open_pool(wt):
    item = wt.q.enqueue(project="REOP", note="not actually done", source="test")
    wt.q.close(item["ref"], "worker-a", resolution={"summary": "premature"})

    reopened = wt.q.reopen(item["ref"], reason="regressed in staging")

    assert reopened["status"] == "open"
    assert reopened["claimed_by"] is None
    assert reopened["closed_at"] is None
    assert "resolution" not in reopened
    assert "closed_by" not in reopened
    assert reopened["history"][-1]["event"] == "reopen"
    assert reopened["history"][-1]["reason"] == "regressed in staging"
    assert reopened["history"][-1]["by"]["kind"] == "human"
    # The old claim handle survives so `wt discuss` can still resume context.
    assert reopened["claimed_session_id"] == item["claimed_session_id"]


def test_reopen_refuses_already_open_and_missing(wt):
    item = wt.q.enqueue(project="REOP", note="fine as-is", source="test")
    with pytest.raises(ValueError, match="already open"):
        wt.q.reopen(item["ref"])
    assert wt.q.reopen("REOP-999") is None


def test_reopen_refuses_blocked_ticket_unless_force(wt):
    item = wt.q.enqueue(project="REOP", note="blocked one", source="test")
    claimed = wt.q.claim_by_ref(item["ref"], "worker-a")
    wt.q.block(claimed["ref"], session_id="worker-a", question="which way?")

    with pytest.raises(ValueError, match="wt answer"):
        wt.q.reopen(item["ref"])

    assert wt.q.get(item["ref"]).get("wait")
    forced = wt.q.reopen(item["ref"], reason="block went stale", force=True)
    assert forced["status"] == "open"
    assert forced["needs_input"] is False
    assert not forced.get("wait")


def test_cli_reopen_closed_ticket(wt, capsys):
    item = wt.q.enqueue(project="REOP", note="retry me", source="test")
    wt.q.close(item["ref"], "worker-a", resolution={"summary": "wrong fix"})

    assert wt.cli.main(["reopen", item["ref"], "--reason", "still broken"]) == 0
    out = capsys.readouterr().out
    assert "REOPENED: REOP-1" in out
    assert "still broken" in out
    assert wt.q.get(item["ref"])["status"] == "open"


def test_file_backed_run_request_is_set_cleared_and_counted(wt):
    """Backend parity: ▶ on a file-backed ticket leaves the same
    ``run_requested`` state a GitHub-backed one does, and can be withdrawn."""
    item = wt.q.enqueue(project="LOCAL", note="press play", source="test")
    assert item["run_requested"] is False
    assert wt.q.count_manual_eligible(project="LOCAL") == 0

    requested = wt.q.mark_runnable(item["ref"])
    assert requested["run_requested"] is True
    assert requested["history"][-1]["event"] == "run_requested"
    assert wt.q.count_manual_eligible(project="LOCAL") == 1

    cleared = wt.q.clear_run_request(item["ref"])
    assert cleared["run_requested"] is False
    assert cleared["history"][-1]["event"] == "run_request_cleared"
    assert wt.q.count_manual_eligible(project="LOCAL") == 0
    # Withdrawing a request touches nothing else about the ticket.
    assert cleared["status"] == "open"


def test_run_request_on_an_unclaimable_ticket_is_not_counted(wt):
    """A ▶ on a ticket claim_next would never hand out (needs-spec) must not
    make the reconciler think there is a run to staff."""
    item = wt.q.enqueue(project="LOCAL", note="half an idea", readiness="needs-spec")
    wt.q.mark_runnable(item["ref"])
    assert wt.q.count_manual_eligible(project="LOCAL") == 0


def test_timeline_normalizes_old_answers_progress_sentinels_and_snapshot(wt):
    item = {
        "ref": "OLD-1",
        "project": "OLD",
        "source": "legacy",
        "created_at": "2026-07-04T00:00:00Z",
        "claimed_at": "2026-07-04T00:01:00Z",
        "claimed_by": "worker-a",
        "claimed_session_id": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
        "blocked_at": "2026-07-04T00:04:00Z",
        "block_question": "newest question",
        "closed_at": "2026-07-04T00:06:00Z",
        "closed_by": "worker-a",
        "resolution": {"summary": "fixed"},
        "history": [
            {"event": "claim", "at": "2026-07-04T00:01:00Z", "worker": "worker-a", "session_id": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"},
            {"event": "block", "at": "2026-07-04T00:02:00Z", "worker": "worker-a", "question": "old question"},
        ],
        "progress_notes": [
            {"at": "2026-07-04T00:01:30Z", "text": "analysis so far"},
            {"at": "2026-07-04T00:02:30Z", "text": "human note", "by": "human-comment"},
            {"at": "2026-07-04T00:03:30Z", "text": "reopened by person", "by": "human-reopen"},
        ],
        "answers": [
            {"at": "2026-07-04T00:03:00Z", "text": "try option A", "by": "amir"},
        ],
    }

    timeline = wt.q.timeline(item)

    assert _events(timeline) == [
        "filed",
        "claim",
        "progress",
        "block",
        "comment",
        "answer",
        "reopen",
        "close",
    ]
    assert timeline[1]["by"] == {
        "kind": "worker",
        "worker": "worker-a",
        "session_id": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
    }
    assert timeline[4]["event"] == "comment"
    assert timeline[4]["text"] == "human note"
    assert timeline[6]["event"] == "reopen"
    assert timeline[6]["reason"] == "reopened by person"
    assert timeline[7]["resolution"] == {"summary": "fixed"}


def test_timeline_synthesizes_snapshot_only_ticket(wt):
    item = {
        "ref": "SNAP-1",
        "project": "SNAP",
        "source": "wt",
        "created_at": "2026-07-04T00:00:00Z",
        "claimed_at": "2026-07-04T00:01:00Z",
        "claimed_by": "worker-a",
        "blocked_at": "2026-07-04T00:02:00Z",
        "block_question": "what now?",
        "closed_at": "2026-07-04T00:03:00Z",
        "closed_by": "worker-a",
        "resolution": "done",
    }

    timeline = wt.q.timeline(item)

    assert _events(timeline) == ["filed", "claim", "block", "close"]
    assert timeline[0]["at"] == "2026-07-04T00:00:00Z"
    assert timeline[2]["question"] == "what now?"
    assert timeline[3]["resolution"] == {"summary": "done"}


def test_timeline_preserves_multi_round_block_answer(wt):
    item = wt.q.enqueue(project="ROUND", note="two rounds")
    claimed = wt.q.claim_by_ref(
        item["ref"], "worker-a",
        session_uuid="11111111-2222-3333-4444-555555555555",
    )
    wt.q.block(claimed["ref"], session_id="worker-a", question="first?")
    wt.q.answer(claimed["ref"], "first answer", session_id="human-a")
    wt.q.block(claimed["ref"], session_id="worker-a", question="second?")
    wt.q.answer(claimed["ref"], "second answer", session_id="human-a")

    timeline = wt.q.timeline(wt.q.get(claimed["ref"]))

    assert _events(timeline) == ["filed", "claim", "block", "answer", "block", "answer"]
    assert [e.get("question") for e in timeline if e["event"] == "block"] == ["first?", "second?"]
    assert [e.get("text") for e in timeline if e["event"] == "answer"] == ["first answer", "second answer"]


def test_find_json_includes_timeline(wt, capsys):
    item = wt.q.enqueue(project="FINDTL", note="show activity")
    wt.q.comment(item["ref"], "visible in find", by="human", session_id="human-a")

    rc = wt.cli.main(["find", item["ref"], "--json"])

    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["ref"] == item["ref"]
    assert _events(out["timeline"]) == ["filed", "comment"]


def test_timeline_same_timestamp_precedence(wt):
    """filed (synthesized) must sort before claim (real history) at same timestamp.

    The WT-95/WT-96 bug: wt take files+claims within one second, so
    created_at == claimed_at. Old/current tickets that store only 'claim' in
    history (not 'filed') synthesize 'filed' from created_at. Without the
    precedence tier the stable sort leaves claim first.
    """
    ts = "2026-07-04T12:00:00Z"
    item = {
        "created_at": ts,
        "claimed_at": ts,
        "claimed_by": "w-test",
        "claimed_session_id": None,
        # history has only claim — filed is absent and will be synthesized
        "history": [
            {"event": "claim", "at": ts, "by": {"kind": "worker", "worker": "w-test"}},
        ],
    }
    tl = wt.q.timeline(item)
    assert _events(tl) == ["filed", "claim"]


def test_machine_tag_env_override_and_derivation(wt, monkeypatch):
    """WATCHTOWER_MACHINE wins; otherwise the tag is derived from the
    hostname's first label, lowercase alnum, first 3 chars."""
    monkeypatch.setenv("WATCHTOWER_MACHINE", "Hermes-VM")
    wt.q._MACHINE_TAG_CACHE = None
    assert wt.q.machine_tag() == "her"

    monkeypatch.delenv("WATCHTOWER_MACHINE")
    wt.q._MACHINE_TAG_CACHE = None
    monkeypatch.setattr("socket.gethostname", lambda: "Bobs-Mac-mini.local")
    assert wt.q.machine_tag() == "bob"


def test_worker_events_carry_machine_tag(wt, monkeypatch):
    """claim/progress/block/close events record by.machine so a shared queue's
    timeline can show which host the worker ran on (the human/system events
    around them don't claim a machine)."""
    monkeypatch.setenv("WATCHTOWER_MACHINE", "tst")
    wt.q._MACHINE_TAG_CACHE = None

    item = wt.q.enqueue(project="MAC", note="machine tag")
    assert item["history"][0]["by"] == {"kind": "system"}

    claimed = wt.q.claim_by_ref(item["ref"], "worker-a")
    assert claimed["claimed_machine"] == "tst"
    claim_by = claimed["history"][-1]["by"]
    assert claim_by["worker"] == "worker-a" and claim_by["machine"] == "tst"

    blocked = wt.q.block(item["ref"], session_id="worker-a",
                         question="ok?", progress="halfway")
    assert blocked["history"][-2]["by"]["machine"] == "tst"
    assert blocked["history"][-1]["by"]["machine"] == "tst"

    closed = wt.q.close(item["ref"], "worker-a",
                        resolution={"summary": "done"}, force=True)
    assert closed["closed_machine"] == "tst"
    assert closed["history"][-1]["by"]["machine"] == "tst"

    # Human events (answer/comment) carry no machine tag.
    assert all(
        "machine" not in (e.get("by") or {})
        for e in closed["history"]
        if (e.get("by") or {}).get("kind") in ("human", "system")
    )


def test_machine_tag_survives_timeline_and_reopen_clears(wt, monkeypatch):
    monkeypatch.setenv("WATCHTOWER_MACHINE", "tst")
    wt.q._MACHINE_TAG_CACHE = None

    item = wt.q.enqueue(project="MAC2", note="reopen clears machine")
    claimed = wt.q.claim_by_ref(item["ref"], "worker-a")
    timeline = wt.q.timeline(wt.q.get(item["ref"]))
    assert timeline[-1]["by"]["machine"] == "tst"

    reopened = wt.q.reopen(item["ref"], reason="retry", force=True)
    assert reopened.get("claimed_machine") is None
    assert reopened.get("closed_machine") is None


def test_with_machine_prefix_display(wt):
    assert wt.q.with_machine("bym-zxcv", "her") == "her-bym-zxcv"
    assert wt.q.with_machine("her-bym-zxcv", "her") == "her-bym-zxcv"
    assert wt.q.with_machine("bym-zxcv", "") == "bym-zxcv"
    assert wt.q.with_machine("", "her") == ""
    assert wt.q.with_machine(None, None) == ""


def test_normalize_items_keeps_refs_stable_across_moves():
    from watchtower.queue import _normalize_items

    items = [
        {"number": 1, "project": "A", "seq": 1, "ref": "A-1"},
        {"number": 2, "project": "A", "seq": 2, "ref": "A-2"},
        {"number": 3, "project": "B", "seq": 1, "ref": "B-1"},
    ]
    items[0]["project"] = "B"  # move A-1 into B
    _normalize_items(items)
    assert [i["ref"] for i in items] == ["B-2", "A-2", "B-1"]


def _file(q, title, **kw):
    return q.enqueue(project="DEP", title=title, note=title, **kw)


def test_claim_skips_blocked_until_blocker_closes_completed(wt):
    q = wt.q
    a = _file(q, "first")
    b = _file(q, "second", blocked_by=[a["ref"]])
    assert b["blocked_by"] == [a["ref"]]
    assert q.count_claimable("DEP") == 1
    assert q.claim_next("w1", project="DEP")["ref"] == a["ref"]
    assert q.claim_next("w2", project="DEP") is None  # b still waiting
    q.close(a["ref"], session_id="w1", resolution="done")
    assert q.count_claimable("DEP") == 1
    assert q.claim_next("w2", project="DEP")["ref"] == b["ref"]


def test_unresolved_blocker_escalates_and_answer_unblocks(wt):
    q = wt.q
    a = _file(q, "first")
    b = _file(q, "second", blocked_by=[a["ref"]])
    q.claim_next("w1", project="DEP")
    q.close(a["ref"], session_id="w1",
            resolution={"summary": "partial", "unresolved": ["thing not fixed"]})
    got = q.get(b["ref"])
    assert got["needs_input"] is True and a["ref"] in got["block_question"]
    assert q.claim_next("w2", project="DEP") is None
    q.answer(b["ref"], "go ahead")
    assert q.count_claimable("DEP") == 1
    assert q.claim_next("w2", project="DEP")["ref"] == b["ref"]


def test_nacked_blocker_escalates(wt):
    q = wt.q
    a = _file(q, "first")
    b = _file(q, "second", blocked_by=[a["ref"]])
    q.claim_next("w1", project="DEP")
    q.update_status(a["ref"], "in_progress", "w1")
    with q._FileLock(q._lock_path()):
        data = q._load_unlocked()
        for it in data["items"]:
            if it["ref"] == a["ref"]:
                it["product_nack"] = {"by": "h", "comment": "no"}
        q._save_unlocked(data)
    q.close(a["ref"], session_id="w1", resolution="declined")
    assert q.get(b["ref"])["needs_input"] is True


def test_ls_json_emits_waiting_on_from_blocker_rule(wt, capsys):
    import json
    q = wt.q
    a = _file(q, "first")
    b = _file(q, "second", blocked_by=[a["ref"]])

    def rows():
        assert wt.cli.main(["ls", "-q", "DEP", "--status", "all", "--json"]) == 0
        return {r["ref"]: r for r in json.loads(capsys.readouterr().out)}

    got = rows()
    assert got[a["ref"]]["waiting_on"] == []
    assert got[b["ref"]]["waiting_on"] == [a["ref"]]
    q.claim_next("w1", project="DEP")
    q.close(a["ref"], session_id="w1",
            resolution={"summary": "partial", "unresolved": ["x"]})
    assert rows()[b["ref"]]["waiting_on"] == [a["ref"]]  # stuck != completed
    q.answer(b["ref"], "go ahead")
    assert rows()[b["ref"]]["waiting_on"] == []


def test_blocked_by_rejects_unknown_self_and_cycles(wt):
    q = wt.q
    a = _file(q, "first")
    b = _file(q, "second", blocked_by=[a["ref"]])
    with pytest.raises(ValueError):
        _file(q, "bad", blocked_by=["DEP-999"])
    with pytest.raises(ValueError):
        q.update(a["ref"], blocked_by=[a["ref"]])
    with pytest.raises(ValueError):
        q.update(a["ref"], blocked_by=[b["ref"]])  # a -> b -> a
    assert q.update(b["ref"], blocked_by=[])["blocked_by"] == []


def test_status_counts_blocked_separately_and_ls_shows_waiting(wt, capsys):
    import watchtower.health as health
    q = wt.q
    a = _file(q, "first")
    b = _file(q, "second", blocked_by=[a["ref"]])
    rows = health.all_status(project="DEP", items=q.list_items(project="DEP"))
    row = next(r for r in rows if r["queue"] == "DEP")
    assert row["depth"] == 2 and row["claimable_depth"] == 1 and row["blocked"] == 1
    note = wt.cli._waiting_note(q.get(b["ref"]), q._refs_index(q.list_items()))
    assert note == f"waiting on {a['ref']}:first"


def test_scoped_status_honours_an_open_blocker_in_another_queue(wt):
    """`wt status -q DEP` reads only DEP, so a blocker in another queue was
    missing from by_ref and ignored: false 'stuck (claimable)' (WT-21)."""
    import watchtower.health as health
    q = wt.q
    blocker = q.enqueue(project="OTHER", title="dep", note="dep")
    _file(q, "waits", blocked_by=[blocker["ref"]])
    for items in (None, q.list_items(project="DEP")):
        row = next(r for r in health.all_status(project="DEP", items=items)
                   if r["queue"] == "DEP")
        assert row["claimable_depth"] == 0 and row["blocked"] == 1
    q.claim_by_ref(blocker["ref"], "w1")
    q.close(blocker["ref"], session_id="w1", resolution="done")
    row = next(r for r in health.all_status(project="DEP") if r["queue"] == "DEP")
    assert row["claimable_depth"] == 1 and row["blocked"] == 0


def test_acked_unresolved_blocker_does_not_reblock_dependent(wt):
    """CCC-375: an owner-acknowledged unresolved item no longer holds dependents."""
    q = wt.q
    a = _file(q, "first")
    q.claim_next("w1", project="DEP")
    q.close(a["ref"], session_id="w1",
            resolution={"summary": "partial", "unresolved": ["known gap"]})
    q.ack_resolution(a["ref"], targets=[("unresolved", 0)], by="amir")
    b = _file(q, "second", blocked_by=[a["ref"]])
    got = q.get(b["ref"])
    assert not got.get("needs_input")
    assert q.claim_next("w2", project="DEP")["ref"] == b["ref"]


def test_store_stats_attribute_mutable_loads_and_saves_to_callers(wt):
    """WT-113: daemon HTTP stalls behind whole-store copies; the counters name who pays."""
    q = wt.q
    q.enqueue(project="STATS", title="first", note="first")

    def mutate_once():
        with q._FileLock(q._lock_path()):
            data = q._load_unlocked()
            q._save_unlocked(data)

    before = q.store_stats()["ops"].get("save", {}).get("count", 0)
    mutate_once()
    q._load_unlocked(readonly=True)
    stats = q.store_stats()
    assert stats["ops"]["save"]["count"] == before + 1
    callers = {row["op_caller"] for row in stats["top_callers"]}
    assert "save test_queue.mutate_once" in callers
    assert "mutable_load test_queue.mutate_once" in callers

    def scan():
        return q.list_items()

    scan()
    callers = {row["op_caller"] for row in q.store_stats()["top_callers"]}
    assert "mutable_load queue.list_items<-test_queue.scan" in callers


def test_idle_sweeps_take_no_private_store_copy(wt):
    """WT-113: 97% of the daemon's whole-store copies were sweeps with nothing to do."""
    q = wt.q
    ref = q.enqueue(project="SWEEP", title="idle", note="idle")["ref"]
    q.enqueue(project="SWEEP", title="follower", note="follower")
    from watchtower import takeover

    def copies():
        return q.store_stats()["ops"].get("mutable_load", {}).get("count", 0)

    before = copies()
    assert q.migrate_legacy_blocks() == []
    assert q.release_stalled_sent_back() == []
    assert q.sent_back_claims() == []
    assert q.sync_duplicates() == []
    assert q.group_sweep() == []
    assert q.mark_park_retention_expired(ref) is False
    assert takeover.reconcile() == []
    assert copies() == before


def test_sync_duplicates_prescan_still_repairs_a_stale_follower(wt):
    q = wt.q
    original = q.enqueue(project="DUPS", title="original", note="original")["ref"]
    follower = q.enqueue(project="DUPS", title="follower", note="follower")["ref"]
    stale = dict(q.get(follower), duplicate_of=original)
    with q._FileLock(q._lock_path()):
        q.migrate_store()
        conn = q._connect(q._db_path())  # a legacy link written without the save-time sync
        with conn:
            conn.execute(q._ITEM_UPSERT, q._item_row(stale))
            conn.execute("UPDATE meta SET value = value + 1 WHERE key = 'revision'")
        conn.close()
    assert q.get(follower)["duplicate_of"] == original and not q.get(follower).get("duplicate_result")
    assert q.sync_duplicates() == [follower]
    assert q.get(follower)["duplicate_result"]["ref"] == original
    assert q.sync_duplicates() == []


def test_eve_close_needs_final_provider_receipt_even_on_force(wt, tmp_path):
    import sqlite3
    import time

    q = wt.q
    item = q.enqueue(project="TEST", note="customer", source="test", client_id="sample")
    ref = item["ref"]
    q._db_path().with_suffix(".eve-delivery.json").write_text(json.dumps(
        dict(data=str(tmp_path), clients=["sample"])))
    request = dict(tenantId="sample", ticketRef=ref, chatId="group", transport="whatsapp")
    (tmp_path / "requests.jsonl").write_text(json.dumps(request))
    (tmp_path / "whatsapp-links.json").write_text('{"group":"sample"}')
    outbox = tmp_path / "whatsapp-outbox.jsonl"
    outbox.write_text("")
    db = sqlite3.connect(tmp_path / "worker-updates.sqlite")
    db.execute("CREATE TABLE worker_updates(result TEXT)")
    proof = dict(ok=True, live=True, chatId="group", messageIds=["provider-id"],
                 confirmedAt=int(time.time()*1000)+100,
                 finalDelivery=dict(tenantId="sample", ref=ref, transport="whatsapp"))
    for patch in (dict(finalDelivery=None), dict(chatId="other"), dict(live=False),
                  dict(messageIds=[]), dict(confirmedAt=1), dict(ok=False),
                  dict(finalDelivery=dict(proof["finalDelivery"], ref="TEST-2"))):
        with db:
            db.execute("INSERT INTO worker_updates VALUES (?)", (json.dumps(dict(proof, **patch)),))
        with pytest.raises(ValueError, match="final customer delivery"):
            q.close(ref, force=True)
        assert q.get(ref)["status"] == "open"
    with db:
        db.execute("INSERT INTO worker_updates VALUES (?)", (json.dumps(proof),))
    db.close()
    outbox.write_text(json.dumps(dict(request, handoff="s", live=True, at="2099-01-01T00:00:00Z")))
    with pytest.raises(ValueError, match="final customer delivery"):
        q.close(ref)
    outbox.write_text("")
    assert q.close(ref)["status"] == "closed"


def test_eve_gate_covers_eve_tenants_not_every_client_id(wt, tmp_path):
    q = wt.q
    internal = q.enqueue(project="TEST", note="release warning", source="test",
                         client_id="release-gate-stale worktrees/branches-repo-abc")["ref"]
    unlisted = q.enqueue(project="TEST", note="customer", source="test", client_id="linked")["ref"]
    q._db_path().with_suffix(".eve-delivery.json").write_text(json.dumps(
        dict(data=str(tmp_path), clients=["sample"])))
    (tmp_path / "requests.jsonl").write_text("")
    (tmp_path / "whatsapp-links.json").write_text('{"group":"linked"}')
    assert q.close(internal)["status"] == "closed"
    with pytest.raises(ValueError, match="final customer delivery"):
        q.close(unlisted, force=True)


def _eve_fixture(q, tmp_path, *, title, history, seen_at=None):
    import sqlite3
    import time

    item = q.enqueue(project="TEST", note="customer", source="test", client_id="sample")
    ref = item["ref"]
    q._db_path().with_suffix(".eve-delivery.json").write_text(json.dumps(
        dict(data=str(tmp_path), clients=["sample"])))
    created = item["created_at"]
    request = dict(tenantId="sample", ticketRef=ref, chatId="group", transport="whatsapp",
                   title=title, createdAt=created)
    (tmp_path / "requests.jsonl").write_text(json.dumps(request))
    (tmp_path / "whatsapp-links.json").write_text('{"group":"sample"}')
    (tmp_path / "whatsapp-outbox.jsonl").write_text("")
    db = sqlite3.connect(tmp_path / "worker-updates.sqlite")
    db.execute("CREATE TABLE IF NOT EXISTS worker_updates(result TEXT)")
    db.commit()
    db.close()
    if seen_at is not None:
        seen = sqlite3.connect(tmp_path / "whatsapp-seen.json.sqlite")
        seen.execute("CREATE TABLE events(chat TEXT, phase TEXT, received INTEGER)")
        seen.execute("INSERT INTO events VALUES ('group', 'done', ?)", (seen_at,))
        seen.commit()
        seen.close()
    stored = q.get(ref)
    stored["history"] = list(stored.get("history") or []) + history
    with q._FileLock(q._lock_path()):
        q.migrate_store()
        conn = q._connect(q._db_path())
        with conn:
            conn.execute(q._ITEM_UPSERT, q._item_row(stored))
        conn.close()
    return ref, int(time.time() * 1000)


def test_eve_system_reopen_keeps_final_delivery_human_reopen_does_not(wt, tmp_path):
    import sqlite3

    q = wt.q
    ref, now = _eve_fixture(q, tmp_path, title="Verify staff-only chat", history=[
        {"event": "reopen", "at": "2099-01-01T00:00:00Z", "by": {"kind": "system"}},
    ])
    proof = dict(ok=True, live=True, chatId="group", messageIds=["PROVIDERID0123456789"],
                 confirmedAt=now + 1000,
                 finalDelivery=dict(tenantId="sample", ref=ref, transport="whatsapp"))
    db = sqlite3.connect(tmp_path / "worker-updates.sqlite")
    with db:
        db.execute("INSERT INTO worker_updates VALUES (?)", (json.dumps(proof),))
    db.close()
    assert q.close(ref)["status"] == "closed"

    ref, now = _eve_fixture(q, tmp_path, title="Verify staff-only chat", history=[
        {"event": "reopen", "at": "2099-01-01T00:00:00Z", "by": {"kind": "human"}},
    ])
    proof["finalDelivery"] = dict(tenantId="sample", ref=ref, transport="whatsapp")
    proof["confirmedAt"] = now + 1000
    db = sqlite3.connect(tmp_path / "worker-updates.sqlite")
    with db:
        db.execute("INSERT INTO worker_updates VALUES (?)", (json.dumps(proof),))
    db.close()
    with pytest.raises(ValueError, match="final customer delivery"):
        q.close(ref)
    assert q.get(ref)["status"] == "open"


def test_eve_combined_receipt_closes_without_final_delivery_or_later_handoff(wt, tmp_path):
    import sqlite3

    q = wt.q
    provider = "3EB07DCF41001FAE5D50CC"
    answer = ("Settled. One combined message " + provider + " covers this ticket. "
              "Do not send anything else.")
    ref, now = _eve_fixture(q, tmp_path, title="Check pending approval for reschedules", history=[
        {"event": "answer", "at": "2026-12-15T23:05:12Z", "by": {"kind": "worker"}, "text": answer},
        {"event": "reopen", "at": "2026-12-15T23:06:19Z", "by": {"kind": "system"}},
    ])
    outbox = tmp_path / "whatsapp-outbox.jsonl"
    outbox.write_text(json.dumps(dict(
        tenantId="sample", chatId="group", live=True, delivery=True, at="2026-12-15T23:04:42Z",
        messageIds=[provider])) + "\n" + json.dumps(dict(
        tenantId="sample", chatId="group", live=True, handoff="s", ticketRef=ref,
        at="2099-01-01T00:00:00Z")) + "\n")
    db = sqlite3.connect(tmp_path / "worker-updates.sqlite")
    with db:
        db.execute("INSERT INTO worker_updates VALUES (?)", (json.dumps(dict(
            ok=True, live=True, chatId="group", messageIds=[provider], confirmedAt=now + 1000)),))
    db.close()
    from watchtower.eve_delivery import close_basis
    assert close_basis(q._db_path(), q.get(ref)) == "receipt"
    assert q.close(ref)["status"] == "closed"


def test_eve_combined_receipt_rejects_a_missing_or_unconfirmed_provider(wt, tmp_path):
    import sqlite3

    q = wt.q
    provider = "3EB07DCF41001FAE5D50CC"
    answer = "Settled. Message " + provider + " covers this ticket."
    ref, now = _eve_fixture(q, tmp_path, title="Check intake reminders", history=[
        {"event": "answer", "at": "2026-12-15T23:05:12Z", "text": answer},
    ])
    result = dict(ok=True, live=True, chatId="group", messageIds=[provider], confirmedAt=now + 1000)
    db = sqlite3.connect(tmp_path / "worker-updates.sqlite")
    with db:
        db.execute("INSERT INTO worker_updates VALUES (?)", (json.dumps(result),))
    db.close()
    with pytest.raises(ValueError, match="final customer delivery"):
        q.close(ref)
    (tmp_path / "whatsapp-outbox.jsonl").write_text(json.dumps(dict(
        tenantId="sample", chatId="group", live=True, delivery=True,
        messageIds=["OTHERPROVIDERID000001"])))
    with pytest.raises(ValueError, match="final customer delivery"):
        q.close(ref)


@pytest.mark.parametrize("provider", [
    "3EB0E713BE5FB2C66FBEE1", "1F0A9C3E-7B21-4D55-9E0A-5C2B8D4F6A10"])
def test_eve_cited_chat_post_tagged_for_the_ticket_closes(wt, tmp_path, provider):
    """OPS-2043: a guide.mjs chat post has sentIds and no worker_updates receipt."""
    q = wt.q
    answer = "Message " + provider + " covers this ticket."
    ref, _ = _eve_fixture(q, tmp_path, title="Review latest voice note", history=[
        {"event": "answer", "at": "2026-12-15T23:05:12Z", "text": answer},
    ])
    post = dict(tenantId="sample", chatId="group", live=True, at="2099-01-01T00:00:00Z",
                ticketRefs=[ref, "TEST-999"], sentIds=[provider])
    outbox = tmp_path / "whatsapp-outbox.jsonl"
    # Another ticket's post, a filing note, a question and an unsent row are not delivery.
    for wrong in (dict(ticketRefs=["TEST-999"]), dict(handoff="s"), dict(expectsAnswer=True),
                  dict(live=False), dict(at="2000-01-01T00:00:00Z")):
        outbox.write_text(json.dumps({**post, **wrong}))
        with pytest.raises(ValueError, match="final customer delivery"):
            q.close(ref)
    outbox.write_text(json.dumps(post))
    assert q.close(ref)["status"] == "closed"


def test_eve_mistagged_chat_post_counts_only_with_tags_and_quoted_result(wt, tmp_path):
    """OPS-2046: a guide post answered one request but was tagged for the one just filed."""
    q = wt.q
    provider = "3EB0897EB267B246E93C1B"
    result = "I\u2019ve swapped the white-shirt photo for your black-turtleneck portrait"
    ref, _ = _eve_fixture(q, tmp_path, title="Swap the portrait", history=[])
    other = ref + "0"  # a tag that merely starts with this ref's text
    post = dict(tenantId="sample", chatId="group", live=True, at="2099-01-01T00:00:00Z",
                message=f"#240\n{result} in the website preview.", ticketRefs=[other],
                handoff="s", handoffRefs=[other], sentIds=[provider])
    outbox = tmp_path / "whatsapp-outbox.jsonl"
    cite = f"Message {provider} covers this ticket."
    quoted = f' It says "I\'ve swapped the white-shirt photo for your black-turtleneck portrait".'
    # No tags named, no quote, or words the post never said.
    for weak in (cite, cite + quoted, f"{cite} Tagged {other}.",
                 f'{cite} Tagged {other}. It says "the whole team page is reordered as requested".'):
        outbox.write_text(json.dumps(post))
        q.answer(ref, weak, by_kind="worker")
        with pytest.raises(ValueError, match="final customer delivery"):
            q.close(ref)
    # A filing note for this ticket is still not its delivery.
    outbox.write_text(json.dumps({**post, "handoffRefs": [other, ref]}))
    q.answer(ref, f"{cite} Tagged {other}.{quoted}", by_kind="worker")
    with pytest.raises(ValueError, match="final customer delivery"):
        q.close(ref)
    outbox.write_text(json.dumps(post))
    assert q.close(ref)["status"] == "closed"


def test_eve_tagged_chat_post_without_a_covering_answer_stays_open(wt, tmp_path):
    """A tagged post alone may only be an acknowledgment."""
    q = wt.q
    ref, _ = _eve_fixture(q, tmp_path, title="Review latest voice note", history=[])
    (tmp_path / "whatsapp-outbox.jsonl").write_text(json.dumps(dict(
        tenantId="sample", chatId="group", live=True, at="2099-01-01T00:00:00Z",
        ticketRefs=[ref], sentIds=["3EB0E713BE5FB2C66FBEE1"])))
    with pytest.raises(ValueError, match="final customer delivery"):
        q.close(ref)


def test_eve_left_out_subject_is_owner_handled_not_the_combined_message(wt, tmp_path):
    import sqlite3

    q = wt.q
    provider = "3EB07DCF41001FAE5D50CC"
    answer = ("Staff chat was left out because Amir answered Neda on it directly. "
              "Message " + provider + " covers this ticket.")
    ref, now = _eve_fixture(
        q, tmp_path, title="Verify staff-only chat in BookYourMat", history=[
            {"event": "answer", "at": "2026-12-15T23:05:12Z", "text": answer},
        ])
    (tmp_path / "whatsapp-outbox.jsonl").write_text(json.dumps(dict(
        tenantId="sample", chatId="group", live=True, delivery=True, messageIds=[provider])))
    db = sqlite3.connect(tmp_path / "worker-updates.sqlite")
    with db:
        db.execute("INSERT INTO worker_updates VALUES (?)", (json.dumps(dict(
            ok=True, live=True, chatId="group", messageIds=[provider], confirmedAt=now + 1000)),))
    db.close()
    from watchtower.eve_delivery import close_basis
    assert close_basis(q._db_path(), q.get(ref)) == ""
    with pytest.raises(ValueError, match="final customer delivery"):
        q.close(ref)

    seen = sqlite3.connect(tmp_path / "whatsapp-seen.json.sqlite")
    seen.execute("CREATE TABLE events(chat TEXT, phase TEXT, received INTEGER)")
    seen.execute("INSERT INTO events VALUES ('group', 'done', 1)")
    seen.commit()
    assert close_basis(q._db_path(), q.get(ref)) == ""
    seen.execute("INSERT INTO events VALUES ('group', 'done', ?)", (now + 1000,))
    seen.commit()
    seen.close()
    assert close_basis(q._db_path(), q.get(ref)) == "owner-handled"
    assert q.close(ref)["status"] == "closed"


def test_eve_left_out_phrase_does_not_block_a_different_request(wt, tmp_path):
    import sqlite3

    q = wt.q
    provider = "3EB07DCF41001FAE5D50CC"
    answer = ("Staff chat was left out because Amir answered Neda on it directly. "
              "Message " + provider + " covers this ticket.")
    ref, now = _eve_fixture(
        q, tmp_path, title="Check pending approval for after-hours reschedules", history=[
            {"event": "answer", "at": "2026-12-15T23:05:12Z", "text": answer},
        ])
    (tmp_path / "whatsapp-outbox.jsonl").write_text(json.dumps(dict(
        tenantId="sample", chatId="group", live=True, delivery=True, messageIds=[provider])))
    db = sqlite3.connect(tmp_path / "worker-updates.sqlite")
    with db:
        db.execute("INSERT INTO worker_updates VALUES (?)", (json.dumps(dict(
            ok=True, live=True, chatId="group", messageIds=[provider], confirmedAt=now + 5000)),))
    db.close()
    from watchtower.eve_delivery import close_basis
    assert close_basis(q._db_path(), q.get(ref)) == "receipt"
    assert q.close(ref)["status"] == "closed"

    ref, now = _eve_fixture(
        q, tmp_path, title="Check pending approval for after-hours reschedules", history=[
            {"event": "answer", "at": "2026-12-15T23:05:12Z", "text": answer},
            {"event": "reopen", "at": "2099-01-01T00:00:00Z", "by": {"kind": "worker"}},
        ])
    (tmp_path / "requests.jsonl").write_text(json.dumps(dict(
        tenantId="sample", ticketRef=ref, chatId="group", transport="whatsapp",
        title="Check pending approval for after-hours reschedules",
        createdAt=q.get(ref)["created_at"])))
    with pytest.raises(ValueError, match="final customer delivery"):
        q.close(ref)
    assert q.get(ref)["status"] == "open"


def test_eve_private_resolution_closes_without_a_customer_receipt(wt, tmp_path):
    q = wt.q
    tag = "[Q1807:gut-integration-update]"
    comment = (tag + " Coordinator decision: do not send the final integration update. "
               "Settle this ticket privately, with no client send.")
    answer = (tag + " Do not send the final integration update or queue anything. "
              "Settle the verification privately.")
    ref, _now = _eve_fixture(q, tmp_path, title="Verify Stripe, Weave, and Referrizer connections", history=[
        {"event": "comment", "at": "2026-12-16T01:40:47Z", "by": {"kind": "human"}, "text": comment},
        {"event": "answer", "at": "2026-12-16T02:55:39Z", "by": {"kind": "worker"}, "text": answer},
    ])
    from watchtower.eve_delivery import close_basis
    assert close_basis(q._db_path(), q.get(ref)) == "private"
    assert q.close(ref)["status"] == "closed"


def test_eve_private_resolution_rejects_a_worker_or_receipt_shaped_claim(wt, tmp_path):
    q = wt.q
    tag = "[Q1807:gut-integration-update]"
    comment = (tag + " Coordinator decision: do not send the final update. "
               "Settle this ticket privately, with no client send.")
    answer = (tag + " Do not send anything. Settle the verification privately.")
    ref, _now = _eve_fixture(q, tmp_path, title="Verify connections", history=[
        {"event": "answer", "at": "2026-12-16T02:55:39Z", "by": {"kind": "worker"}, "text": answer},
    ])
    from watchtower.eve_delivery import close_basis
    assert close_basis(q._db_path(), q.get(ref)) == ""
    with pytest.raises(ValueError, match="final customer delivery"):
        q.close(ref)

    ref, _now = _eve_fixture(q, tmp_path, title="Verify connections", history=[
        {"event": "comment", "at": "2026-12-16T01:40:47Z",
         "by": {"kind": "human", "worker": "gut-worker"}, "text": comment},
        {"event": "answer", "at": "2026-12-16T02:55:39Z", "by": {"kind": "worker"}, "text": answer},
    ])
    assert close_basis(q._db_path(), q.get(ref)) == ""

    other = "[Q1999:gut-integration-update]"
    ref, _now = _eve_fixture(q, tmp_path, title="Verify connections", history=[
        {"event": "comment", "at": "2026-12-16T01:40:47Z", "by": {"kind": "human"}, "text": comment},
        {"event": "answer", "at": "2026-12-16T02:55:39Z", "text": other + " Do not send. Settle privately."},
    ])
    assert close_basis(q._db_path(), q.get(ref)) == ""

    covered = answer + " Message 3EB07DCF41001FAE5D50CC covers this ticket."
    ref, _now = _eve_fixture(q, tmp_path, title="Verify connections", history=[
        {"event": "comment", "at": "2026-12-16T01:40:47Z", "by": {"kind": "human"}, "text": comment},
        {"event": "answer", "at": "2026-12-16T02:55:39Z", "text": covered},
    ])
    assert close_basis(q._db_path(), q.get(ref)) == ""
    with pytest.raises(ValueError, match="final customer delivery"):
        q.close(ref)
    assert q.get(ref)["status"] == "open"


def test_eve_owner_reply_log_unlocks_owner_handled_close_only_for_matched_ticket(wt, tmp_path):
    q = wt.q
    ref, now = _eve_fixture(q, tmp_path, title="Update Zoom integration email", history=[])
    from watchtower.eve_delivery import close_basis
    log = tmp_path / "owner-replies.jsonl"

    bad_rows = [
        dict(tenantId="sample", chatId="group", transport="whatsapp", ticketRef="TEST-999",
             at="2099-01-01T00:00:00Z", text="Updated the Zoom integration email"),
        dict(tenantId="sample", chatId="other-group", transport="whatsapp", ticketRef=ref,
             at="2099-01-01T00:00:00Z", text="Updated the Zoom integration email"),
        dict(tenantId="sample", chatId="group", transport="imessage", ticketRef=ref,
             at="2099-01-01T00:00:00Z", text="Updated the Zoom integration email"),
        dict(tenantId="sample", chatId="group", transport="whatsapp", ticketRef=ref,
             at="2099-01-01T00:00:00Z", text="   "),
        dict(tenantId="sample", chatId="group", transport="whatsapp", ticketRef=ref,
             at=q.get(ref)["created_at"], text="Updated the Zoom integration email"),
    ]
    log.write_text("\n".join(json.dumps(row) for row in bad_rows) + "\n")
    assert close_basis(q._db_path(), q.get(ref)) == ""

    log.write_text(json.dumps(dict(
        tenantId="sample", chatId="group", transport="whatsapp", ticketRef=f"{ref}:zoom-email",
        at="2099-01-01T00:00:01Z", messageId="AMIRMSG1", text="Updated the Zoom integration email",
    )) + "\n")
    assert close_basis(q._db_path(), q.get(ref)) == "owner-handled"
    assert q.close(ref)["status"] == "closed"

    reopened_ref, _ = _eve_fixture(q, tmp_path, title="Fix reschedule link", history=[
        {"event": "reopen", "at": "2099-01-02T00:00:00Z", "by": {"kind": "human"}},
    ])
    log.write_text(json.dumps(dict(
        tenantId="sample", chatId="group", transport="whatsapp", ticketRef=reopened_ref,
        at="2099-01-01T12:00:00Z", text="Fixed earlier",
    )) + "\n")
    assert close_basis(q._db_path(), q.get(reopened_ref)) == ""

    log.write_text(json.dumps(dict(
        tenantId="sample", chatId="group", transport="whatsapp", ticketRef=reopened_ref,
        at="2099-01-02T00:05:00Z", text="Fixed again after follow-up",
    )) + "\n")
    assert close_basis(q._db_path(), q.get(reopened_ref)) == "owner-handled"
    assert q.close(reopened_ref)["status"] == "closed"


def test_eve_reblocked_owner_match_needs_new_evidence(wt, tmp_path):
    from watchtower.eve_delivery import close_basis

    q = wt.q
    history = [
        dict(event="answer", by=dict(kind="human", worker="eve-client-reply"),
             at="2099-01-01T10:00:10Z", text="Owner replied directly in whatsapp chat:\nClass fixed"),
        dict(event="reopen", by=dict(kind="system"), at="2099-01-01T10:01:00Z"),
        dict(event="block", kind="input", wait_on="owner", by=dict(kind="worker"),
             at="2099-01-01T10:02:00Z", question="Which channel for the fee list?"),
        dict(event="park", by=dict(kind="worker"), at="2099-01-01T10:02:01Z"),
    ]
    ref, _ = _eve_fixture(q, tmp_path, title="Review fee list", history=history)
    row = dict(tenantId="sample", chatId="group", transport="whatsapp", ticketRef=ref,
               at="2099-01-01T10:00:00Z", text="Class fixed")
    log = tmp_path / "owner-replies.jsonl"
    log.write_text(json.dumps(row) + "\n")
    item = q.get(ref)
    # A system reopen alone doesn't dispute a reply. A new explicit wait does.
    assert close_basis(q._db_path(), dict(item, history=history[:2])) == "owner-handled"
    assert close_basis(q._db_path(), item) == ""
    unrelated = [*history[:2], dict(history[2], wait_on="external")]
    assert close_basis(q._db_path(), dict(item, history=unrelated)) == "owner-handled"
    explicit = [*history, dict(event="answer", by=dict(kind="human"),
                               text="Settle privately. Do not send.", at="2099-01-01T10:04:00Z")]
    assert close_basis(q._db_path(), dict(item, history=explicit)) == "private"
    with pytest.raises(ValueError, match="missing confirmed final customer delivery"):
        q.close(ref)
    assert q.get(ref)["status"] != "closed"
    # A later message about a separate request in the same group can share
    # enough words to get linked. It is a lead, not an answer to this wait.
    with log.open("a") as stream:
        stream.write(json.dumps(dict(row, at="2099-01-01T10:02:30Z", basis="words",
                                     text="Build the monthly challenge for this studio only")) + "\n")
    assert close_basis(q._db_path(), q.get(ref)) == ""
    with pytest.raises(ValueError, match="missing confirmed final customer delivery"):
        q.close(ref)
    with log.open("a") as stream:
        stream.write(json.dumps(dict(row, at="2099-01-01T10:03:00Z", basis="question", text="I handled the fee list")) + "\n")
    assert close_basis(q._db_path(), q.get(ref)) == "owner-handled"


def test_eve_cited_team_message_closes_owner_handled(wt, tmp_path):
    """INTAKE-135: a direct team reply Eve did not link can be credited by message id."""
    import hashlib
    import sqlite3
    import time

    from watchtower.eve_delivery import close_basis

    q = wt.q
    now = int(time.time() * 1000)
    later, body = now + 60_000, 'Sounds good. I\'ll prep a short "readiness checklist". Once we pass it, we switch.'
    ledger = sqlite3.connect(tmp_path / "worker-notices.sqlite")
    ledger.execute("CREATE TABLE chat_messages (id TEXT PRIMARY KEY, tenant TEXT, transport TEXT,"
                   " chat TEXT, role TEXT, body TEXT, at INTEGER)")

    def store(mid, *, tenant="sample", transport="whatsapp", chat="group", role="team", text=body, at=later):
        key = hashlib.sha256(f'["chat-message","{transport}","{mid}"]'.encode()).hexdigest()
        with ledger:
            ledger.execute("INSERT INTO chat_messages VALUES (?,?,?,?,?,?,?)",
                           (key, tenant, transport, chat, role, text, at))

    def basis(answer, *extra):
        ref, _now = _eve_fixture(q, tmp_path, title="Launch timing", history=[
            {"event": "answer", "at": "2099-01-01T00:00:00Z", "by": {"kind": "worker"}, "text": answer}, *extra])
        return ref, close_basis(q._db_path(), q.get(ref))

    def cite(mid, quote=body):
        return f'Message {mid} covers this ticket. Amir posted: "{quote}"'

    store("3ATEAM00000000000001")
    store("3ACLIENT000000000002", role="client")
    store("3AOTHERCHAT000000003", chat="other-group")
    store("3AOTHERTENANT0000004", tenant="other")
    store("3AOLDER0000000000005", at=now - 3_600_000)
    store("3AIMESSAGE0000000006", transport="imessage")
    store("3AREACTION0000000007", text="[Reaction: \U0001f44d to 3A515C14CB85871AF19F]")
    store("3AQUESTION0000000008", text="Can you tell me which day works best for you?")
    store("3ASHORT0000000000009", text="Yes, Monday.")

    for answer in (
        cite("3ACLIENT000000000002"), cite("3AOTHERCHAT000000003"), cite("3AOTHERTENANT0000004"),
        cite("3AOLDER0000000000005"), cite("3AIMESSAGE0000000006"), cite("3AUNKNOWN00000000010"),
        cite("3AREACTION0000000007", "[Reaction: \U0001f44d to 3A515C14CB85871AF19F]"),
        cite("3AQUESTION0000000008", "Can you tell me which day works best for you?"),
        "Message 3ATEAM00000000000001 covers this ticket.",
        cite("3ATEAM00000000000001", "We have finished the whole switch for you today."),
        f'Amir posted 3ATEAM00000000000001: "{body}"',
    ):
        ref, found = basis(answer)
        assert found == "", answer
        with pytest.raises(ValueError, match="final customer delivery"):
            q.close(ref)
        assert q.get(ref)["status"] == "open"

    # A human reopen after the message means it no longer answers the request.
    assert basis(cite("3ATEAM00000000000001"),
                 {"event": "reopen", "at": "2099-01-02T00:00:00Z", "by": {"kind": "human"}})[1] == ""

    for answer in (cite("3ATEAM00000000000001"), cite("3ASHORT0000000000009", "Yes, Monday."),
                   cite("3ATEAM00000000000001", body.replace('"', '\\"'))):
        ref, found = basis(answer)
        assert found == "owner-handled", answer
        assert q.close(ref)["status"] == "closed"

    # A ledger without the table refuses instead of failing other close checks.
    with ledger:
        ledger.execute("DROP TABLE chat_messages")
    ledger.close()
    assert basis(cite("3ATEAM00000000000001"))[1] == ""


def test_eve_private_resolution_accepts_direct_owner_stop_answers(wt, tmp_path):
    q = wt.q
    from watchtower.eve_delivery import close_basis

    ccc_ref, _ = _eve_fixture(q, tmp_path, title="Rodolfo PayPal follow-up", history=[
        {"event": "answer", "at": "2026-12-17T18:47:56Z",
         "by": {"kind": "human", "worker": "ccc"},
         "text": "[Q1852:rodolfo-paypal-disposition] Stop pursuing. Leave it unverified; no outreach, charge or change."},
    ])
    assert close_basis(q._db_path(), q.get(ccc_ref)) == "private"
    assert q.close(ccc_ref)["status"] == "closed"

    imessage_ref, _ = _eve_fixture(q, tmp_path, title="Drop client outreach", history=[
        {"event": "answer", "at": "2026-12-17T19:00:00Z",
         "by": {"kind": "human"},
         "text": "Do not send. Stand down, leave unverified."},
    ])
    assert close_basis(q._db_path(), q.get(imessage_ref)) == "private"
    assert q.close(imessage_ref)["status"] == "closed"

    for bad_history in (
        [{"event": "answer", "at": "2026-12-17T19:00:00Z", "by": {"kind": "human"},
          "text": "Hold outreach until PayPal is checked"}],
        [{"event": "answer", "at": "2026-12-17T19:00:00Z",
          "by": {"kind": "human", "worker": "routines-97351ae4"},
          "text": "Stop pursuing. Leave it unverified; no outreach."}],
        [{"event": "answer", "at": "2026-12-17T18:47:56Z",
          "by": {"kind": "human", "worker": "ccc"},
          "text": "Stop pursuing. Leave it unverified; no outreach."},
         {"event": "reopen", "at": "2026-12-17T19:30:00Z", "by": {"kind": "human"}}],
    ):
        bad_ref, _ = _eve_fixture(q, tmp_path, title="Rejected private close", history=bad_history)
        assert close_basis(q._db_path(), q.get(bad_ref)) == ""
        with pytest.raises(ValueError, match="final customer delivery"):
            q.close(bad_ref)
        assert q.get(bad_ref)["status"] == "open"


def test_eve_private_owner_takeover_requires_current_direct_answer(wt, tmp_path):
    from watchtower.eve_delivery import close_basis

    q = wt.q
    answer = dict(event="answer", by={"kind": "human"}, text="Don’t answer, I will handle")
    echo = dict(answer, event="comment", text="From the owner, in his conversation: " + answer["text"])
    for history in (
        [answer, echo, dict(event="reopen", by={"kind": "system"})],
        [dict(answer, text="Don't answer, I will handle")],
        [dict(answer, by={"kind": "human", "worker": "ccc"}, text="[Q123:reply] Do not reply. I'll handle it.")],
    ):
        ref, _ = _eve_fixture(q, tmp_path, title="Who will reply?", history=history)
        assert close_basis(q._db_path(), q.get(ref)) == "private"
        assert q.close(ref)["status"] == "closed"

    for history in (
        [echo],
        [dict(answer, event="comment", by={"kind": "worker"})],
        [dict(answer, by={"kind": "human", "worker": "worker-123"})],
        [dict(answer, text="Don’t answer yet, I will handle it")],
        [dict(answer, text="Don’t answer, I will handle if needed")],
        [dict(answer, text="I will handle")],
        [dict(answer, text="Don’t answer")],
        [dict(answer, text=answer["text"] + ". Message ABCDEFGHIJKLMNOP covers this ticket.")],
        [answer, dict(answer, text="Please send the reply.")],
        [answer, dict(answer, event="comment", text="Wait for approval.")],
        [answer, dict(answer, by={"kind": "worker"}, text="Message ABCDEFGHIJKLMNOP covers this ticket.")],
        [answer, dict(event="reopen", by={"kind": "human"})],
    ):
        ref, _ = _eve_fixture(q, tmp_path, title="Who will reply?", history=history)
        assert close_basis(q._db_path(), q.get(ref)) == ""
        with pytest.raises(ValueError, match="final customer delivery"):
            q.close(ref)
    assert not (tmp_path / "whatsapp-outbox.jsonl").read_text()


def test_eve_direct_findings_report_preserves_named_outbound_hold(wt, tmp_path):
    from watchtower.eve_delivery import close_basis

    q = wt.q
    instruction = ("[Q123:check] Do NOT message Alex. Check the records, "
                   "keep the outbound hold to Alex intact, and report what files were found and matched.")
    answer = dict(event="answer", by={"kind": "human"}, text=instruction)
    for history in (
        [dict(answer, by={"kind": "worker"})],
        [dict(answer, text=instruction.replace("to Alex", "to Sam"))],
        [dict(answer, text=instruction.split(", and report")[0])],
        [dict(answer, text=instruction + " Then send Alex the result.")],
        [dict(answer, text=instruction.replace("Check", "Message covers this ticket. Check"))],
        [answer, dict(answer, text="Wait for my review.")],
    ):
        ref, _ = _eve_fixture(q, tmp_path, title="Check files", history=history)
        with pytest.raises(ValueError, match="final customer delivery"):
            q.close(ref)

    ref, _ = _eve_fixture(q, tmp_path, title="Check files", history=[answer])
    assert close_basis(q._db_path(), q.get(ref)) == "private"
    assert q.close(ref)["status"] == "closed"
    assert not (tmp_path / "whatsapp-outbox.jsonl").read_text()


def test_wait_owner_lanes_and_preserve_qtag(wt):
    q = wt.q
    for lane in ("decision", "hands", "precondition", "reviewer"):
        assert q.wait_owner_fields("owner", {"lane": lane}) == {"lane": lane}
    with pytest.raises(ValueError, match="owner lane"):
        q.wait_owner_fields("owner", {"lane": "bogus"})

    # Stacked tags from queue moves collapse to the oldest matching tag
    assert q._preserve_existing_qtag(
        "[Q1837:renew-team-gmail] [Q1554:renew-team-gmail] Complete login."
    ) == "[Q1554:renew-team-gmail] Complete login."
    # Same-slug re-block keeps previous older Q number
    assert q._preserve_existing_qtag(
        "[Q1900:renew-team-gmail] Still needs login.",
        previous="[Q1554:renew-team-gmail] Complete login.",
    ) == "[Q1554:renew-team-gmail] Still needs login."
    # Different slug gets its own new Q number
    assert q._preserve_existing_qtag(
        "[Q1901:new-question] Brand new ask.",
        previous="[Q1554:renew-team-gmail] Complete login.",
    ) == "[Q1901:new-question] Brand new ask."


def test_ops_scope_warning(wt, capsys):
    q = wt.q
    # BYM cron audit filed in OPS warns even if body says "never print secrets"
    warn = q.ops_scope_warning(
        "OPS",
        title="Read-only audit of all 61 BYM Vercel crons",
        note="Audit apps/bookyourmat/vercel.json routes",
        text="Check /api/cron/* and never print secrets.",
    )
    assert "BYMOPS" in warn

    # CCC/WT and EVE/WhatsApp repo work filed in OPS also warns
    assert "CCC or WT" in q.ops_scope_warning(
        "OPS",
        title="Group Needs you lanes",
        text="Update claude-command-center static/app.js",
    )
    assert "INTAKE" in q.ops_scope_warning(
        "OPS",
        title="Allow approved edits",
        text="Fix eve/scripts/guide.mjs and client_comms_gate",
    )

    # Genuine host/infra issues stay silent in OPS
    assert q.ops_scope_warning(
        "OPS",
        title="launchd job failed",
        note="OAuth invalid_grant for apps/bookyourmat helper",
    ) == ""
    assert q.ops_scope_warning(
        "OPS",
        title="Restore ccc-notary credential on signing Mac",
        note="notarytool submit failed in claude-command-center release",
    ) == ""

    # Non-OPS queues stay silent
    assert q.ops_scope_warning(
        "BYMOPS",
        title="Audit apps/bookyourmat/vercel.json crons",
    ) == ""

    # CLI wt add emits non-blocking JSON field + stderr hint (exit 0)
    from watchtower import cli
    import argparse, json
    args = argparse.Namespace(
        queue="OPS",
        title="Audit BYM Vercel crons",
        note="Check apps/bookyourmat/vercel.json",
        text="Inspect /api/cron/* schedules",
        url="",
        lane="normal",
        type="feature",
        readiness="ready",
        priority="p2",
        value="",
        confidence="",
        model_floor="",
        placement="",
        planner_model="",
        verifier_model="",
        dedupe_key="",
        submitter="",
        subscribe=False,
        pre_ack=False,
        after=[],
        after_close=None,
        gate=[],
        accept="",
        group_parent=False,
        group="",
        children="",
        depth="",
        budget_min=0,
        claim=False,
        run=False,
        no_dispatch=True,
        json=True,
        client_id="",
        customer_report="",
    )
    capsys.readouterr()
    rc = cli.cmd_add(args)
    out = capsys.readouterr()
    assert rc == 0
    assert "BYMOPS" in out.err
    payload = json.loads(out.out)
    assert "BYMOPS" in payload["queue_scope_warning"]
