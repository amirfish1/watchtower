"""WT-217: ticket overlap never implies shared acceptance."""
import pytest

from watchtower import messages, topics


FIRST = dict(title="Save a full copy of the old WordPress site and retire its last old links before hosting is cancelled",
             note="From GUT-527 and Q2358. Cancel managed hosting.")
SECOND = dict(title="URGENT: Check cancelled Basic Managed Hosting for WordPress + recovery & next steps (#527)",
              note="Follow-up to #527", client_id="synthetic", lane="express")


def test_claimed_peer_gets_urgent_followup_and_other_workers_run(wt_env, monkeypatch):
    q = wt_env.queue
    sent = []

    def send(target, text, **kwargs):
        sent.append((target, text, kwargs))
        return {"queued": True}

    monkeypatch.setattr(messages, "send", send)
    a = q.enqueue(project="GUT", **FIRST)
    held = q.claim_next("one", project="GUT", session_uuid="11111111-1111-4111-8111-111111111111")
    b = q.enqueue(project="GUT", filing_hints={"duplicate": ["GUT-521"]}, **SECOND,
                  submitter="site-agent-pilot", dedupe_key="site-request:synthetic:1")
    assert q.eve_request(b) and q.count_claimable(project="GUT", eve_only=True) == 0
    assert b["history"][-1]["kind"] == "topic"
    assert b["history"][-1]["refs"] == [a["ref"]]
    target, text, options = sent[-1]
    assert target == held["claimed_session_id"]
    assert b["ref"] in text and options["ticket_ref"] == a["ref"]
    assert options["ticket_session"] == target and options["prefer_uds"]
    assert not options["force_queue"] and options["queue_on_fail"]
    wt_env.config.set_auto_drain("GUT", True)
    assert "overlapping work" in wt_env.workers.dispatch_after_enqueue("GUT", b["ref"])
    assert len(sent) == 1
    assert q.count_claimable(project="GUT") == 0
    assert q.peek_next(project="GUT") is None
    with pytest.raises(ValueError, match="overlaps active"):
        q.claim_by_ref(b["ref"], "two")
    for title in ("Repair calendar export for instructors", "Restore missing invoice receipts"):
        q.enqueue(project="GUT", title=title, note="From GUT-527")
    assert q.count_claimable(project="GUT") == 2
    assert [q.claim_next(w, project="GUT")["ref"] for w in ("two", "three")] == ["GUT-3", "GUT-4"]
    assert q.claim_next("four", project="GUT") is None
    q.update_status(a["ref"], "open", reason="released")
    assert q.claim_next("four", project="GUT")["ref"] == b["ref"]
    assert q.claim_next("five", project="GUT") is None


def test_open_pair_either_claim_order(wt_env):
    q = wt_env.queue
    a = q.enqueue(project="GUT", **FIRST)
    b = q.enqueue(project="GUT", **SECOND)
    held = q.claim_by_ref(a["ref"], "one")
    assert held["topic_followups"][0]["ref"] == b["ref"]
    assert q.claim_next("two", project="GUT") is None


def test_parent_alone_and_other_tenants_do_not_match():
    held = dict(FIRST, ref="GUT-528", project="GUT", status="in_progress")
    new = dict(SECOND, ref="GUT-529", project="GUT")
    assert topics.matches(new, [held]) == [held]
    for change in (dict(project="OTHER"), dict(client_id="different"),
                   dict(status="closed"), dict(needs_input=True),
                   dict(title="Audit other hosting expenses"), dict(note="From GUT-526")):
        assert not topics.matches(new, [dict(held, **change)])
    plain = dict(held, note="", title="Restore archived wordpress hosting backups")
    assert topics.matches(dict(new, title=plain["title"], note=""), [plain])


@pytest.mark.parametrize("first,second", [
    ("Weekly SEO audit digest 2026-12-21", "Weekly SEO audit digest 2026-12-28"),
    ("[owner topic #1806] Scheduled tasks failed", "[owner topic #2257] Sign-in failed"),
])
def test_independent_recurring_jobs(first, second):
    a = dict(project="OPS", ref="OPS-1", title=first, status="in_progress")
    b = dict(project="OPS", ref="OPS-2", title=second)
    if "owner" in first:
        a["note"] = b["note"] = "See OPS-2433"
    assert not topics.matches(b, [a])
