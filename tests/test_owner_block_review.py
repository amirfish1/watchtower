import pytest


@pytest.fixture
def review_hook(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    hook = tmp_path / ".config/watchtower/before-owner-block"
    hook.parent.mkdir(parents=True)
    hook.write_text("""#!/usr/bin/env python3
import json, sys
request = json.load(sys.stdin)
if 'test login' in request['question'] and not request['still_needs_owner']:
    sys.exit('check the fixture first')
""")
    hook.chmod(0o700)
    return hook


@pytest.mark.parametrize("flags", [(), ("--wait-on", "owner"), ("--force",)])
def test_review_precedes_write(run_cli, review_hook, flags, monkeypatch):
    from watchtower import queue
    monkeypatch.setattr(queue, "block", lambda *a, **kw: pytest.fail("wrote a block"))
    result = run_cli("block", "QA-1", "--question", "test login", *flags)
    assert result.code == 1 and "check the fixture first" in result.err


@pytest.mark.parametrize("flags", [
    ("--wait-on", "external", "--wait-actor", "tester"),
    ("--kind", "awaiting-client"),
    ("--still-needs-owner", "only the owner can confirm the account"),
])
def test_review_allows_scoped_retry_and_external_waits(run_cli, review_hook, flags, monkeypatch):
    from watchtower import queue
    writes = []
    monkeypatch.setattr(queue, "block", lambda *a, **kw: writes.append(kw))
    run_cli("block", "QA-1", "--question", "test login", *flags)
    assert len(writes) == 1
    if flags[0] == "--still-needs-owner":
        assert flags[1] in writes[0]["question"]


def test_broken_hook_stops_before_write(run_cli, review_hook):
    review_hook.chmod(0o600)
    result = run_cli("block", "QA-1", "--question", "test login")
    assert result.code == 1 and "review unavailable" in result.err


@pytest.mark.parametrize("reason", [
    "", "approve it", "Only Amir can give us the required approval",
    "The policy says we must ask the owner for permission",
])
def test_no_procedural_escalation(run_cli, review_hook, monkeypatch, reason):
    from watchtower import queue
    monkeypatch.setattr(queue, "block", lambda *a, **kw: pytest.fail("wrote a block"))
    result = run_cli("block", "QA-1", "--question", "Approve the retry?",
                     "--force", "--still-needs-owner", reason)
    assert result.code == 1 and "Nothing queued" in result.err


@pytest.mark.parametrize("label", ["Why it needs you", "Owner decision required", "Reason for escalation"])
def test_desk_context_and_owner_view(run_cli, review_hook, monkeypatch, label):
    from watchtower import queue, owner_reason
    reason = "Only the account holder can renew the expired Google grant."
    question = "Renew the grant?\\n" + label + ": " + reason
    writes = []
    monkeypatch.setattr(queue, "block", lambda *a, **kw: writes.append(kw))
    run_cli("block", "QA-1", "--question", question, "--wait-on", "owner")
    assert owner_reason.explanation(writes[0]["question"]) == reason


def test_background_cannot_mask_generic_owner_reason():
    from watchtower import owner_reason
    question = ("Why it needs you: We ran the whole suite against a synthetic account.\n"
                "Owner decision required: Need approval")
    assert owner_reason.needs_revision(owner_reason.explanation(question))


def test_unknown_minor_class_does_not_bypass_review(run_cli, review_hook, monkeypatch):
    from watchtower import queue
    monkeypatch.setattr(queue, "block", lambda *a, **kw: pytest.fail("wrote a block"))
    result = run_cli("block", "QA-1", "--question", "Retry?", "--weight", "minor",
                     "--class", "anything")
    assert result.code == 1 and "Nothing queued" in result.err


def test_full_owner_reason_visible_after_long_background():
    from watchtower import owner_view
    from datetime import datetime, timezone
    reason = "A retry could debit the same customer twice."
    ticket = {"block_question": "a" * 700 + "\nOwner decision required: " + reason}
    row = owner_view._row(ticket, "owner", datetime.now(timezone.utc))
    assert row["owner_reason"] == reason and not row["reason_needs_review"]
    ticket["block_question"] = "Can you approve?"
    assert owner_view._row(ticket, "owner", datetime.now(timezone.utc))["reason_needs_review"]
