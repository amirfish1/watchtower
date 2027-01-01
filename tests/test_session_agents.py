"""Agents that share one session each hold their own ticket (WT-219)."""
from __future__ import annotations

import json
import subprocess
import time

import pytest

from liveness_golden import SID, SID2, wt  # noqa: F401  (fixture)
from test_claim_owner import _file, _owner, _registry_row, procs  # noqa: F401  (fixture)


@pytest.fixture()
def cli(wt, monkeypatch, capsys):
    from watchtower import cli as _cli
    for var in ("CODEX_THREAD_ID", "WT_GROK_SESSION_ID", "WT_WORKER"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("CLAUDE_CODE_SESSION_ID", SID)

    def run(*argv):
        capsys.readouterr()
        rc = _cli.main([str(a) for a in argv])
        out = capsys.readouterr()
        return rc, out.out, out.err
    return run


def _claim(cli, ref, *who):
    return cli("claim", "-q", "LQ", ref, *who, "--json")


def test_two_agents_in_one_session_hold_one_ticket_each(wt, cli):
    a, b, c = (_file(wt, n) for n in ("one", "two", "three"))
    rc, out, _ = _claim(cli, a, "--agent", "red")
    assert rc == 0
    red = json.loads(out)["claimed_by"]
    rc, out, _ = _claim(cli, b, "--agent", "blue")
    assert rc == 0
    blue = json.loads(out)["claimed_by"]
    assert red != blue
    assert {wt.q.get(r)["claimed_session_id"] for r in (a, b)} == {SID}
    for who in ("red", "blue"):   # neither holds two, by ref or by next
        rc, _, err = _claim(cli, c, "--agent", who)
        assert rc == 1 and "you still hold" in err
        rc, _, err = cli("claim", "-q", "LQ", "--agent", who)
        assert rc == 1 and "you still hold" in err
    assert wt.q.get(c)["status"] == "open"
    # the printed id finishes the ticket, and only its own
    with pytest.raises(ValueError, match="is claimed by"):
        wt.q.close(a, blue, resolution={"summary": "x"}, session_uuid=SID)
    wt.q.close(a, red, resolution={"summary": "x"}, session_uuid=SID)
    assert _claim(cli, c, "--agent", "red")[0] == 0


def test_unnamed_claims_in_one_session_still_share_one_slot(wt, cli):
    a, b, c = (_file(wt, n) for n in ("one", "two", "three"))
    assert _claim(cli, a, "--worker", "first")[0] == 0
    rc, _, err = _claim(cli, b, "--worker", "second")
    assert rc == 1 and "held by first in this same session" in err and "--agent" in err
    # a plain worker repeating itself is not pointed at a way around the rule
    rc, _, err = _claim(cli, b, "--worker", "first")
    assert rc == 1 and "--agent" not in err
    assert _claim(cli, b, "--agent", "red")[0] == 0
    assert _claim(cli, c, "--worker", "second")[0] == 1


def test_agent_claim_needs_a_session_and_a_valid_name(wt, cli, monkeypatch):
    ref = _file(wt)
    assert _claim(cli, ref, "--agent", "no spaces")[0] == 1
    monkeypatch.delenv("CLAUDE_CODE_SESSION_ID")
    rc, _, err = _claim(cli, ref, "--agent", "red")
    assert rc == 1 and "no session id" in err
    assert wt.q.get(ref)["status"] == "open"


def test_agent_ids_differ_between_sessions(wt):
    assert wt.q.agent_worker_id("Red", SID) == wt.q.agent_worker_id("red", SID)
    assert wt.q.agent_worker_id("red", SID) != wt.q.agent_worker_id("red", SID2)
    assert not wt.q.is_session_agent(wt.q.agent_worker_id("red", SID), SID2)


def test_sibling_ticket_is_not_marked_as_yours(wt, cli):
    a = _file(wt)
    red = json.loads(_claim(cli, a, "--agent", "red")[1])["claimed_by"]
    blue = wt.q.agent_worker_id("blue", SID)
    find = lambda who: json.loads(cli("find", a, "--json", "--worker", who)[1])  # noqa: E731
    assert find(red).get("claimed_by_you") is True
    assert not find(blue).get("claimed_by_you")


def test_sent_back_ticket_returns_to_its_own_agent_only(wt):
    a, b = _file(wt, "one"), _file(wt, "two")
    red, blue = (wt.q.agent_worker_id(n, SID) for n in ("red", "blue"))
    wt.q.claim_by_ref(a, red, session_uuid=SID)
    items = [dict(wt.q.get(a), sent_back={"at": "2027-01-01T00:00:00Z", "session_id": SID})]
    assert wt.q._sent_back_held_unlocked(items, red, SID)
    assert not wt.q._sent_back_held_unlocked(items, blue, SID)
    assert wt.q.claim_by_ref(b, blue, session_uuid=SID)["ref"] == b


def test_both_claims_follow_the_parent_session(wt, procs, cli, tmp_path, monkeypatch):
    a, b = _file(wt, "one"), _file(wt, "two")
    parent = subprocess.Popen(["sleep", "60"])
    try:
        _registry_row(tmp_path, SID, parent.pid)
        assert _claim(cli, a, "--agent", "red")[0] == 0
        assert _claim(cli, b, "--agent", "blue")[0] == 0
        later = time.time() + 2 * wt.liveness.STALL_S
        assert [_owner(wt, r).verdict for r in (a, b)] == ["alive", "alive"]
        wt.liveness.sweep(now=later)
        assert [wt.q.get(r)["status"] for r in (a, b)] == ["in_progress"] * 2
    finally:
        parent.kill()
        parent.wait()
    wt.liveness.sweep(now=later)
    assert [wt.q.get(r)["status"] for r in (a, b)] == ["open"] * 2
