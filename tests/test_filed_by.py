"""Who opened a ticket (CCC-1166): the filer rides the ``filed`` event so
timeline consumers (``wt find``, CCC's ticket detail) can show it without a
second lookup; GitHub-synced tickets expose the issue author as
``github_author``.
"""

from __future__ import annotations

import argparse
import json

import pytest

from test_messages import wt  # noqa: F401  (shared isolated-sandbox fixture)
from test_github_backend import (
    _fake_issue,
    _install_fake_gh,
    _reload_isolated,
    _write_fake_issues,
)


def test_filed_event_records_the_submitter(wt):
    item = wt.q.enqueue(project="SUB", note="n", submitter="worker-a")
    filed = [e for e in item["history"] if e.get("event") == "filed"]
    assert filed and filed[0].get("submitter") == "worker-a"


def test_filed_event_omits_submitter_key_when_no_filer(wt):
    item = wt.q.enqueue(project="SUB", note="n")
    filed = [e for e in item["history"] if e.get("event") == "filed"]
    assert filed and "submitter" not in filed[0]


def test_timeline_enriches_a_legacy_filed_event_from_item_submitter(wt):
    """Tickets filed before the event field existed still show the filer:
    ``timeline()`` folds the ticket-level submitter onto the filed event at
    read time."""
    item = wt.q.enqueue(project="SUB", note="n", submitter="worker-a")
    stored = wt.q.get(item["ref"])
    for e in stored["history"]:
        if e.get("event") == "filed":
            e.pop("submitter", None)
    filed = [e for e in wt.q.timeline(stored) if e.get("event") == "filed"]
    assert filed and filed[0].get("submitter") == "worker-a"


def test_timeline_filed_event_falls_back_to_github_author(wt):
    item = {
        "created_at": "2026-01-01T00:00:00Z",
        "source": "github",
        "project": "GH",
        "github_author": "octocat",
    }
    filed = [e for e in wt.q.timeline(item) if e.get("event") == "filed"]
    assert filed and filed[0].get("submitter") == "octocat"


def test_event_summary_names_the_filer(wt):
    import watchtower.cli as cli

    assert (
        cli._event_summary({"event": "filed", "source": "ccc", "submitter": "amirfish"})
        == "filed from ccc by amirfish"
    )
    assert cli._event_summary({"event": "filed", "source": "ccc"}) == "filed from ccc"


def test_github_issue_author_maps_to_github_author(tmp_path, monkeypatch):
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    issue = _fake_issue(1, "opened by a human on github", labels=["watchtower:GHI"])
    issue["author"] = {"login": "octocat"}
    _write_fake_issues(state, [issue])

    items = q.list_items(project="GHI", fresh=True)

    assert items and items[0].get("github_author") == "octocat"
    assert items[0].get("filed_by") == "octocat"


@pytest.mark.parametrize(("body", "expected"), [
    ("## Why flagged\n\nAuto-filed by the Becky Auditor sweeper (grade: went_bad).", "Becky auditor"),
    ("[becky-auto-file] key=123", "Becky auditor"),
    ("<!-- ops-fingerprint: bym-studio-digest:db failed -->", "studio digest"),
    ("<!-- ops-fingerprint: weekly-owner-digest-run -->", "studio digest"),
    ("Drafted by Becky for **Test Studio** (`studio-id`).", "Becky feature request mirror"),
    ("<!-- ux-watcher: cluster=b4a3b23ca1 screen=/dashboard/inbox -->", "ux-watcher"),
    ("Fingerprint: `becky-knowledge-sync: feature-highlight:4779`", "Becky knowledge sync"),
    ("<!-- becky-deep-audit fp=26cecf0f443447a4 -->", "Becky deep auditor"),
    ("Automatically detected production incident. bym-prod-incident:00b30be587910dd1691f9d0b\n",
     "prod log monitor"),
    ("Found by UX watcher batch 3 (Q1702).", "ux-watcher"),
    ("Found by the UX pilot (Q1650): a fresh Claude read", "ux-watcher"),
    ("[senior-review:followup:BECKY-4700:2]", "senior review"),
    ("<!-- owner-chat-review key=abc123 -->", "owner chat review"),
    ("Found by the 2026-12-18 Opus read of every owner conversation from", "owner chat review"),
    ("Claude Duet ran a Becky owner-chat audit (duet-bridge task DUET-26, started 2026-12-19).", "Claude Duet"),
    ("<!-- filed-by: nightly-sweeper -->", "nightly-sweeper"),
    ("text <!-- filed-by: inline -->", "unknown (via amirfish1 token)"),
    ("<!-- filed-by: -->", "unknown (via amirfish1 token)"),
    ("Mentioned Auto-filed by the Becky Auditor", "unknown (via amirfish1 token)"),
    ("> <!-- digest-finding-id: a8b806b818 -->", "unknown (via amirfish1 token)"),
    ("<!-- ops-fingerprint: other-tool:error -->", "unknown (via amirfish1 token)"),
])
def test_shared_token_attribution_uses_known_body_markers(body, expected):
    from watchtower.github_backend import _github_filed_by

    assert _github_filed_by(body, "AmirFish1", "") == expected


def test_digest_filer_reaches_cli_and_dashboard(tmp_path, monkeypatch, capsys):
    from watchtower import cli, dashboard, github_backend

    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    issue = _fake_issue(1, "Digest finding", labels=["watchtower:GHI"])
    issue["author"] = {"login": "amirfish1"}
    issue["body"] = github_backend._body_with_metadata(
        "Evidence\n\n<!-- digest-finding-id: a8b806b818 -->",
        {"submitter": "notice-target", "history": [{
            "event": "filed", "at": issue["createdAt"], "source": "github", "submitter": "amirfish1",
        }]},
    )
    _write_fake_issues(state, [issue])

    args = argparse.Namespace(ref="GHI-1", json=False, worker="")
    assert cli.cmd_find(args) == 0
    output = capsys.readouterr().out
    assert "filed_by: studio digest" in output
    assert "filed from github by studio digest" in output

    args.json = True
    assert cli.cmd_find(args) == 0
    item = json.loads(capsys.readouterr().out)
    assert item["filed_by"] == "studio digest"
    assert item["github_author"] == "amirfish1"
    assert item["submitter"] == "notice-target"
    assert item["history"][0]["submitter"] == "amirfish1"

    open_item = q.list_items(project="GHI", fresh=True)[0]
    page = dashboard.render_queue("GHI", {"queues": []}, [open_item], closed=[item])
    assert page.count("Filed by studio digest") == 2
