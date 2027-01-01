"""GitHub Issues-backed queue tests.

These tests keep GitHub offline by putting a tiny fake ``gh`` executable at the
front of PATH. The fake persists issue state to a temp JSON file so the queue
module can exercise create/list/view/edit/close as subprocess calls.
"""

from __future__ import annotations

import importlib
import json
import os
import sys
import threading
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest


FAKE_GH = r'''#!/usr/bin/env python3
import hashlib
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

state_path = Path(os.environ["FAKE_GH_STATE"])


def now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def load():
    if state_path.exists():
        return json.loads(state_path.read_text())
    return {"next": 1, "issues": [], "commands": []}


def save(data):
    # Atomic: concurrent fake gh processes must never read a half-written
    # file (an empty read crashed a concurrent-planner test's thread).
    tmp = state_path.with_name(f"{state_path.name}.{os.getpid()}.tmp")
    tmp.write_text(json.dumps(data, indent=2))
    os.replace(tmp, state_path)


# The option grammar real gh (cobra/pflag) applies to the commands WatchTower
# runs: these flags take a value (the next token, or --flag=value) whatever
# that value looks like, so a title of "--body" is a title; "--" ends options.
VALUE_FLAGS = {
    "--repo", "-R", "--title", "--body", "-b", "--body-file", "-F",
    "--label", "-l", "--add-label", "--remove-label", "--add-assignee",
    "--remove-assignee", "--assignee", "-a", "--json", "--state", "-s",
    "--comment", "-c", "--reason", "-r", "--limit", "-L", "--search", "-S",
    "--jq", "-q", "-H", "--header", "-f", "--field", "--raw-field", "-X",
    "--method", "--duplicate-of",
}


def parse(args):
    """[(flag, value, start_index, token_count)] plus positionals."""
    flags, positional, i = [], [], 0
    while i < len(args):
        a = args[i]
        if a == "--":
            positional.extend(args[i + 1:])
            break
        name, eq, val = a.partition("=")
        if a.startswith("-") and eq and name in VALUE_FLAGS:
            flags.append((name, val, i, 1))
            i += 1
        elif a in VALUE_FLAGS and i + 1 < len(args):
            flags.append((a, args[i + 1], i, 2))
            i += 2
        elif a.startswith("-") and len(a) > 1:
            flags.append((a, None, i, 1))
            i += 1
        else:
            positional.append(a)
            i += 1
    return flags, positional


def has(args, name):
    return any(f == name for f, _, _, _ in parse(args)[0])


def opt(args, name, default=""):
    for f, v, _, _ in parse(args)[0]:
        if f == name and v is not None:
            return v
    return default


def target(args):
    # The issue number is gh's first positional after `issue <verb>`; flags
    # may precede it (`issue edit --body-file - 7 ...`), as cobra allows.
    return parse(args)[1][2]


def opts(args, name):
    return [v for f, v, _, _ in parse(args)[0] if f == name and v is not None]


def issue_by_number(data, number):
    number = int(number.lstrip("#"))
    for issue in data["issues"]:
        if int(issue["number"]) == number:
            return issue
    print(f"issue {number} not found", file=sys.stderr)
    sys.exit(1)


def project_fields(issue):
    return {
        "number": issue["number"],
        "title": issue["title"],
        "body": issue["body"],
        "state": issue["state"],
        "url": issue["url"],
        "assignees": [{"login": a} for a in issue["assignees"]],
        "labels": [{"name": name} for name in issue["labels"]],
        "author": issue.get("author"),
        "comments": issue.get("comments", []),
        "createdAt": issue["createdAt"],
        "updatedAt": issue["updatedAt"],
        "closedAt": issue.get("closedAt"),
    }


args = sys.argv[1:]
# Real GitHub arbitrates label-name creation atomically. Independent host
# tests share this fake server but never a client lock directory.
if args[:2] == ["api", "-X"]:
    import sqlite3
    from urllib.parse import unquote
    gate = sqlite3.connect(str(state_path) + ".gate", timeout=30)
    gate.execute("BEGIN IMMEDIATE")
    method = args[2]
    endpoint = next(a for a in args if a.startswith("repos/") or a == "graphql")
    payload = json.loads(sys.stdin.read() or "{}") if "--input" in args else {}
    data = load()
    labels = data.setdefault("mutex_labels", {})
    query = payload.get("query", "")
    if endpoint != "graphql" and os.environ.get("FAKE_LOCK_REST_PRIMARY_LIMIT"):
        print("gh: API rate limit exceeded for user ID 123 (HTTP 403)", file=sys.stderr)
        sys.exit(1)
    if endpoint == "graphql" and "userContentEdits" in query:
        # Who wrote each issue body (WT-201). Issues are the owner's unless
        # the test gives them another "association".
        import re
        if os.environ.get("FAKE_GH_NO_EDIT_HISTORY"):
            print("HTTP 502", file=sys.stderr)
            sys.exit(1)
        found = {}
        for number in re.findall(r"i(\d+):issue", query):
            issue = issue_by_number(data, number)
            edits = issue.get("edits", [])
            first = int(re.search(r"userContentEdits\(first:(\d+)", query).group(1))
            after = re.search(r'after:"(\d+)"', query)
            start = int(after.group(1)) if after else 0
            author = issue.get("author")
            found["i" + number] = {
                "number": int(number), "body": issue["body"],
                "authorAssociation": issue.get("association", "OWNER"),
                "viewerDidAuthor": issue.get("viewer_did_author", False),
                "author": author and dict(author, __typename="User"),
                "userContentEdits": {
                    "totalCount": len(edits), "nodes": edits[start:start + first],
                    "pageInfo": {"hasNextPage": start + first < len(edits),
                                 "endCursor": str(start + first)}}}
        data["edit_reads"] = data.get("edit_reads", 0) + 1
        save(data)
        print(json.dumps({"data": {"repository": found}}))
        sys.exit(0)
    if endpoint == "graphql" and "repository(" in query:
        name = payload["variables"]["label"]
        print(json.dumps({"data": {"repository": {"id": "R_test", "label": labels.get(name)}}}))
        sys.exit(0)
    graphql_create = endpoint == "graphql" and "createLabel" in query
    if graphql_create or (endpoint.endswith("/labels") and method == "POST"):
        if graphql_create:
            payload = payload["variables"]
            assert payload.pop("repo") == "R_test"
        name = payload["name"]
        if name in labels:
            if graphql_create:
                print(json.dumps({"errors": [{"type": "UNPROCESSABLE", "path": ["createLabel"],
                                               "message": "Name has already been taken"}]}))
                print("gh: Name has already been taken", file=sys.stderr)
                sys.exit(1)
            print(json.dumps({"errors": [{"code": "already_exists"}]}))
            print("gh: Validation Failed (HTTP 422)", file=sys.stderr)
            sys.exit(1)
        data["next_label"] = data.get("next_label", 0) + 1
        label = dict(payload, node_id="LA_" + str(data["next_label"]))
        labels[name] = label
        save(data)
        print(json.dumps({"data": {"createLabel": {"label": label}}} if graphql_create else label))
        sys.exit(0)
    if "/labels/" in endpoint and method == "GET":
        name = unquote(endpoint.rsplit("/", 1)[1])
        if name not in labels:
            print("gh: Not Found (HTTP 404)", file=sys.stderr)
            sys.exit(1)
        print(json.dumps(labels[name]))
        sys.exit(0)
    if endpoint == "graphql" and "deleteLabel" in payload.get("query", ""):
        node_id = payload["variables"]["id"]
        name = next((n for n, l in labels.items() if l["node_id"] == node_id), None)
        if name is None:
            print(json.dumps({"errors": [{"type": "NOT_FOUND"}]}))
        else:
            del labels[name]
            save(data)
            print(json.dumps({"data": {"deleteLabel": {"clientMutationId": None}}}))
        sys.exit(0)
    print("unsupported lock api: " + endpoint, file=sys.stderr)
    sys.exit(2)

data = load()
for _f, _src, _i, _n in parse(args)[0]:
    if _f in ("--body-file", "-F"):
        # Real gh reads the body from the file ("-" is stdin); fold it back
        # into `--body` so the handlers and recorded commands see one shape.
        raw = sys.stdin.buffer.read() if _src == "-" else Path(_src).read_bytes()
        args = [*args[:_i], "--body", raw.decode("utf-8"), *args[_i + _n:]]
        break
data["commands"].append(args)

# FAKE_GH_FAIL="issue comment=fail|ratelimit|auth_once|hang|lost|unknown"
# makes one verb misbehave the way real gh does; FAKE_GH_FAIL_ARG narrows it
# to calls carrying that exact argv element. Every other command runs normally.
_verb, _, _mode = os.environ.get("FAKE_GH_FAIL", "").partition("=")
_lost = False
if (_verb and " ".join(args[:2]) == _verb
        and os.environ.get("FAKE_GH_FAIL_ARG", args[0]) in args):
    save(data)
    _lost = _mode == "lost"  # the write lands, then the response is lost
    if _mode == "unknown":
        print(json.dumps({"state": "UNKNOWN"}))
        sys.exit(0)
    if _mode == "hang":
        time.sleep(30)
    if _mode == "fail":
        if args[:2] == ["issue", "close"] and has(args, "--comment"):
            # Real gh posts --comment on an OPEN issue BEFORE the close
            # mutation, so a failed close leaves the comment behind.
            issue = issue_by_number(data, target(args))
            if issue["state"] == "OPEN":
                issue["comments"].append(
                    {"author": {"login": "watchtower"}, "body": opt(args, "--comment")})
                save(data)
        print("HTTP 422: Validation Failed", file=sys.stderr)
        sys.exit(1)
    if _mode == "ratelimit":
        print("API rate limit exceeded for user ID 1", file=sys.stderr)
        sys.exit(1)
    if _mode == "auth_once":
        flag = state_path.with_suffix(".auth-once")
        if not flag.exists():
            flag.touch()
            print("To get started with GitHub CLI, please run:  gh auth login",
                  file=sys.stderr)
            sys.exit(4)

if args[:2] == ["label", "create"]:
    save(data)
    sys.exit(0)

if args[:2] == ["issue", "create"]:
    repo = opt(args, "--repo", "owner/repo")
    number = data["next"]
    data["next"] += 1
    issue = {
        "number": number,
        "title": opt(args, "--title"),
        "body": opt(args, "--body"),
        "state": "OPEN",
        "url": f"https://github.com/{repo}/issues/{number}",
        "assignees": [],
        "labels": opts(args, "--label"),
        "createdAt": now(),
        "updatedAt": now(),
        "closedAt": None,
        "comments": [],
    }
    data["issues"].append(issue)
    save(data)
    print(issue["url"])
    sys.exit(0)

if args[:2] == ["api", "-i"]:
    # The conditional GET WatchTower uses as a change detector. The ETag is a
    # hash of the same issue state `issue list` reads, so "unchanged" here
    # means exactly what it means on GitHub. Reproduces the landmine too:
    # real `gh api` EXITS 1 on a 304, with `gh: HTTP 304` on stderr.
    path = args[-1]
    want_state = "CLOSED" if "state=closed" in path else "OPEN"
    payload = json.dumps(
        [project_fields(i) for i in data["issues"] if i["state"] == want_state],
        sort_keys=True,
    )
    etag = '"' + hashlib.sha256(payload.encode()).hexdigest() + '"'
    sent = ""
    for i, a in enumerate(args):
        if a == "-H" and i + 1 < len(args):
            name, _, value = args[i + 1].partition(":")
            if name.strip().lower() == "if-none-match":
                sent = value.strip()
    save(data)
    if sent and sent == etag:
        print("HTTP/2.0 304 Not Modified")
        print("Etag: " + etag)
        print("gh: HTTP 304", file=sys.stderr)
        sys.exit(1)
    print("HTTP/2.0 200 OK")
    print("Etag: " + etag)
    print("Content-Type: application/json; charset=utf-8")
    print()
    print(payload)
    sys.exit(0)

if args[:2] == ["issue", "list"]:
    want_state = opt(args, "--state", "open").upper()
    want_label = opt(args, "--label")
    issues = list(data["issues"])
    if want_state != "ALL":
        issues = [i for i in issues if i["state"] == want_state]
    if want_label:
        issues = [i for i in issues if want_label in i["labels"]]
    save(data)
    print(json.dumps([project_fields(i) for i in issues]))
    sys.exit(0)

if args[:2] == ["issue", "view"]:
    issue = issue_by_number(data, target(args))
    save(data)
    print(json.dumps(project_fields(issue)))
    sys.exit(0)

if args[:2] == ["issue", "edit"]:
    issue = issue_by_number(data, target(args))
    for assignee in opts(args, "--add-assignee"):
        if assignee not in issue["assignees"]:
            issue["assignees"].append(assignee)
    for label in opts(args, "--add-label"):
        if label not in issue["labels"]:
            issue["labels"].append(label)
    for label in opts(args, "--remove-label"):
        if label in issue["labels"]:
            issue["labels"].remove(label)
    if has(args, "--title"):
        issue["title"] = opt(args, "--title")
    if has(args, "--body"):
        # FAKE_GH_BODY_MAX: GitHub's issue-body cap (WT-44), refused the way
        # real gh reports it, before anything on the issue changes.
        cap = int(os.environ.get("FAKE_GH_BODY_MAX") or 0)
        if cap and len(opt(args, "--body").encode("utf-8")) > cap:
            save(data)
            print(f"failed to update {issue['url']}: GraphQL: Body is too long "
                  "(updateIssue)\nfailed to update 1 issue", file=sys.stderr)
            sys.exit(1)
        if not issue.get("edits"):
            issue["edits"] = [{"editor": issue.get("author"), "diff": issue["body"]}]
        issue["body"] = opt(args, "--body")
        issue["edits"].insert(0, {"editor": {"login": "watchtower"}, "diff": issue["body"]})
    issue["updatedAt"] = now()
    save(data)
    sys.exit(0)

if args[:2] == ["issue", "close"]:
    issue = issue_by_number(data, target(args))
    if issue["state"] == "CLOSED":
        # Real gh (2.101 close.go:103-110) fetches the state first and returns
        # here, BEFORE posting any --comment.
        save(data)
        print(f"! Issue #{issue['number']} ({issue['title']}) is already closed",
              file=sys.stderr)
        sys.exit(0)
    issue["state"] = "CLOSED"
    issue["closedAt"] = now()
    issue["updatedAt"] = issue["closedAt"]
    comment = opt(args, "--comment")
    if comment:
        issue["comments"].append({"author": {"login": "watchtower"}, "body": comment})
    save(data)
    if _lost:
        print("Post \"https://api.github.com/graphql\": connection reset by peer",
              file=sys.stderr)
        sys.exit(1)
    print(f"Closed issue #{issue['number']}")
    sys.exit(0)

if args[:2] == ["issue", "comment"]:
    issue = issue_by_number(data, target(args))
    body = opt(args, "--body")
    url = f"{issue['url']}#issuecomment-{len(issue['comments']) + 1}"
    if body:
        issue["comments"].append(
            {"author": {"login": "watchtower"}, "body": body, "url": url})
    issue["updatedAt"] = now()
    save(data)
    print(url)
    sys.exit(0)

if args[:2] == ["repo", "view"]:
    save(data)
    print(json.dumps({
        "visibility": os.environ.get("FAKE_GH_VISIBILITY", "private"),
    }))
    sys.exit(0)

if args[:2] == ["issue", "reopen"]:
    issue = issue_by_number(data, target(args))
    issue["state"] = "OPEN"
    issue["closedAt"] = None
    issue["updatedAt"] = now()
    save(data)
    print(f"Reopened issue #{issue['number']}")
    sys.exit(0)

print("unsupported fake gh command: " + " ".join(args), file=sys.stderr)
save(data)
sys.exit(2)
'''


_FAKE_NS: dict = {}
exec(FAKE_GH[FAKE_GH.index("VALUE_FLAGS"):FAKE_GH.index("def issue_by_number")], _FAKE_NS)


def _comment_text(comment):
    """An issue comment's text without its WT-44 entry marker."""
    from watchtower.github_backend import _strip_entry_marker
    return _strip_entry_marker(str(comment.get("body") or ""))[0]


def _fake_opt(args, name):
    """Read a recorded fake-gh command with the fake's own gh option parser."""
    return _FAKE_NS["opt"](args, name)


@pytest.fixture(autouse=True)
def restore_watchtower_modules(tmp_path, monkeypatch):
    # Successful fallback lists are shared now, including reads in tests
    # that only instrument a backend directly. Never publish those fixtures
    # into the host daemon's snapshot or poll markers.
    monkeypatch.setenv("WATCHTOWER_GH_LIST_CACHE_FILE", str(tmp_path / "autouse-gh-list.json"))
    monkeypatch.setenv("WATCHTOWER_GH_CLAIM_LOCKS_DIR", str(tmp_path / "autouse-gh-locks"))
    # Isolate the GitHub connectivity state file for every test in this
    # module, including the many below that call `_list_issues` directly
    # without going through `_reload_isolated`. Without this, a synthetic
    # failure in one test (e.g. "gh auth unavailable") would write to the
    # real `~/.watchtower/gh-connectivity.json` on the developer's machine
    # and then leak into whichever test runs next.
    monkeypatch.setenv(
        "WATCHTOWER_GH_CONNECTIVITY_FILE", str(tmp_path / "autouse-gh-connectivity.json")
    )
    yield
    import watchtower.config as config
    import watchtower.health as health
    import watchtower.queue as q
    import watchtower.workers as workers

    importlib.reload(config)
    importlib.reload(q)
    importlib.reload(health)
    importlib.reload(workers)


def _install_fake_gh(tmp_path: Path, monkeypatch):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    gh = bin_dir / "gh"
    gh.write_text(FAKE_GH)
    gh.chmod(0o755)
    state = tmp_path / "gh-state.json"
    monkeypatch.setenv("FAKE_GH_STATE", str(state))
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}")
    return state


def _reload_isolated(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("WATCHTOWER_STORE", str(tmp_path / "queue.json"))
    monkeypatch.setenv("WATCHTOWER_CONFIG_FILE", str(tmp_path / "config.json"))
    monkeypatch.setenv("WATCHTOWER_ACTIVITY_LOG", str(tmp_path / "activity.log"))
    monkeypatch.setenv(
        "WATCHTOWER_CCC_SPAWN_DEFAULTS_FILE", str(tmp_path / "no-ccc-spawn-defaults.json")
    )
    monkeypatch.setenv(
        "WATCHTOWER_GH_CONNECTIVITY_FILE", str(tmp_path / "gh-connectivity.json")
    )
    monkeypatch.setenv(
        "WATCHTOWER_GH_LIST_CACHE_FILE", str(tmp_path / "gh-list-cache.json")
    )
    monkeypatch.setenv(
        "WATCHTOWER_GH_CLAIM_LOCKS_DIR", str(tmp_path / "gh-claim-locks")
    )
    # The worker registry has to be sandboxed too: the drain-off tests below
    # call workers.reconcile_once(), which without this reads the machine's
    # live ~/.watchtower/workers.json (and takes the real reconcile lock).
    # Whether a spawn was planned then depended on what the actual fleet was
    # doing at that second -- these tests failed whenever enough real workers
    # were alive.
    monkeypatch.setenv("WATCHTOWER_WORKERS_FILE", str(tmp_path / "workers.json"))
    monkeypatch.setenv(
        "WATCHTOWER_LAUNCH_FAILURES_FILE", str(tmp_path / "launch-failures.json")
    )
    monkeypatch.setenv("WATCHTOWER_STOP_SIGNALS_DIR", str(tmp_path / "stop-signals"))
    monkeypatch.setenv(
        "WATCHTOWER_WORKER_SESSIONS_FILE", str(tmp_path / "worker-sessions.json")
    )
    monkeypatch.setenv("WATCHTOWER_WORKER_IDS_FILE", str(tmp_path / "worker-ids.json"))
    import watchtower.config as config
    import watchtower.github_backend as github_backend
    import watchtower.queue as q
    import watchtower.workers as _workers

    importlib.reload(config)
    # Reset github_backend's module-level `_list_issues` cache (WT-87): every
    # test here reuses the same "owner/repo" placeholder, so a stale entry
    # from a prior test would otherwise leak into this one within its TTL.
    importlib.reload(github_backend)
    importlib.reload(q)
    importlib.reload(_workers)
    # Reconciler tests must not import the developer's legacy registry, which
    # can contain live GitHub-backed queues and trigger real ``gh`` calls.
    monkeypatch.setattr(config, "_REGISTRY_FILE", tmp_path / "no-legacy-registry.json")
    # Pretend the one-time GitHub drain migration already ran (it has, on any
    # real install, long before these code paths run). Tests that exercise the
    # migration itself remove this marker first.
    config.GH_DRAIN_MIGRATION_MARKER.parent.mkdir(parents=True, exist_ok=True)
    config.GH_DRAIN_MIGRATION_MARKER.write_text("{}\n")
    return config, q


def test_github_backend_fixture_sandboxes_legacy_queue_registry(tmp_path, monkeypatch):
    """Reconciler tests must not import a developer's live legacy queues."""
    config, _q = _reload_isolated(tmp_path, monkeypatch)

    assert config._REGISTRY_FILE == tmp_path / "no-legacy-registry.json"


def _drainable(config, queue: str = "GHI") -> None:
    """Make ``queue`` behave like a queue an operator has opted in to draining:
    auto-drain on with no grace period. Under the eligibility model that is
    what makes an ordinary open ticket claimable at all."""
    config.set_auto_drain(queue, True)
    config.set_grace_s(queue, 0)


def _no_etag_probe(monkeypatch, backend):
    """Neutralise the ETag change detector on ``backend``.

    Tests that fake `gh` by patching ``_run`` need this: the probe is a
    *separate* `gh` invocation (``_run_raw``), so without it they would shell
    out to the real GitHub API. ``(None, etag)`` is the detector's "unusable"
    answer, which makes ``_list_issues`` behave exactly as it did before ETags
    -- one unconditional `gh issue list` per refresh, which is what these tests
    are counting.
    """
    monkeypatch.setattr(
        backend, "_probe_list_change", lambda state, etag: (None, etag)
    )


def _write_fake_issues(state: Path, issues):
    state.write_text(json.dumps({"next": 1 + len(issues), "issues": issues, "commands": []}, indent=2))


def _fake_issue(
    number: int, title: str, labels=None, assignees=None, body: str = "", comments=None,
):
    labels = labels or []
    assignees = assignees or []
    comments = comments or []
    return {
        "number": number,
        "title": title,
        "body": body,
        "state": "OPEN",
        "url": f"https://github.com/owner/repo/issues/{number}",
        "assignees": assignees,
        "labels": labels,
        "createdAt": "2026-07-01T12:00:00Z",
        "updatedAt": "2026-07-01T12:00:00Z",
        "closedAt": None,
        "comments": comments,
    }


def test_github_backend_rejects_placeholder_repos():
    """Common README/test placeholders must not be persisted as real repos."""
    from watchtower import config

    for placeholder in ("owner/repo", "acme/repo", "ACME/REPO"):
        with pytest.raises(ValueError, match="placeholder"):
            config.set_github_repo("GHI", placeholder)


def test_github_backend_decodes_legacy_escaped_json_metadata():
    """Old issue bodies stored terminal escapes invalid in JSON (OPS-989)."""
    from watchtower.github_backend import GitHubIssuesBackend

    body = r'''Legacy metadata

<!-- watchtower
history: [{"event": "close", "resolution": {"caveats": ["build log \^[[0m"]}}]
resolution_summary: "fixed it"
resolution_caveats: ["build log \^[[0m"]
-->'''
    issue = _fake_issue(1, "Legacy metadata", body=body)
    issue["state"] = "CLOSED"

    item = GitHubIssuesBackend("GHI", repo="test-owner/test-repo")._issue_to_item(issue)

    assert item["history"] == [{
        "event": "close", "resolution": {"caveats": ["build log \\^[[0m"]},
    }]
    assert item["resolution"] == {
        "summary": "fixed it",
        "caveats": ["build log \\^[[0m"],
    }


def test_github_backend_enqueue_claim_close_round_trip(tmp_path, monkeypatch):
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)

    item = q.enqueue(
        project="GHI",
        title="Fix GitHub-backed queue",
        note="short note",
        text="full body",
        item_type="feature",
        readiness="ready",
        priority="p1",
    )

    assert item["ref"] == "GHI-1"
    assert item["status"] == "open"
    assert item["type"] == "feature"
    assert item["priority"] == "p1"

    assert q.list_items(project="GHI")[0]["ref"] == "GHI-1"

    claimed = q.claim_next("worker-1", project="GHI")
    assert claimed["ref"] == "GHI-1"
    assert claimed["status"] == "in_progress"
    assert claimed["claimed_by"] == "worker-1"
    assert q.claim_next("worker-2", project="GHI") is None
    # WT-87: claim/close append to an embedded, append-only history trail
    # (stored in the issue-body metadata block) instead of only overwriting
    # the latest claimed_by/closed_by snapshot.
    assert [e["event"] for e in claimed["history"]] == ["claim"]
    assert claimed["history"][0]["worker"] == "worker-1"

    closed = q.close("GHI-1", "worker-1", resolution={"summary": "fixed it"})
    assert closed["status"] == "closed"
    assert closed["closed_by"] == "worker-1"
    assert closed["resolution"]["summary"] == "fixed it"
    assert [e["event"] for e in closed["history"]] == ["claim", "close"]
    assert closed["history"][1]["resolution"]["summary"] == "fixed it"

    gh_state = json.loads(state.read_text())
    issue = gh_state["issues"][0]
    assert issue["state"] == "CLOSED"
    assert "@me" in issue["assignees"]
    assert any("fixed it" in c["body"] for c in issue["comments"])


@pytest.mark.parametrize("use_github", [False, True], ids=["local", "github"])
def test_add_preserves_long_note_as_ticket_body(tmp_path, monkeypatch, capsys, use_github):
    from watchtower import cli

    state = _install_fake_gh(tmp_path, monkeypatch) if use_github else None
    config, _ = _reload_isolated(tmp_path, monkeypatch)
    if use_github:
        config.set_backend("GHI", "github")
        config.set_github_repo("GHI", "test-owner/test-repo")
    note = "Filing instructions\n\n" + "é" * 4100 + "\n\nVerify with notification permission denied."
    args = ["add", "-q", "GHI", "--title", "Long filing notes", "--json"]
    assert cli.main([*args, "--note", note]) == 0
    item = json.loads(capsys.readouterr().out)
    assert item["text"] == note
    assert len(item["note"]) < len(note)
    assert cli.main(["find", item["ref"], "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["text"] == note
    if use_github:
        assert json.loads(state.read_text())["issues"][0]["body"].startswith(note + "\n\n")

    assert cli.main([*args, "--note", "x" * 24001]) == 1
    assert "24,000" in capsys.readouterr().err
    assert cli.main(["ls", "-q", "GHI", "--json"]) == 0
    assert [row["ref"] for row in json.loads(capsys.readouterr().out)] == [item["ref"]]


def test_github_backend_close_records_session_and_machine(tmp_path, monkeypatch):
    """S8a parity: a GitHub-backed close must attribute the same way as a
    file-backed one (machine always, session_id when a claim/close supplied
    one) -- CCC's ccc shipped/brief must not lose attribution just because a
    queue happens to be GitHub-backed."""
    _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)

    item = q.enqueue(project="GHI", note="attribute this", source="test")
    sid = "11111111-2222-3333-4444-555555555555"
    q.claim_by_ref(item["ref"], "worker-1", session_uuid=sid)
    closed = q.close(item["ref"], "worker-1", resolution={"summary": "fixed it"})

    assert closed["resolution"]["session_id"] == sid
    assert closed["resolution"]["machine"] == q.machine_tag()

    reloaded = q.get(item["ref"])
    assert reloaded["resolution"]["session_id"] == sid
    assert reloaded["resolution"]["machine"] == q.machine_tag()


def test_github_backend_claim_by_ref_serializes_concurrent_claimants(tmp_path, monkeypatch):
    """Regression for a double-claim race: two workers claiming the same ref
    at the same instant (e.g. both nudged awake for a stuck queue) must not
    both win. `gh issue edit` has no compare-and-swap, so without a lock
    around claim_by_ref's read-check-write section, two concurrent claimants
    can both read the issue as open before either write lands, then both
    write themselves in as the claimant -- observed live as
    BYM-GH-FINIE-780 claimed by two different workers one second apart."""
    _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)

    item = q.enqueue(project="GHI", note="racy ticket", source="test")

    start = threading.Barrier(2)
    results: list = []
    lock = threading.Lock()

    def attempt(worker: str) -> None:
        start.wait()
        try:
            claimed = q.claim_by_ref(item["ref"], worker)
            outcome = ("ok", claimed)
        except ValueError as exc:
            outcome = ("error", str(exc))
        with lock:
            results.append((worker, outcome))

    threads = [
        threading.Thread(target=attempt, args=("worker-a",)),
        threading.Thread(target=attempt, args=("worker-b",)),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)

    assert len(results) == 2
    winners = [w for w, (kind, _) in results if kind == "ok"]
    losers = [w for w, (kind, _) in results if kind == "error"]
    assert len(winners) == 1, f"expected exactly one winner, got {results}"
    assert len(losers) == 1

    final = q.get(item["ref"])
    assert final["status"] == "in_progress"
    assert final["claimed_by"] == winners[0]
    assert [e["event"] for e in final["history"]] == ["claim"]
    assert final["history"][0]["worker"] == winners[0]


def test_issue_to_item_memo_sees_same_second_edit():
    """WT-10: the memo was keyed on id(issue) + per-second updatedAt, so an
    edit re-read within the same second (or a recycled dict id) served the
    pre-edit item -- a claimed ticket read as open and two claimants won."""
    from watchtower.github_backend import GitHubIssuesBackend

    backend = GitHubIssuesBackend("GHI", repo="test-owner/test-repo")
    issue = _fake_issue(1, "same second", body="work")
    assert backend._issue_to_item(issue)["status"] == "open"
    # Same object, same updatedAt: only the content changed.
    issue["body"] = 'work\n\n<!-- watchtower\nclaimed_by: "worker-a"\n-->'
    issue["labels"] = [{"name": "watchtower:in-progress"}]
    item = backend._issue_to_item(issue)
    assert item["status"] == "in_progress"
    assert item["claimed_by"] == "worker-a"


def _memo_backend(tmp_path, monkeypatch, issues, **kwargs):
    """A backend whose raw lists are fixed objects, with an idle usage dir."""
    import watchtower.github_backend as github_backend

    usage_dir = tmp_path / "usage"
    usage_dir.mkdir()
    os.utime(usage_dir, (time.time() - 60, time.time() - 60))
    monkeypatch.setenv("WATCHTOWER_USAGE_DIR", str(usage_dir))
    github_backend.GitHubIssuesBackend._LIST_ITEMS_MEMO.clear()
    backend = github_backend.GitHubIssuesBackend("GHI", repo="owner/repo", **kwargs)
    raw = {"open": issues, "closed": []}
    monkeypatch.setattr(backend, "_list_issues", lambda state, **_: raw[state])
    conversions = []
    real = backend._issue_to_item
    monkeypatch.setattr(
        backend, "_issue_to_item",
        lambda issue, **kw: conversions.append(issue["number"]) or real(issue, **kw),
    )
    return backend, raw, conversions, usage_dir


def test_owner_filter_reads_past_the_shared_open_snapshot_limit(tmp_path, monkeypatch):
    _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)
    from tests.legacy_blocks import block as legacy_block

    refs = [q.enqueue(project="GHI", note=f"Issue {i}")["ref"] for i in range(3)]
    legacy_block(q, refs[-1], question="Use the new design?", wait_on="owner")
    backend = q._github_backend_for_project("GHI")
    raw = backend._list_issues("open")
    capped = raw[:2]
    monkeypatch.setenv("WATCHTOWER_GH_LIST_LIMIT", "2")
    monkeypatch.setattr(backend, "_list_issues", lambda state, **kw: capped if state == "open" else [])
    requested = []

    def fetch(args):
        requested.append(int(args[args.index("--limit") + 1]))
        return json.dumps(raw)

    monkeypatch.setattr(backend, "_run", fetch)
    assert len(backend.list_items()) == 2
    assert [item["ref"] for item in backend.list_items(needs_owner=True)] == refs[-1:]
    assert [item["ref"] for item in backend.list_items(needs_owner=True)] == refs[-1:]
    assert len(backend.list_items()) == 2
    assert requested == [4]


def test_list_items_memo_reuses_unchanged_listing(tmp_path, monkeypatch):
    """WT-16: a tick lists each queue dozens of times off one cached issue
    list; the converted result is reused, and callers get private copies."""
    backend, _raw, conversions, _ = _memo_backend(
        tmp_path, monkeypatch, [_fake_issue(1, "one"), _fake_issue(2, "two")]
    )
    first = backend.list_items()
    assert conversions == [1, 2]
    first[0]["status"] = "mutated by caller"
    second = backend.list_items()
    assert conversions == [1, 2]
    assert [it["status"] for it in second] == ["open", "open"]
    # status/lane are part of the key.
    backend.list_items(status="open")
    assert conversions == [1, 2, 1, 2]


def test_list_items_memo_invalidates_on_new_listing_or_ledger_write(tmp_path, monkeypatch):
    backend, raw, conversions, usage_dir = _memo_backend(
        tmp_path, monkeypatch, [_fake_issue(1, "one")]
    )
    backend.list_items()
    raw["open"] = [_fake_issue(1, "one", body="edited")]  # poller refreshed
    backend.list_items()
    assert conversions == [1, 1]
    # WT-113: a ledger write re-attaches usage to the memoized items; it no
    # longer rebuilds every item of every GitHub queue.
    from watchtower import usage
    assert "token_usage" not in backend.list_items()[0]
    ledger = {"attempts": [], "totals": dict.fromkeys(usage.COUNTERS, None)}
    ledger["totals"]["input"] = 42
    target = usage._location({"ref": backend.list_items()[0]["ref"],
                              "_usage_namespace": f"github:{backend.repo}:{backend.queue}"})
    usage._write(target, {"ref": "GHI-1", "token_usage": ledger})
    os.utime(usage_dir, (time.time() - 30, time.time() - 30))  # a ledger was replaced
    assert backend.list_items()[0]["token_usage"]["totals"]["input"] == 42
    assert conversions == [1, 1]
    # A just-touched dir is not trusted (coarse mtimes): usage is re-attached
    # on every read, still without reconverting.
    os.utime(usage_dir, None)
    ledger["totals"]["input"] = 43
    usage._write(target, {"ref": "GHI-1", "token_usage": ledger})
    os.utime(usage_dir, None)
    assert backend.list_items()[0]["token_usage"]["totals"]["input"] == 43
    backend.list_items()
    assert conversions == [1, 1]


def test_strict_list_items_share_the_conversion_but_reattach_usage(tmp_path, monkeypatch):
    """WT-113: a strict read (claim/close, /api/blocked) gets fresh raw lists
    from _list_issues; with the same lists it reuses the converted items
    instead of rebuilding every issue, and still reads usage ledgers fresh."""
    backend, raw, conversions, usage_dir = _memo_backend(
        tmp_path, monkeypatch, [_fake_issue(1, "one")]
    )
    backend.list_items(strict=True)
    backend.list_items(strict=True)
    backend.list_items()
    assert conversions == [1]
    from watchtower import usage
    ledger = {"attempts": [], "totals": dict.fromkeys(usage.COUNTERS, None)}
    ledger["totals"]["input"] = 7
    target = usage._location({"ref": "GHI-1",
                              "_usage_namespace": f"github:{backend.repo}:{backend.queue}"})
    usage._write(target, {"ref": "GHI-1", "token_usage": ledger})
    # No dir-stamp change at all: a strict read must still see the ledger.
    os.utime(usage_dir, (time.time() - 60, time.time() - 60))
    assert backend.list_items(strict=True)[0]["token_usage"]["totals"]["input"] == 7
    raw["open"] = [_fake_issue(1, "one", body="edited")]  # a fresh fetch
    backend.list_items(strict=True)
    assert conversions == [1, 1]


def test_list_items_memo_expires_when_an_issue_leaves_its_grace_period(tmp_path, monkeypatch):
    import watchtower.github_backend as github_backend

    young = _fake_issue(1, "young")
    young["createdAt"] = github_backend.datetime.now(github_backend.timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    backend, _raw, _conv, _ = _memo_backend(
        tmp_path, monkeypatch, [young], auto_drain=True, grace_s=10
    )
    assert backend.list_items()[0]["auto_eligible"] is False
    (entry,) = github_backend.GitHubIssuesBackend._LIST_ITEMS_MEMO.values()
    assert entry[3] <= time.time() + 10


def test_persisted_list_reparse_keeps_unchanged_lists_identical(tmp_path, monkeypatch):
    """WT-16: every repo's poll rewrites the shared cache file; a re-parse must
    not hand out a new object for a repo whose list did not change, or the
    list_items memo misses on every poll."""
    import watchtower.github_backend as github_backend

    cache = tmp_path / "gh-list-cache.json"
    monkeypatch.setenv("WATCHTOWER_GH_LIST_CACHE_FILE", str(cache))
    importlib.reload(github_backend)
    a, b = [_fake_issue(1, "a")], [_fake_issue(2, "b")]
    cache.write_text(json.dumps({"x:open": {"at": 1, "data": a}, "y:open": {"at": 1, "data": b}}))
    first = github_backend._read_persisted_list_cache()
    cache.write_text(json.dumps({
        "x:open": {"at": 2, "data": a},
        "y:open": {"at": 2, "data": [_fake_issue(2, "b edited")]},
    }))
    os.utime(cache, ns=(time.time_ns(), time.time_ns() + 1_000_000))
    second = github_backend._read_persisted_list_cache()
    assert second["x:open"]["at"] == 2
    assert second["x:open"]["data"] is first["x:open"]["data"]
    assert second["y:open"]["data"] is not first["y:open"]["data"]
    assert second["y:open"]["data"][0]["title"] == "b edited"


def test_missing_checkout_does_not_pause_other_github_lists(tmp_path, monkeypatch):
    _reload_isolated(tmp_path, monkeypatch)
    from watchtower import github_backend as gh
    backend = gh.GitHubIssuesBackend("GHI", repo="test/missing", repo_path=str(tmp_path / "missing"))
    monkeypatch.setattr(backend, "_probe_list_change", lambda *args: (False, ""))
    with pytest.raises(gh.GitHubBackendError, match="checkout missing"):
        backend._list_issues("open", fresh=True)
    assert not gh._gh_backoff_active()[0]


def test_claim_repairs_stale_list_during_backoff(tmp_path, monkeypatch):
    _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    from watchtower import github_backend as gh, health
    repo = "test-owner/test-repo"
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", repo)
    _drainable(config)
    for note in ("live builder", "real work"):
        q.enqueue(project="GHI", note=note, source="test")
    assert len(q.list_items(project="GHI")) == 2
    key = repo + ":open"
    before = dict(gh._read_persisted_list_cache()[key])
    assert q.claim_next("builder", project="GHI")["ref"] == "GHI-1"
    # A full list started before verification finishes late. During a
    # connectivity hold even fresh readers must use the shared snapshot.
    gh._write_persisted_list_entry(key, before)
    monkeypatch.setattr(gh, "_gh_backoff_active", lambda: (True, {}))
    gh._LIST_CACHE.clear()
    items = q.list_items(project="GHI")
    assert items[0]["claimed_by"] == "builder"
    assert health.queue_status("GHI", items)["claimable_depth"] == 1
    entry = gh._read_persisted_list_cache()[key]
    assert entry["stale"] and entry["at"] == before["at"]
    assert "comments" not in next(row for row in entry["data"] if row["number"] == 1)
    assert q.claim_next("other", project="GHI")["ref"] == "GHI-2"
    gh._LIST_CACHE.clear()
    health_row = health.queue_status("GHI", q.list_items(project="GHI"), stuck_minutes=0)
    assert health_row["claimable_depth"] == 0
    assert health_row["in_progress"] == 2
    assert health_row["stuck_reason"] != "claimable"
    assert q.release("GHI-2", session_id="other")["status"] == "open"
    gh._LIST_CACHE.clear()
    assert health.queue_status("GHI", q.list_items(project="GHI"))["claimable_depth"] == 1


def test_claim_next_falls_through_stale_closed_candidate(tmp_path, monkeypatch):
    """OPS-841: a candidate that is open in the listing snapshot but already
    closed by the time claim_by_ref re-reads it (closed between list and
    claim, or served from a lagging list cache) must be skipped in favour of
    the next open candidate -- not fail the whole claim and block the drain.
    When it is the only candidate, claim_next must report a drained queue
    (None) instead of raising."""
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)

    stale = q.enqueue(project="GHI", note="closed behind the listing's back", source="test")
    real = q.enqueue(project="GHI", note="real claimable work", source="test")
    assert stale["ref"] == "GHI-1"
    assert real["ref"] == "GHI-2"

    # Capture the open-shaped snapshot of GHI-1, then close it directly in
    # the fake GitHub state (a concurrent close the listing never saw).
    stale_snapshot = next(
        it for it in q.list_items(project="GHI") if it["ref"] == "GHI-1"
    )
    gh_state = json.loads(state.read_text())
    gh_state["issues"][0]["state"] = "CLOSED"
    gh_state["issues"][0]["closedAt"] = "2026-08-31T00:00:00Z"
    state.write_text(json.dumps(gh_state))

    # Serve the stale listing (GHI-1 still open) to every new backend.
    import watchtower.github_backend as github_backend

    orig_list_items = github_backend.GitHubIssuesBackend.list_items

    def stale_listing(self, *args, **kwargs):
        return [stale_snapshot] + [
            it for it in orig_list_items(self, *args, **kwargs)
            if it.get("ref") != "GHI-1"
        ]

    monkeypatch.setattr(
        github_backend.GitHubIssuesBackend, "list_items", stale_listing
    )

    claimed = q.claim_next("worker-1", project="GHI")
    assert claimed is not None
    assert claimed["ref"] == "GHI-2"
    assert claimed["claimed_by"] == "worker-1"

    # Once the real ticket is claimed too, the stale GHI-1 is the only
    # remaining listing entry: the queue must read as drained, not error.
    assert q.claim_next("worker-2", project="GHI") is None


def test_github_backend_rejects_crossworker_close(tmp_path, monkeypatch):
    _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)

    item = q.enqueue(project="GHI", note="claimed work", source="test")
    q.claim_by_ref(item["ref"], "worker-a")

    with pytest.raises(ValueError, match="claimed by worker-a"):
        q.close(item["ref"], "worker-b", resolution={"summary": "wrong worker"})
    assert q.get(item["ref"])["status"] == "in_progress"


def test_github_backend_imports_issue_title_and_comments_into_worker_text(
    tmp_path, monkeypatch,
):
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _write_fake_issues(state, [
        _fake_issue(
            1,
            "Actual GitHub title",
            body="Original report",
            comments=[{
                "author": {"login": "reporter"},
                "body": "Additional reproduction details",
                "createdAt": "2026-07-02T12:00:00Z",
            }],
        ),
    ])

    item = q.get("GHI-1")

    assert item["title"] == "Actual GitHub title"
    assert "GitHub comments" in item["text"]
    assert "@reporter" in item["text"]
    assert "Additional reproduction details" in item["text"]
    assert any(
        command[:2] == ["issue", "view"] and any("comments" in arg for arg in command)
        for command in json.loads(state.read_text())["commands"]
    )


def test_github_backend_lists_issues_without_requesting_bulk_comments(monkeypatch):
    """A GitHub 503 for nested comments must not make the queue unreadable."""
    import watchtower.github_backend as github_backend

    github_backend._LIST_CACHE.clear()
    backend = github_backend.GitHubIssuesBackend("GHI", repo="owner/repo")
    issue = _fake_issue(1, "Still listable", body="Issue body")
    calls = []

    def fake_run(args, *, check=True):
        calls.append(args)
        if "comments" in args[args.index("--json") + 1].split(","):
            raise github_backend.GitHubBackendError("gh issue list failed: HTTP 503")
        return json.dumps([{key: value for key, value in issue.items() if key != "comments"}])

    monkeypatch.setattr(backend, "_run", fake_run)
    _no_etag_probe(monkeypatch, backend)

    assert backend.list_items() == [backend._issue_to_item(issue)]
    assert all(
        "comments" not in call[call.index("--json") + 1].split(",")
        for call in calls
    )


def test_github_backend_blocks_claimed_ticket_by_documented_ref(tmp_path, monkeypatch):
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)

    item = q.enqueue(project="GHI", note="needs a decision")
    q.claim_by_ref(item["ref"], "worker-1")

    blocked = q.block(
        "GHI-1", session_id="worker-1",
        question="Which rollout should we use?", progress="Both options verified.",
    )

    assert blocked["ref"] == "GHI-1"
    assert blocked["status"] == "in_progress"
    assert blocked["needs_input"] is True
    assert blocked["block_question"] == "Which rollout should we use?"
    assert [event["event"] for event in blocked["history"]] == [
        "claim", "progress", "block",
    ]
    issue = json.loads(state.read_text())["issues"][0]
    assert "needs_input: true" in issue["body"]
    # WT-37: the question is also visible in the issue discussion.
    assert any("Which rollout should we use?" in c["body"] and "Needs input" in c["body"]
               for c in issue["comments"])


def test_block_comment_cannot_be_ingested_as_owner_answer(tmp_path, monkeypatch):
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)
    item = q.enqueue(project="GHI", note="x")
    q.claim_by_ref(item["ref"], "worker-1")
    q.block("GHI-1", session_id="worker-1", question="Reply with OWNER ANSWER: yes/no?")
    issue = json.loads(state.read_text())["issues"][0]
    assert not any("OWNER ANSWER" in c["body"].upper() for c in issue["comments"])


def test_list_blocked_and_active_claims_see_github_backed_tickets(
    tmp_path, monkeypatch,
):
    """Regression guard: list_blocked/list_active_claims used to scan only
    the file-backed store, so they silently returned nothing for a
    github-backed queue. That fed workers.py's blocked-worker-exclusion
    staffing math (WT-129): a live worker holding nothing but a blocked
    github ticket read as fully productive, so its queue could sit at
    "staffed == desired" with a growing unclaimed backlog and never spawn a
    replacement -- exactly the state a real BYM-GH-FINIE queue was found in
    (2/2 desired workers, both blocked, 7 open bugs untouched)."""
    _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)

    blocked_item = q.enqueue(project="GHI", note="needs a decision")
    q.claim_by_ref(blocked_item["ref"], "worker-1")
    q.block("GHI-1", session_id="worker-1", question="A or B?")

    active_item = q.enqueue(project="GHI", note="still being worked")
    q.claim_by_ref(active_item["ref"], "worker-2")

    assert [it["ref"] for it in q.list_blocked(project="GHI")] == ["GHI-1"]
    assert [it["ref"] for it in q.list_active_claims(project="GHI")] == ["GHI-2"]
    # No-project form (what workers.py's reconciler actually calls) must see
    # it too, not just the project-scoped form.
    assert any(it["ref"] == "GHI-1" for it in q.list_blocked())
    assert any(it["ref"] == "GHI-2" for it in q.list_active_claims())


def test_github_backend_answer_posts_comment_and_keeps_claim_with_session(
    tmp_path, monkeypatch,
):
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)

    item = q.enqueue(project="GHI", note="needs a decision")
    q.claim_by_ref(item["ref"], "worker-1", session_uuid="session-abc")
    q.block("GHI-1", session_id="worker-1", question="A or B?")

    answered = q.answer("GHI-1", "Go with A", session_id="human-1")

    assert answered["ref"] == "GHI-1"
    assert answered["status"] == "in_progress"
    assert answered["needs_input"] is False
    assert answered["claimed_session_id"] == "session-abc"
    assert [event["event"] for event in answered["history"]] == [
        "claim", "block", "answer",
    ]

    issue = json.loads(state.read_text())["issues"][0]
    assert "needs_input: false" in issue["body"]
    assert any(
        isinstance(c, dict) and _comment_text(c) == "Go with A"
        for c in issue["comments"]
    )
    assert any(
        command[:2] == ["issue", "comment"]
        for command in json.loads(state.read_text())["commands"]
    )


def test_github_answer_grace_holds_off_the_orphan_sweep(tmp_path, monkeypatch):
    """OPS-200: a fresh answer on a GitHub-backed ticket must get the same
    answer grace as a file-backed one, or the sweep hands the ticket to a
    second worker while the resumed session applies the answer."""
    import subprocess

    import watchtower.workers as workers

    _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)
    item = q.enqueue(project="GHI", note="needs a decision")
    q.claim_by_ref(item["ref"], "worker-1", session_uuid="session-abc")
    q.block(item["ref"], session_id="worker-1", question="A or B?")
    dead = subprocess.Popen(["true"])
    dead.wait()
    workers.record_worker(dead.pid, "GHI", "codex", "worker-1",
                          repo_path=str(tmp_path), session_id="session-abc")

    answered = q.answer(item["ref"], "Go with A", session_id="human-1")

    assert answered["answered_at"]
    assert workers.requeue_orphaned_tickets(grace_s=0, answer_grace_s=300) == []
    assert q.get(item["ref"])["status"] == "in_progress"


def test_github_backend_answer_releases_claim_without_session(tmp_path, monkeypatch):
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)

    item = q.enqueue(project="GHI", note="needs a decision")
    q.claim_by_ref(item["ref"], "worker-1")
    q.block("GHI-1", session_id="worker-1", question="A or B?")

    answered = q.answer("GHI-1", "Go with B", session_id="human-1")

    assert answered["ref"] == "GHI-1"
    assert answered["status"] == "open"
    assert answered["needs_input"] is False
    assert answered.get("claimed_by") is None
    assert [event["event"] for event in answered["history"]] == [
        "claim", "block", "answer", "reopen",
    ]

    issue = json.loads(state.read_text())["issues"][0]
    assert issue["state"] == "OPEN"
    assert "watchtower:in-progress" not in issue["labels"]
    assert any(
        isinstance(c, dict) and _comment_text(c) == "Go with B"
        for c in issue["comments"]
    )


# --- Owner-answer ingestion (WATCHTOWER-5) -------------------------------

def _add_issue_comment(state_path, number, login, body):
    """Append a raw comment (as if typed on GitHub) to the fake gh state."""
    data = json.loads(state_path.read_text())
    for issue in data["issues"]:
        if int(issue["number"]) == int(number):
            issue.setdefault("comments", []).append(
                {"author": {"login": login}, "body": body}
            )
            # GitHub bumps an issue's updated_at when a comment is posted --
            # the property `_list_probe_path` relies on to make the ETag probe
            # notice comments, and the one the owner-answer sweep now uses to
            # decide a blocked ticket is worth re-reading. The fake has to
            # model it or those paths are tested against a repo that never
            # appears to move.
            # Strictly greater than whatever is there: GitHub's updated_at has
            # second resolution, and a test that blocks and comments inside the
            # same second would otherwise model an issue that never moved.
            stamp = datetime.now(timezone.utc).replace(microsecond=0)
            prev = issue.get("updatedAt")
            if prev:
                prev_dt = datetime.strptime(prev, "%Y-%m-%dT%H:%M:%SZ").replace(
                    tzinfo=timezone.utc
                )
                stamp = max(stamp, prev_dt + timedelta(seconds=1))
            issue["updatedAt"] = stamp.strftime("%Y-%m-%dT%H:%M:%SZ")
    state_path.write_text(json.dumps(data, indent=2))


def _view_count(state_path, number):
    """How many `gh issue view <number>` calls the fake gh has served.

    `gh issue view` is a GraphQL read, so this is the quota meter for the
    owner-answer sweep.
    """
    commands = json.loads(state_path.read_text())["commands"]
    return sum(
        1 for c in commands
        if c[:2] == ["issue", "view"] and str(c[2]) == str(number)
    )


def _setup_blocked_github_ticket(tmp_path, monkeypatch, *, with_session):
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)
    item = q.enqueue(project="GHI", note="needs a decision")
    if with_session:
        q.claim_by_ref(item["ref"], "worker-1", session_uuid="session-abc")
    else:
        q.claim_by_ref(item["ref"], "worker-1")
    q.block("GHI-1", session_id="worker-1", question="A or B?")
    return state, config, q


def test_ingest_owner_answer_requeues_blocked_ticket_without_session(
    tmp_path, monkeypatch,
):
    """A repo-owner comment carrying the marker clears the block and, with no
    resumable session, requeues the ticket -- the WATCHTOWER-5 gap."""
    import watchtower.github_backend as github_backend

    state, config, q = _setup_blocked_github_ticket(
        tmp_path, monkeypatch, with_session=False
    )
    _add_issue_comment(state, 1, "test-owner", "OWNER ANSWER: go with A")

    backend = q._github_backend_for_project("GHI")
    updated = backend.ingest_owner_answer("GHI-1")

    assert updated is not None
    assert updated["needs_input"] is False
    assert updated["status"] == "open"          # requeued for a fresh worker
    assert updated.get("claimed_by") is None
    assert [e["event"] for e in updated["history"]] == [
        "claim", "block", "answer", "reopen",
    ]
    issue = json.loads(state.read_text())["issues"][0]
    assert "ingested_answer_keys" in issue["body"]
    # The owner's own comment must NOT be echoed back as a duplicate; only the
    # best-effort "[watchtower] Ingested owner answer" ack is added.
    watchtower_comments = [
        c for c in issue["comments"]
        if isinstance(c, dict) and c.get("author", {}).get("login") == "watchtower"
        and "Ingested owner answer" in c.get("body", "")
    ]
    assert len(watchtower_comments) == 1
    assert "Ingested owner answer" in watchtower_comments[0]["body"]
    assert "requeued" in watchtower_comments[0]["body"]


def test_ingest_owner_answer_keeps_claim_when_session_resumable(
    tmp_path, monkeypatch,
):
    """With a resumable session the block clears but the claim is kept, so the
    live worker resumes rather than the ticket being requeued."""
    state, config, q = _setup_blocked_github_ticket(
        tmp_path, monkeypatch, with_session=True
    )
    _add_issue_comment(state, 1, "test-owner", "OWNER ANSWER: proceed")

    backend = q._github_backend_for_project("GHI")
    updated = backend.ingest_owner_answer("GHI-1")

    assert updated is not None
    assert updated["needs_input"] is False
    assert updated["status"] == "in_progress"
    assert updated["claimed_session_id"] == "session-abc"
    assert [e["event"] for e in updated["history"]] == ["claim", "block", "answer"]
    issue = json.loads(state.read_text())["issues"][0]
    ack = [
        c for c in issue["comments"]
        if isinstance(c, dict) and c.get("author", {}).get("login") == "watchtower"
        and "Ingested owner answer" in c.get("body", "")
    ]
    assert len(ack) == 1 and "resume" in ack[0]["body"]


def test_ingest_owner_answer_is_idempotent(tmp_path, monkeypatch):
    """The same owner comment can never clear a block twice."""
    import watchtower.github_backend as github_backend

    state, config, q = _setup_blocked_github_ticket(
        tmp_path, monkeypatch, with_session=True
    )
    _add_issue_comment(state, 1, "test-owner", "OWNER ANSWER: proceed")

    backend = q._github_backend_for_project("GHI")
    assert backend.ingest_owner_answer("GHI-1") is not None
    # Second sweep: block already cleared -> nothing to do.
    assert backend.ingest_owner_answer("GHI-1") is None

    # Even if the ticket is somehow blocked again while the SAME comment sits
    # there, the recorded key prevents a re-trigger (the direct idempotency
    # guarantee, independent of needs_input clearing).
    q.block("GHI-1", session_id="worker-1", question="again?")
    assert backend.ingest_owner_answer("GHI-1") is None
    # exactly one 'answer' event across the whole history
    hist = backend.get("GHI-1")["history"]
    assert [e["event"] for e in hist].count("answer") == 1


def test_ingest_owner_answer_ignores_nonowner_and_unmarked(tmp_path, monkeypatch):
    """A non-owner comment, or an owner comment without the marker, is ignored."""
    state, config, q = _setup_blocked_github_ticket(
        tmp_path, monkeypatch, with_session=False
    )
    _add_issue_comment(state, 1, "random-contributor", "OWNER ANSWER: do X")
    _add_issue_comment(state, 1, "test-owner", "looks good, thanks!")

    backend = q._github_backend_for_project("GHI")
    assert backend.ingest_owner_answer("GHI-1") is None
    assert backend.get("GHI-1")["needs_input"] is True


# BECKY-5227's worker note, verbatim (IC_kwDOQ6EXIs8AAAAB2KhZDQ).
_WT175_NOTE = (
    "Recheck of d684e414069a (REPO-FIXER-2102): the owner wait still applies. The commit is "
    "on origin/next but not in production (live build d199fa07dc9c). It adds terms to explicit "
    "sales only. PaymentMatchingEngine passes terms for generated single sessions only when an "
    "order or purchase intent exists, so payments matched by amount alone still get no expiry. "
    "The regression test 'keeps amount-only payments unexpired without a disclosed purchase "
    "term' passes. That preserves the current behavior pending a decision; it does not answer "
    "[Q2111:direct-credit-expiry], and no owner answer was found. Release of the commit is "
    "tracked on BECKY-5222.")


def _post_as_owner_login(state, backend, text, by):
    """`wt comment` through the owner's gh login, as every worker posts."""
    backend.comment("GHI-1", text, by=by, session_id="w9" if by == "worker" else "")
    data = json.loads(state.read_text())
    comment = data["issues"][0]["comments"][-1]
    assert "watchtower-entry" in comment["body"]
    comment["author"] = {"login": "test-owner"}
    state.write_text(json.dumps(data))


@pytest.mark.parametrize("by,text", [
    ("worker", _WT175_NOTE),
    ("human", _WT175_NOTE),   # `wt comment` without --by records a human
    ("worker", "OWNER ANSWER: approved"),
    ("system", "OWNER ANSWER: approved"),
])
def test_worker_note_is_never_ingested_as_owner_answer(tmp_path, monkeypatch, by, text):
    """WT-175: a note posted through the owner's login cleared a money block."""
    state, _config, q = _setup_blocked_github_ticket(
        tmp_path, monkeypatch, with_session=False)
    backend = q._github_backend_for_project("GHI")
    _post_as_owner_login(state, backend, text, by)

    assert backend.ingest_owner_answer("GHI-1") is None
    item = backend.get("GHI-1")
    assert item["needs_input"] is True
    assert item["block_question"] == "A or B?"
    assert "answer" not in [e["event"] for e in item["history"]]

    # A genuine answer beside the note still lands.
    _add_issue_comment(state, 1, "test-owner", "OWNER ANSWER: go with A")
    updated = backend.ingest_owner_answer("GHI-1")
    assert updated["needs_input"] is False
    answer = next(e for e in updated["history"] if e["event"] == "answer")
    assert answer["text"] == "OWNER ANSWER: go with A"


@pytest.mark.parametrize("body", [
    "[watchtower] Ingested owner answer (IC_1); requeued.",
    "[watchtower] note\n\nOWNER ANSWER: approved",
    "WatchTower resolution: Done\n\nOwner answer: yes",
    "OWNER ANSWER: yes\n\n<!-- watchtower-entry: 0123456789abcdef -->",
    "- Owner answer: yes",
    "> OWNER ANSWER: yes",
    "Owner answered Q1 yesterday",
])
def test_machine_or_quoted_owner_answer_is_ignored(tmp_path, monkeypatch, body):
    state, _config, q = _setup_blocked_github_ticket(
        tmp_path, monkeypatch, with_session=False)
    _add_issue_comment(state, 1, "test-owner", body)
    backend = q._github_backend_for_project("GHI")
    assert backend.ingest_owner_answer("GHI-1") is None
    assert backend.get("GHI-1")["needs_input"] is True


@pytest.mark.parametrize("body", [
    "Owner answer to the blocking questions:\n\n1) Mirror it",
    "**OWNER ANSWER (tracking question):** keep it",
    "## Owner answers to the shaping questions",
    "Thanks.\r\nOWNER ANSWER: yes",
])
def test_owner_answer_forms_seen_in_production_still_ingest(tmp_path, monkeypatch, body):
    state, _config, q = _setup_blocked_github_ticket(
        tmp_path, monkeypatch, with_session=False)
    _add_issue_comment(state, 1, "test-owner", body)
    updated = q._github_backend_for_project("GHI").ingest_owner_answer("GHI-1")
    assert updated is not None and updated["needs_input"] is False


def test_human_wt_comment_answer_still_ingests(tmp_path, monkeypatch):
    state, _config, q = _setup_blocked_github_ticket(
        tmp_path, monkeypatch, with_session=False)
    backend = q._github_backend_for_project("GHI")
    _post_as_owner_login(state, backend, "OWNER ANSWER: go with A", "human")
    updated = backend.ingest_owner_answer("GHI-1")
    assert updated is not None and updated["needs_input"] is False


def test_poll_owner_answers_once_sweeps_blocked_tickets(tmp_path, monkeypatch):
    """The module sweep enumerates github queues, finds blocked tickets, and
    ingests owner answers -- the path wired into the daemon poller."""
    import watchtower.github_backend as github_backend

    state, config, q = _setup_blocked_github_ticket(
        tmp_path, monkeypatch, with_session=False
    )
    _add_issue_comment(state, 1, "test-owner", "OWNER ANSWER: ship it")

    github_backend.poll_owner_answers_once()

    assert q.get("GHI-1")["needs_input"] is False
    assert q.get("GHI-1")["status"] == "open"


def test_poll_owner_answers_skips_quiet_blocked_ticket(tmp_path, monkeypatch):
    """A blocked ticket nobody has touched costs ONE live `gh issue view`, not
    one per sweep.

    `ingest_owner_answer` must fetch comments before it can tell there is
    nothing to ingest, so the sweep used to spend a GraphQL read per blocked
    ticket every few seconds forever -- measured at ~1,800 points/hour against
    a 5,000/hour quota from two stuck tickets
    (docs/github-quota-exhaustion-2026-09-02.md).
    """
    import watchtower.github_backend as github_backend

    state, _config, _q = _setup_blocked_github_ticket(
        tmp_path, monkeypatch, with_session=False
    )

    base = _view_count(state, 1)
    github_backend.poll_owner_answers_once()
    first = _view_count(state, 1)
    for _ in range(5):
        github_backend.poll_owner_answers_once()
    later = _view_count(state, 1)

    assert first - base == 1     # the sweep pays for one look
    assert later == first        # nothing moved, so nothing more is spent


def test_poll_owner_answers_reads_again_once_the_issue_moves(tmp_path, monkeypatch):
    """The throttle is keyed on the snapshot's updated_at, so a real owner
    answer is still ingested -- the WATCHTOWER-5 guarantee survives."""
    import watchtower.github_backend as github_backend

    state, _config, q = _setup_blocked_github_ticket(
        tmp_path, monkeypatch, with_session=False
    )

    github_backend.poll_owner_answers_once()   # quiet sweep records the probe
    _add_issue_comment(state, 1, "test-owner", "OWNER ANSWER: ship it")
    # The sweep reads updated_at from the list snapshot, so it only sees the
    # comment once that snapshot refreshes -- within `_LIST_FETCH_MIN_INTERVAL_S`
    # in production, immediately here.
    github_backend._LIST_CACHE.clear()
    github_backend.refresh_persisted_list_cache("test-owner/test-repo")
    github_backend.poll_owner_answers_once()

    assert q.get("GHI-1")["needs_input"] is False
    assert q.get("GHI-1")["status"] == "open"


def test_owner_answer_probe_due_tracks_movement_and_backstops(tmp_path, monkeypatch):
    """The gate itself: quiet is skipped, movement re-reads, and an unchanged
    timestamp is never trusted past the backstop."""
    import watchtower.github_backend as gb

    gb._owner_answer_probes.clear()

    assert gb._owner_answer_probe_due("repo#1", "T1", 1000.0) is True   # first look
    assert gb._owner_answer_probe_due("repo#1", "T1", 1010.0) is False  # quiet
    assert gb._owner_answer_probe_due("repo#1", "T2", 1020.0) is True   # moved
    assert gb._owner_answer_probe_due("repo#1", "T2", 1025.0) is False
    # A frozen or missing timestamp must degrade to the old always-read
    # behaviour at a bounded rate, never to "silently never ingest again".
    assert gb._owner_answer_probe_due(
        "repo#1", "T2", 1025.0 + gb._OWNER_ANSWER_MAX_QUIET_S
    ) is True
    assert gb._owner_answer_probe_due("repo#2", "", 2000.0) is True
    assert gb._owner_answer_probe_due("repo#2", "", 2001.0) is True


def test_prune_owner_answer_probes_drops_unblocked_tickets(tmp_path, monkeypatch):
    """Entries for tickets that stopped being blocked must not accumulate over
    a daemon lifetime measured in weeks."""
    import watchtower.github_backend as gb

    gb._owner_answer_probes.clear()
    gb._owner_answer_probe_due("repo#stale", "T1", 1000.0)
    gb._owner_answer_probe_due("repo#live", "T1", 5000.0)

    gb._prune_owner_answer_probes(5000.0 + gb._OWNER_ANSWER_MAX_QUIET_S)

    assert "repo#stale" not in gb._owner_answer_probes
    assert "repo#live" in gb._owner_answer_probes


def test_github_backend_comment_posts_issue_comment_and_records_history(
    tmp_path, monkeypatch,
):
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)

    item = q.enqueue(project="GHI", note="needs a decision")
    q.claim_by_ref(item["ref"], "worker-1")

    commented = q.comment("GHI-1", "Heads up: checking dependencies.", session_id="human-1")

    assert commented["ref"] == "GHI-1"
    assert commented["status"] == "in_progress"
    assert [event["event"] for event in commented["history"]] == ["claim", "comment"]

    issue = json.loads(state.read_text())["issues"][0]
    assert any(
        isinstance(c, dict) and _comment_text(c) == "Heads up: checking dependencies."
        for c in issue["comments"]
    )


def test_cli_answer_and_comment_resolve_github_backed_refs(tmp_path, monkeypatch, capsys):
    # cmd_claim reads these from the real environment to attribute the
    # claiming session (cli.py's session_uuid lookup). Left unset, a claim
    # made inside a live Claude/Codex session picks up that session's real
    # id, and the comment/answer calls below then deliver a real
    # "[WATCHTOWER] ..." message into that live session instead of staying
    # inside the test's isolated queue state.
    monkeypatch.delenv("CLAUDE_CODE_SESSION_ID", raising=False)
    monkeypatch.delenv("CODEX_THREAD_ID", raising=False)
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, _q = _reload_isolated(tmp_path, monkeypatch)
    from watchtower.cli import main

    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)

    assert main(["add", "-q", "GHI", "--title", "blocked work", "--note", "blocked"]) == 0
    assert main(["claim", "-q", "GHI", "--worker", "cli-worker"]) == 0
    assert main([
        "block", "GHI-1", "--worker", "cli-worker",
        "--question", "Which path?",
    ]) == 0

    assert main([
        "comment", "GHI-1", "--by", "human",
        "--worker", "cli-worker", "Adding context before the answer.",
    ]) == 0
    out = capsys.readouterr().out
    assert "COMMENTED: GHI-1" in out

    assert main([
        "answer", "GHI-1", "--worker", "cli-worker", "Take path A",
    ]) == 0
    out = capsys.readouterr().out
    assert "ANSWERED: GHI-1" in out

    issue = json.loads(state.read_text())["issues"][0]
    assert any(
        isinstance(c, dict) and _comment_text(c) == "Take path A"
        for c in issue["comments"]
    )


def test_cli_can_configure_and_use_github_backend(tmp_path, monkeypatch, capsys):
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, _q = _reload_isolated(tmp_path, monkeypatch)
    from watchtower.cli import main

    assert main([
        "set", "-q", "GHCLI",
        "--backend", "github",
        "--github-repo", "test-owner/test-repo",
    ]) == 0
    _drainable(config, "GHCLI")
    assert main([
        "add", "-q", "GHCLI",
        "--title", "CLI issue",
        "--note", "from cli",
    ]) == 0
    out = capsys.readouterr().out
    assert "FILED: GHCLI-1" in out

    assert main(["claim", "-q", "GHCLI", "--worker", "cli-worker"]) == 0
    out = capsys.readouterr().out
    assert "CLAIMED: GHCLI-1:cli-issue -> cli-worker" in out

    assert main([
        "close", "GHCLI-1",
        "--worker", "cli-worker",
        "--summary", "closed via gh",
        "--no-code",
    ]) == 0
    out = capsys.readouterr().out
    assert "CLOSED: GHCLI-1" in out

    gh_state = json.loads(state.read_text())
    commands = [" ".join(c) for c in gh_state["commands"]]
    assert any(c.startswith("issue create") for c in commands)
    # gh takes flags before the positional, and the body transport puts
    # --body-file - (recorded as --body) right after `issue edit` (WT-40).
    assert any(
        c[:2] == ["issue", "edit"] and c[4] == "1"
        and " --add-assignee @me" in " ".join(c[5:])
        for c in gh_state["commands"]
    )
    assert any(c.startswith("issue close 1") for c in commands)


def test_cli_edit_text_replaces_github_issue_body_and_preserves_metadata(
    tmp_path, monkeypatch, capsys,
):
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    item = q.enqueue(
        project="GHI",
        note="short summary",
        text="original body",
        priority="p1",
    )
    from watchtower.cli import main

    assert main(["edit", item["ref"], "--text", "replacement body"]) == 0
    capsys.readouterr()

    edited = q.get(item["ref"])
    assert edited["text"] == "replacement body"
    assert edited["note"] == "short summary"
    assert edited["priority"] == "p1"
    issue_body = json.loads(state.read_text())["issues"][0]["body"]
    assert issue_body.startswith("replacement body\n\n<!-- watchtower\n")
    assert "original body" not in issue_body


def test_cli_edit_gates_on_github_queue_are_kept_not_dropped(
    tmp_path, monkeypatch, capsys,
):
    """Regression for OPS-201: `wt edit --gate` printed EDITED while the issue
    metadata kept no gates, so a plan-gated workflow silently never started.
    Since OPS-204 every gate is kept (sidecar); EDITED must mean it was."""
    _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    item = q.enqueue(project="GHI", note="short summary", text="body")
    from watchtower.cli import main

    assert main(["edit", item["ref"], "--gate", "plan", "--gate", "verify"]) == 0
    assert "EDITED" in capsys.readouterr().out
    assert q.get(item["ref"])["gates"] == ["plan", "verify"]


def test_enqueue_refuses_unstorable_fields_on_github_queue(tmp_path, monkeypatch):
    _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")

    with pytest.raises(ValueError, match="local queue"):
        q.enqueue(project="GHI", note="gated", gates=["verify"], accept_line="X holds")
    assert q.list_items(project="GHI") == []


def test_github_backend_ignores_legacy_queue_label_for_a_single_queue_repo(tmp_path, monkeypatch):
    """The `watchtower:<QUEUE>` whitelist is inert: with one queue on a repo,
    a plain issue nobody labelled is as workable as a labelled one."""
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)
    _write_fake_issues(state, [
        _fake_issue(1, "Plain GitHub issue"),
        _fake_issue(2, "Legacy-labelled issue", labels=["watchtower:GHI"]),
    ])

    items = q.list_items(project="GHI")
    assert [it["ref"] for it in items] == ["GHI-1", "GHI-2"]
    assert {it["ref"]: it["claimable"] for it in items} == {
        "GHI-1": True,
        "GHI-2": True,
    }

    assert q.claim_next("worker-1", project="GHI")["ref"] == "GHI-1"
    assert q.claim_next("worker-2", project="GHI")["ref"] == "GHI-2"
    assert q.claim_next("worker-3", project="GHI") is None


def test_github_backend_still_partitions_a_repo_shared_by_two_queues(tmp_path, monkeypatch):
    """The one job the legacy label keeps: when 2+ queues point at the same
    repo it is the only thing that can say which issue belongs to which."""
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    for name in ("GHA", "GHB"):
        config.set_backend(name, "github")
        config.set_github_repo(name, "owner/shared")
        config.set_auto_drain(name, True)
        config.set_grace_s(name, 0)
    _write_fake_issues(state, [
        _fake_issue(1, "Unlabelled — belongs to neither", labels=[]),
        _fake_issue(2, "Queue A work", labels=["watchtower:GHA"]),
        _fake_issue(3, "Queue B work", labels=["watchtower:GHB"]),
    ])

    assert [it["ref"] for it in q.list_items(project="GHA")] == ["GHA-2"]
    assert [it["ref"] for it in q.list_items(project="GHB")] == ["GHB-3"]
    assert q.count_claimable(project="GHA") == 1
    assert q.claim_next("worker-a", project="GHA")["ref"] == "GHA-2"
    assert q.claim_next("worker-a2", project="GHA") is None


def test_queue_label_config_overrides_the_partition_label(tmp_path, monkeypatch):
    """A per-queue `queue_label` replaces `watchtower:<QUEUE>` for membership,
    creation, and run-requests; a queue without one keeps the default."""
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    for name in ("GHA", "GHB"):
        config.set_backend(name, "github")
        config.set_github_repo(name, "owner/shared")
        config.set_auto_drain(name, True)
        config.set_grace_s(name, 0)
    config.set_queue_label("GHA", "team-a")
    assert config.queue_label("GHA") == "team-a"
    assert config.queue_label("GHB") == "watchtower:GHB"
    _write_fake_issues(state, [
        _fake_issue(1, "Old default label for A", labels=["watchtower:GHA"]),
        _fake_issue(2, "Custom label for A", labels=["team-a"]),
        _fake_issue(3, "Default label for B", labels=["watchtower:GHB"]),
    ])

    a_items = q.list_items(project="GHA")
    assert [it["ref"] for it in a_items] == ["GHA-2"]
    assert a_items[0]["watchtower_label"] == "team-a"
    assert [it["ref"] for it in q.list_items(project="GHB")] == ["GHB-3"]

    created = q.enqueue(project="GHA", note="New A ticket", source="test")
    assert "team-a" in json.loads(state.read_text())["issues"][-1]["labels"]
    assert "watchtower:GHA" not in json.loads(state.read_text())["issues"][-1]["labels"]
    assert created["watchtower_label"] == "team-a"

    config.set_queue_label("GHA", "")
    assert config.queue_label("GHA") == "watchtower:GHA"
    assert "queue_label" not in config.get_queue_config("GHA")


def _shared_repo_queues(config, catch_all="GHC", labelled=(("GHA", "team-a"), ("GHB", None))):
    for name in [n for n, _ in labelled] + [catch_all]:
        config.set_backend(name, "github")
        config.set_github_repo(name, "owner/shared")
        config.set_auto_drain(name, True)
        config.set_grace_s(name, 0)
    for name, label in labelled:
        if label:
            config.set_queue_label(name, label)
    config.set_queue_label(catch_all, "*")


def test_catch_all_queue_owns_every_issue_no_sibling_claims(tmp_path, monkeypatch):
    """`queue_label: "*"` = everything on the shared repo that no OTHER queue's
    label (custom or default `watchtower:<Q>`) already claims."""
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    _shared_repo_queues(config)
    assert config.is_catch_all("GHC") and not config.is_catch_all("GHA")
    _write_fake_issues(state, [
        _fake_issue(1, "Unlabelled", labels=[]),
        _fake_issue(2, "Only a plain label", labels=["bug"]),
        _fake_issue(3, "A's custom label", labels=["team-a"]),
        _fake_issue(4, "B's default label", labels=["watchtower:GHB"]),
        _fake_issue(5, "Claimed by both siblings", labels=["team-a", "watchtower:GHB"]),
    ])

    assert [it["ref"] for it in q.list_items(project="GHC")] == ["GHC-1", "GHC-2"]
    # The labelled queues are unchanged: still exactly their own slice.
    assert [it["ref"] for it in q.list_items(project="GHA")] == ["GHA-3", "GHA-5"]
    assert [it["ref"] for it in q.list_items(project="GHB")] == ["GHB-4", "GHB-5"]
    assert q.claim_next("worker-c", project="GHC")["ref"] == "GHC-1"


def test_catch_all_files_and_runs_without_creating_a_star_label(tmp_path, monkeypatch):
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    _shared_repo_queues(config)
    _write_fake_issues(state, [_fake_issue(1, "Plain")])

    q.enqueue(project="GHC", note="filed via catch-all", source="test")
    issues = json.loads(state.read_text())["issues"]
    assert issues[-1]["labels"] == []
    q.mark_runnable("GHC-1")
    labels = json.loads(state.read_text())["issues"][0]["labels"]
    assert "*" not in labels and "watchtower:play" in labels
    # ...and the file is still the catch-all's, since it has no sibling label.
    assert {it["ref"] for it in q.list_items(project="GHC")} == {"GHC-1", "GHC-2"}


def test_a_repo_can_have_only_one_catch_all(tmp_path, monkeypatch):
    config, _q = _reload_isolated(tmp_path, monkeypatch)
    _shared_repo_queues(config)
    config.set_backend("GHD", "github")
    config.set_github_repo("GHD", "owner/shared")
    with pytest.raises(ValueError, match="already the catch-all"):
        config.set_queue_label("GHD", "*")
    assert "queue_label" not in config.get_queue_config("GHD")
    # A different repo is independent.
    config.set_github_repo("GHD", "owner/elsewhere")
    config.set_queue_label("GHD", "*")
    assert config.is_catch_all("GHD")


def test_catch_all_alone_on_a_repo_sees_everything(tmp_path, monkeypatch):
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHC", "github")
    config.set_github_repo("GHC", "owner/solo")
    config.set_queue_label("GHC", "*")
    _write_fake_issues(state, [_fake_issue(1, "Any"), _fake_issue(2, "Other", labels=["x"])])
    assert [it["ref"] for it in q.list_items(project="GHC")] == ["GHC-1", "GHC-2"]


def test_queue_label_rejects_values_gh_would_mangle(tmp_path, monkeypatch, capsys):
    config, _q = _reload_isolated(tmp_path, monkeypatch)
    from watchtower.cli import main

    for bad in ("a,b", "x" * 51, "watchtower:play"):
        with pytest.raises(ValueError):
            config.set_queue_label("GHI", bad)
    assert "queue_label" not in config.get_queue_config("GHI")

    assert main(["config", "-q", "GHI", "--queue-label", "BYM"]) == 0
    assert "queue_label=BYM" in capsys.readouterr().out
    assert config.queue_label("GHI") == "BYM"
    assert main(["config", "-q", "GHI", "--queue-label", "a,b"]) == 1


def test_github_backend_lists_issues_closed_within_last_14_days(tmp_path, monkeypatch):
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")

    now = datetime.now(timezone.utc)
    recent = _fake_issue(1, "Recently completed")
    recent["state"] = "CLOSED"
    recent["closedAt"] = (now - timedelta(days=13)).strftime("%Y-%m-%dT%H:%M:%SZ")
    old = _fake_issue(2, "Old completion")
    old["state"] = "CLOSED"
    old["closedAt"] = (now - timedelta(days=15)).strftime("%Y-%m-%dT%H:%M:%SZ")
    open_issue = _fake_issue(3, "Still open")
    _write_fake_issues(state, [recent, old, open_issue])

    assert [it["ref"] for it in q.list_items(project="GHI")] == [
        "GHI-1", "GHI-3",
    ]
    assert [it["ref"] for it in q.list_items(project="GHI", status="closed")] == [
        "GHI-1",
    ]
    assert q.list_items(project="GHI", status="closed")[0]["claimable"] is False

    commands = json.loads(state.read_text())["commands"]
    closed_lists = [
        command for command in commands
        if command[:2] == ["issue", "list"] and "closed" in command
    ]
    assert closed_lists
    assert any(
        arg.startswith("closed:>=")
        for arg in closed_lists[0]
    )


@pytest.mark.parametrize("auto_drain", [False, True])
@pytest.mark.parametrize("opted_out", [False, True])
def test_github_add_run_bypasses_grace_without_changing_policy(tmp_path, monkeypatch, auto_drain, opted_out):
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    config.set_auto_drain("GHI", auto_drain)
    import watchtower.cli as cli
    import watchtower.workers as workers
    importlib.reload(cli)
    dispatched = []

    if opted_out:
        enqueue = q.enqueue

        def enqueue_opted_out(**kwargs):
            item = enqueue(**kwargs)
            data = json.loads(state.read_text())
            data["issues"][0]["labels"].append("watchtower:no-auto-drain")
            state.write_text(json.dumps(data))
            return item

        monkeypatch.setattr(q, "enqueue", enqueue_opted_out)

    def dispatch(queue, ref):
        item = q.get(ref)
        assert item["run_requested"] is True
        assert item["manual_eligible"] is True
        assert item["no_auto_drain"] is opted_out
        assert item["auto_eligible"] is False  # new issue still inside grace
        assert item["claimable"] is True
        dispatched.append((queue, ref))
        return "immediate dispatch"

    monkeypatch.setattr(workers, "dispatch_after_enqueue", dispatch)
    assert cli.main(["add", "-q", "GHI", "--title", "Run during grace", "--run"]) == 0
    assert dispatched == [("GHI", "GHI-1")]
    assert "watchtower:play" in json.loads(state.read_text())["issues"][0]["labels"]
    assert config.auto_drain("GHI") is auto_drain
    assert config.grace_s("GHI") == 180


def test_github_backend_refuses_direct_claim_until_a_run_is_requested(tmp_path, monkeypatch):
    """With drain off nothing is auto-eligible, so a targeted claim is refused
    — but pressing run (mark_runnable) overrides that, no whitelist involved."""
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _write_fake_issues(state, [_fake_issue(1, "Plain GitHub issue")])

    with pytest.raises(ValueError, match="not eligible to run"):
        q.claim_by_ref("GHI-1", "worker-1")

    marked = q.mark_runnable("GHI-1")
    assert marked["run_requested"] is True
    assert marked["manual_eligible"] is True
    assert marked["claimable"] is True
    assert "watchtower:play" in json.loads(state.read_text())["issues"][0]["labels"]
    # The inert label is never written any more.
    assert "watchtower:GHI" not in json.loads(state.read_text())["issues"][0]["labels"]

    claimed = q.claim_by_ref("GHI-1", "worker-1")
    assert claimed["status"] == "in_progress"


def test_github_coordinator_reservation_survives_legacy_lease_recovery(tmp_path, monkeypatch):
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    from watchtower import liveness as lv
    from watchtower.cli import main

    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)
    _write_fake_issues(state, [_fake_issue(1, "Coordinator only", labels=["watchtower:play"])])
    ref = "GHI-1"
    coordinator = "a1d16cf8-5ca7-4d35-92bd-9871d3426245"
    backend = q._github_backend_for_project("GHI")
    legacy = q.claim_by_ref(ref, "builder")
    assert not legacy.get("claim_proc")
    assert main(["edit", ref, "--claim-for", "a1d16cf8"]) == 1
    assert main(["edit", ref, "--claim-for", coordinator]) == 0
    reserved = q.get(ref)
    assert reserved["claimed_by"] == "builder"
    assert reserved["claim_for"] == coordinator
    assert reserved["no_auto_drain"] and not reserved["run_requested"]

    # An older client or GitHub's label picker can reintroduce play.
    backend._run(["issue", "edit", "1", *backend._repo_args(), "--add-label", "watchtower:play"])
    current = q.get(ref)
    monkeypatch.setattr(lv, "_store_activity", lambda item: 0)
    monkeypatch.setattr(lv, "_file_activity", lambda item, ctx: 0)
    monkeypatch.setattr(lv.ResolverContext, "ps", lambda ctx: [])
    monkeypatch.setattr(lv, "claim_owner", lambda item, ctx: lv.Verdict("unproven", "", "legacy", None))
    reopened = q.recover_claim(ref, expect=lv._expect(current, {ref: current}),
                               action="reopen", reason="legacy claim lease expired")
    assert reopened["status"] == "open"
    assert reopened["claim_for"] == coordinator
    assert reopened["no_auto_drain"] and not reopened["run_requested"]

    backend._run(["issue", "edit", "1", *backend._repo_args(), "--add-label", "watchtower:play"])
    assert q.count_claimable(project="GHI") == q.count_manual_eligible(project="GHI") == 0
    assert q.claim_next("other", project="GHI") is None
    assert q.claim_next("coordinator", project="GHI", session_uuid=coordinator) is None
    with pytest.raises(ValueError, match="reserved for session"):
        q.mark_runnable(ref)
    with pytest.raises(ValueError, match="reserved for session"):
        q.claim_by_ref(ref, coordinator)  # A worker label is not a session ID.
    assert q.claim_by_ref(ref, "coordinator", session_uuid=coordinator)["claimed_by"] == "coordinator"

    assert q.release(ref, session_id="coordinator")["claim_for"] == coordinator
    wait = {"commit": "a" * 40, "target": "github:test-owner/test-repo:Production", "live_check": True}
    assert backend.await_release(ref, session_id="coordinator", wait=wait)["status"] == "awaiting_release"
    event = {"wait": wait, "build": "b" * 40}
    observed = backend.update_status(ref, "open", require_status="awaiting_release", release_expect=wait,
                                     extras={"release_event": event, "run_requested": True})
    assert observed["release_event"] == event
    assert observed["claim_for"] == coordinator and not observed["run_requested"]

    assert main(["edit", ref, "--claim-for", ""]) == 0
    assert not q.get(ref).get("claim_for")
    assert q.mark_runnable(ref)["run_requested"]
    assert q.claim_next("other", project="GHI")["ref"] == ref


@pytest.mark.parametrize("requested", [False, True])
def test_input_wait_is_never_claimable_before_an_answer(tmp_path, monkeypatch, requested):
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)
    from watchtower.github_backend import _body_with_metadata

    question = "Which rollout should we use?"
    labels = ["watchtower:play"] if requested else []
    _write_fake_issues(state, [
        _fake_issue(1, "Older input wait", labels=labels, body=_body_with_metadata(
            "Waiting for a decision", {"needs_input": True, "block_question": question})),
        _fake_issue(2, "Ready work"),
    ])
    waiting = q.get("GHI-1")
    assert waiting["status"] == "open"
    assert waiting["needs_input"] is True
    for field in ("auto_eligible", "manual_eligible", "work_it", "claimable"):
        assert waiting[field] is False
    assert q.count_claimable(project="GHI") == 1
    with pytest.raises(ValueError, match="waiting for input"):
        q.claim_by_ref("GHI-1", "worker-1")
    claimed = q.claim_next("worker-1", project="GHI")
    assert claimed["ref"] == "GHI-2"
    assert q.get("GHI-1")["block_question"] == question


def test_github_drain_off_issues_are_visible_but_not_spawn_worthy(tmp_path, monkeypatch):
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    import watchtower.health as health
    import watchtower.workers as workers

    importlib.reload(health)
    importlib.reload(workers)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _write_fake_issues(state, [_fake_issue(1, "Plain GitHub issue")])

    row = {r["queue"]: r for r in health.all_status()}["GHI"]
    assert row["depth"] == 1
    assert row["claimable_depth"] == 0
    assert row["state"] == "backlog"

    result = workers.reconcile_once(dry_run=True)
    assert result["spawned"] == []
    assert any(skip["queue"] == "GHI" for skip in result["skipped"])

    # Opting the queue in is all it takes now -- no per-issue labelling.
    _drainable(config)
    importlib.reload(health)
    importlib.reload(workers)
    row = {r["queue"]: r for r in health.all_status()}["GHI"]
    assert row["claimable_depth"] == 1
    assert [s["queue"] for s in workers.reconcile_once(dry_run=True)["spawned"]] == ["GHI"]


def test_github_drain_off_queue_still_staffs_a_requested_run(tmp_path, monkeypatch):
    """The ▶ dead end: with drain off the reconciler skipped the queue outright,
    so a ticket a human asked to run never got a worker at all."""
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    import watchtower.workers as workers

    importlib.reload(workers)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _write_fake_issues(state, [_fake_issue(1, "Parked"), _fake_issue(2, "Run this")])

    assert workers.reconcile_once(dry_run=True)["spawned"] == []

    q.mark_runnable("GHI-2")

    # The queue is still not auto-draining -- the requested ticket is the only
    # thing that counts as depth now.
    assert q.count_claimable(project="GHI") == 0
    assert q.count_manual_eligible(project="GHI") == 1
    assert [s["queue"] for s in workers.reconcile_once(dry_run=True)["spawned"]] == ["GHI"]


def test_github_run_request_can_be_cancelled_while_still_queued(tmp_path, monkeypatch):
    """Press ▶ again while queued and the ticket goes back to parked."""
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _write_fake_issues(state, [_fake_issue(1, "Plain GitHub issue")])

    q.mark_runnable("GHI-1")
    cleared = q.clear_run_request("GHI-1")

    assert cleared["run_requested"] is False
    assert cleared["work_it"] is False
    assert "watchtower:play" not in json.loads(state.read_text())["issues"][0]["labels"]
    assert q.count_manual_eligible(project="GHI") == 0
    with pytest.raises(ValueError, match="not eligible to run"):
        q.claim_by_ref("GHI-1", "worker-1")


def test_github_no_auto_drain_label_keeps_a_ticket_out_of_auto_drain(tmp_path, monkeypatch):
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)
    _write_fake_issues(state, [
        _fake_issue(1, "Hands off", labels=["watchtower:no-auto-drain"]),
        _fake_issue(2, "Fair game"),
    ])

    assert q.count_claimable(project="GHI") == 1
    assert q.claim_next("worker-1", project="GHI")["ref"] == "GHI-2"
    with pytest.raises(ValueError, match="not eligible to run"):
        q.claim_by_ref("GHI-1", "worker-2")

    # ...until a human presses run, which beats the opt-out.
    q.mark_runnable("GHI-1")
    assert q.claim_by_ref("GHI-1", "worker-2")["status"] == "in_progress"


def test_cli_run_marks_existing_github_issue_runnable(tmp_path, monkeypatch, capsys):
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, _q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _write_fake_issues(state, [_fake_issue(1, "Plain GitHub issue")])
    from watchtower.cli import main

    assert main(["run", "GHI-1", "--no-dispatch"]) == 0
    out = capsys.readouterr().out
    assert "RUNNABLE: GHI-1" in out
    assert "watchtower:play" in json.loads(state.read_text())["issues"][0]["labels"]


def test_dashboard_run_api_marks_existing_github_issue_runnable(tmp_path, monkeypatch):
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, _q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _write_fake_issues(state, [_fake_issue(1, "Plain GitHub issue")])
    import watchtower.dashboard as dashboard

    importlib.reload(dashboard)
    dispatched = []
    monkeypatch.setattr(
        dashboard.workers,
        "dispatch_after_enqueue",
        lambda queue, ref="": dispatched.append((queue, ref)) or "nudged",
    )
    httpd = dashboard.ThreadingHTTPServer(("127.0.0.1", 0), dashboard._Handler)
    port = httpd.server_address[1]
    t = threading.Thread(target=httpd.handle_request, daemon=True)
    t.start()
    try:
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/ticket/GHI-1/run",
            data=b"{}",
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=5) as resp:
            payload = json.loads(resp.read().decode())
    finally:
        t.join(timeout=5)
        httpd.server_close()

    assert payload["ok"] is True
    assert payload["ticket"]["claimable"] is True
    assert payload["ticket"]["run_requested"] is True
    assert payload["dispatch"] == "nudged"
    assert dispatched == [("GHI", "GHI-1")]
    assert "watchtower:play" in json.loads(state.read_text())["issues"][0]["labels"]


def test_list_issues_caches_and_falls_back_to_stale_data_on_error(monkeypatch):
    """WT-87: a live dashboard calling list_items() every few seconds must not
    re-hit `gh issue list` on every single call -- especially once that repo
    is already rate-limited, which never gave the limit a chance to recover
    and flooded the activity log with one identical ERROR per poll."""
    import watchtower.github_backend as github_backend

    monkeypatch.setattr(github_backend, "_LIST_CACHE_TTL", 0.05)
    monkeypatch.setattr(github_backend, "_persisted_list_ttl_s", lambda: 0.0)
    monkeypatch.setattr(github_backend, "_LIST_ERROR_BACKOFF", 0.2)
    # Error-backoff behaviour, not fetch cadence: let every expired read attempt gh.
    monkeypatch.setattr(github_backend, "_LIST_FETCH_MIN_INTERVAL_S", 0.0)
    github_backend._LIST_CACHE.clear()

    # Drive the cache clock by hand: real 50 ms / 200 ms windows expire under
    # CPU load (full suite, sibling agents) and made the "within the TTL"
    # assertions flaky.
    import time as _real_time

    class _FakeClock:
        now = _real_time.time()

        def time(self):
            return self.now

        def __getattr__(self, name):
            return getattr(_real_time, name)

    clock = _FakeClock()
    monkeypatch.setattr(github_backend, "time", clock)

    backend = github_backend.GitHubIssuesBackend("T", repo="acme/cache-test")
    calls = {"n": 0}
    good_issue = {
        "number": 1, "title": "t", "body": "", "state": "OPEN",
        "url": "https://github.com/acme/cache-test/issues/1",
        "assignees": [], "labels": [], "createdAt": "2026-07-01T00:00:00Z",
        "updatedAt": "2026-07-01T00:00:00Z", "closedAt": None,
    }

    def fake_run(args, *, check=True):
        calls["n"] += 1
        return json.dumps([good_issue])

    monkeypatch.setattr(backend, "_run", fake_run)
    _no_etag_probe(monkeypatch, backend)

    # Two calls within the TTL window share one cached result.
    first = backend._list_issues()
    second = backend._list_issues()
    assert first == second == [good_issue]
    assert calls["n"] == 1

    # Once the repo starts failing (e.g. rate-limited), a call within the
    # error backoff window reuses the last known-good list instead of
    # re-hitting `gh` and re-raising on every poll.
    def failing_run(args, *, check=True):
        calls["n"] += 1
        raise github_backend.GitHubBackendError("API rate limit already exceeded")

    monkeypatch.setattr(backend, "_run", failing_run)
    clock.now += 0.06  # expire the TTL so the next call actually attempts gh
    third = backend._list_issues()
    assert third == [good_issue]  # stale-but-good data, served silently
    assert calls["n"] == 2  # exactly one real attempt, not one per call

    fourth = backend._list_issues()  # still within the error backoff window
    assert fourth == [good_issue]
    assert calls["n"] == 2  # no new `gh` invocation while backed off

    # A cold backend with no prior good data still surfaces the error --
    # there's nothing safe to fall back to.
    cold = github_backend.GitHubIssuesBackend("T", repo="acme/cache-test-cold")
    monkeypatch.setattr(cold, "_run", failing_run)
    _no_etag_probe(monkeypatch, cold)
    with pytest.raises(github_backend.GitHubBackendError):
        cold._list_issues()


@pytest.mark.parametrize("malformed", ["", "[{"])
def test_list_issues_retries_invalid_json_before_publishing(monkeypatch, malformed):
    from watchtower import github_backend

    monkeypatch.setattr(github_backend, "_LIST_CACHE", {})
    backend = github_backend.GitHubIssuesBackend("T", repo="acme/list-retry")
    _no_etag_probe(monkeypatch, backend)
    responses = iter([malformed, '[{"number": 1}]'])
    monkeypatch.setattr(backend, "_run", lambda args: next(responses))

    assert backend._list_issues() == [{"number": 1}]
    assert next(responses, None) is None


def test_list_issues_repeated_invalid_json_preserves_last_good_list(monkeypatch):
    from watchtower import github_backend

    monkeypatch.setattr(github_backend, "_LIST_CACHE", {})
    backend = github_backend.GitHubIssuesBackend("T", repo="acme/list-retry")
    _no_etag_probe(monkeypatch, backend)
    responses = iter(['[{"number": 1}]', "[{", "[{"])
    monkeypatch.setattr(backend, "_run", lambda args: next(responses))

    assert backend._list_issues() == [{"number": 1}]
    with pytest.raises(github_backend.GitHubBackendError, match="invalid JSON after retry"):
        backend._list_issues(strict=True, fresh=True)
    assert backend._list_issues() == [{"number": 1}]
    assert next(responses, None) is None


def test_list_issues_fresh_request_still_honors_error_backoff(monkeypatch):
    """Reconciler freshness must not retry a known GitHub failure per call."""
    import watchtower.github_backend as github_backend

    monkeypatch.setattr(github_backend, "_LIST_ERROR_BACKOFF", 60.0)
    github_backend._LIST_CACHE.clear()

    backend = github_backend.GitHubIssuesBackend(
        "T", repo="acme/fresh-error-backoff-test"
    )
    calls = {"n": 0}

    def failing_run(args, *, check=True):
        calls["n"] += 1
        raise github_backend.GitHubBackendError("gh auth unavailable")

    monkeypatch.setattr(backend, "_run", failing_run)

    with pytest.raises(github_backend.GitHubBackendError):
        backend._list_issues(fresh=True)
    with pytest.raises(github_backend.GitHubBackendError):
        backend._list_issues(fresh=True)

    assert calls["n"] == 1


def test_list_issues_strict_never_uses_cached_or_stale_data(monkeypatch):
    """Destructive callers need authoritative state, not dashboard fallback."""
    import watchtower.github_backend as github_backend

    github_backend._LIST_CACHE.clear()
    backend = github_backend.GitHubIssuesBackend(
        "T", repo="acme/strict-list-test"
    )
    calls = {"n": 0}
    issue = {
        "number": 1, "title": "t", "body": "", "state": "OPEN",
        "url": "https://github.com/acme/strict-list-test/issues/1",
        "assignees": [], "labels": [], "createdAt": "2026-07-01T00:00:00Z",
        "updatedAt": "2026-07-01T00:00:00Z", "closedAt": None,
    }

    def succeed(args, *, check=True):
        calls["n"] += 1
        return json.dumps([issue])

    monkeypatch.setattr(backend, "_run", succeed)
    _no_etag_probe(monkeypatch, backend)
    assert backend._list_issues() == [issue]

    def fail(args, *, check=True):
        calls["n"] += 1
        raise github_backend.GitHubBackendError("authoritative read failed")

    monkeypatch.setattr(backend, "_run", fail)
    with pytest.raises(github_backend.GitHubBackendError):
        backend._list_issues(fresh=True, strict=True)
    with pytest.raises(github_backend.GitHubBackendError):
        backend._list_issues(fresh=True, strict=True)

    assert calls["n"] == 2


def test_list_issues_soft_read_uses_persisted_cache_without_calling_gh(
    tmp_path, monkeypatch
):
    """The reconciler-latency fix: a cold process (no in-memory _LIST_CACHE
    entry -- exactly what every fresh `wt run`/`wt claim`/dispatch CLI
    invocation is) must serve a fresh persisted-cache entry instead of
    shelling out to `gh` itself. Only the background poller pays that cost."""
    import watchtower.github_backend as github_backend

    monkeypatch.setenv(
        "WATCHTOWER_GH_LIST_CACHE_FILE", str(tmp_path / "gh-list-cache.json")
    )
    github_backend._LIST_CACHE.clear()

    repo = "acme/persisted-cache-test"
    issue = {
        "number": 1, "title": "t", "body": "", "state": "OPEN",
        "url": f"https://github.com/{repo}/issues/1",
        "assignees": [], "labels": [], "createdAt": "2026-07-01T00:00:00Z",
        "updatedAt": "2026-07-01T00:00:00Z", "closedAt": None,
    }
    github_backend._write_persisted_list_entry(
        f"{repo}:open", {"at": time.time(), "data": [issue]}
    )

    backend = github_backend.GitHubIssuesBackend("T", repo=repo)
    calls = {"n": 0}

    def unexpected_run(args, *, check=True):
        calls["n"] += 1
        raise AssertionError("must not shell out to gh for a soft read")

    monkeypatch.setattr(backend, "_run", unexpected_run)
    monkeypatch.setattr(backend, "_run_raw", unexpected_run)

    assert backend._list_issues() == [issue]
    assert calls["n"] == 0
    # And it warmed the in-process cache too, so a second call in the same
    # process doesn't even touch the persisted file again.
    assert github_backend._LIST_CACHE[f"{repo}:open"]["data"] == [issue]


def test_list_issues_fresh_read_uses_persisted_cache_during_github_backoff(
    tmp_path, monkeypatch
):
    """A status read remains useful while GitHub's retry backoff is active."""
    import watchtower.github_backend as github_backend

    monkeypatch.setenv(
        "WATCHTOWER_GH_LIST_CACHE_FILE", str(tmp_path / "gh-list-cache.json")
    )
    monkeypatch.setenv(
        "WATCHTOWER_GH_CONNECTIVITY_FILE", str(tmp_path / "gh-connectivity.json")
    )
    github_backend._LIST_CACHE.clear()

    repo = "acme/fresh-backoff-persisted-cache-test"
    issue = {
        "number": 1, "title": "cached", "body": "", "state": "OPEN",
        "url": f"https://github.com/{repo}/issues/1",
        "assignees": [], "labels": [], "createdAt": "2026-07-01T00:00:00Z",
        "updatedAt": "2026-07-01T00:00:00Z", "closedAt": None,
    }
    github_backend._write_persisted_list_entry(
        f"{repo}:open",
        {
            "at": time.time() - github_backend._PERSISTED_LIST_STALE_S - 1,
            "data": [issue],
        },
    )
    github_backend._record_gh_failure("API rate limit already exceeded")

    backend = github_backend.GitHubIssuesBackend("T", repo=repo)
    calls = {"n": 0}

    def unexpected_run(args, *, check=True):
        calls["n"] += 1
        raise AssertionError("must not shell out to gh during active backoff")

    monkeypatch.setattr(backend, "_run", unexpected_run)
    monkeypatch.setattr(backend, "_run_raw", unexpected_run)

    assert backend._list_issues(fresh=True) == [issue]
    assert calls["n"] == 0


def test_list_issues_ignores_stale_persisted_cache(tmp_path, monkeypatch):
    """If the poller stopped (daemon down/crashed) a soft reader must not
    serve indefinitely stale data -- it self-heals by falling back to its
    own live fetch, same as before this cache existed."""
    import watchtower.github_backend as github_backend

    monkeypatch.setenv(
        "WATCHTOWER_GH_LIST_CACHE_FILE", str(tmp_path / "gh-list-cache.json")
    )
    github_backend._LIST_CACHE.clear()

    repo = "acme/stale-persisted-cache-test"
    stale_issue = {
        "number": 1, "title": "stale", "body": "", "state": "OPEN",
        "url": f"https://github.com/{repo}/issues/1",
        "assignees": [], "labels": [], "createdAt": "2026-07-01T00:00:00Z",
        "updatedAt": "2026-07-01T00:00:00Z", "closedAt": None,
    }
    stale_at = time.time() - (github_backend._PERSISTED_LIST_STALE_S + 1)
    github_backend._write_persisted_list_entry(
        f"{repo}:open", {"at": stale_at, "data": [stale_issue]}
    )

    backend = github_backend.GitHubIssuesBackend("T", repo=repo)
    fresh_issue = {**stale_issue, "number": 2, "title": "fresh"}
    calls = {"n": 0}

    def fake_run(args, *, check=True):
        calls["n"] += 1
        return json.dumps([fresh_issue])

    monkeypatch.setattr(backend, "_run", fake_run)
    _no_etag_probe(monkeypatch, backend)

    assert backend._list_issues() == [fresh_issue]
    assert calls["n"] == 1


def test_list_issues_strict_ignores_persisted_cache(tmp_path, monkeypatch):
    """A claim/close about to write needs a live answer even when a fresh
    persisted entry exists -- persisted-cache freshness is not the same
    guarantee as ``strict``'s "pay for certainty" contract."""
    import watchtower.github_backend as github_backend

    monkeypatch.setenv(
        "WATCHTOWER_GH_LIST_CACHE_FILE", str(tmp_path / "gh-list-cache.json")
    )
    github_backend._LIST_CACHE.clear()

    repo = "acme/strict-persisted-cache-test"
    cached_issue = {
        "number": 1, "title": "cached", "body": "", "state": "OPEN",
        "url": f"https://github.com/{repo}/issues/1",
        "assignees": [], "labels": [], "createdAt": "2026-07-01T00:00:00Z",
        "updatedAt": "2026-07-01T00:00:00Z", "closedAt": None,
    }
    github_backend._write_persisted_list_entry(
        f"{repo}:open", {"at": time.time(), "data": [cached_issue]}
    )

    backend = github_backend.GitHubIssuesBackend("T", repo=repo)
    live_issue = {**cached_issue, "number": 2, "title": "live"}
    calls = {"n": 0}

    def fake_run(args, *, check=True):
        calls["n"] += 1
        return json.dumps([live_issue])

    monkeypatch.setattr(backend, "_run", fake_run)

    assert backend._list_issues(fresh=True, strict=True) == [live_issue]
    assert calls["n"] == 1


def test_refresh_persisted_list_cache_writes_file_from_live_fetch(
    tmp_path, monkeypatch
):
    """``refresh_persisted_list_cache`` (the background poller's only job) is
    the sole function allowed to pay for a live `gh` call on a soft reader's
    behalf, and its result must be readable back for both open and closed."""
    import watchtower.github_backend as github_backend

    monkeypatch.setenv(
        "WATCHTOWER_GH_LIST_CACHE_FILE", str(tmp_path / "gh-list-cache.json")
    )
    github_backend._LIST_CACHE.clear()

    repo = "acme/poller-refresh-test"
    open_issue = {
        "number": 1, "title": "open one", "body": "", "state": "OPEN",
        "url": f"https://github.com/{repo}/issues/1",
        "assignees": [], "labels": [], "createdAt": "2026-07-01T00:00:00Z",
        "updatedAt": "2026-07-01T00:00:00Z", "closedAt": None,
    }
    closed_issue = {
        "number": 2, "title": "closed one", "body": "", "state": "CLOSED",
        "url": f"https://github.com/{repo}/issues/2",
        "assignees": [], "labels": [], "createdAt": "2026-07-01T00:00:00Z",
        "updatedAt": "2026-07-01T00:00:00Z",
        "closedAt": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }

    def fake_run(self, args, *, check=True):
        state = args[args.index("--state") + 1]
        return json.dumps([open_issue] if state == "open" else [closed_issue])

    def fake_run_raw(self, args, **kwargs):
        # Neutralise the ETag probe (`gh api ...`) the same way _no_etag_probe
        # does for a bound backend -- here it must work for a fresh instance
        # `refresh_persisted_list_cache` constructs internally.
        raise github_backend.GitHubBackendError("no probe in this fake")

    monkeypatch.setattr(github_backend.GitHubIssuesBackend, "_run", fake_run)
    monkeypatch.setattr(github_backend.GitHubIssuesBackend, "_run_raw", fake_run_raw)

    github_backend.refresh_persisted_list_cache(repo)

    persisted = github_backend._read_persisted_list_cache()
    assert persisted[f"{repo}:open"]["data"] == [open_issue]
    assert persisted[f"{repo}:closed"]["data"] == [closed_issue]

    # And a subsequent cold soft read serves it without another gh call.
    github_backend._LIST_CACHE.clear()
    backend = github_backend.GitHubIssuesBackend("T", repo=repo)

    def unexpected_run(args, *, check=True):
        raise AssertionError("must not shell out to gh for a soft read")

    monkeypatch.setattr(backend, "_run", unexpected_run)
    assert backend._list_issues() == [open_issue]


@pytest.mark.parametrize("state", ["open", "closed"])
def test_cold_fallback_publishes_for_the_next_process(tmp_path, monkeypatch, state):
    from watchtower import github_backend as gh
    monkeypatch.setenv("WATCHTOWER_GH_LIST_CACHE_FILE", str(tmp_path / "gh.json"))
    gh._LIST_CACHE.clear()
    backend = gh.GitHubIssuesBackend("T", repo="acme/cold-fallback")
    calls = []
    monkeypatch.setattr(backend, "_run", lambda args: (calls.append(args), '[{"number":1}]')[1])
    monkeypatch.setattr(backend, "_probe_list_change", lambda *a: (False, '"v1"'))
    assert backend._list_issues(state) == [{"number": 1}]
    gh._LIST_CACHE.clear()  # another short-lived CLI process
    assert backend._list_issues(state) == [{"number": 1}]
    assert len(calls) == 1


def test_reader_revalidation_renews_the_shared_snapshot(tmp_path, monkeypatch):
    from watchtower import github_backend as gh
    monkeypatch.setenv("WATCHTOWER_GH_LIST_CACHE_FILE", str(tmp_path / "gh.json"))
    gh._LIST_CACHE.clear()
    backend = gh.GitHubIssuesBackend("T", repo="acme/expired-fallback")
    old = time.time() - gh._persisted_list_ttl_s() - 1
    key = f"{backend.repo}:closed"
    gh._write_persisted_list_entry(key, dict(at=old, fetched_at=old, etag='"v1"',
                                             data=[{"number": 1}], stale=False))
    probes = []
    monkeypatch.setattr(backend, "_probe_list_change", lambda *a: (probes.append(a), (True, '"v1"'))[1])
    assert backend._list_issues("closed") == [{"number": 1}]
    gh._LIST_CACHE.clear()
    assert backend._list_issues("closed") == [{"number": 1}]
    assert len(probes) == 1
    assert time.time() - gh._read_persisted_list_cache()[key]["at"] < 5


@pytest.mark.parametrize("concurrent", ["fetch", "invalidate"])
def test_reader_304_does_not_overwrite_a_concurrent_change(tmp_path, monkeypatch, concurrent):
    from watchtower import github_backend as gh
    gh._LIST_CACHE.clear()
    backend = gh.GitHubIssuesBackend("T", repo="acme/revalidate-race")
    key = f"{backend.repo}:closed"
    old = time.time() - gh._persisted_list_ttl_s() - 1
    entry = dict(at=old, fetched_at=old, etag='"v1"', data=[{"number": 1}], stale=False)
    gh._write_persisted_list_entry(key, entry)

    def probe(*args):
        if concurrent == "fetch":
            gh._write_persisted_list_entry(key, dict(entry, at=time.time(),
                                                     fetched_at=time.time(), data=[{"number": 2}]))
        else:
            gh._invalidate_list_cache(backend.repo)
        return True, '"v1"'

    monkeypatch.setattr(backend, "_probe_list_change", probe)
    backend._list_issues("closed")
    shared = gh._read_persisted_list_cache()[key]
    if concurrent == "fetch":
        assert shared["data"] == [{"number": 2}]
    else:
        assert shared["stale"]


def test_poller_refetches_after_another_process_invalidates_snapshot(
    tmp_path, monkeypatch
):
    """A completed write must not let the poller republish its old snapshot.

    ``wt close`` runs in a short-lived worker process, so it invalidates the
    persisted cache while the daemon poller keeps its pre-close result in
    memory.  A changed ETag normally observes the fetch cap, but an absent
    persisted entry is an explicit invalidation and must win over that cap.
    """
    import watchtower.github_backend as github_backend

    monkeypatch.setenv(
        "WATCHTOWER_GH_LIST_CACHE_FILE", str(tmp_path / "gh-list-cache.json")
    )
    monkeypatch.setattr(github_backend, "_LIST_FETCH_MIN_INTERVAL_S", 60.0)
    github_backend._LIST_CACHE.clear()

    repo = "acme/invalidate-poller-test"
    stale = {
        "number": 1, "title": "still open", "body": "", "state": "OPEN",
        "url": f"https://github.com/{repo}/issues/1",
        "assignees": [], "labels": [], "createdAt": "2026-07-01T00:00:00Z",
        "updatedAt": "2026-07-01T00:00:00Z", "closedAt": None,
    }
    live = {**stale, "title": "closed elsewhere", "state": "CLOSED",
            "closedAt": "2026-07-01T00:01:00Z"}
    now = time.time()
    for state in ("open", "closed"):
        github_backend._LIST_CACHE[f"{repo}:{state}"] = {
            "at": now, "data": [stale], "error": None, "etag": '"old"',
            "fetched_at": now,
        }

    calls = []

    def fake_run(self, args, *, check=True):
        state = args[args.index("--state") + 1]
        calls.append(state)
        return json.dumps([] if state == "open" else [live])

    monkeypatch.setattr(github_backend.GitHubIssuesBackend, "_run", fake_run)
    monkeypatch.setattr(
        github_backend.GitHubIssuesBackend, "_run_raw", lambda self, args: _ok(etag="new")
    )

    # Simulate the worker process removing the shared snapshot after its close.
    github_backend._rewrite_persisted_list_cache(lambda data: False)
    github_backend.refresh_persisted_list_cache(repo)

    persisted = github_backend._read_persisted_list_cache()
    assert calls == ["open", "closed"]
    assert persisted[f"{repo}:open"]["data"] == []
    assert persisted[f"{repo}:closed"]["data"] == [live]


def test_local_write_invalidates_list_cache_for_read_your_own_writes(
    tmp_path, monkeypatch
):
    """Regression guard for making count_claimable/count_manual_eligible
    fresh=False (WT reconciler-latency fix): a mutation this process just
    made (mark_runnable here) must be visible to the very next soft read in
    this same process, even though that read now prefers the cache over a
    live `gh` call. Caught for real by
    test_github_drain_off_queue_still_staffs_a_requested_run when the
    invalidation hook didn't exist yet -- this pins the mechanism directly."""
    import watchtower.github_backend as github_backend

    monkeypatch.setenv(
        "WATCHTOWER_GH_LIST_CACHE_FILE", str(tmp_path / "gh-list-cache.json")
    )
    github_backend._LIST_CACHE.clear()

    repo = "acme/read-your-write-test"
    backend = github_backend.GitHubIssuesBackend("T", repo=repo)
    open_issue = {
        "number": 1, "title": "t", "body": "", "state": "OPEN",
        "url": f"https://github.com/{repo}/issues/1",
        "assignees": [], "labels": [], "createdAt": "2026-07-01T00:00:00Z",
        "updatedAt": "2026-07-01T00:00:00Z", "closedAt": None,
    }
    edited_issue = {**open_issue, "labels": [{"name": "watchtower:play"}]}
    responses = iter([
        "",                                                # the `gh issue edit`
        'HTTP/2.0 200 OK\r\nEtag: "post-write"\r\n\r\n[]',  # validator harvest
        json.dumps([edited_issue]),                        # the forced live list
    ])

    def fake_run_raw(args, **kwargs):
        raw = next(responses)
        return SimpleNamespace(returncode=0, stdout=raw, stderr="")

    monkeypatch.setattr(backend, "_run_raw", fake_run_raw)

    # 1) Seed both caches with the pre-write snapshot -- the in-memory one as
    # a live soft read would, the persisted one as the background poller
    # would (refresh_persisted_list_cache is exercised separately above).
    github_backend._LIST_CACHE[f"{repo}:open"] = {
        "at": time.time(), "data": [open_issue], "error": None, "etag": "",
    }
    github_backend._write_persisted_list_entry(
        f"{repo}:open", {"at": time.time(), "data": [open_issue]}
    )

    # 2) A local write (any `gh issue edit/create/close/reopen/comment`)
    # must mark both caches stale for this repo. The entries survive -- their
    # validator and fetch clock are still worth inheriting -- but a stale entry
    # is not allowed to answer a read.
    backend._run(["issue", "edit", "1", *backend._repo_args(), "--add-label", "x"])
    assert github_backend._LIST_CACHE[f"{repo}:open"]["stale"] is True
    persisted = github_backend._read_persisted_list_cache()[f"{repo}:open"]
    assert persisted["stale"] is True

    # 3) ...so the very next soft read is forced to see the post-write state,
    # not the pre-write snapshot it would otherwise have kept serving.
    assert backend._list_issues() == [edited_issue]

    # 4) And that forced read publishes what it learned: the shared entry goes
    # straight from stale to current, carrying a validator, so the poller does
    # not spend a second `gh issue list` rediscovering this process's write.
    entry = github_backend._read_persisted_list_cache()[f"{repo}:open"]
    assert entry["stale"] is False
    assert entry["data"] == [edited_issue]
    assert entry["etag"] == '"post-write"'


def test_poll_list_caches_once_refreshes_every_configured_github_queue(
    tmp_path, monkeypatch
):
    """The daemon-thread entrypoint discovers github-backed queues from
    config (deduping by repo) and refreshes each one -- this is what makes
    the persisted cache self-sustaining without any per-request trigger."""
    config, q = _reload_isolated(tmp_path, monkeypatch)
    import watchtower.github_backend as github_backend

    config.set_backend("GHQ1", "github")
    config.set_github_repo("GHQ1", "acme/poll-once-test")
    config.set_backend("GHQ2", "github")
    config.set_github_repo("GHQ2", "acme/poll-once-test")  # same repo, deduped
    config.set_backend("FILEQ", "file")

    refreshed = []
    monkeypatch.setattr(
        github_backend, "refresh_persisted_list_cache", refreshed.append
    )

    github_backend.poll_list_caches_once()

    assert refreshed == ["acme/poll-once-test"]


def test_cached_github_list_failure_is_logged_only_once(tmp_path, monkeypatch):
    """Repeated callers must not flood activity.log with one cached failure."""
    config, q = _reload_isolated(tmp_path, monkeypatch)
    import watchtower.github_backend as github_backend

    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")

    def failing_run(self, args, *, check=True):
        raise github_backend.GitHubBackendError("gh auth unavailable")

    monkeypatch.setattr(github_backend.GitHubIssuesBackend, "_run", failing_run)

    assert q.list_items() == []
    assert q.list_items() == []

    activity = (tmp_path / "activity.log").read_text()
    assert activity.count("GitHub list failed: gh auth unavailable") == 1


# ============================================================= ETag freshness

_PROBE_ISSUE = {
    "number": 1, "title": "t", "body": "", "state": "OPEN",
    "url": "https://github.com/acme/etag-test/issues/1",
    "assignees": [], "labels": [], "createdAt": "2026-07-01T00:00:00Z",
    "updatedAt": "2026-07-01T00:00:00Z", "closedAt": None,
}


def _proc(returncode, stdout="", stderr=""):
    import subprocess

    return subprocess.CompletedProcess(
        args=["gh"], returncode=returncode, stdout=stdout, stderr=stderr
    )


def _not_modified():
    """Exactly what `gh api -i` does on a 304: exit 1, `gh: HTTP 304` on
    stderr, status line on stdout. Verified against gh 2.96.0."""
    return _proc(
        1,
        stdout='HTTP/2.0 304 Not Modified\r\nEtag: "v1"\r\n\r\n',
        stderr="gh: HTTP 304\n",
    )


def _ok(etag="v1", body="[]"):
    return _proc(
        0,
        stdout=f'HTTP/2.0 200 OK\r\nEtag: "{etag}"\r\n'
               f"Content-Type: application/json\r\n\r\n{body}",
    )


def _etag_backend(monkeypatch, repo="acme/etag-test"):
    """A backend that always revalidates, with both `gh` seams instrumented.

    Returns ``(backend, counts, probes)``: ``counts['fetch']`` is the rich
    `gh issue list` calls, ``probes`` the argv of each conditional GET.
    """
    import watchtower.github_backend as github_backend

    monkeypatch.setattr(github_backend, "_LIST_CACHE_TTL", 0.0)
    # Probe unit tests must get past the shared-snapshot TTL too; successful
    # reader fallbacks now publish there for other processes.
    monkeypatch.setattr(github_backend, "_persisted_list_ttl_s", lambda: 0.0)
    # These tests exercise probe semantics (304 vs 200 vs unusable), where
    # every revalidating read must be allowed to fetch. The heavy-fetch rate
    # cap is neutralised here and covered by its own test.
    monkeypatch.setattr(github_backend, "_LIST_FETCH_MIN_INTERVAL_S", 0.0)
    github_backend._LIST_CACHE.clear()
    backend = github_backend.GitHubIssuesBackend("T", repo=repo)
    counts = {"fetch": 0}
    probes = []

    def fake_run(args, *, check=True):
        counts["fetch"] += 1
        return json.dumps([_PROBE_ISSUE])

    monkeypatch.setattr(backend, "_run", fake_run)
    return backend, counts, probes


def test_etag_304_reads_as_unchanged_and_never_as_an_error(monkeypatch):
    """The landmine: `gh api` exits 1 on a 304. Decoded as a failure it would
    trip _LIST_ERROR_BACKOFF and freeze the queue on stale data for 60s at a
    time -- on the poll that is supposed to be the cheap common case."""
    import watchtower.github_backend as github_backend

    backend, counts, probes = _etag_backend(monkeypatch)

    def fake_run_raw(args):
        probes.append(list(args))
        return _ok() if "-H" not in args else _not_modified()

    monkeypatch.setattr(backend, "_run_raw", fake_run_raw)

    # Cold: nothing cached to validate, so the probe runs unconditionally --
    # its whole job here is to bring back a validator to pair with the fetch.
    assert backend._list_issues() == [_PROBE_ISSUE]
    assert (counts["fetch"], len(probes)) == (1, 1)
    assert not any(a == "-H" for a in probes[0])

    # Which is what makes the very next poll a 304 rather than a second
    # unconditional 200 followed by a redundant re-list.
    for _ in range(3):
        assert backend._list_issues() == [_PROBE_ISSUE]
    assert counts["fetch"] == 1, "a 304 must not trigger the expensive fetch"
    assert len(probes) == 4
    assert 'If-None-Match: "v1"' in probes[-1]

    # And crucially it is not remembered as a failure: no error cached, so
    # nothing is backing off and the next real change is picked up at once.
    cached = github_backend._LIST_CACHE["acme/etag-test:open"]
    assert cached["error"] is None
    assert cached["etag"] == '"v1"'


def test_etag_200_refetches_and_stores_the_new_validator(monkeypatch):
    """A changed repo goes back through the rich fetch -- the probe is a
    detector, not a fetcher (its payload has comment counts, not bodies)."""
    import watchtower.github_backend as github_backend

    backend, counts, probes = _etag_backend(monkeypatch)
    versions = iter(["v1", "v2", "v3"])

    def fake_run_raw(args):
        probes.append(list(args))
        return _ok(etag=next(versions))

    monkeypatch.setattr(backend, "_run_raw", fake_run_raw)

    backend._list_issues()                       # cold fetch, harvests "v1"
    assert github_backend._LIST_CACHE["acme/etag-test:open"]["etag"] == '"v1"'
    backend._list_issues()                       # 200 -> fetch, stores "v2"
    assert github_backend._LIST_CACHE["acme/etag-test:open"]["etag"] == '"v2"'
    backend._list_issues()                       # 200 again -> fetch, "v3"
    assert github_backend._LIST_CACHE["acme/etag-test:open"]["etag"] == '"v3"'
    assert counts["fetch"] == 3
    assert 'If-None-Match: "v2"' in probes[-1]


def test_changed_probe_fetch_is_rate_capped_on_a_busy_repo(monkeypatch):
    """A busy repo makes the probe say 200 on EVERY sweep; the rich fetch may
    still run at most once per _LIST_FETCH_MIN_INTERVAL_S. The cap keys off
    fetched_at (last real fetch), never `at` -- a 304 refreshes `at`, so
    capping on it would suppress fetches forever on an actively-polled repo.
    """
    import watchtower.github_backend as github_backend

    monkeypatch.setattr(github_backend, "_LIST_CACHE_TTL", 0.0)
    monkeypatch.setattr(github_backend, "_persisted_list_ttl_s", lambda: 0.0)
    monkeypatch.setattr(github_backend, "_LIST_FETCH_MIN_INTERVAL_S", 60.0)
    github_backend._LIST_CACHE.clear()
    backend = github_backend.GitHubIssuesBackend("T", repo="acme/cap-test")
    counts = {"fetch": 0}

    def fake_run(args, *, check=True):
        counts["fetch"] += 1
        return json.dumps([_PROBE_ISSUE])

    monkeypatch.setattr(backend, "_run", fake_run)
    monkeypatch.setattr(backend, "_run_raw", lambda args: _ok(etag="v1"))

    backend._list_issues()   # cold fetch
    backend._list_issues()   # probe 200, but last fetch is seconds old -> capped
    backend._list_issues()   # still capped
    assert counts["fetch"] == 1

    entry = github_backend._LIST_CACHE["acme/cap-test:open"]
    entry["fetched_at"] -= 61.0  # last real fetch now older than the cap
    backend._list_issues()       # changed AND past the cap -> fetch
    assert counts["fetch"] == 2


def test_invalidation_keeps_the_validator_and_still_forces_a_live_read(
    tmp_path, monkeypatch
):
    """A local write must not cost the entry its ETag and fetch clock.

    Deletion used to take both, so the replacement fetch stored ``etag=""``,
    the next probe went unconditional, and its validator was discarded by the
    cap (it cannot be paired with the older list already in hand). An entry
    could only earn a real ETag by surviving a whole cap interval untouched --
    which on a repo whose workers write every few seconds never happens.
    """
    import watchtower.github_backend as github_backend

    monkeypatch.setenv(
        "WATCHTOWER_GH_LIST_CACHE_FILE", str(tmp_path / "gh-list-cache.json")
    )
    monkeypatch.setattr(github_backend, "_LIST_CACHE_TTL", 0.0)
    monkeypatch.setattr(github_backend, "_LIST_FETCH_MIN_INTERVAL_S", 60.0)
    github_backend._LIST_CACHE.clear()
    repo = "acme/stale-marking-test"
    backend = github_backend.GitHubIssuesBackend("T", repo=repo)
    counts = {"fetch": 0}

    def fake_run(args, *, check=True):
        counts["fetch"] += 1
        return json.dumps([_PROBE_ISSUE])

    monkeypatch.setattr(backend, "_run", fake_run)
    monkeypatch.setattr(backend, "_run_raw", lambda args: _ok(etag="v1"))

    backend._list_issues()          # cold: harvests a validator, then fetches
    entry = github_backend._LIST_CACHE[f"{repo}:open"]
    assert (counts["fetch"], entry["etag"]) == (1, '"v1"')
    fetched_at = entry["fetched_at"]

    backend._list_issues()          # probe says changed, but the cap holds
    assert counts["fetch"] == 1

    github_backend._invalidate_list_cache(repo)
    entry = github_backend._LIST_CACHE[f"{repo}:open"]
    assert entry["stale"] is True
    assert entry["etag"] == '"v1"'        # the validator survives the write
    assert entry["fetched_at"] == fetched_at   # and so does the fetch clock

    # Stale still means what deletion meant: the cap may not stand in for the
    # live read that read-your-own-writes requires.
    backend._list_issues()
    assert counts["fetch"] == 2
    assert github_backend._LIST_CACHE[f"{repo}:open"]["stale"] is False


def test_poller_adopts_a_published_entry_instead_of_refetching_it(
    tmp_path, monkeypatch
):
    """The mutating process publishes the post-write list, so the poller must
    not spend a second `gh issue list` rediscovering it.

    That double fetch -- one by the worker that wrote, one by the poller that
    saw the entry vanish -- was what every claim and close cost the fleet.
    """
    import watchtower.github_backend as github_backend

    monkeypatch.setenv(
        "WATCHTOWER_GH_LIST_CACHE_FILE", str(tmp_path / "gh-list-cache.json")
    )
    github_backend._LIST_CACHE.clear()
    repo = "acme/publish-test"
    published = {**_PROBE_ISSUE, "title": "written by the worker"}
    now = time.time()

    # The poller holds a snapshot from before the write...
    github_backend._LIST_CACHE[f"{repo}:open"] = {
        "at": now - 10, "data": [_PROBE_ISSUE], "error": None,
        "etag": '"old"', "fetched_at": now - 10, "stale": False,
    }
    # ...while the process that wrote has already published the result.
    github_backend._write_persisted_list_entry(
        f"{repo}:open",
        {"at": now, "data": [published], "etag": '"v9"',
         "fetched_at": now, "stale": False},
    )

    counts = {"fetch": 0}

    def fake_run(self, args, *, check=True):
        counts["fetch"] += 1
        return json.dumps([_PROBE_ISSUE])

    def fake_run_raw(self, args, **kwargs):
        return _not_modified() if "-H" in args else _ok(etag="v9")

    monkeypatch.setattr(github_backend.GitHubIssuesBackend, "_run", fake_run)
    monkeypatch.setattr(github_backend.GitHubIssuesBackend, "_run_raw", fake_run_raw)

    github_backend.refresh_persisted_list_cache(repo)

    # Only the closed state -- which nobody published -- cost a fetch. The open
    # state adopted the published entry and revalidated it with a free 304.
    assert counts["fetch"] == 1
    entry = github_backend._read_persisted_list_cache()[f"{repo}:open"]
    assert entry["data"] == [published], "the poller must not overwrite it"
    assert entry["etag"] == '"v9"'


def test_unusable_etag_probe_falls_through_to_the_unconditional_fetch(monkeypatch):
    """Worst case must equal the behaviour we had before ETags: an unhelpful
    probe (5xx, network blip, an old gh that can't do -i) costs one wasted
    call and nothing else."""
    backend, counts, probes = _etag_backend(monkeypatch)

    def broken_probe(args):
        probes.append(list(args))
        return _proc(1, stdout="", stderr="gh: HTTP 502 Bad Gateway\n")

    monkeypatch.setattr(backend, "_run_raw", broken_probe)

    for _ in range(3):
        assert backend._list_issues() == [_PROBE_ISSUE]
    assert counts["fetch"] == 3  # every poll still gets real data
    # One probe per read and no more: the cold read's harvest and the warm
    # reads' revalidation are the same single wasted call, never doubled up.
    assert len(probes) == 3


def test_genuine_list_failure_still_backs_off_with_the_probe_in_play(monkeypatch):
    """The 304 handling must not soften the error path: a repo that really is
    failing (rate limit, auth) is still retried at most once per backoff."""
    import watchtower.github_backend as github_backend

    backend, counts, probes = _etag_backend(monkeypatch)
    monkeypatch.setattr(github_backend, "_LIST_ERROR_BACKOFF", 60.0)

    def changed_probe(args):
        probes.append(list(args))
        return _ok(etag="v1")

    monkeypatch.setattr(backend, "_run_raw", changed_probe)
    assert backend._list_issues() == [_PROBE_ISSUE]  # one good list to fall back to

    def failing_run(args, *, check=True):
        counts["fetch"] += 1
        raise github_backend.GitHubBackendError("API rate limit already exceeded")

    monkeypatch.setattr(backend, "_run", failing_run)
    assert backend._list_issues() == [_PROBE_ISSUE]  # stale-but-good, served silently
    assert (counts["fetch"], len(probes)) == (2, 2)

    # Inside the backoff window nothing hits GitHub at all -- not even the
    # cheap probe, because there is nothing worth revalidating until the
    # repo is healthy again.
    assert backend._list_issues() == [_PROBE_ISSUE]
    assert (counts["fetch"], len(probes)) == (2, 2)
    assert github_backend._LIST_CACHE["acme/etag-test:open"]["error"] is not None


def test_low_graphql_quota_skips_expensive_fetch_and_serves_cache(monkeypatch):
    """When GitHub GraphQL quota is low, `_list_issues` must not pay for a
    rich `gh issue list` fetch even if the ETag probe says the repo changed.
    It should return cached data instead."""
    import watchtower.github_backend as github_backend

    backend, counts, probes = _etag_backend(monkeypatch)

    def changed_probe(args):
        probes.append(list(args))
        return _ok(etag="v1")

    monkeypatch.setattr(backend, "_run_raw", changed_probe)
    monkeypatch.setattr(github_backend, "_graphql_rate_limit_remaining", lambda: 50)

    assert backend._list_issues() == [_PROBE_ISSUE]  # cold fetch seeds cache
    assert counts["fetch"] == 1
    assert len(probes) == 1  # cold fetch probes once, to harvest a validator

    # Quota is now low. The probe would say 200 (changed), but the expensive
    # fetch must be skipped and the cached issue returned.
    assert backend._list_issues() == [_PROBE_ISSUE]
    assert counts["fetch"] == 1, "low quota must skip the expensive gh issue list fetch"
    assert len(probes) == 1, "low quota should also skip the ETag probe"


def test_a_new_issue_is_visible_to_the_next_revalidating_read(tmp_path, monkeypatch):
    """End to end over the fake gh, which reproduces the 304 exit-1 landmine:
    an unchanged repo is answered from cache, a new issue is not."""
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    import watchtower.github_backend as github_backend

    # This test compresses a real change into seconds after the last fetch;
    # the fetch-rate cap (covered separately) would legitimately defer it.
    # Set after _reload_isolated, which reloads this module and would wipe it.
    monkeypatch.setattr(github_backend, "_LIST_FETCH_MIN_INTERVAL_S", 0.0)
    monkeypatch.setattr(github_backend, "_persisted_list_ttl_s", lambda: 0.0)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _write_fake_issues(state, [_fake_issue(1, "first")])

    def refs():
        return [it["ref"] for it in q.list_items(project="GHI", fresh=True)]

    assert refs() == ["GHI-1"]          # cold
    assert refs() == ["GHI-1"]          # bootstraps the validator
    _write_fake_issues(state, [_fake_issue(1, "first")])  # same state, cmds reset
    assert refs() == ["GHI-1"]          # answered by a 304

    commands = [" ".join(c) for c in json.loads(state.read_text())["commands"]]
    assert any("If-None-Match" in c for c in commands)
    assert not [c for c in commands if c.startswith("issue list")], (
        "a 304 must not be followed by `gh issue list`"
    )

    _write_fake_issues(state, [_fake_issue(1, "first"), _fake_issue(2, "second")])
    assert refs() == ["GHI-1", "GHI-2"]


# ============================================================ eligibility model

def _eligibility_issue(number: int, *, age_s: float, labels=None):
    """An open issue ``age_s`` seconds old carrying ``labels``."""
    created = datetime.now(timezone.utc) - timedelta(seconds=age_s)
    issue = _fake_issue(number, f"issue {number}", labels=labels or [])
    issue["createdAt"] = created.strftime("%Y-%m-%dT%H:%M:%SZ")
    issue["updatedAt"] = issue["createdAt"]
    return issue


def _eligibility_backend(*, auto_drain: bool, grace_s: int = 180, repo="owner/elig"):
    import watchtower.github_backend as github_backend

    return github_backend.GitHubIssuesBackend(
        "ELIG",
        repo=repo,
        auto_drain=auto_drain,
        grace_s=grace_s,
        partition_by_label=False,
    )


# drain on/off x no-auto-drain label present/absent x inside/outside the grace
# period x play/not. auto_eligible is the AND of the first three; play alone
# decides manual_eligible and can carry work_it on its own.
ELIGIBILITY_TRUTH_TABLE = [
    # (auto_drain, no_auto_drain, inside_grace, play, auto_eligible, work_it)
    (False, False, False, False, False, False),
    (False, False, False, True,  False, True),
    (False, False, True,  False, False, False),
    (False, False, True,  True,  False, True),
    (False, True,  False, False, False, False),
    (False, True,  False, True,  False, True),
    (False, True,  True,  False, False, False),
    (False, True,  True,  True,  False, True),
    (True,  False, False, False, True,  True),
    (True,  False, False, True,  True,  True),
    (True,  False, True,  False, False, False),
    (True,  False, True,  True,  False, True),
    (True,  True,  False, False, False, False),
    (True,  True,  False, True,  False, True),
    (True,  True,  True,  False, False, False),
    (True,  True,  True,  True,  False, True),
]


@pytest.mark.parametrize(
    "auto_drain,no_auto_drain,inside_grace,play,auto_eligible,work_it",
    ELIGIBILITY_TRUTH_TABLE,
)
def test_eligibility_truth_table(
    auto_drain, no_auto_drain, inside_grace, play, auto_eligible, work_it,
):
    labels = []
    if no_auto_drain:
        labels.append("watchtower:no-auto-drain")
    if play:
        labels.append("watchtower:play")
    backend = _eligibility_backend(auto_drain=auto_drain, grace_s=180)
    issue = _eligibility_issue(1, age_s=5 if inside_grace else 4000, labels=labels)

    item = backend._issue_to_item(issue)

    assert item["no_auto_drain"] is no_auto_drain
    assert item["run_requested"] is play
    assert item["auto_eligible"] is auto_eligible
    assert item["manual_eligible"] is play
    assert item["work_it"] is work_it
    assert item["claimable"] is work_it


def test_grace_period_of_zero_makes_a_brand_new_ticket_auto_eligible():
    backend = _eligibility_backend(auto_drain=True, grace_s=0)
    assert backend._issue_to_item(_eligibility_issue(1, age_s=0))["auto_eligible"] is True


def test_closed_tickets_are_never_eligible_even_with_play():
    backend = _eligibility_backend(auto_drain=True, grace_s=0)
    issue = _eligibility_issue(1, age_s=4000, labels=["watchtower:play"])
    issue["state"] = "CLOSED"
    issue["closedAt"] = _eligibility_issue(1, age_s=1)["createdAt"]

    item = backend._issue_to_item(issue)

    assert item["status"] == "closed"
    assert (item["auto_eligible"], item["manual_eligible"], item["work_it"]) == (
        False, False, False,
    )


@pytest.mark.parametrize("auto_drain", [True, False])
@pytest.mark.parametrize("grace_s", [0, 180])
def test_auto_eligible_set_is_always_a_subset_of_work_it(monkeypatch, auto_drain, grace_s):
    """The invariant the two filters must never drift out of: everything the
    reconciler counts as spawn-worthy is something a worker would claim."""
    import watchtower.github_backend as github_backend

    github_backend._LIST_CACHE.clear()
    repo = f"owner/subset-{int(auto_drain)}-{grace_s}"
    backend = _eligibility_backend(auto_drain=auto_drain, grace_s=grace_s, repo=repo)
    issues = []
    number = 0
    for no_auto_drain in (False, True):
        for age_s in (1, 4000):
            for play in (False, True):
                number += 1
                labels = []
                if no_auto_drain:
                    labels.append("watchtower:no-auto-drain")
                if play:
                    labels.append("watchtower:play")
                issues.append(_eligibility_issue(number, age_s=age_s, labels=labels))
    monkeypatch.setattr(backend, "_run", lambda args, *, check=True: json.dumps(issues))

    items = backend.list_items(status="open")
    auto_items = {it["ref"] for it in items if it["auto_eligible"]}
    work_items = {it["ref"] for it in items if it["work_it"]}
    assert auto_items <= work_items

    auto_refs = {it["ref"] for it in backend._claim_candidates(auto_only=True)}
    work_refs = {it["ref"] for it in backend._claim_candidates()}
    manual_refs = {it["ref"] for it in backend._claim_candidates(manual_only=True)}
    assert auto_refs <= work_refs
    assert manual_refs <= work_refs
    # The two halves account for work_it exactly -- nothing a worker would
    # claim falls outside both, so neither counter can hide a claimable ticket.
    assert auto_refs | manual_refs == work_refs
    assert auto_refs == auto_items and work_refs == work_items
    # count_claimable (reconciler spawn depth) counts the auto set, never the
    # tickets that are only workable because a human pressed run;
    # count_manual_eligible is the counter that sees exactly those.
    assert backend.count_claimable() == len(auto_refs)
    assert backend.count_manual_eligible() == len(manual_refs)


def test_grace_period_delays_auto_claim_but_never_a_requested_run(tmp_path, monkeypatch):
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    config.set_auto_drain("GHI", True)
    config.set_grace_s("GHI", 180)
    _write_fake_issues(state, [
        _eligibility_issue(1, age_s=5),      # just filed: still protected
        _eligibility_issue(2, age_s=4000),   # old enough to drain
    ])

    assert q.count_claimable(project="GHI") == 1
    assert q.claim_next("worker-1", project="GHI")["ref"] == "GHI-2"
    assert q.claim_next("worker-2", project="GHI") is None

    q.mark_runnable("GHI-1")
    assert q.claim_next("worker-2", project="GHI")["ref"] == "GHI-1"


def test_close_no_longer_requires_the_legacy_queue_label(tmp_path, monkeypatch):
    """Dropped rule: close() refusing when the queue label is absent."""
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _write_fake_issues(state, [_fake_issue(1, "Never labelled")])

    closed = q.close("GHI-1", "worker-1", resolution={"summary": "done anyway"})

    assert closed["status"] == "closed"
    assert json.loads(state.read_text())["issues"][0]["state"] == "CLOSED"


# ==================================================================== migration

def test_github_drain_migration_turns_drain_off_exactly_once(tmp_path, monkeypatch):
    config, _q = _reload_isolated(tmp_path, monkeypatch)
    config.GH_DRAIN_MIGRATION_MARKER.unlink()
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    config.set_auto_drain("GHI", True)
    config.set_auto_drain("FILEQ", True)  # file-backed: not this migration's business

    assert config.migrate_github_auto_drain() == ["GHI"]
    assert config.auto_drain("GHI") is False
    assert config.auto_drain("FILEQ") is True

    # Turning it back on is a deliberate act the migration must never undo.
    config.set_auto_drain("GHI", True)
    assert config.migrate_github_auto_drain() == []
    assert config.auto_drain("GHI") is True


def test_reconciler_runs_the_drain_migration_and_says_why(tmp_path, monkeypatch, capsys):
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, _q = _reload_isolated(tmp_path, monkeypatch)
    import watchtower.workers as workers

    importlib.reload(workers)
    config.GH_DRAIN_MIGRATION_MARKER.unlink()
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    config.set_auto_drain("GHI", True)
    _write_fake_issues(state, [_eligibility_issue(1, age_s=4000)])

    result = workers.reconcile_once(dry_run=True)

    assert config.auto_drain("GHI") is False
    assert [s["queue"] for s in result["spawned"]] == []
    err = capsys.readouterr().err
    assert "drain was turned off for GHI" in err
    assert "drain was turned off for GHI" in (tmp_path / "activity.log").read_text()


# ========================================================== public-repo warning

def test_public_repo_warning_fires_only_for_public_repos(tmp_path, monkeypatch):
    _install_fake_gh(tmp_path, monkeypatch)
    import watchtower.github_backend as github_backend

    monkeypatch.setenv("FAKE_GH_VISIBILITY", "public")
    assert github_backend.repo_visibility("owner/repo") == "public"
    warning = github_backend.public_repo_warning("GHI", "owner/repo")
    assert "PUBLIC" in warning and "owner/repo" in warning

    monkeypatch.setenv("FAKE_GH_VISIBILITY", "private")
    assert github_backend.public_repo_warning("GHI", "owner/repo") == ""


def test_public_repo_visibility_is_unknown_without_gh(monkeypatch, tmp_path):
    """No gh, no auth, no network: report unknown rather than guess public."""
    import watchtower.github_backend as github_backend

    monkeypatch.setenv("PATH", str(tmp_path / "empty-bin"))
    assert github_backend.repo_visibility("owner/repo") == ""
    assert github_backend.public_repo_warning("GHI", "owner/repo") == ""


def test_drain_on_warns_before_enabling_on_a_public_repo(tmp_path, monkeypatch, capsys):
    _install_fake_gh(tmp_path, monkeypatch)
    config, _q = _reload_isolated(tmp_path, monkeypatch)
    import watchtower.cli as cli

    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    monkeypatch.setenv("FAKE_GH_VISIBILITY", "public")

    cli._warn_if_public_repo("GHI", config)
    assert "PUBLIC" in capsys.readouterr().err

    # A file-backed queue has no repo to check and must stay quiet.
    cli._warn_if_public_repo("PLAIN", config)
    assert capsys.readouterr().err == ""


# ================================================================ grace_s config

def test_grace_s_config_defaults_round_trips_and_is_visible_on_wt_config(
    tmp_path, monkeypatch, capsys,
):
    config, _q = _reload_isolated(tmp_path, monkeypatch)
    from watchtower.cli import main

    assert config.grace_s("GHI") == config.DEFAULT_GRACE_S == 180
    config.set_grace_s("GHI", 0)
    assert config.grace_s("GHI") == 0
    with pytest.raises(ValueError):
        config.set_grace_s("GHI", -1)
    config.set_grace_s("GHI", None)
    assert config.grace_s("GHI") == 180

    assert main(["config", "-q", "GHI", "--grace-s", "30"]) == 0
    assert "grace_s=30" in capsys.readouterr().out
    assert config.grace_s("GHI") == 30

    assert main(["config", "-q", "GHI"]) == 0
    assert "'grace_s': 30" in capsys.readouterr().out


# ==================================================== GitHub connectivity health

def test_gh_connectivity_backoff_escalates_and_resets_on_success(tmp_path, monkeypatch):
    """First failure backs off by the base delay; a further consecutive
    failure doubles it up to the cap; a success resets to the base again."""
    config, q = _reload_isolated(tmp_path, monkeypatch)
    import watchtower.github_backend as github_backend
    import time as _time

    # Whole-second values: `next_retry_at` is persisted at second precision
    # (matching every other WatchTower timestamp), so sub-second deltas would
    # round away and make the escalation assertion below meaningless.
    monkeypatch.setattr(github_backend, "_GH_BACKOFF_BASE_S", 1.0)
    monkeypatch.setattr(github_backend, "_GH_BACKOFF_CAP_S", 3.0)

    backend = github_backend.GitHubIssuesBackend("T", repo="acme/backoff-test")

    def failing_run(args, *, check=True):
        raise github_backend.GitHubBackendError("gh auth unavailable")

    monkeypatch.setattr(backend, "_run", failing_run)

    with pytest.raises(github_backend.GitHubBackendError):
        backend._list_issues()
    state = github_backend._load_connectivity()
    assert state["consecutive_failures"] == 1
    first_broken_since = state["broken_since"]
    assert first_broken_since is not None
    first_next_retry = github_backend._parse_iso(state["next_retry_at"])

    _time.sleep(1.2)  # cross the first (1s) backoff window
    github_backend._LIST_CACHE.clear()  # simulate a fresh process: cold cache

    with pytest.raises(github_backend.GitHubBackendError):
        backend._list_issues()
    state = github_backend._load_connectivity()
    assert state["consecutive_failures"] == 2
    assert state["broken_since"] == first_broken_since  # unchanged: still the same outage
    second_next_retry = github_backend._parse_iso(state["next_retry_at"])
    assert second_next_retry > first_next_retry  # escalated

    _time.sleep(2.2)  # cross the doubled (2s) backoff window
    github_backend._LIST_CACHE.clear()

    def succeeding_run(args, *, check=True):
        return json.dumps([])

    monkeypatch.setattr(backend, "_run", succeeding_run)
    assert backend._list_issues() == []
    state = github_backend._load_connectivity()
    assert state["consecutive_failures"] == 0
    assert state["broken_since"] is None
    assert state["next_retry_at"] is None
    assert state["last_success_at"] is not None


def test_gh_connectivity_backoff_blocks_cold_process_until_it_expires(tmp_path, monkeypatch):
    """A failure recorded by one call must block a *different, cache-cold*
    backend instance (simulating a fresh `wt status` process) from
    re-attempting `gh` until the persisted backoff window passes."""
    config, q = _reload_isolated(tmp_path, monkeypatch)
    import watchtower.github_backend as github_backend

    # A whole-second base: `next_retry_at` is persisted at second precision,
    # so a sub-second base (e.g. 0.2s) can truncate away to a near-zero
    # effective margin depending on where in the current second the failure
    # happens to land -- flaky by construction, not just slow.
    monkeypatch.setattr(github_backend, "_GH_BACKOFF_BASE_S", 2.0)

    backend = github_backend.GitHubIssuesBackend("T", repo="acme/cold-backoff-test")
    calls = {"n": 0}

    def failing_run(args, *, check=True):
        calls["n"] += 1
        raise github_backend.GitHubBackendError("gh auth unavailable")

    monkeypatch.setattr(backend, "_run", failing_run)
    with pytest.raises(github_backend.GitHubBackendError):
        backend._list_issues()
    assert calls["n"] == 1

    github_backend._LIST_CACHE.clear()  # fresh-process-like: cold in-memory cache
    cold = github_backend.GitHubIssuesBackend("T", repo="acme/cold-backoff-test")
    monkeypatch.setattr(cold, "_run", failing_run)
    with pytest.raises(github_backend.GitHubBackendError) as excinfo:
        cold._list_issues()
    assert calls["n"] == 1  # no new `gh` invocation -- served from persisted backoff
    assert excinfo.value.cached is True


def test_gh_connectivity_strict_bypasses_persisted_backoff(tmp_path, monkeypatch):
    """`strict=True` (claim/close today, `wt gh recheck` after Task 4) must
    force a live attempt immediately, regardless of an active backoff."""
    config, q = _reload_isolated(tmp_path, monkeypatch)
    import watchtower.github_backend as github_backend

    monkeypatch.setattr(github_backend, "_GH_BACKOFF_BASE_S", 60.0)

    backend = github_backend.GitHubIssuesBackend("T", repo="acme/recheck-test")

    def failing_run(args, *, check=True):
        raise github_backend.GitHubBackendError("gh auth unavailable")

    monkeypatch.setattr(backend, "_run", failing_run)
    with pytest.raises(github_backend.GitHubBackendError):
        backend._list_issues()

    calls = {"n": 0}

    def succeeding_run(args, *, check=True):
        calls["n"] += 1
        return json.dumps([])

    monkeypatch.setattr(backend, "_run", succeeding_run)
    github_backend._LIST_CACHE.clear()  # fresh-process-like: cold in-memory cache

    result = backend._list_issues(fresh=True, strict=True)
    assert result == []
    assert calls["n"] == 1
    state = github_backend._load_connectivity()
    assert state["broken_since"] is None  # the successful recheck cleared it


def test_gh_connectivity_stale_data_fallback_still_records_failure(tmp_path, monkeypatch):
    """WT-87's stale-data fallback returns cached good data without raising
    to the caller -- the connectivity state must still record the failure,
    since this is exactly the "silently degrading" case a human can't see
    any other way."""
    config, q = _reload_isolated(tmp_path, monkeypatch)
    import watchtower.github_backend as github_backend

    monkeypatch.setattr(github_backend, "_LIST_CACHE_TTL", 0.05)
    monkeypatch.setattr(github_backend, "_persisted_list_ttl_s", lambda: 0.0)
    monkeypatch.setattr(github_backend, "_LIST_ERROR_BACKOFF", 60.0)
    # Ditto: this test is about failure recording, not the fetch-rate cap.
    monkeypatch.setattr(github_backend, "_LIST_FETCH_MIN_INTERVAL_S", 0.0)

    backend = github_backend.GitHubIssuesBackend("T", repo="acme/stale-fallback-test")
    good_issue = {
        "number": 1, "title": "t", "body": "", "state": "OPEN",
        "url": "https://github.com/acme/stale-fallback-test/issues/1",
        "assignees": [], "labels": [], "createdAt": "2026-07-01T00:00:00Z",
        "updatedAt": "2026-07-01T00:00:00Z", "closedAt": None,
    }
    monkeypatch.setattr(backend, "_run", lambda args, *, check=True: json.dumps([good_issue]))
    _no_etag_probe(monkeypatch, backend)
    assert backend._list_issues() == [good_issue]

    def failing_run(args, *, check=True):
        raise github_backend.GitHubBackendError("API rate limit already exceeded")

    monkeypatch.setattr(backend, "_run", failing_run)
    import time as _time
    _time.sleep(0.06)  # expire the TTL so the next call actually attempts gh
    stale = backend._list_issues()
    assert stale == [good_issue]  # served silently -- no exception reaches this caller

    state = github_backend._load_connectivity()
    assert state["broken_since"] is not None
    assert state["last_error"] == "API rate limit already exceeded"


def test_cli_gh_recheck_forces_live_check_and_reports_per_queue(tmp_path, monkeypatch, capsys):
    config, q = _reload_isolated(tmp_path, monkeypatch)
    import watchtower.github_backend as github_backend
    from watchtower.cli import main

    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")

    def succeed(self, args, *, check=True):
        return "[]"

    monkeypatch.setattr(github_backend.GitHubIssuesBackend, "_run", succeed)

    assert main(["gh", "recheck"]) == 0
    out = capsys.readouterr().out
    assert "GHI: ok" in out
    assert "GitHub connectivity: healthy" in out


def test_cli_gh_recheck_bypasses_backoff_after_a_prior_failure(tmp_path, monkeypatch, capsys):
    config, q = _reload_isolated(tmp_path, monkeypatch)
    import watchtower.github_backend as github_backend
    from watchtower.cli import main

    monkeypatch.setattr(github_backend, "_GH_BACKOFF_BASE_S", 3600.0)  # would not expire mid-test
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")

    def fail(self, args, *, check=True):
        raise github_backend.GitHubBackendError("gh auth unavailable")

    monkeypatch.setattr(github_backend.GitHubIssuesBackend, "_run", fail)
    assert q.list_items() == []  # records the failure and sets a long backoff

    def succeed(self, args, *, check=True):
        return "[]"

    monkeypatch.setattr(github_backend.GitHubIssuesBackend, "_run", succeed)
    github_backend._LIST_CACHE.clear()  # fresh-process-like: cold in-memory cache

    assert main(["gh", "recheck"]) == 0
    out = capsys.readouterr().out
    assert "GHI: ok" in out
    assert "GitHub connectivity: healthy" in out


def test_cli_status_prints_warning_when_github_alert_active(tmp_path, monkeypatch, capsys):
    config, q = _reload_isolated(tmp_path, monkeypatch)
    import watchtower.github_backend as github_backend
    from watchtower.cli import main

    state = github_backend._empty_connectivity()
    state["broken_since"] = "2026-01-01T00:00:00Z"  # far enough in the past to be >= threshold
    state["last_error"] = "gh auth login required"
    state["consecutive_failures"] = 9
    github_backend._save_connectivity(state)

    assert main(["status"]) == 0
    out = capsys.readouterr().out
    assert "GitHub unreachable" in out
    assert "gh auth login required" in out


def test_github_backend_acks_resolution_chips_in_issue_metadata(tmp_path, monkeypatch):
    """WATCHTOWER-13: `wt ack` works on GitHub-backed queues.

    The ack maps round-trip through the issue-body metadata block exactly like
    the resolution lists themselves, so a chip a human cleared stays cleared
    across re-reads -- and acking must not post a comment or re-close.
    """
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)

    q.enqueue(project="GHI", title="acked chips", note="n", text="b")
    q.claim_next("worker-1", project="GHI")
    q.close(
        "GHI-1",
        "worker-1",
        resolution={
            "summary": "done",
            "unresolved": ["stale one", "still live"],
            "caveats": ["watch out"],
        },
    )
    comments_before = len(json.loads(state.read_text())["issues"][0]["comments"])

    item = q.ack_resolution("GHI-1", targets=[("unresolved", 0)], by="amir")
    res = item["resolution"]
    assert q.is_acked(res, "unresolved", 0)
    assert not q.is_acked(res, "unresolved", 1)
    assert res["unresolved_ack"]["0"]["by"] == "amir"
    assert res["unresolved"] == ["stale one", "still live"]
    assert item["status"] == "closed"
    # Bookkeeping only: no new issue comment, no re-close.
    assert len(json.loads(state.read_text())["issues"][0]["comments"]) == comments_before

    # Survives a fresh read of the issue, and is idempotent.
    reread = q.get("GHI-1")["resolution"]
    assert reread["unresolved_ack"] == res["unresolved_ack"]
    again = q.ack_resolution("GHI-1", targets=[("unresolved", 0)], by="amir")
    assert again["resolution"]["unresolved_ack"]["0"]["at"] == res["unresolved_ack"]["0"]["at"]

    # --all covers every field; undo removes it again.
    every = q.ack_resolution("GHI-1", all_items=True)["resolution"]
    assert every["caveats_ack"].keys() == {"0"}
    assert every["unresolved_ack"].keys() == {"0", "1"}
    undone = q.ack_resolution("GHI-1", targets=[("caveats", 0)], undo=True)["resolution"]
    assert "caveats_ack" not in undone

    assert [e["event"] for e in q.get("GHI-1")["history"]][-4:] == [
        "close", "ack", "ack", "unack",
    ]


def test_github_backend_ack_rejects_bad_field_index_and_ticket(tmp_path, monkeypatch):
    import watchtower.github_backend as github_backend_mod

    _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)

    q.enqueue(project="GHI", title="no resolution yet", note="n", text="b")
    with pytest.raises(ValueError, match="no caveat/follow-up/unresolved"):
        q.ack_resolution("GHI-1", all_items=True)

    q.claim_next("worker-1", project="GHI")
    q.close("GHI-1", "worker-1", resolution={"summary": "s", "unresolved": ["a"]})
    with pytest.raises(ValueError, match="unknown resolution field"):
        q.ack_resolution("GHI-1", targets=[("bogus", 0)])
    with pytest.raises(ValueError, match="no index 4"):
        q.ack_resolution("GHI-1", targets=[("unresolved", 3)])
    with pytest.raises(ValueError, match="nothing selected"):
        q.ack_resolution("GHI-1", targets=[])
    # A ref with no issue behind it surfaces the backend's own not-found
    # error, as every other GitHub-backed operation does.
    with pytest.raises(github_backend_mod.GitHubBackendError):
        q.ack_resolution("GHI-999", all_items=True)


def test_fresh_read_seeds_from_persisted_cache_and_revalidates_with_etag(
    tmp_path, monkeypatch
):
    """WATCHTOWER-16, tightened by W4-4: a cold `fresh=True` process (wt claim
    / wt ls / wt status / the reconciler's dispatch path) must not pay an
    uncapped GraphQL `gh issue list`.

    WATCHTOWER-16 achieved that by seeding the process from the poller's
    snapshot so it could revalidate with a conditional REST probe instead.
    W4-4 goes one step further: inside `_persisted_list_ttl_s()` the snapshot
    is *served*, so a cold fresh read costs no `gh` invocation at all -- not
    the GraphQL list, and not the probe. Past the TTL the probe path below
    still applies, and the seeded validator is still what makes it cheap.
    """
    import watchtower.github_backend as github_backend

    monkeypatch.setenv(
        "WATCHTOWER_GH_LIST_CACHE_FILE", str(tmp_path / "gh-list-cache.json")
    )
    monkeypatch.setenv(
        "WATCHTOWER_GH_CONNECTIVITY_FILE", str(tmp_path / "gh-connectivity.json")
    )
    github_backend._LIST_CACHE.clear()

    repo = "acme/fresh-seed-test"
    issue = {
        "number": 1, "title": "cached", "body": "", "state": "OPEN",
        "url": f"https://github.com/{repo}/issues/1",
        "assignees": [], "labels": [], "createdAt": "2026-07-01T00:00:00Z",
        "updatedAt": "2026-07-01T00:00:00Z", "closedAt": None,
    }
    github_backend._write_persisted_list_entry(
        f"{repo}:open",
        {
            "at": time.time(),
            "data": [issue],
            "etag": '"v1"',
            "fetched_at": time.time(),
        },
    )

    backend = github_backend.GitHubIssuesBackend("T", repo=repo)
    probes = []

    def unexpected_run(args, *, check=True):
        raise AssertionError("fresh read must not spend a GraphQL list here")

    monkeypatch.setattr(backend, "_run", unexpected_run)
    monkeypatch.setattr(
        backend, "_run_raw", lambda args: (probes.append(list(args)), _not_modified())[1]
    )

    assert backend._list_issues("open", fresh=True) == [issue]
    assert probes == [], "a snapshot inside the TTL is served, not revalidated"

    # Past the TTL the reader does revalidate -- and inherits the poller's
    # validator to do it, which is the guarantee WATCHTOWER-16 added.
    github_backend._LIST_CACHE.clear()
    monkeypatch.setenv("WATCHTOWER_GH_LIST_TTL_S", "0.001")
    time.sleep(0.01)
    assert backend._list_issues("open", fresh=True) == [issue]
    assert 'If-None-Match: "v1"' in probes[-1]


def test_fresh_read_seeded_from_persisted_cache_honors_the_fetch_rate_cap(
    tmp_path, monkeypatch
):
    """Same seed, but the repo genuinely changed (probe 200). The heavy-fetch
    rate cap -- previously invisible to a cold CLI process -- now applies:
    within the cap the seeded snapshot is served, past it the fetch runs.

    The snapshot is aged past `_persisted_list_ttl_s()` throughout, because
    since W4-4 the TTL gate sits *in front* of this cap: inside the TTL the
    reader returns the snapshot and never reaches the probe. This test is
    about what happens once it does."""
    import watchtower.github_backend as github_backend

    monkeypatch.setenv(
        "WATCHTOWER_GH_LIST_CACHE_FILE", str(tmp_path / "gh-list-cache.json")
    )
    monkeypatch.setenv(
        "WATCHTOWER_GH_CONNECTIVITY_FILE", str(tmp_path / "gh-connectivity.json")
    )
    monkeypatch.setattr(github_backend, "_LIST_FETCH_MIN_INTERVAL_S", 60.0)
    github_backend._LIST_CACHE.clear()

    repo = "acme/fresh-seed-cap-test"
    issue = {
        "number": 1, "title": "cached", "body": "", "state": "OPEN",
        "url": f"https://github.com/{repo}/issues/1",
        "assignees": [], "labels": [], "createdAt": "2026-07-01T00:00:00Z",
        "updatedAt": "2026-07-01T00:00:00Z", "closedAt": None,
    }
    stale_at = time.time() - (github_backend._PERSISTED_LIST_STALE_S + 1)
    entry = {
        "at": stale_at, "data": [issue], "etag": '"v1"',
        "fetched_at": time.time(),
    }
    github_backend._write_persisted_list_entry(f"{repo}:open", dict(entry))

    backend = github_backend.GitHubIssuesBackend("T", repo=repo)
    counts = {"fetch": 0}

    def fake_run(args, *, check=True):
        counts["fetch"] += 1
        return json.dumps([issue])

    monkeypatch.setattr(backend, "_run", fake_run)
    monkeypatch.setattr(backend, "_run_raw", lambda args: _ok(etag="v2"))

    assert backend._list_issues("open", fresh=True) == [issue]
    assert counts["fetch"] == 0  # changed, but capped by the poller's clock

    # Past the cap, the same cold-process read does pay for the real list.
    github_backend._LIST_CACHE.clear()
    entry["fetched_at"] = time.time() - 61.0
    github_backend._write_persisted_list_entry(f"{repo}:open", dict(entry))
    assert backend._list_issues("open", fresh=True) == [issue]
    assert counts["fetch"] == 1


def test_poller_persists_the_etag_and_fetch_clock_for_other_processes(
    tmp_path, monkeypatch
):
    """The seed above only works if the poller writes its validator and
    fetch clock to the shared file, not just the data."""
    import watchtower.github_backend as github_backend

    monkeypatch.setenv(
        "WATCHTOWER_GH_LIST_CACHE_FILE", str(tmp_path / "gh-list-cache.json")
    )
    monkeypatch.setattr(github_backend, "_LIST_FETCH_MIN_INTERVAL_S", 0.0)
    github_backend._LIST_CACHE.clear()

    repo = "acme/poller-etag-persist-test"
    issue = {
        "number": 1, "title": "one", "body": "", "state": "OPEN",
        "url": f"https://github.com/{repo}/issues/1",
        "assignees": [], "labels": [], "createdAt": "2026-07-01T00:00:00Z",
        "updatedAt": "2026-07-01T00:00:00Z", "closedAt": None,
    }

    monkeypatch.setattr(
        github_backend.GitHubIssuesBackend,
        "_run",
        lambda self, args, check=True: json.dumps(
            [issue] if args[args.index("--state") + 1] == "open" else []
        ),
    )
    monkeypatch.setattr(
        github_backend.GitHubIssuesBackend,
        "_run_raw",
        lambda self, args, **kw: _ok(etag="v7"),
    )

    # First sweep bootstraps (nothing to validate yet); the second one probes.
    github_backend.refresh_persisted_list_cache(repo)
    github_backend.refresh_persisted_list_cache(repo)

    persisted = github_backend._read_persisted_list_cache()[f"{repo}:open"]
    assert persisted["etag"] == '"v7"'
    assert persisted["fetched_at"] > 0


# ============================================ user-level rate-limit hold (WT-19)

def test_rate_limit_error_on_any_gh_call_holds_off_live_calls(tmp_path, monkeypatch):
    """`gh api rate_limit` cannot see GitHub's user-level aggregate limit, so
    the pre-emptive guard passed while every GraphQL call failed. Observed
    rate-limit errors must set a hold of their own."""
    import watchtower.github_backend as github_backend

    monkeypatch.setenv(
        "WATCHTOWER_GH_CONNECTIVITY_FILE", str(tmp_path / "gh-connectivity.json")
    )
    # Don't shell out for the reset window in a unit test.
    monkeypatch.setattr(github_backend, "_rate_limit_hold_seconds", lambda: 300.0)
    backend = github_backend.GitHubIssuesBackend("T", repo="acme/ratelimit-test")
    monkeypatch.setattr(
        backend,
        "_run_raw",
        lambda args, **kw: _proc(
            1, stderr="API rate limit already exceeded for user ID 255024423."
        ),
    )

    with pytest.raises(github_backend.GitHubBackendError):
        backend._run(["issue", "view", "1", "--repo", backend.repo])

    state = github_backend._load_connectivity()
    assert state["rate_limited_until"], "the hold must be persisted"
    active, _ = github_backend._gh_backoff_active()
    assert active is True, "a rate-limit error must suppress live calls"


def test_rate_limit_hold_survives_when_the_generic_ladder_is_shorter(
    tmp_path, monkeypatch
):
    """The 60s unreachability ladder is too short for a quota wall: retrying
    in a minute just spends quota that is already gone."""
    import watchtower.github_backend as github_backend

    monkeypatch.setenv(
        "WATCHTOWER_GH_CONNECTIVITY_FILE", str(tmp_path / "gh-connectivity.json")
    )
    monkeypatch.setattr(github_backend, "_rate_limit_hold_seconds", lambda: 600.0)
    monkeypatch.setattr(github_backend, "_GH_BACKOFF_BASE_S", 60.0)

    github_backend._record_gh_failure("API rate limit exceeded for user ID 1234.")
    state = github_backend._load_connectivity()
    assert state["next_retry_at"] == state["rate_limited_until"]

    delta = (
        github_backend._parse_iso(state["next_retry_at"])
        - datetime.now(timezone.utc)
    ).total_seconds()
    assert delta > 120, "a rate-limit hold must outlast the first backoff step"


def test_a_successful_fetch_clears_the_rate_limit_hold(tmp_path, monkeypatch):
    import watchtower.github_backend as github_backend

    monkeypatch.setenv(
        "WATCHTOWER_GH_CONNECTIVITY_FILE", str(tmp_path / "gh-connectivity.json")
    )
    monkeypatch.setattr(github_backend, "_rate_limit_hold_seconds", lambda: 600.0)
    github_backend._record_gh_rate_limited("API rate limit exceeded")
    assert github_backend._gh_backoff_active()[0] is True

    github_backend._record_gh_success()
    state = github_backend._load_connectivity()
    assert state["rate_limited_until"] is None
    assert github_backend._gh_backoff_active()[0] is False


def test_non_rate_limit_errors_do_not_set_a_hold(tmp_path, monkeypatch):
    import watchtower.github_backend as github_backend

    monkeypatch.setenv(
        "WATCHTOWER_GH_CONNECTIVITY_FILE", str(tmp_path / "gh-connectivity.json")
    )
    github_backend._record_gh_failure("HTTP 503: Service Unavailable")
    assert github_backend._load_connectivity()["rate_limited_until"] is None


def test_rate_limit_hold_is_clamped_between_the_min_and_max(monkeypatch):
    """GitHub's reported reset is the wrong bucket's window, so it is a hint:
    never shorter than the floor, never a full-hour blackout."""
    import watchtower.github_backend as github_backend

    def reset_in(seconds):
        return lambda *a, **kw: _proc(0, stdout=str(int(time.time() + seconds)))

    monkeypatch.setattr(github_backend.subprocess, "run", reset_in(5))
    assert github_backend._rate_limit_hold_seconds() == pytest.approx(
        github_backend._GH_RATE_LIMIT_MIN_HOLD_S, abs=1
    )
    monkeypatch.setattr(github_backend.subprocess, "run", reset_in(3600))
    assert github_backend._rate_limit_hold_seconds() == pytest.approx(
        github_backend._GH_RATE_LIMIT_MAX_HOLD_S, abs=1
    )

    def boom(*a, **kw):
        raise OSError("gh missing")

    monkeypatch.setattr(github_backend.subprocess, "run", boom)
    assert (
        github_backend._rate_limit_hold_seconds()
        == github_backend._GH_RATE_LIMIT_MIN_HOLD_S
    )


def test_github_release_refuses_to_reopen_a_closed_ticket(tmp_path, monkeypatch):
    """OPS-854: `wt release` on a GitHub-backed ticket must honor the same
    require_status="in_progress" compare-and-swap the local backend has.
    The guard was silently dropped at the backend boundary, so releasing a
    ticket that was already closed ran `gh issue reopen` on it -- and the
    worker, told its close hadn't stuck, closed the ticket a second time
    (BECKY-1141)."""
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)

    item = q.enqueue(project="GHI", note="released after close", source="test")
    claimed = q.claim_next("worker-1", project="GHI")
    assert claimed["ref"] == item["ref"]
    closed = q.close(item["ref"], "worker-1", resolution={"summary": "done"})
    assert closed["status"] == "closed"

    # A release racing the close (or retrying after it) must be a no-op,
    # not a reopen.
    assert q.release(item["ref"], session_id="worker-1") is None
    assert q.get(item["ref"])["status"] == "closed"
    gh_state = json.loads(state.read_text())
    assert gh_state["issues"][0]["state"] == "CLOSED"
    assert not any(
        cmd[:2] == ["issue", "reopen"] for cmd in gh_state["commands"]
    )

    # Releasing a genuinely in-progress claim still works.
    item2 = q.enqueue(project="GHI", note="real release", source="test")
    claimed2 = q.claim_next("worker-1", project="GHI")
    assert claimed2["ref"] == item2["ref"]
    released = q.release(item2["ref"], session_id="worker-1")
    assert released is not None
    assert released["status"] == "open"
    assert q.get(item2["ref"])["status"] == "open"


def test_claim_guard_reverifies_a_stale_held_listing(tmp_path, monkeypatch):
    """OPS-854: after `wt close`, a GitHub queue's list snapshot can keep
    showing the just-closed ticket as in_progress for minutes (the poller's
    in-process cache survives the close's invalidation and re-persists the
    pre-close listing). The one-ticket-at-a-time guard must re-read each
    held ticket directly before refusing the worker's next claim."""
    _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)

    first = q.enqueue(project="GHI", note="closed by this worker", source="test")
    second = q.enqueue(project="GHI", note="next ticket", source="test")
    claimed = q.claim_next("worker-1", project="GHI")
    assert claimed["ref"] == first["ref"]
    stale_snapshot = dict(claimed)  # in_progress, claimed_by worker-1
    closed = q.close(first["ref"], "worker-1", resolution={"summary": "done"})
    assert closed["status"] == "closed"

    import watchtower.github_backend as github_backend

    orig_list_items = github_backend.GitHubIssuesBackend.list_items

    def stale_listing(self, *args, **kwargs):
        items = orig_list_items(self, *args, **kwargs)
        if kwargs.get("status") == "in_progress":
            return [stale_snapshot] + [
                it for it in items if it.get("ref") != first["ref"]
            ]
        return items

    monkeypatch.setattr(
        github_backend.GitHubIssuesBackend, "list_items", stale_listing
    )

    # The stale listing alone would refuse with "you still hold GHI-1"; the
    # direct re-read sees the close and the claim proceeds to GHI-2.
    nxt = q.claim_next("worker-1", project="GHI")
    assert nxt is not None
    assert nxt["ref"] == second["ref"]
    assert nxt["claimed_by"] == "worker-1"


def test_claim_guard_still_refuses_a_genuinely_held_ticket(tmp_path, monkeypatch):
    """The re-verification must not weaken the WATCHTOWER-20 guard: a ticket
    that is still genuinely in_progress under this worker still refuses the
    next claim."""
    _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)

    first = q.enqueue(project="GHI", note="still being worked", source="test")
    q.enqueue(project="GHI", note="next ticket", source="test")
    claimed = q.claim_next("worker-1", project="GHI")
    assert claimed["ref"] == first["ref"]

    with pytest.raises(ValueError, match=r"claim refused: you still hold GHI-1"):
        q.claim_next("worker-1", project="GHI")


def test_reconcile_skip_reason_names_grace_not_a_filter(tmp_path, monkeypatch):
    """A queue skipped during the grace window must SAY grace.

    The old reason string was inferred, not observed -- any depth==0 with
    open tickets was reported as "filtered by claim_types/readiness". Grace
    is the common real cause and was never one of the two named, so the log
    asserted a filter that wasn't acting. Two workers in a row believed it
    and went hunting for a stale-read bug that didn't exist (WATCHTOWER-24,
    WATCHTOWER-26); this is the guard against reintroducing that guess.
    """
    from datetime import datetime, timedelta, timezone

    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    import watchtower.workers as workers

    importlib.reload(workers)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    config.set_auto_drain("GHI", True)
    config.set_grace_s("GHI", 180)

    just_filed = _fake_issue(1, "Filed seconds ago")
    just_filed["createdAt"] = (
        datetime.now(timezone.utc) - timedelta(seconds=20)
    ).strftime("%Y-%m-%dT%H:%M:%SZ")
    _write_fake_issues(state, [just_filed])

    result = workers.reconcile_once(dry_run=True)
    assert result["spawned"] == []
    reason = next(s["reason"] for s in result["skipped"] if s["queue"] == "GHI")

    assert "grace_s=180" in reason, reason
    # The specific false claim this ticket was filed about.
    assert "claim_types" not in reason and "readiness" not in reason, reason


def test_reconcile_skip_reason_names_readiness_when_readiness_is_the_gate(
    tmp_path, monkeypatch
):
    """The other half: when readiness really is what holds the queue back,
    the reason names it (and which value), rather than the old catch-all."""
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    import watchtower.workers as workers

    importlib.reload(workers)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)  # auto-drain on, grace 0 -- grace cannot be the cause
    import watchtower.github_backend as github_backend

    _write_fake_issues(
        state,
        [
            _fake_issue(
                1,
                "Half-formed",
                body=github_backend._body_with_metadata(
                    "Half-formed", {"readiness": "needs-spec"}
                ),
            )
        ],
    )

    result = workers.reconcile_once(dry_run=True)
    assert result["spawned"] == []
    reason = next(s["reason"] for s in result["skipped"] if s["queue"] == "GHI")

    assert "needs-spec" in reason, reason
    assert "grace" not in reason, reason


_SENTINEL = "CAVEAT-SENTINEL"
# Linux caps ONE argv string at MAX_ARG_STRLEN = 32 pages. That is 128 KiB on
# 4 KiB-page kernels and more on 16/64 KiB-page arm64 kernels. Other systems
# have no per-argument cap, so the fixture targets the common Linux value
# there; reading their page size would demand 512 KiB on Apple Silicon
# (WATCHTOWER-43).
_ARG_STRLEN_MAX = 32 * (os.sysconf("SC_PAGE_SIZE") if sys.platform.startswith("linux") else 4096)


def _witness_count(floor, bytes_each):
    """Enough caveats to clear the limit with 20% to spare, never fewer than
    ``floor`` (the original 128 KiB sizing)."""
    return max(floor, -(-_ARG_STRLEN_MAX * 6 // 5 // bytes_each))


# Two witnesses past MAX_ARG_STRLEN once normalized into the close comment:
# at 128 KiB, 40 x 4000 ASCII (~160 KB) and 12 x 4000 emoji (~192 KB UTF-8).
_OVERSIZED_CAVEATS = {
    "ascii": [f"{_SENTINEL} {i}: \"q\" 'q'\\\n" + "a" * 4000
              for i in range(_witness_count(40, 4000))],
    "unicode": [f"{_SENTINEL} {i}: é中 \"q\"\r\n" + "\U0001F600" * 4000
                for i in range(_witness_count(12, 16000))],
}


def _oversized_close_setup(tmp_path, monkeypatch, kind="unicode"):
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)
    q.enqueue(project="GHI", title="long close", note="n", text="b")
    q.claim_next("worker-1", project="GHI")
    import watchtower.github_backend as github_backend
    # These prove the close-comment transport; the bodies they produce are
    # past GitHub's own cap, which WT-44's pre-write guard would refuse.
    monkeypatch.setattr(github_backend, "_ISSUE_BODY_MAX_BYTES", 1 << 30)
    return state, q, github_backend, {"summary": "done", "caveats": _OVERSIZED_CAVEATS[kind]}


def _cmds(state, verb):
    return [c for c in json.loads(state.read_text())["commands"] if c[:2] == ["issue", verb]]


def _assert_no_content_leak(tmp_path, state, text):
    """No error/log/connectivity leak. WT-83 deliberately retains fetched
    prose in its private full-text source snapshots; only that cache is exempt.
    """
    assert _SENTINEL not in text
    for f in tmp_path.rglob("*"):
        if f.is_file() and f != state and f.suffix != ".py" and f.name != "gh":
            from watchtower import related_snapshots
            if f.is_relative_to(related_snapshots.directory()) and f.suffix == ".json":
                assert f.stat().st_mode & 0o077 == 0, f
                continue
            assert _SENTINEL not in f.read_text(errors="replace"), f


@pytest.mark.parametrize("kind", ["ascii", "unicode"])
def test_github_close_with_oversized_resolution_posts_comment_via_stdin(tmp_path, monkeypatch, kind):
    """WT-40 verify: `gh issue close --comment` has no file/stdin form, so a
    resolution past the per-argument limit died with E2BIG. The close comment
    now goes through `issue comment --body-file -`, then a bare close."""
    state, q, github_backend, resolution = _oversized_close_setup(tmp_path, monkeypatch, kind)

    closed = q.close("GHI-1", "worker-1", resolution=resolution)

    assert closed["status"] == "closed"
    data = json.loads(state.read_text())
    issue = data["issues"][0]
    assert issue["state"] == "CLOSED"
    expected = github_backend._resolution_comment(closed["resolution"])
    assert len(expected.encode("utf-8")) > _ARG_STRLEN_MAX
    # The pre-existing normalization clips each caveat; the transport must
    # then carry every normalized caveat whole.
    assert len(closed["resolution"]["caveats"]) == len(_OVERSIZED_CAVEATS[kind])
    assert all(f"- {c}" in expected for c in closed["resolution"]["caveats"])
    assert [c["body"] for c in issue["comments"]] == [expected]
    cmds = [c[:2] for c in data["commands"]]
    assert cmds.count(["issue", "comment"]) == 1 and cmds.count(["issue", "close"]) == 1
    assert cmds.index(["issue", "comment"]) < cmds.index(["issue", "close"])
    assert _cmds(state, "close")[0] == ["issue", "close", "1", "--repo", "test-owner/test-repo"]
    _assert_no_content_leak(tmp_path, state, "")


@pytest.mark.parametrize("mode", ["fail", "ratelimit"])
def test_github_close_resolution_comment_failure_does_not_close(tmp_path, monkeypatch, mode):
    state, q, github_backend, resolution = _oversized_close_setup(tmp_path, monkeypatch)
    limited = []
    monkeypatch.setattr(github_backend, "_record_gh_rate_limited", limited.append)
    monkeypatch.setenv("FAKE_GH_FAIL", f"issue comment={mode}")

    with pytest.raises(github_backend.GitHubBackendError) as exc:
        q.close("GHI-1", "worker-1", resolution=resolution)

    assert _cmds(state, "close") == [], "no close when the resolution was not posted"
    assert len(_cmds(state, "comment")) == 1, "no retry beyond existing semantics"
    assert json.loads(state.read_text())["issues"][0]["state"] == "OPEN"
    assert "--body-file -" in str(exc.value)
    assert bool(limited) == (mode == "ratelimit"), "quota errors are still recorded"
    _assert_no_content_leak(tmp_path, state, str(exc.value))


def test_github_close_resolution_comment_timeout_does_not_close(tmp_path, monkeypatch):
    state, q, github_backend, resolution = _oversized_close_setup(tmp_path, monkeypatch)
    monkeypatch.setenv("FAKE_GH_FAIL", "issue comment=hang")
    real_run = github_backend.subprocess.run
    bounds = []

    def short_run(cmd, *a, **k):
        if cmd[:3] == ["gh", "issue", "comment"]:
            bounds.append(k.get("timeout"))
            k["timeout"] = 2
        return real_run(cmd, *a, **k)

    monkeypatch.setattr(github_backend.subprocess, "run", short_run)
    with pytest.raises(github_backend.GitHubBackendError) as exc:
        q.close("GHI-1", "worker-1", resolution=resolution)

    assert bounds == [60], "the production timeout bound is unchanged"
    assert "timed out" in str(exc.value)
    assert _cmds(state, "close") == []
    assert json.loads(state.read_text())["issues"][0]["state"] == "OPEN"
    _assert_no_content_leak(tmp_path, state, str(exc.value))


def test_github_close_resolution_auth_heal_resends_then_closes(tmp_path, monkeypatch):
    state, q, github_backend, resolution = _oversized_close_setup(tmp_path, monkeypatch)
    monkeypatch.setenv("FAKE_GH_FAIL", "issue comment=auth_once")
    monkeypatch.setattr(github_backend, "_attempt_auth_self_heal", lambda: True)

    closed = q.close("GHI-1", "worker-1", resolution=resolution)

    expected = github_backend._resolution_comment(closed["resolution"])
    comments = _cmds(state, "comment")
    assert len(comments) == 2, "one auth-heal retry, as before"
    assert [_fake_opt(c, "--body") for c in comments] == [expected, expected]
    issue = json.loads(state.read_text())["issues"][0]
    assert [c["body"] for c in issue["comments"]] == [expected]
    assert issue["state"] == "CLOSED"


def test_github_close_failure_after_resolution_posted_raises(tmp_path, monkeypatch):
    """Same two writes gh's own `close --comment` makes: if the close itself
    fails, the comment has landed and the error still surfaces (no swallow)."""
    state, q, github_backend, resolution = _oversized_close_setup(tmp_path, monkeypatch)
    monkeypatch.setenv("FAKE_GH_FAIL", "issue close=fail")

    with pytest.raises(github_backend.GitHubBackendError) as exc:
        q.close("GHI-1", "worker-1", resolution=resolution)

    assert len(_cmds(state, "comment")) == 1 and len(_cmds(state, "close")) == 1
    assert json.loads(state.read_text())["issues"][0]["state"] == "OPEN"
    _assert_no_content_leak(tmp_path, state, str(exc.value))


_SMALL_RESOLUTION = {"summary": "done é \"q\"", "caveats": ["short \U0001F600\r\nline"]}


def _close_backend(github_backend):
    return github_backend.GitHubIssuesBackend("GHI", repo="test-owner/test-repo")


def _resolution(kind):
    if kind == "small":
        return dict(_SMALL_RESOLUTION)
    return {"summary": "done", "caveats": _OVERSIZED_CAVEATS[kind]}


def _issue(state):
    return json.loads(state.read_text())["issues"][0]


# Every close below runs the real update_status -> _run -> subprocess path.
# "small" stays under the argv limit so the same checks run on the original
# `gh issue close --comment` transport too (the idempotency baseline); the
# oversized kinds are the WT-40 witnesses.
_CLOSE_KINDS = ["small", "ascii", "unicode"]


@pytest.mark.parametrize("kind", _CLOSE_KINDS)
def test_github_close_of_already_closed_issue_posts_no_resolution(tmp_path, monkeypatch, kind):
    """gh 2.101 returns early on CLOSED before posting --comment; we match it."""
    state, q, github_backend, _ = _oversized_close_setup(tmp_path, monkeypatch)
    data = json.loads(state.read_text())
    data["issues"][0]["state"] = "CLOSED"
    state.write_text(json.dumps(data))

    closed = _close_backend(github_backend).update_status(
        "GHI-1", "closed", session_id="worker-1", resolution=_resolution(kind))

    assert closed["status"] == "closed"
    assert _issue(state)["comments"] == []
    assert _cmds(state, "comment") == []


@pytest.mark.parametrize("kind", _CLOSE_KINDS)
def test_github_repeated_close_posts_resolution_once(tmp_path, monkeypatch, kind):
    state, q, github_backend, _ = _oversized_close_setup(tmp_path, monkeypatch)
    backend = _close_backend(github_backend)

    for _ in range(2):
        closed = backend.update_status("GHI-1", "closed", session_id="worker-1",
                                       resolution=_resolution(kind))
        assert closed["status"] == "closed"

    expected = github_backend._resolution_comment(closed["resolution"])
    assert [c["body"] for c in _issue(state)["comments"]] == [expected]


@pytest.mark.parametrize("kind", _CLOSE_KINDS)
def test_github_close_retry_after_lost_close_response_posts_once(tmp_path, monkeypatch, kind):
    """The server accepted the close but the response was lost: the caller
    sees an error and retries, and the retry must not re-post."""
    state, q, github_backend, _ = _oversized_close_setup(tmp_path, monkeypatch)
    backend = _close_backend(github_backend)
    monkeypatch.setenv("FAKE_GH_FAIL", "issue close=lost")
    with pytest.raises(github_backend.GitHubBackendError) as exc:
        backend.update_status("GHI-1", "closed", session_id="worker-1",
                              resolution=_resolution(kind))
    assert _issue(state)["state"] == "CLOSED"
    _assert_no_content_leak(tmp_path, state, str(exc.value))

    monkeypatch.delenv("FAKE_GH_FAIL")
    closed = backend.update_status("GHI-1", "closed", session_id="worker-1",
                                   resolution=_resolution(kind))

    assert closed["status"] == "closed"
    assert len(_issue(state)["comments"]) == 1


@pytest.mark.parametrize("kind", _CLOSE_KINDS)
def test_github_close_failure_while_open_retries_like_gh(tmp_path, monkeypatch, kind):
    """A close that failed while the issue stayed OPEN is not recorded as
    success, and a retry re-runs gh's full sequence: the issue is OPEN, so
    the resolution is posted again, as `gh issue close --comment` would."""
    state, q, github_backend, _ = _oversized_close_setup(tmp_path, monkeypatch)
    backend = _close_backend(github_backend)
    monkeypatch.setenv("FAKE_GH_FAIL", "issue close=fail")
    with pytest.raises(github_backend.GitHubBackendError):
        backend.update_status("GHI-1", "closed", session_id="worker-1",
                              resolution=_resolution(kind))
    assert _issue(state)["state"] == "OPEN"

    monkeypatch.delenv("FAKE_GH_FAIL")
    closed = backend.update_status("GHI-1", "closed", session_id="worker-1",
                                   resolution=_resolution(kind))

    assert closed["status"] == "closed"
    assert _issue(state)["state"] == "CLOSED"
    assert len(_issue(state)["comments"]) == 2


@pytest.mark.parametrize("mode", ["fail", "ratelimit", "unknown", "hang"])
def test_github_close_state_read_failure_neither_comments_nor_closes(tmp_path, monkeypatch, mode):
    """An unknown state is an error, never a guess: no comment, no close."""
    state, q, github_backend, resolution = _oversized_close_setup(tmp_path, monkeypatch)
    limited = []
    monkeypatch.setattr(github_backend, "_record_gh_rate_limited", limited.append)
    monkeypatch.setenv("FAKE_GH_FAIL", f"issue view={mode}")
    monkeypatch.setenv("FAKE_GH_FAIL_ARG", "state")
    real_run = github_backend.subprocess.run

    def short_run(cmd, *a, **k):
        if cmd[:3] == ["gh", "issue", "view"] and "state" in cmd:
            k["timeout"] = 2
        return real_run(cmd, *a, **k)

    monkeypatch.setattr(github_backend.subprocess, "run", short_run)
    with pytest.raises(github_backend.GitHubBackendError) as exc:
        _close_backend(github_backend).update_status(
            "GHI-1", "closed", session_id="worker-1", resolution=resolution)

    assert _cmds(state, "comment") == [] and _cmds(state, "close") == []
    assert _issue(state)["state"] == "OPEN"
    assert bool(limited) == (mode == "ratelimit")
    _assert_no_content_leak(tmp_path, state, str(exc.value))


def test_github_close_state_read_auth_heal_then_closes_once(tmp_path, monkeypatch):
    state, q, github_backend, resolution = _oversized_close_setup(tmp_path, monkeypatch)
    monkeypatch.setenv("FAKE_GH_FAIL", "issue view=auth_once")
    monkeypatch.setenv("FAKE_GH_FAIL_ARG", "state")
    monkeypatch.setattr(github_backend, "_attempt_auth_self_heal", lambda: True)

    closed = _close_backend(github_backend).update_status(
        "GHI-1", "closed", session_id="worker-1", resolution=resolution)

    assert closed["status"] == "closed"
    cmds = [c[:2] for c in json.loads(state.read_text())["commands"]]
    assert cmds.count(["issue", "comment"]) == 1 and cmds.count(["issue", "close"]) == 1
    assert len(_issue(state)["comments"]) == 1


def test_github_reopen_then_close_posts_a_fresh_resolution(tmp_path, monkeypatch):
    """Reopen semantics are untouched: a reopened issue is OPEN again, so its
    next close posts its own resolution."""
    state, q, github_backend, resolution = _oversized_close_setup(tmp_path, monkeypatch)
    backend = _close_backend(github_backend)
    backend.update_status("GHI-1", "closed", session_id="worker-1", resolution=resolution)
    backend.update_status("GHI-1", "open", reason="again")
    assert _issue(state)["state"] == "OPEN"
    backend.update_status("GHI-1", "closed", session_id="worker-1",
                          resolution={"summary": "second"})
    assert len(_issue(state)["comments"]) == 2
    assert _issue(state)["comments"][-1]["body"].startswith("WatchTower resolution: second")


def test_github_backend_records_fix_commit_on_the_issue(tmp_path, monkeypatch):
    """BYM BECKY-1651: the verified --commit SHA must survive onto the issue.

    A What's New card fires on issue CLOSE; the consumer can only gate it on
    the fix being deployed if the issue says which commit fixed it. The SHA is
    written to the metadata block (read from the issue body, no extra fetch)
    AND as a ``Fix-Commit:`` line in the close comment, round-trips on re-read,
    and is dropped again if the ticket is re-closed without one.
    """
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)
    sha = "ed66bfd65" + "a" * 31

    q.enqueue(project="GHI", title="ship it", note="n", text="b")
    q.claim_next("worker-1", project="GHI")
    closed = q.close("GHI-1", "worker-1", resolution={"summary": "done", "commit": sha})

    assert closed["resolution"]["commit"] == sha
    assert q.get("GHI-1")["resolution"]["commit"] == sha
    issue = json.loads(state.read_text())["issues"][0]
    assert f'resolution_commit: "{sha}"' in issue["body"]
    assert any(c["body"].rstrip().endswith(f"Fix-Commit: {sha}") for c in issue["comments"])

    # A no-code re-close must not leave the earlier close's SHA vouching for it.
    q.update_status("GHI-1", "open", reason="redo")
    q.claim_next("worker-1", project="GHI")
    q.close("GHI-1", "worker-1", resolution={"summary": "no code", "no_code": True})
    issue = json.loads(state.read_text())["issues"][0]
    assert "resolution_commit" not in issue["body"]
    assert "commit" not in q.get("GHI-1")["resolution"]


def test_after_gates_claim_on_github_backed_queue(tmp_path, monkeypatch):
    # WT-36: `--after` is honoured on GitHub queues: the dependent is neither
    # claimable nor spawn-worthy depth until its blocker closes as completed.
    _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)

    q.enqueue(project="GHI", title="first", note="n", text="b")
    q.enqueue(project="GHI", title="second", note="n", text="b", blocked_by=["GHI-1"])
    assert q.get("GHI-2")["blocked_by"] == ["GHI-1"]
    with pytest.raises(ValueError, match="does not exist"):
        q.update("GHI-2", blocked_by=["GHI-99"])
    with pytest.raises(ValueError, match="cycle"):
        q.update("GHI-1", blocked_by=["GHI-2"])

    assert q.count_claimable(project="GHI") == 1
    first = q.claim_next("worker-1", project="GHI")
    assert first["ref"] == "GHI-1"
    assert q.claim_next("worker-2", project="GHI") is None
    assert q.count_claimable(project="GHI") == 0

    q.close("GHI-1", "worker-1", resolution={"summary": "done", "no_code": True})
    assert q.count_claimable(project="GHI") == 1
    assert q.claim_next("worker-2", project="GHI")["ref"] == "GHI-2"

    # Clearing the dependency on a later ticket removes the gate.
    q.enqueue(project="GHI", title="third", note="n", text="b", blocked_by=["GHI-2"])
    assert q.claim_next("worker-3", project="GHI") is None
    q.update("GHI-3", blocked_by=[])
    assert q.get("GHI-3")["blocked_by"] == []
    assert q.claim_next("worker-3", project="GHI")["ref"] == "GHI-3"


def test_cross_queue_after_waits_and_wakes_without_human_input(tmp_path, monkeypatch):
    """OPS-74: GitHub queue dependencies gate depth and explicit claims."""
    _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    for name in ("GHI", "UPSTREAM"):
        config.set_backend(name, "github")
        config.set_github_repo(name, "test-owner/test-repo")
        _drainable(config, name)
    upstream = q.enqueue(project="UPSTREAM", title="release", note="n", text="b")
    ref = upstream["ref"]
    dependent = q.enqueue(project="GHI", title="verify production", note="n", text="b",
                          blocked_by=[ref])
    dep = dependent["ref"]
    assert q.get(dep)["needs_input"] is False
    assert q.count_claimable(project="GHI") == 0
    assert q.claim_next("downstream", project="GHI") is None
    with pytest.raises(ValueError, match="waiting"):
        q.claim_by_ref(dep, "downstream")
    with pytest.raises(ValueError, match="cycle"):
        q.update(ref, blocked_by=[dep])
    with pytest.raises(ValueError, match="does not exist"):
        q.update(dep, blocked_by=["UPSTREAM-999"])
    q.claim_by_ref(ref, "upstream")
    q.close(ref, "upstream", resolution={"summary": "deployed", "no_code": True})
    assert q.count_claimable(project="GHI") == 1
    assert q.claim_next("downstream", project="GHI")["ref"] == dep


def test_cross_queue_after_does_not_wake_for_unresolved_completion(tmp_path, monkeypatch):
    _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)
    blocker = q.enqueue(project="LOCAL", title="release", note="n", text="b")
    dep = q.enqueue(project="GHI", title="verify", note="n", text="b",
                    blocked_by=[blocker["ref"]])["ref"]
    q.claim_by_ref(blocker["ref"], "upstream")
    q.close(blocker["ref"], "upstream", resolution={
        "summary": "partial", "no_code": True, "unresolved": ["LOCAL-99 pending"]})
    assert q.count_claimable(project="GHI") == 0
    assert q.claim_next("downstream", project="GHI") is None
    with pytest.raises(ValueError, match="stuck"):
        q.claim_by_ref(dep, "downstream")


def test_claim_heartbeat_renews_only_the_same_claim_held_here(tmp_path, monkeypatch):
    """WT-39: the owning host stamps ``claim_heartbeat`` on its own claim; a
    renewal for another worker/session writes nothing; a system (backstop)
    block records the writing host."""
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)
    item = q.enqueue(project="GHI", note="long build")
    q.claim_by_ref(item["ref"], "worker-1", session_uuid="sess-1")
    backend = q._github_backend_for_project("GHI")
    assert backend.renew_claim_heartbeat("GHI-1", claimed_by="worker-1",
                                         session_id="other") is False
    assert backend.renew_claim_heartbeat("GHI-1", claimed_by="worker-2",
                                         session_id="sess-1") is False
    assert q.get("GHI-1")["claim_heartbeat"] is None
    assert backend.renew_claim_heartbeat("GHI-1", claimed_by="worker-1",
                                         session_id="sess-1") is True
    hb = q.get("GHI-1")["claim_heartbeat"]
    assert hb["machine"] == q.machine_tag() and hb["claimed_by"] == "worker-1"
    assert hb["session_id"] == "sess-1" and hb["at"]
    q.block("GHI-1", "", question="backstop question", origin="system")
    block = [h for h in q.get("GHI-1")["history"] if h["event"] == "block"][-1]
    assert block["machine"] == q.machine_tag()
    assert "claim_heartbeat" in json.loads(state.read_text())["issues"][0]["body"]


def test_block_expect_fence_rechecks_claim_under_the_body_lock(tmp_path, monkeypatch):
    """WT-39: a backstop block carries the claim it decided on; a claim that
    changed (renewed heartbeat, rebound session) by the time the block re-reads
    the issue writes nothing -- no metadata, no issue comment."""
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)
    item = q.enqueue(project="GHI", note="long build")
    q.claim_by_ref(item["ref"], "worker-1", session_uuid="sess-1")
    decided = q.get("GHI-1")
    expect = {k: decided.get(k) for k in ("status", "claimed_by", "claimed_session_id",
                                          "claimed_machine", "needs_input", "claim_heartbeat")}
    # Between the decision and the write, the owning host renews its claim.
    backend = q._github_backend_for_project("GHI")
    assert backend.renew_claim_heartbeat("GHI-1", claimed_by="worker-1", session_id="sess-1")
    before = json.loads(state.read_text())["issues"][0]
    assert q.block("GHI-1", "", question="backstop?", origin="system", expect=expect) is None
    after = json.loads(state.read_text())["issues"][0]
    assert after["body"] == before["body"] and after["comments"] == before["comments"]
    assert q.get("GHI-1")["needs_input"] is False
    # The unchanged claim (re-decided on the fresh read) is blocked as before.
    fresh = q.get("GHI-1")
    expect = {k: fresh.get(k) for k in expect}
    assert q.block("GHI-1", "", question="backstop?", origin="system", expect=expect)
    assert q.get("GHI-1")["needs_input"] is True



def _orphan_snapshot(tmp_path, monkeypatch):
    """A GHI claim by dead-local/old-sess on this host, and the orphan sweep's
    snapshot fence (``liveness._CLAIM_KEYS``) taken from it."""
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)
    item = q.enqueue(project="GHI", note="long build")
    q.claim_by_ref(item["ref"], "dead-local", session_uuid="old-sess")
    from watchtower import liveness
    snap = q.get("GHI-1")
    return state, q, snap, {k: snap.get(k) for k in liveness._CLAIM_KEYS}


def _rewrite_claim(state, snap, **new):
    """Another writer changes the claim on the issue after the snapshot."""
    data = json.loads(state.read_text())
    issue = data["issues"][0]
    for key, old in (("claimed_by", snap["claimed_by"]),
                     ("claimed_session_id", snap["claimed_session_id"]),
                     ("claimed_machine", snap["claimed_machine"])):
        if key in new:
            issue["body"] = issue["body"].replace(str(old), new[key])
    state.write_text(json.dumps(data))


@pytest.mark.parametrize("change", [
    # The verifier's replay: stale local snapshot, live claim on another host.
    {"claimed_by": "live-remote", "claimed_session_id": "live-sess",
     "claimed_machine": "owner-host"},
    {"claimed_session_id": "new-sess"},          # same host, worker resumed
    {"claimed_by": "new-worker"},                # same host, new claimer
])
def test_orphan_reopen_fence_spares_a_claim_changed_since(tmp_path, monkeypatch, change):
    """WT-39: the orphan sweep reopens from a list snapshot naming its dead
    worker; when the fresh read under the body lock names another claimer,
    session or host, the reopen writes nothing at all (body, labels, state,
    comments) and the claim stays exactly as its holder left it."""
    state, q, snap, expect = _orphan_snapshot(tmp_path, monkeypatch)
    _rewrite_claim(state, snap, **change)
    fresh = q.get("GHI-1")
    assert all(fresh[k] == v for k, v in change.items())
    before = json.loads(state.read_text())["issues"][0]
    assert q.update_status("GHI-1", "open", quiet=True, require_status="in_progress",
                           expect=expect) is None
    assert json.loads(state.read_text())["issues"][0] == before
    assert q.get("GHI-1")["status"] == "in_progress"


@pytest.mark.parametrize("expect", [
    {}, "dead-local", ["claimed_by"],
    {"status": "in_progress", "claimed_by": None, "claimed_session_id": ""},
])
def test_orphan_reopen_fence_refuses_missing_or_malformed_identity(
        tmp_path, monkeypatch, expect):
    """A fence that names no claim (or is not a dict) cannot tell the dead
    claim from a live one, so it refuses rather than reopening blind."""
    state, q, _, _ = _orphan_snapshot(tmp_path, monkeypatch)
    before = json.loads(state.read_text())["issues"][0]
    assert q.update_status("GHI-1", "open", quiet=True, require_status="in_progress",
                           expect=expect) is None
    assert json.loads(state.read_text())["issues"][0] == before


def test_orphan_reopen_fence_still_reopens_the_unchanged_dead_claim(tmp_path, monkeypatch):
    state, q, snap, expect = _orphan_snapshot(tmp_path, monkeypatch)
    assert expect["claimed_by"] == "dead-local" and expect["claimed_session_id"] == "old-sess"
    assert q.update_status("GHI-1", "open", quiet=True, require_status="in_progress",
                           expect=expect)
    after = q.get("GHI-1")
    assert after["status"] == "open" and not after.get("claimed_by")


@pytest.mark.parametrize("taken_since", [None, "before_sweep", "in_flight"])
def test_orphan_sweep_real_path_never_reopens_a_github_claim(
        tmp_path, monkeypatch, taken_since):
    """WT-39 verify:3 replay on the real path (workers.requeue_orphaned_tickets
    with the real queue and GitHubIssuesBackend over fake gh). The sweep's
    list snapshot shows this host's dead worker. ``in_flight`` is the
    verifier's witness: another host takes the claim over after every read
    the sweep makes, right before it would write. GitHub edits take no
    precondition, so the sweep makes no write at all on a GitHub claim: the
    ORIGINAL _edit_body is never reached, the issue keeps whatever claim it
    holds, and one bounded recovery request goes to this host's OPS lane."""
    import subprocess

    import watchtower.workers as workers
    from watchtower import github_backend

    state, q, snap, _ = _orphan_snapshot(tmp_path, monkeypatch)
    dead = subprocess.Popen(["true"])
    dead.wait()
    workers.record_worker(dead.pid, "GHI", "codex", "dead-local",
                          repo_path=str(tmp_path), session_id="old-sess")
    stale = q.list_items()
    real_list = q.list_items
    monkeypatch.setattr(q, "list_items", lambda *a, **k: [dict(i) for i in stale])
    edits = []
    original = github_backend.GitHubIssuesBackend._edit_body

    def spy(self, item, body, meta, *extra):
        # The verifier's exact witness: the takeover lands right before the
        # original whole-body write, after every read and fence.
        if taken_since == "in_flight":
            _rewrite_claim(state, snap, **takeover)
        edits.append((item.get("ref"), extra))
        return original(self, item, body, meta, *extra)
    monkeypatch.setattr(github_backend.GitHubIssuesBackend, "_edit_body", spy)
    takeover = dict(claimed_by="live-remote", claimed_session_id="live-sess",
                    claimed_machine="owner-host")
    if taken_since == "before_sweep":
        _rewrite_claim(state, snap, **takeover)
    real_enqueue = q.enqueue
    filed = []

    def enqueue(**kw):
        if taken_since == "in_flight":       # or while the request is filed
            _rewrite_claim(state, snap, **takeover)
        filed.append(kw)
        return real_enqueue(**kw)
    monkeypatch.setattr(q, "enqueue", enqueue)
    before = json.loads(state.read_text())
    reopened = workers.requeue_orphaned_tickets(grace_s=0)
    after = json.loads(state.read_text())

    assert reopened == [] and edits == []
    assert not [c for c in after["commands"][len(before["commands"]):]
                if c[:2] in (["issue", "edit"], ["issue", "comment"],
                             ["issue", "reopen"], ["issue", "close"])]
    fresh = q.get("GHI-1")
    holder = (("live-remote", "live-sess", "owner-host") if taken_since
              else ("dead-local", "old-sess", snap["claimed_machine"]))
    assert fresh["status"] == "in_progress" and not fresh.get("needs_input")
    assert (fresh["claimed_by"], fresh["claimed_session_id"], fresh["claimed_machine"]) == holder
    assert after["issues"][0]["labels"] == before["issues"][0]["labels"]
    assert any("in-progress" in label for label in after["issues"][0]["labels"])
    # The snapshot decided on is the dead local claim; its request is filed
    # once (the OPS lane is local, so it dedupes) and points at `wt release`.
    assert len(filed) == 1 and filed[0]["dedupe_key"].endswith(":dead-local:old-sess:"
                                                                 + str(snap["claimed_at"]) + "#1")
    assert "wt release GHI-1`" in filed[0]["text"]
    monkeypatch.setattr(q, "list_items", lambda *a, **k: [dict(i) for i in stale]
                        + [i for i in real_list(project="OPS")])
    assert workers.requeue_orphaned_tickets(grace_s=0) == [] and len(filed) == 1


def test_backstop_real_path_never_blocks_an_unowned_github_issue(tmp_path, monkeypatch):
    """WT-39 verify:4 replay on the real path (liveness.sweep -> assess ->
    _apply over the real queue and GitHubIssuesBackend, fake gh): an
    in_progress issue with no claimer, aged past the stall window. A spy on
    the ORIGINAL _edit_body injects a live foreign claim right before any
    write (the verifier's witness), and so does the recovery filing. The
    sweep writes nothing on the issue -- no edit, no question comment -- the
    foreign claim survives exactly, and one bounded request goes to OPS."""
    import time

    from watchtower import github_backend, liveness

    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)
    item = q.enqueue(project="GHI", note="half-claimed")
    q.claim_by_ref(item["ref"], "gone", session_uuid="gone-sess")
    snap = q.get("GHI-1")
    data = json.loads(state.read_text())     # strip the claim: work.unowned
    body = data["issues"][0]["body"]
    for key in ("claimed_by", "claimed_session_id", "claimed_machine"):
        body = body.replace(str(snap[key]), "")
    data["issues"][0]["body"] = body
    data["issues"][0]["assignees"] = []      # the verifier's "no assignees"
    state.write_text(json.dumps(data))
    unowned = q.get("GHI-1")
    assert unowned["status"] == "in_progress" and not unowned.get("claimed_by")
    assert liveness.row_of(unowned).id == "work.unowned"

    def take_over():
        data = json.loads(state.read_text())
        issue = data["issues"][0]
        _b, meta = github_backend._split_body(issue["body"])
        meta.update(claimed_by="live-remote", claimed_session_id="live-sess",
                    claimed_machine="owner-host")
        issue["body"] = github_backend._body_with_metadata(_b, meta)
        state.write_text(json.dumps(data))
    edits = []
    original = github_backend.GitHubIssuesBackend._edit_body

    def spy(self, item, body, meta, *extra):
        take_over()
        edits.append(item.get("ref"))
        return original(self, item, body, meta, *extra)
    monkeypatch.setattr(github_backend.GitHubIssuesBackend, "_edit_body", spy)
    real_enqueue, filed = q.enqueue, []

    def enqueue(**kw):
        take_over()
        filed.append(kw)
        return real_enqueue(**kw)
    monkeypatch.setattr(q, "enqueue", enqueue)
    before = json.loads(state.read_text())
    later = time.time() + 10 * liveness.stall_s()
    acted = liveness.sweep(now=later)
    after = json.loads(state.read_text())

    assert [(a["row"], a["action"], a["result"]) for a in acted] == \
        [("work.unowned", "route_owner_host", "done")]
    assert edits == []
    assert not [c for c in after["commands"][len(before["commands"]):]
                if c[:2] in (["issue", "edit"], ["issue", "comment"],
                             ["issue", "reopen"], ["issue", "close"])]
    fresh = q.get("GHI-1")
    assert (fresh["status"], fresh["claimed_by"], fresh["claimed_session_id"],
            fresh["claimed_machine"], bool(fresh.get("needs_input"))) == \
        ("in_progress", "live-remote", "live-sess", "owner-host", False)
    assert after["issues"][0]["labels"] == before["issues"][0]["labels"]
    assert len(filed) == 1 and filed[0]["project"] == "OPS"
    # One open request at a time: the claim is now live-remote's on
    # owner-host, so nothing more is filed for the old unowned identity.
    assert len([a for a in liveness.sweep(now=later) if a["action"] == "route_owner_host"
                and a["ref"] == "GHI-1" and "unowned" in a["row"]]) == 0


def test_update_status_expect_fence_on_a_local_queue(tmp_path, monkeypatch):
    """The same ``expect`` contract holds for the file-backed store."""
    _config, q = _reload_isolated(tmp_path, monkeypatch)
    item = q.enqueue(project="LOC", note="local work")
    q.claim_by_ref(item["ref"], "w-1", session_uuid="s-1")
    snap = q.get(item["ref"])
    stale = {"status": "in_progress", "claimed_by": "w-0",
             "claimed_session_id": snap.get("claimed_session_id")}
    assert q.update_status(item["ref"], "open", require_status="in_progress",
                           expect=stale) is None
    assert q.update_status(item["ref"], "open", require_status="in_progress",
                           expect={}) is None
    assert q.get(item["ref"])["status"] == "in_progress"
    assert q.update_status(item["ref"], "open", require_status="in_progress",
                           expect={"claimed_by": snap["claimed_by"],
                                   "claimed_session_id": snap.get("claimed_session_id")})
    assert q.get(item["ref"])["status"] == "open"


def test_external_reopen_after_close_reads_open_and_unclaimed(tmp_path, monkeypatch):
    """WT-42: a batcher's raw `gh issue reopen` (ADS-32) left the closed run's
    claimed_by in the body, so wt read the reopened issue as in_progress and
    the orphan sweep filed a spurious OPS claim recovery. A claim no later
    than the recorded close is the ended run's, not a live one."""
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)

    item = q.enqueue(project="GHI", note="recurring batch", source="test")
    q.claim_by_ref(item["ref"], "worker-1", session_uuid="old-session")
    closed = q.close(item["ref"], "worker-1", resolution={"summary": "done"})
    assert closed["status"] == "closed"
    assert closed["closed_by"] == "worker-1"

    # Reopen outside wt: only the issue state flips; the body is untouched.
    gh_state = json.loads(state.read_text())
    gh_state["issues"][0]["state"] = "OPEN"
    state.write_text(json.dumps(gh_state))

    reopened = q.get(item["ref"])
    assert reopened["status"] == "open"
    assert reopened["claimed_by"] is None
    assert reopened["claimed_session_id"] is None
    assert reopened["claimed_at"] is None
    assert item["ref"] not in {i["ref"] for i in q.list_items(project="GHI", status="in_progress")}

    # The next claim is a fresh run, even within the close's second, and
    # inherits none of the ended run's identity.
    claimed = q.claim_next("worker-2", project="GHI")
    assert claimed["ref"] == item["ref"]
    assert claimed["status"] == "in_progress"
    assert claimed["claimed_by"] == "worker-2"
    assert claimed["claimed_session_id"] is None
    again = q.get(item["ref"])
    assert again["status"] == "in_progress"
    assert again["claimed_by"] == "worker-2"


def test_claim_after_close_metadata_still_counts_when_later(tmp_path, monkeypatch):
    """WT-42 guard: only a claim at or before the close is stale."""
    from watchtower import github_backend
    meta = {"claimed_by": "w", "claimed_at": "2026-10-29T16:41:00Z",
            "closed_at": "2026-10-29T15:34:00Z"}
    assert not github_backend._claim_predates_close(meta)
    assert github_backend._claim_predates_close({**meta, "claimed_at": "2026-10-29T15:00:00Z"})
    assert github_backend._claim_predates_close({**meta, "claimed_at": "2026-10-29T15:34:00Z"})
    assert github_backend._claim_predates_close({"claimed_by": "w", "closed_at": "2026-10-29T15:34:00Z"})
    assert not github_backend._claim_predates_close({"claimed_by": "w", "claimed_at": "2026-10-29T15:00:00Z"})
    assert not github_backend._claim_predates_close({"closed_at": "2026-10-29T15:34:00Z"})


def test_client_id_github_cli_roundtrip_and_filter(tmp_path, monkeypatch, capsys):
    """Correlation metadata survives the real CLI and issue-body transport."""
    _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend('GHI', 'github')
    config.set_github_repo('GHI', 'test-owner/test-repo')
    from watchtower import cli
    opaque = '  Case/opaque:雪\n"\\ --flag  '
    assert cli.main(['add', '-q', 'GHI', '--title', 'linked', '--client-id', opaque, '--json']) == 0
    item = json.loads(capsys.readouterr().out)
    assert item['client_id'] == opaque
    q.enqueue(project='GHI', note='other')
    assert q.get(item['ref'])['client_id'] == opaque
    assert cli.main(['ls', '-q', 'GHI', '--status', 'all', '--client-id', opaque, '--json']) == 0
    assert [r['ref'] for r in json.loads(capsys.readouterr().out)] == [item['ref']]
    assert cli.main(['edit', item['ref'], '--client-id', 'replacement', '--json']) == 0
    assert json.loads(capsys.readouterr().out)['client_id'] == 'replacement'
    assert q.get(item['ref'])['client_id'] == 'replacement'
    assert cli.main(['ls', '-q', 'GHI', '--client-id', opaque, '--json']) == 0
    assert json.loads(capsys.readouterr().out) == []
    assert cli.main(['edit', item['ref'], '--client-id', '', '--json']) == 0
    assert json.loads(capsys.readouterr().out)['client_id'] == ''
    assert cli.main(['ls', '-q', 'GHI', '--client-id', '', '--json']) == 0
    assert len(json.loads(capsys.readouterr().out)) == 2


def test_tracker_github_blocks_do_not_create_claims(tmp_path, monkeypatch):
    _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend('GHI', 'github')
    config.set_github_repo('GHI', 'test-owner/test-repo')
    config.set_queue_kind('GHI', 'tracker')
    item = q.enqueue(project='GHI', note='Feature decision')
    for operation in (
        lambda: q.claim_next('worker', project='GHI'),
        lambda: q.claim_by_ref(item['ref'], 'worker'),
        lambda: q.mark_runnable(item['ref']),
    ):
        with pytest.raises(ValueError, match='tracker'):
            operation()
    blocked = q.block(item['ref'], session_id='worker', question='Choose an option')
    assert blocked['needs_input'] and not blocked.get('claimed_by')
    assert q.count_claimable('GHI') == q.count_manual_eligible('GHI') == 0
    assert q.peek_next(project='GHI') is None


def test_named_refs_round_trip_github_titles_and_metadata(tmp_path, monkeypatch):
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("SMALL-BUGS", "github")
    config.set_github_repo("SMALL-BUGS", "test-owner/test-repo")
    item = q.enqueue(project="SMALL-BUGS", title="Fix ticket names", note="Details")
    assert item["ref"] == "SMALL-BUGS-1"
    assert item["title"] == "Fix ticket names"
    assert item["slug"] == "fix-ticket-names"
    issue = json.loads(state.read_text())["issues"][0]
    assert issue["title"] == "SMALL-BUGS-1:fix-ticket-names Fix ticket names"
    assert q.get("SMALL-BUGS-1:mistyped")["ref"] == item["ref"]
    assert q.get("SMALL-BUGS-1-old-name")["ref"] == item["ref"]
    edited = q.update("SMALL-BUGS-1:old", title="New title", slug="Renamed ticket")
    assert edited["slug"] == "renamed-ticket"
    assert edited["title"] == "New title"
    issue = json.loads(state.read_text())["issues"][0]
    assert issue["title"] == "SMALL-BUGS-1:renamed-ticket New title"
    assert 'slug: "renamed-ticket"' in issue["body"]
    q.update("SMALL-BUGS-1:anything", title="Another title")
    assert q.get("SMALL-BUGS-1")["slug"] == "renamed-ticket"


def test_plain_labels_set_type_and_readiness_unless_metadata_does(tmp_path, monkeypatch):
    state = _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    _shared_repo_queues(config)
    from watchtower.github_backend import _body_with_metadata
    cases = [
        ([], {}, "bug", ""),
        (["bug", "feature"], {}, "bug", ""),
        (["feature"], {}, "feature", ""),
        (["idea: needs shaping"], {}, "feature", "needs-shaping"),
        (["needs-shaping"], {}, "feature", "needs-shaping"),
        (["feature"], {"type": "bug"}, "bug", ""),
        (["idea: needs shaping"], {"readiness": "ready"}, "feature", "ready"),
    ]
    issues = []
    for n, (labels, meta, _, _) in enumerate(cases, 1):
        issue = _fake_issue(n, f"Issue {n}", labels=labels)
        if meta:
            issue["body"] = _body_with_metadata("Body", meta)
        issues.append(issue)
    _write_fake_issues(state, issues)
    items = {it["number"]: it for it in q.list_items(project="GHC")}
    assert [(items[n]["type"], items[n]["readiness"]) for n in range(1, len(cases) + 1)] == [
        (kind, readiness) for _, _, kind, readiness in cases]


def test_filing_hints_survive_github_creation(tmp_path, monkeypatch):
    _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    item = q.enqueue(project="GHI", note="Possible overlap",
                     filing_hints={"duplicate": ["A-1", "B-2"]})
    hints = [h for h in q.get(item["ref"])["history"] if h["event"] == "filing_hint"]
    assert len(hints) == 1
    assert hints[0]["kind"] == "duplicate" and hints[0]["refs"] == ["A-1", "B-2"]
    assert hints[0]["at"] and hints[0]["by"] == {"kind": "system"}


def test_reopen_clears_stale_owner_wait(tmp_path, monkeypatch):
    state, q, snap, expect = _orphan_snapshot(tmp_path, monkeypatch)
    q.block("GHI-1", session_id="dead-local", question="which way?")
    assert q.get("GHI-1").get("wait")
    result = q.reopen("GHI-1", reason="obsolete question", force=True)
    assert not result.get("wait")
    assert not result.get("needs_input")
    assert not result.get("answered_at")


def test_same_topic_across_lanes(tmp_path, monkeypatch):
    from watchtower import messages
    _install_fake_gh(tmp_path, monkeypatch)
    config, q = _reload_isolated(tmp_path, monkeypatch)
    config.set_backend("GHI", "github")
    config.set_github_repo("GHI", "test-owner/test-repo")
    _drainable(config)
    sent = []
    monkeypatch.setattr(messages, "deliver_message",
                        lambda *a, **kw: sent.append(a) or {"ok": True})
    a = q.enqueue(project="GHI", title="Archive cancelled WordPress hosting", note="From GHI-527")
    q.claim_by_ref(a["ref"], "one")
    b = q.enqueue(project="GHI", title="Urgent cancelled WordPress hosting recovery (#527)",
                  note="New evidence", lane="express")
    assert sent and b["ref"] in sent[-1][1]
    assert q.claim_next("two", project="GHI", lane="express") is None
    with pytest.raises(ValueError, match="overlaps active"):
        q.claim_by_ref(b["ref"], "two")
