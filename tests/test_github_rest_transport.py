"""REST transport for single-issue gh commands (GraphQL burst-limit fix).

`gh issue view/edit/close/reopen/comment/create` use GraphQL; under a fleet of
workers GraphQL answers "rate limit already exceeded" while REST still has
budget. `_run_raw` translates them to `gh api repos/...` by default. These
tests drive the real `_run` -> `_run_raw` -> subprocess path against a fake
`gh` that only speaks REST, so any untranslated call fails loudly.
"""
import json
import os
import stat
import subprocess
import sys
from collections import OrderedDict
from pathlib import Path

import pytest

from watchtower import github_backend

FAKE_REST_GH = r'''#!/usr/bin/env python3
import hashlib, json, os, sys
from pathlib import Path
from urllib.parse import unquote
state = Path(os.environ["FAKE_GH_STATE"])
data = json.loads(state.read_text())
args = sys.argv[1:]
data["commands"].append(args)
def save(): state.write_text(json.dumps(data))
if os.environ.get("FAKE_GH_GRAPHQL_FILE"):
    if args[:2] == ["issue", "create"]:
        i = {
            "number": 1, "title": args[args.index("--title") + 1],
            "body": sys.stdin.read(), "state": "OPEN",
            "url": "https://github.com/o/r/issues/1",
            "labels": [{"name": args[args.index("--label") + 1]}],
        }
        data["issues"].append(i); save(); print(i["url"]); sys.exit(0)
    if args[:2] == ["issue", "edit"]:
        data["issues"][0]["title"] = args[args.index("--title") + 1]
        save(); sys.exit(0)
    if args[:2] == ["issue", "view"]:
        save(); print(json.dumps(data["issues"][0])); sys.exit(0)
if args[:2] == ["issue", "view"] and os.environ.get("FAKE_GH_GRAPHQL_VIEW"):
    save(); print(json.dumps({"number": int(args[2]), "state": "CLOSED", "comments": [{"body": "reply"}]}))
    sys.exit(0)
if args[:1] != ["api"]:
    save(); print("graphql path used: " + " ".join(args), file=sys.stderr); sys.exit(2)
if "graphql" in args and os.environ.get("FAKE_GH_GRAPHQL_FILE"):
    # Who wrote the issue body (WT-201): always the repo's owner here.
    i = data["issues"][0]
    save(); print(json.dumps({"data": {"repository": {"i1": {
        "number": 1, "body": i["body"], "authorAssociation": "OWNER", "author": None,
        "userContentEdits": {"totalCount": 0, "nodes": [], "pageInfo": {"hasNextPage": False}}}}}}))
    sys.exit(0)
method = args[args.index("-X") + 1] if "-X" in args else "GET"
path = [a for a in args[1:] if a.startswith("repos/") or a == "user"][0]
payload = json.loads(sys.stdin.read() or "{}") if "--input" in args else {}
included = os.environ.get("FAKE_GH_HTTP_HEADERS") and "--include" in args
def response(obj, code=200, *, next_page=False):
    raw = json.dumps(obj)
    if included:
        etag = '"' + hashlib.sha256(raw.encode()).hexdigest() + '"'
        if code == 200 and f"If-None-Match: {etag}" in args:
            code = 304
        print(f"HTTP/2.0 {code}")
        print(f"Etag: {etag}")
        print("X-RateLimit-Resource: core")
        print("X-RateLimit-Used: 1")
        print("X-RateLimit-Remaining: 4999")
        print("X-RateLimit-Reset: 1797572400")
        if next_page:
            print('Link: <https://api.github.com/comments?page=2>; rel="next"')
        print()
        if code == 304:
            save(); print("gh: HTTP 304", file=sys.stderr); sys.exit(1)
    print(raw)
if os.environ.get("FAKE_GH_BLANK_VIEW") and method == "GET" and path.count("/") == 4:
    save(); sys.stdout.write("\n"); sys.exit(0)
limit = os.environ.get("FAKE_GH_RATELIMIT")
if limit and (not os.environ.get("FAKE_GH_COMMENTS_LIMIT_ONLY") or "/comments?" in path):
    if limit == "server":
        save(); print("gh: Server Error (HTTP 502)", file=sys.stderr); sys.exit(1)
    error = "You have exceeded a secondary rate limit." if limit == "secondary" else "API rate limit exceeded for user ID 1."
    if limit == "verbose":
        error += (
            " If you reach out to GitHub Support for help, please include the request ID"
            " DC1C:1EBA6E:1D8C6C:2E4B8C:6B0E2F80 and timestamp 2026-12-01 02:22:56 UTC."
            " For more on scraping GitHub and how it may affect your rights, please review"
            " our Terms of Service (https://docs.github.com/en/site-policy/github-terms/github-terms-of-service)"
        )
    if included:
        response({"message": "sensitive error payload"}, 403)
    save(); print(f"gh: {error} (HTTP 403)", file=sys.stderr); sys.exit(1)
if path == "user":
    save(); print(json.dumps({"login": "me-login"})); sys.exit(0)
if os.environ.get("FAKE_GH_RENAMED"):  # o/r is now o/new
    if method != "GET" and path.startswith("repos/o/r/"):
        save(); print('{"message": "Temporary Redirect"}'); print("gh: HTTP 307", file=sys.stderr); sys.exit(1)
    if path in ("repos/o/r", "repos/o/new"):
        save(); print(json.dumps({"full_name": "o/new"})); sys.exit(0)
parts = path.split("?")[0].split("/")  # repos/o/r/issues[/N[/sub[/x]]]
repo = "/".join(parts[1:3])
def issue(n):
    for i in data["issues"]:
        if i["number"] == int(n): return i
    save(); print("gh: Not Found (HTTP 404)", file=sys.stderr); sys.exit(1)
def out(obj): save(); response(obj); sys.exit(0)
if len(parts) == 4 and method == "POST":
    n = len(data["issues"]) + 1
    i = {"number": n, "title": payload["title"], "body": payload.get("body", ""), "state": "open",
         "html_url": f"https://github.com/{repo}/issues/{n}", "labels": [{"name": l} for l in payload.get("labels", [])],
         "assignees": [], "user": {"login": "github-actions[bot]"}, "created_at": "2026-11-05T00:00:00Z",
         "updated_at": "2026-11-05T00:00:00Z", "closed_at": None, "comments": []}
    data["issues"].append(i); out(i)
i = issue(parts[4])
sub = parts[5] if len(parts) > 5 else None
if sub is None and method == "GET": out(dict(i, comments=len(i["comments"])))
if sub is None and method == "PATCH":
    for k in ("title", "body"):
        if k in payload: i[k] = payload[k]
    if "state" in payload:
        i["state"] = payload["state"]; i["closed_at"] = "2026-11-05T01:00:00Z" if payload["state"] == "closed" else None
    out(i)
if sub == "comments" and method == "GET":
    cs = i["comments"]
    if included:
        save()
        response(cs[:100], next_page=len(cs)>100)
        if len(cs)>100 and "--paginate" in args:
            response(cs[100:])
        sys.exit(0)
    save(); print(json.dumps(cs[:1])); print(json.dumps(cs[1:])); sys.exit(0)  # two pages
if sub == "comments" and method == "POST":
    c = {"node_id": f"IC_{len(i['comments'])+1}", "user": {"login": "me-login"}, "body": payload["body"],
         "created_at": "2026-11-05T02:00:00Z", "html_url": f"{i['html_url']}#issuecomment-{len(i['comments'])+1}",
         "author_association": "OWNER"}
    i["comments"].append(c); out(c)
if sub == "labels" and method == "POST":
    for l in payload["labels"]:
        if l not in [x["name"] for x in i["labels"]]: i["labels"].append({"name": l})
    out(i["labels"])
if sub == "labels" and method == "DELETE":
    name = unquote(parts[6])
    if name not in [x["name"] for x in i["labels"]]:
        save(); print("gh: Label does not exist (HTTP 404)", file=sys.stderr); sys.exit(1)
    i["labels"] = [x for x in i["labels"] if x["name"] != name]; out(i["labels"])
if sub == "assignees" and method == "POST":
    i["assignees"] += [{"login": a} for a in payload["assignees"]]; out(i)
save(); print("unsupported: " + " ".join(args), file=sys.stderr); sys.exit(2)
'''


@pytest.fixture
def rest_gh(tmp_path, monkeypatch):
    monkeypatch.setenv("WATCHTOWER_GH_ISSUE_TRANSPORT", "rest")
    bindir = tmp_path / "bin"
    bindir.mkdir()
    exe = bindir / "gh"
    exe.write_text(FAKE_REST_GH.replace("#!/usr/bin/env python3", "#!" + sys.executable, 1))
    exe.chmod(exe.stat().st_mode | stat.S_IEXEC)
    state = tmp_path / "gh-state.json"
    state.write_text(json.dumps({"issues": [], "commands": []}))
    monkeypatch.setenv("PATH", f"{bindir}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("FAKE_GH_STATE", str(state))
    github_backend._REST_ME_LOGIN.clear()
    monkeypatch.setattr(github_backend, "_RENAMED_REPOS", {})
    backend = github_backend.GitHubIssuesBackend.__new__(github_backend.GitHubIssuesBackend)
    backend.repo = "o/r"
    backend.repo_path = None
    return backend, state


def _state(path: Path):
    return json.loads(path.read_text())


def test_create_view_comment_edit_close_round_trip(rest_gh):
    b, state = rest_gh
    out = b._run(["issue", "create", "--repo", "o/r", "--title", github_backend._Text("T"),
                  "--label", "watchtower:BECKY"], body="hello")
    assert out.strip() == "https://github.com/o/r/issues/1"
    assert github_backend._ISSUE_URL_RE.search(out.strip()).group(1) == "1"

    url = b._run(["issue", "comment", "1", "--repo", "o/r"], body="first")
    b._run(["issue", "comment", "1", "--repo", "o/r"], body="second")
    assert url.strip().endswith("#issuecomment-1")

    b._run(["issue", "edit", "1", "--repo", "o/r", "--add-assignee", "@me",
            "--add-label", "wt:in-progress"], body="new body")
    b._run(["issue", "edit", "1", "--repo", "o/r", "--remove-label", "not-there"])

    view = json.loads(b._run(["issue", "view", "1", "--repo", "o/r", "--json",
                              "number,title,body,state,url,assignees,labels,author,comments,createdAt,updatedAt,closedAt"]))
    assert view["state"] == "OPEN" and view["body"] == "new body"
    assert [l["name"] for l in view["labels"]] == ["watchtower:BECKY", "wt:in-progress"]
    assert view["assignees"] == [{"login": "me-login"}]
    assert view["author"] == {"login": "github-actions"}  # GraphQL bot shape
    assert [c["body"] for c in view["comments"]] == ["first", "second"]  # both pages
    assert view["comments"][0]["author"] == {"login": "me-login"}
    assert view["comments"][0]["url"].endswith("#issuecomment-1")

    b._run(["issue", "edit", "1", "--repo", "o/r", "--remove-label", "wt:in-progress"])
    b._run(["issue", "close", "1", "--repo", "o/r"])
    assert json.loads(b._run(["issue", "view", "1", "--repo", "o/r", "--json", "state"])) == {"state": "CLOSED"}
    b._run(["issue", "reopen", "1", "--repo", "o/r"])
    assert json.loads(b._run(["issue", "view", "1", "--repo", "o/r", "--json", "state"])) == {"state": "OPEN"}

    cmds = _state(state)["commands"]
    assert all(c[0] == "api" for c in cmds), "every call went over REST"
    # Bodies travel on stdin, never argv (WT-40).
    assert not any("new body" in " ".join(c) or "hello" in " ".join(c) for c in cmds)


def test_writes_follow_a_renamed_repo(rest_gh, monkeypatch):
    b, state = rest_gh
    monkeypatch.setenv("FAKE_GH_RENAMED", "1")
    b._run(["issue", "create", "--repo", "o/r", "--title", "T", "--label", "a"], body="hello")
    b._run(["issue", "comment", "1", "--repo", "o/r"], body="first")
    b._run(["issue", "edit", "1", "--repo", "o/r", "--add-label", "watchtower:play",
            "--remove-label", "a"])
    b._run(["issue", "close", "1", "--repo", "o/r"])

    saved = _state(state)
    [issue] = saved["issues"]
    assert issue["body"] == "hello" and issue["state"] == "closed"
    assert [c["body"] for c in issue["comments"]] == ["first"]
    assert [l["name"] for l in issue["labels"]] == ["watchtower:play"]
    # The new name is looked up once, then used directly.
    assert sum("repos/o/r" in c for c in saved["commands"]) == 1
    assert sum(any(a.startswith("repos/o/r/") for a in c) for c in saved["commands"]) == 1


def test_a_redirect_without_a_new_name_is_reported_once(rest_gh, monkeypatch):
    b, state = rest_gh
    monkeypatch.setenv("FAKE_GH_RENAMED", "1")
    monkeypatch.setattr(b, "_renamed_path", lambda path: "")
    with pytest.raises(github_backend.GitHubBackendError, match="HTTP 307"):
        b._run(["issue", "close", "1", "--repo", "o/r"])
    assert len(_state(state)["commands"]) == 1


def test_rest_rate_limit_is_recorded_like_graphql(rest_gh, monkeypatch):
    b, _ = rest_gh
    recorded = []
    monkeypatch.setattr(github_backend, "_record_gh_rate_limited", lambda d: recorded.append(d))
    monkeypatch.setenv("FAKE_GH_RATELIMIT", "1")
    with pytest.raises(github_backend.GitHubBackendError):
        b._run(["issue", "view", "1", "--repo", "o/r", "--json", "state"])
    assert recorded and "rate limit" in recorded[0]


@pytest.mark.parametrize("primary_error", ["1", "verbose"])
def test_issue_view_falls_back_only_on_primary_rest_exhaustion(rest_gh, monkeypatch, primary_error):
    b, state = rest_gh
    monkeypatch.setenv("FAKE_GH_RATELIMIT", primary_error)
    monkeypatch.setenv("FAKE_GH_GRAPHQL_VIEW", "1")
    recorded = []
    monkeypatch.setattr(github_backend, "_record_gh_rate_limited", recorded.append)
    view = ["issue", "view", "1", "--repo", "o/r", "--json", "number,state,comments"]
    assert json.loads(b._run(view)) == {
        "number": 1, "state": "CLOSED", "comments": [{"body": "reply"}],
    }
    assert not recorded

    monkeypatch.setenv("FAKE_GH_RATELIMIT", "secondary")
    with pytest.raises(github_backend.GitHubBackendError, match="secondary rate limit"):
        b._run(view)
    monkeypatch.setenv("FAKE_GH_RATELIMIT", primary_error)
    with pytest.raises(github_backend.GitHubBackendError, match="API rate limit"):
        b._run(["issue", "close", "1", "--repo", "o/r"])
    assert sum(c[:2] == ["issue", "view"] for c in _state(state)["commands"]) == 1
    assert len(recorded) == 2


def test_blank_rest_view_falls_back_to_issue_command(rest_gh, monkeypatch):
    b, state = rest_gh
    monkeypatch.setenv("FAKE_GH_BLANK_VIEW", "1")
    monkeypatch.setenv("FAKE_GH_GRAPHQL_VIEW", "1")
    view = ["issue", "view", "7", "--repo", "o/r", "--json", "number,state,comments"]
    assert json.loads(b._run(view)) == {
        "number": 7, "state": "CLOSED", "comments": [{"body": "reply"}],
    }
    assert any(command[:2] == ["issue", "view"] for command in _state(state)["commands"])


def test_rest_view_skips_known_empty_comments(rest_gh):
    b, state = rest_gh
    b._run(["issue", "create", "--repo", "o/r", "--title", "No discussion"])
    result = json.loads(b._run(["issue", "view", "1", "--repo", "o/r", "--json", "number,comments"]))
    assert result == {"number": 1, "comments": []}
    commands = _state(state)["commands"]
    assert not any("--paginate" in command for command in commands)


@pytest.fixture
def metered_reads(rest_gh, tmp_path, monkeypatch):
    from watchtower import github_rest_reads

    b, state = rest_gh
    log = tmp_path / "rest.jsonl"
    monkeypatch.setenv("WATCHTOWER_GH_REST_READ_LOG", str(log))
    monkeypatch.setenv("FAKE_GH_HTTP_HEADERS", "1")
    monkeypatch.setattr(github_rest_reads, "_CACHE", OrderedDict())
    b._run(["issue", "create", "--repo", "o/r", "--title", "Private title"],
           body="Private body")
    return b, state, log


def test_exact_reads_revalidate_issue_and_comments_independently(metered_reads, monkeypatch):
    b, state, log = metered_reads
    b._run(["issue", "comment", "1", "--repo", "o/r"], body="Private comment")
    cmd = ["issue", "view", "1", "--repo", "o/r", "--json", "body,labels,comments"]
    before = json.loads(b._run(cmd))
    assert json.loads(b._run(cmd)) == before

    # External changes are visible through same-process revalidation. Change
    # an existing comment without changing the issue's representation.
    data = _state(state)
    data["issues"][0]["comments"][0]["body"] = "Edited elsewhere"
    state.write_text(json.dumps(data))
    assert json.loads(b._run(cmd))["comments"][0]["body"] == "Edited elsewhere"
    data = _state(state)
    data["issues"][0]["labels"] = [{"name": "watchtower:in-progress"}]
    state.write_text(json.dumps(data))
    assert [label["name"] for label in json.loads(b._run(cmd))["labels"]] == [
        "watchtower:in-progress",
    ]

    monkeypatch.setenv("FAKE_GH_RATELIMIT", "1")
    monkeypatch.setenv("FAKE_GH_COMMENTS_LIMIT_ONLY", "1")
    monkeypatch.setenv("FAKE_GH_GRAPHQL_VIEW", "1")
    assert json.loads(b._run(cmd))["comments"] == [{"body": "reply"}]
    monkeypatch.delenv("FAKE_GH_RATELIMIT")
    monkeypatch.delenv("FAKE_GH_GRAPHQL_VIEW")
    monkeypatch.setenv("GH_TOKEN", "private-test-token")
    assert json.loads(b._run(cmd))["comments"][0]["body"] == "Edited elsewhere"
    raw = log.read_text()
    assert all(s not in raw for s in ("Private", "Edited elsewhere", "o/r",
                                      "ETag", "sensitive error payload", "private-test-token"))
    rows = [json.loads(line) for line in raw.splitlines()]
    assert [(r["route"], r["http_status"], r.get("primary_cost")) for r in rows] == [
        ("issue", 200, 1), ("comments", 200, 1),
        ("issue", 304, 0), ("comments", 304, 0),
        ("issue", 304, 0), ("comments", 200, 1),
        ("issue", 200, 1), ("comments", 304, 0),
        ("issue", 304, 0), ("comments", 403, None),
        ("issue", 200, 1), ("comments", 200, 1),
    ]
    assert rows[-3]["conditional"] and rows[-3]["core_remaining"] == 4999
    assert not any(r["conditional"] for r in rows[-2:])


def test_full_comment_page_does_not_hide_new_page(metered_reads):
    b, state, log = metered_reads
    cmd = ["issue", "view", "1", "--repo", "o/r", "--json", "comments"]
    data = _state(state)
    data["issues"][0]["comments"] = [{"body": str(n)} for n in range(100)]
    state.write_text(json.dumps(data))
    assert len(json.loads(b._run(cmd))["comments"]) == 100
    data = _state(state)
    data["issues"][0]["comments"].append({"body": "New page"})
    state.write_text(json.dumps(data))
    assert [c["body"] for c in json.loads(b._run(cmd))["comments"]] == [
        *(str(n) for n in range(100)), "New page",
    ]
    rows = [json.loads(line) for line in log.read_text().splitlines()]
    assert [(r["page"], r["conditional"]) for r in rows if r["route"] == "comments"] == [
        (1, False), (1, False), (2, False),
    ]


def test_cold_process_revalidates_shared_issue_and_comments(metered_reads, monkeypatch):
    b, state, log = metered_reads
    b._run(["issue", "comment", "1", "--repo", "o/r"], body="Original")
    script = """
from watchtower.github_backend import GitHubIssuesBackend
b = GitHubIssuesBackend.__new__(GitHubIssuesBackend)
b.repo = "o/r"
b.repo_path = None
print(b._run(["issue", "view", "1", "--repo", "o/r", "--json", "body,comments"]))
"""

    def read():
        result = subprocess.check_output([sys.executable, "-c", script], text=True)
        return json.loads(result)["comments"][0]["body"]

    assert [read() for _ in range(4)] == ["Original"] * 4
    data = _state(state)
    data["issues"][0]["comments"][0]["body"] = "Edited elsewhere"
    state.write_text(json.dumps(data))
    assert read() == "Edited elsewhere"
    monkeypatch.setenv("GH_TOKEN", "another-test-credential")
    assert read() == "Edited elsewhere"

    rows = [json.loads(line) for line in log.read_text().splitlines()]
    assert [r["http_status"] for r in rows] == [
        200, 200, 304, 304, 304, 304, 304, 304, 304, 200, 200, 200,
    ]
    database = Path(os.environ["WATCHTOWER_DATA_DIR"]) / "github-rest-cache" / "reads.sqlite3"
    assert stat.S_IMODE(database.parent.stat().st_mode) == 0o700
    assert stat.S_IMODE(database.stat().st_mode) == 0o600
    assert b"another-test-credential" not in database.read_bytes()


def test_rest_measurement_rotates_bounded_files(tmp_path, monkeypatch):
    from watchtower import github_rest_reads

    log = tmp_path / "rest.jsonl"
    monkeypatch.setenv("WATCHTOWER_GH_REST_READ_LOG", str(log))
    monkeypatch.setattr(github_rest_reads, "_LOG_LIMIT", 400)
    for page in range(1, 8):
        github_rest_reads._log_response("comments", page, 403, {}, False)
    prev = tmp_path / "rest.jsonl.1"
    assert log.stat().st_size <= 400 and prev.stat().st_size <= 400
    rows = [json.loads(line) for path in (prev, log) for line in path.read_text().splitlines()]
    assert 1 < len(rows) < 7
    assert [r["page"] for r in rows] == list(range(8 - len(rows), 8))


def test_enqueue_uses_graphql_after_rest_refuses_filing(rest_gh, monkeypatch):
    _, state = rest_gh
    backend = github_backend.GitHubIssuesBackend("BYMOPS", repo="o/r", partition_by_label=True)
    recorded = []
    monkeypatch.setattr(github_backend, "_record_gh_rate_limited", recorded.append)
    monkeypatch.setenv("FAKE_GH_RATELIMIT", "verbose")
    monkeypatch.setenv("FAKE_GH_GRAPHQL_FILE", "1")

    item = backend.enqueue(title="Add tenant receipts", note="One receipt per run")

    assert item["ref"] == "BYMOPS-1"
    assert item["note"] == "One receipt per run"
    [issue] = _state(state)["issues"]
    assert issue["title"].startswith("BYMOPS-1:")
    assert issue["labels"] == [{"name": "watchtower:BYMOPS"}]
    assert not recorded


@pytest.mark.parametrize("error", ["secondary", "server"])
def test_enqueue_does_not_replay_uncertain_or_secondary_failures(rest_gh, monkeypatch, error):
    _, state = rest_gh
    backend = github_backend.GitHubIssuesBackend("BYMOPS", repo="o/r", partition_by_label=True)
    monkeypatch.setattr(github_backend, "_record_gh_rate_limited", lambda _: None)
    monkeypatch.setenv("FAKE_GH_RATELIMIT", error)
    monkeypatch.setenv("FAKE_GH_GRAPHQL_FILE", "1")

    with pytest.raises(github_backend.GitHubBackendError):
        backend.enqueue(title="Add tenant receipts", note="One receipt per run")

    assert _state(state)["issues"] == []


def test_unknown_flags_and_list_stay_on_gh(rest_gh):
    assert github_backend._parse_issue_argv(["issue", "list", "--repo", "o/r"]) is None
    assert github_backend._parse_issue_argv(["issue", "close", "1", "--repo", "o/r", "--comment", "x"]) is None
    assert github_backend._parse_issue_argv(["issue", "view", "1"]) is None  # no --repo: never guess


def test_graphql_opt_out(monkeypatch):
    monkeypatch.setenv("WATCHTOWER_GH_ISSUE_TRANSPORT", "graphql")
    assert not github_backend._rest_issue_transport_enabled()
    monkeypatch.delenv("WATCHTOWER_GH_ISSUE_TRANSPORT")
    assert github_backend._rest_issue_transport_enabled()
