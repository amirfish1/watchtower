# Copyright (c) 2026 Amir Fish. All rights reserved.
# SPDX-License-Identifier: LicenseRef-WatchTower-Software-License

"""Whose ``<!-- watchtower -->`` block an issue body may carry (WT-201).

WatchTower keeps ticket state (claims, waits, recorded answers) in the issue
body, and GitHub lets an issue's author write that body. On a public repo the
author can be a stranger, so every body read from GitHub passes through
``vet`` before anything parses it.

Only the author and people with write access can edit an issue. So the block
is used as it stands when the author is one of the project's own people (or the
account WatchTower runs as). On anyone else's issue the block in force is the
last one that somebody other than the author wrote: the newest edit by another
account that changed the block. The author's own changes to it are undone, and
with no such edit there is no state at all. A maintainer who fixes a typo
leaves a forged block unchanged, which does not vouch for it.

Unknown is never trusted: a deleted editor or a revision whose text was removed
counts as the author's. A failed read raises, as a failed issue read does.
Guessing "no state" there could start a ticket somebody already holds.
"""
from __future__ import annotations

import json
import time
from hashlib import sha256
from typing import Any, Dict, List, Optional, Tuple

from . import storage
from .issue_trust import _login, association_trusted

START = "<!-- watchtower"
END = "-->"
_DEFUSED = "<!-- (watchtower)"

# An association can change without touching the issue, so answers expire. When it cannot be read
# again, a known author stays known: their standing rarely changes.
TTL_S = 3600.0
_BATCH = 10
_PAGE = 20
# A longer run of the author's own edits than this is not searched for the
# last one by somebody else.
_MAX_PAGES = 25
_KEEP = 1000

_NODE = ("number body authorAssociation viewerDidAuthor author{login __typename} "
         "userContentEdits(first:%d%s){totalCount pageInfo{hasNextPage endCursor} "
         "nodes{editor{login} diff}}")


def defuse(text: str) -> str:
    """``text`` that can never be parsed as a state block."""
    return text.replace(START, _DEFUSED) if START in text else text


def _norm(text: Any) -> str:
    return str(text or "").replace("\r\n", "\n")


def block(body: Any) -> str:
    """The block the parser would read from ``body``; "" when there is none."""
    text = _norm(body)
    start = text.find(START)
    end = text.find(END, start) if start >= 0 else -1
    return text[start:end + len(END)] if end >= 0 else ""


def apply(body: str, trusted: str) -> str:
    """``body`` with ``trusted`` as its only state block."""
    if (START not in body and not trusted) or (trusted and block(body) == trusted):
        return body
    human = body
    # Removing one block can join the halves of another.
    while (start := human.find(START)) >= 0:
        end = human.find(END, start)
        human = human[:start] + (human[end + len(END):] if end >= 0
                                 else human[start + len(START):])
    human = human.strip()
    return f"{human}\n\n{trusted}".lstrip() if trusted else human


# ------------------------------------------------------------------- cache
def _path(repo: str):
    return storage.data_dir() / "issue-trust" / (
        f"body-{sha256(repo.lower().encode()).hexdigest()[:24]}.json")


def _read(repo: str) -> Dict[str, Dict[str, Any]]:
    try:
        data = json.loads(_path(repo).read_text())
        return {"authors": dict(data["authors"]), "issues": dict(data["issues"])}
    except (OSError, ValueError, KeyError, TypeError):
        return {"authors": {}, "issues": {}}


def _save(repo: str, authors: Dict[str, Any], issues: Dict[str, Any]) -> None:
    # A lost concurrent update only costs another read.
    data = _read(repo)
    path = _path(repo)
    for name, new in (("authors", authors), ("issues", issues)):
        rows = {k: v for k, v in {**data[name], **new}.items() if v}
        if len(rows) > _KEEP:
            rows = dict(sorted(rows.items(), key=lambda kv: kv[1]["at"])[-_KEEP:])
        data[name] = rows
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with storage.atomic_destination(path) as temp:
            temp.write_text(json.dumps(data))
    except OSError:
        pass


def _fresh(row: Any) -> bool:
    return isinstance(row, dict) and 0 <= time.time() - float(row.get("at") or 0) < TTL_S


def note_author(repo: str, user: Any, association: Any) -> None:
    """Remember a project author that a REST issue read already reported."""
    login = _login(user)
    if (login and user.get("type") == "User" and association_trusted(association)
            and not _fresh(_read(repo)["authors"].get(login))):
        _save(repo, {login: {"at": time.time()}}, {})


def _sha(body: str) -> str:
    return sha256(_norm(body).encode("utf-8", "surrogatepass")).hexdigest()


def _cached(row: Any, issue: Dict[str, Any]) -> Optional[str]:
    # Both must match: the author can put an older body, and so an older
    # state, back. A body-only read carries no time and always asks.
    updated = str(issue.get("updatedAt") or "")
    if (_fresh(row) and updated and str(row.get("updated") or "") >= updated
            and row.get("sha") == _sha(issue["body"])):
        return block(issue["body"]) if row.get("same") else str(row.get("block") or "")
    return None


# -------------------------------------------------------------------- read
def _fetch(backend: Any, numbers: List[int], *, first: int = 3,
           after: str = "") -> Dict[int, Dict[str, Any]]:
    from .github_backend import GitHubBackendError
    owner, _, repo = backend.repo.partition("/")
    node = _NODE % (first, f",after:{json.dumps(after)}" if after else "")
    out: Dict[int, Dict[str, Any]] = {}
    for at in range(0, len(numbers), _BATCH):
        part = numbers[at:at + _BATCH]
        proc = backend._gh_api("POST", "graphql", {
            "query": "query($owner:String!,$repo:String!){"
                     "repository(owner:$owner,name:$repo){"
                     + " ".join(f"i{n}:issue(number:{n}){{{node}}}" for n in part) + "}}",
            "variables": {"owner": owner, "repo": repo},
        })
        try:
            found = json.loads(proc.stdout or "")["data"]["repository"]
            out.update({n: found[f"i{n}"] for n in part})
            for n in part:  # an issue or its history missing from the reply raises
                list(out[n]["userContentEdits"]["nodes"])
        except (AttributeError, KeyError, TypeError, ValueError) as exc:
            detail = str(proc.stderr or "").strip()[:200] or str(exc)
            raise GitHubBackendError(
                f"could not read who wrote the ticket state on {backend.repo}: {detail}") from exc
    return out


def _own(node: Dict[str, Any]) -> bool:
    return association_trusted(node.get("authorAssociation")) or node.get("viewerDidAuthor") is True


def _last_trusted(backend: Any, number: int, node: Dict[str, Any]) -> str:
    """The block last written by somebody other than the issue's author."""
    author = _login(node.get("author"))
    edits = node["userContentEdits"]
    newer: Optional[Dict[str, Any]] = None
    for _ in range(_MAX_PAGES):
        for rev in edits["nodes"]:  # newest first; the last one is the original
            if newer is not None:
                editor = _login(newer.get("editor"))
                if (editor and editor != author
                        and newer.get("diff") is not None and rev.get("diff") is not None
                        and block(newer["diff"]) != block(rev["diff"])):
                    return block(newer["diff"])
            newer = rev
        page = edits["pageInfo"]
        if not page["hasNextPage"]:
            break
        edits = _fetch(backend, [number], first=_PAGE,
                       after=page["endCursor"])[number]["userContentEdits"]
    return ""


def _settled(node: Dict[str, Any], body: str) -> bool:
    """GitHub's answer describes the body we hold, not one before or after it."""
    edits = node["userContentEdits"]["nodes"]
    return _norm(node.get("body")) == _norm(body) and (
        not edits or edits[0].get("diff") is None or _norm(edits[0]["diff"]) == _norm(body))


def vet(backend: Any, issues: List[Dict[str, Any]]) -> bool:
    """Replace, in place, each body whose block its author may have forged.
    Returns whether anything changed. Raises when GitHub cannot be asked."""
    from .github_backend import GitHubBackendError
    store = _read(backend.repo)
    authors, rows = store["authors"], store["issues"]

    def had_state(number: Any) -> bool:
        row = rows.get(str(number)) or {}
        return bool(row.get("same") or row.get("block"))

    # An issue seen with state is checked without it too: its author may have
    # deleted the block, which must not free a claimed or blocked ticket.
    pending = [i for i in issues if isinstance(i, dict) and i.get("number")
               and (START in str(i.get("body") or "") or had_state(i["number"]))]
    if not pending:
        return False
    for issue in pending:
        issue["body"] = str(issue.get("body") or "")
    new_authors: Dict[str, Any] = {}
    new_rows: Dict[str, Any] = {}
    changed = False

    def settle(issue: Dict[str, Any], trusted: str) -> None:
        nonlocal changed
        clean = apply(issue["body"], trusted)
        changed = changed or clean != issue["body"]
        issue["body"] = clean

    def known(issue: Dict[str, Any]) -> bool:
        if _fresh(authors.get(_login(issue.get("author")))):
            return True
        hit = _cached(rows.get(str(issue["number"])), issue)
        if hit is not None:
            settle(issue, hit)
        return hit is not None

    pending = [i for i in pending if not known(i)]
    # One issue per author first: a project's own author settles all of theirs.
    by_author: Dict[str, Dict[str, Any]] = {}
    for issue in pending:
        by_author.setdefault(_login(issue.get("author")) or f"#{issue['number']}", issue)
    asked: Dict[int, Dict[str, Any]] = {}
    try:
        for group in (list(by_author.values()), pending):
            group = [i for i in group if int(i["number"]) not in asked
                     and not _fresh(authors.get(_login(i.get("author"))))]
            if not group:
                continue
            nodes = _fetch(backend, [int(i["number"]) for i in group])
            behind = [i for i in group if not _own(nodes[int(i["number"])])
                      and not _settled(nodes[int(i["number"])], i["body"])]
            if behind:  # an edit is landing: one more look, then GitHub's history rules
                time.sleep(0.5)
                nodes.update(_fetch(backend, [int(i["number"]) for i in behind]))
            asked.update(nodes)
            for number, node in nodes.items():
                login = _login(node.get("author"))
                if not login:
                    continue
                if _own(node) and node["author"].get("__typename") == "User":
                    authors[login] = new_authors[login] = {"at": time.time()}
                elif login in authors:
                    authors.pop(login)
                    new_authors[login] = None
    except GitHubBackendError:
        if any(_login(i.get("author")) not in authors for i in pending):
            raise
        return changed
    try:
        for issue in pending:
            number = int(issue["number"])
            node = asked.get(number)
            if node is None or _login(node.get("author")) in new_authors and _own(node):
                continue  # filed by a known project author
            body = issue["body"]
            trusted = block(body) if _own(node) else _last_trusted(backend, number, node)
            if _settled(node, body) and issue.get("updatedAt"):
                same = trusted == block(body) and bool(trusted)
                new_rows[str(number)] = {
                    "at": time.time(), "updated": str(issue["updatedAt"]), "sha": _sha(body),
                    **({"same": True} if same else {"block": trusted})}
            if not _own(node):
                settle(issue, trusted)
    except (AttributeError, KeyError, TypeError, ValueError) as exc:
        raise GitHubBackendError(
            f"could not read who wrote the ticket state on {backend.repo}: {exc!r}") from exc
    if new_authors or new_rows:
        _save(backend.repo, new_authors, new_rows)
    return changed


def vet_json(backend: Any, args: List[str], raw: str) -> str:
    """``vet`` for the printed result of `gh issue list|view --json ...body...`."""
    if list(args[:1]) != ["issue"] or args[1:2] not in (["list"], ["view"]) or "--json" not in args:
        return raw
    if "body" not in str(args[args.index("--json") + 1]).split(","):
        return raw
    try:
        data = json.loads(raw or "")
    except ValueError:
        return raw  # the caller reports or retries it
    issues = data if isinstance(data, list) else [data]
    if args[1] == "view" and isinstance(data, dict) and not data.get("number"):
        # A body-only view names its issue in the command alone.
        number = next((str(a) for a in args[2:] if str(a).isdigit()), "")
        if not number:
            return raw
        probe = {"number": int(number), "body": data.get("body")}
        if not vet(backend, [probe]):
            return raw
        return json.dumps(dict(data, body=probe["body"]))
    return json.dumps(data) if vet(backend, issues) else raw


__all__ = ["apply", "block", "defuse", "note_author", "vet", "vet_json"]
