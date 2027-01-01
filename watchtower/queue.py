#!/usr/bin/env python3
# Copyright (c) 2026 Amir Fish. All rights reserved.
# SPDX-License-Identifier: LicenseRef-WatchTower-Software-License

"""Durable, numbered, stateful work queue — the WatchTower engine.

This module is the self-contained heart of WatchTower. It replaces
fire-and-forget task injection with a single durable queue file: every request
becomes a numbered item with a status that survives processes, so:

  * nothing is silently dropped (it's a row, not a paragraph in a transcript),
  * a human can refer to work by ref ("take CCC-7"),
  * multiple workers can drain the queue in parallel by *claiming* items
    instead of stepping on each other.

Storage: a single SQLite file (stdlib ``sqlite3`` — still no pip deps).
Resolution order for the store's *base* path (kept from the JSON era):

  1. ``$WATCHTOWER_STORE`` (explicit override — used by tests and CI).
  2. ``$WATCHTOWER_DATA_DIR/queues.json``, or
     ``$XDG_DATA_HOME/watchtower/queues.json`` (default:
     ``~/.local/share/watchtower/queues.json``).

Existing CCC and ~/.watchtower stores are imported automatically on first
access, keeping the original files. Queue data survives removal of either
application and its settings directory.

The authoritative file is that path with a ``.db`` suffix once it exists;
until then the legacy JSON is read directly, and the first locked save (or
``wt migrate-store``) imports it into SQLite. JSON remains the interchange
format (``wt export-json``). Design:
docs/superpowers/specs/2026-08-20-sqlite-store-design.md

Concurrency: writers from different processes are serialised with an ``fcntl``
lock file (unchanged); saves diff per-item rows so a claim/close writes one
row instead of the whole store.

Item shape::

    {
      "number": 7,                       # global monotonic id (stable, internal)
      "project": "DEMO",                 # queue / project namespace
      "seq": 2,                          # per-queue counter (derived)
      "ref": "DEMO-2",                   # human-facing id = QUEUE-seq
      "id": "...",                       # source id (if any)
      "status": "open",                  # open | in_progress | closed
      "lane": "normal",                  # normal | express
      "depth": "deep",                   # only when deep (absent = quick);
                                         # + "budget_min": 90
      "source": "wt",                    # which tool created it
      "note": "...",                     # short request
      "text": "...",                     # full prompt for a worker
      "url": "...", "title": "...", "selector": "...",
      "screenshot_path": "...", "repo_path": "...",
      "submitter": "",                    # addressable filer target (optional,
                                          # see enqueue's submitter param) --
                                          # attribution only
      "submitter_subscribed": false,      # explicit wt add --subscribe opt-in
      "claimed_by": null, "claimed_at": null, "closed_at": null,
      "claimed_session_id": null,        # real worker/session id, when known
      "claimed_machine": null,           # ~3-letter machine tag (machine_tag()),
                                         # same for "closed_machine"
      "resolution": {                    # HOW it was fixed (set on close, optional)
        "summary": "...",                # the main one-liner
        "commit": "...",                 # verified code-change commit, if any
        "no_code": true,                  # explicit non-code completion, if any
        "caveats": [...], "follow_ups": [...], "unresolved": [...]
      },
      "history": [                       # append-only lifecycle trail (WT-87):
        {"event": "claim", "session_id": "...", "worker": "...", "at": "..."},
        {"event": "reopen", "reason": "worker gone", "at": "..."},
        {"event": "close", "session_id": "...", "resolution": {...}, "at": "..."}
      ],
      "created_at": "2026-06-25T20:05:00Z",
      "updated_at": "2026-06-25T20:05:00Z"
    }

The file holds ``{"counter": <int>, "items": [<item>, ...]}``.
"""

from __future__ import annotations

from . import topics
from .refs import canonical_ref, display_ref, slug_of, ticket_slug
from .dependencies import local_snapshot as _dependency_snapshot
from .dependencies import replacement as _replacement, supersession_ref as _supersession_ref

import copy
import hashlib
import json
import marshal
import operator
import os
import pickle
import re as _re
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

try:  # stdlib, but missing on Pythons built without libsqlite3-dev present
    # at build time (a common pyenv/asdf-on-fresh-Linux gotcha) -- fail with
    # an actionable message instead of a bare "No module named 'sqlite3'"
    # traceback, since this is the store's only backend (no JSON fallback).
    import sqlite3
except ImportError as _sqlite_err:  # pragma: no cover - unusual Python builds
    raise ImportError(
        "watchtower requires a Python built with sqlite3 support (stdlib "
        "module 'sqlite3' is missing). This is usually a Python built from "
        "source without libsqlite3-dev/sqlite-devel installed first (common "
        "with pyenv/asdf) -- install the sqlite dev headers and rebuild "
        "Python, or use a distribution that ships sqlite3 (python.org "
        "installer, Homebrew, or your OS package manager's python3)."
    ) from _sqlite_err

try:  # POSIX cross-process locking; degrade gracefully if unavailable.
    import fcntl  # type: ignore
except Exception:  # pragma: no cover - non-POSIX
    fcntl = None  # type: ignore

VALID_STATUSES = ("open", "in_progress", "in_review", "awaiting_answer", "awaiting_release", "closed")
# WT-28: a worker-blocked ticket on the local store leaves the worker's claim and waits
# as ``awaiting_answer`` with a ``parked`` record (who to route the answer to).
PARKED_STATUS = "awaiting_answer"
VALID_LANES = ("normal", "express")
# Working mode. ``quick`` is the legacy default (never stored); every ticket
# requires thorough investigation, a complete solution and verified outcomes.
# ``deep`` adds a sustained-work brief at claim time; see watchtower/deep.py.
# ``budget_min`` is an active-work checkpoint interval for deep tickets only.
VALID_DEPTHS = ("quick", "deep")
DEEP_DEFAULT_BUDGET_MIN = 90
VALID_ITEM_TYPES = ("bug", "feature", "")
# An item with no (or unknown) type is a bug by default. A ticket filed without
# a type must never silently vanish from a type-restricted queue (e.g. a
# bugs-only queue): the safe default is the actionable one, so untyped work
# still gets claimed. This is the single source of truth for "effective type".
DEFAULT_ITEM_TYPE = "bug"


def effective_type(it_or_value: Any) -> str:
    """The effective type of an item (or a raw type value): its declared type
    if it is a known type, else :data:`DEFAULT_ITEM_TYPE` ("bug").

    Accepts either an item dict or a bare type string so it can be used both
    on stored tickets and on values being written."""
    if isinstance(it_or_value, dict):
        raw = it_or_value.get("item_type") or it_or_value.get("type")
    else:
        raw = it_or_value
    s = str(raw or "").strip().lower()
    return s if s in ("bug", "feature") else DEFAULT_ITEM_TYPE
VALID_READINESS = ("ready", "needs-shaping", "needs-spec", "needs-rationale", "")
# Readiness values claim_next() excludes by default (a worker gets these only
# by passing shaping=True or an explicit readiness_filters whitelist). Single
# source of truth shared by claim_next/peek_next/count_claimable below, the
# GitHub backend's mirror, and health.queue_status's claimable_depth -- so
# "is this ticket claimable" can never drift between what a worker would
# actually claim and what the reconciler thinks is spawn-worthy (see WT's
# SPAWN/REAP churn bug: needs-spec tickets counted as claimable depth even
# though claim_next would never hand them to a default worker).
# needs-rationale is the product-gate icebox (a human Nacked; revival needs a new rationale — see the 2026-09-01 design).
UNCLAIMABLE_READINESS = ("needs-shaping", "needs-spec", "needs-rationale")
VALID_PRIORITIES = ("p0", "p1", "p2", "p3", "p4", "")

# --- WT-31 state vocabularies --------------------------------------------------
# The dimensions of the liveness state table (watchtower/liveness.py). A value
# added here without a table row (or an UNREACHABLE entry) and a golden fails
# tests/test_liveness_table.py; see docs/worker-lifecycle.md.
BACKENDS = ("file", "github")
PLAN_STATUSES = ("", "planning", "reviewing", "discussing", "accepted", "failed", "blocked")
DISC_STATUSES = ("none", "active", "agreed", "escalated")
DISC_AWAITING = ("none", "planner", "reviewer")
GATE_KINDS = ("none", "verify", "review")
ASSESSMENT_STATUSES = ("none", "due", "running", "filing", "done", "failed")
BLOCK_KINDS = ("input", "rationale", "awaiting-client")
# Who a blocked ticket is waiting on (CCC-244). ``owner`` = a decision only
# the queue owner can make (the red "needs you" state); ``external`` = a named
# outside actor (a client, a studio owner, a vendor); ``dependency`` = another
# ticket or handoff (``ref``); ``worker`` = the decision is already made and
# the work is waiting on a worker. Stored as ``item["wait"]`` and stamped with
# the ``blocked_at`` it describes, so a newer block generation always wins.
# Legacy values remain readable for history/recovery. New blocks and wait
# corrections accept only person decisions via validate_person_block.
WAIT_ON = ("owner", "external", "dependency", "worker")


def supervision_owns(item: Dict[str, Any]) -> bool:
    """Keep retired takeover provenance without retaining an expired claim."""
    supervision = item.get("supervision") or {}
    return bool(supervision and not supervision.get("ownership_released_at"))


# Owner-wait context (optional, owner waits only): ``root`` = the ticket whose
# decision this one really hangs on; ``decide_by`` = the latest safe moment to
# act (ISO 8601 WITH a UTC offset, or the literal "none"); ``consequence`` =
# what happens if nobody answers (or "none"). A passed ``decide_by`` is a
# reason to re-check the facts -- never evidence the matter was handled.
WAIT_OWNER_FIELDS = ("root", "decide_by", "consequence", "lane")
WAIT_OWNER_LANES = ("decision", "hands", "precondition", "reviewer")


def _preserve_existing_qtag(question: str, previous: str = "") -> str:
    """Stop Q-tag renumbering on queue moves or same-slug re-blocks.

    1) Stacked leading tags like ``[Q1837:slug] [Q1554:slug] body`` collapse to
       the original ``[Q1554:slug] body``.
    2) A re-block whose leading tag shares the same slug as ``previous`` keeps
       the older Q number instead of adopting a newly reserved number.
    """
    import re
    text = str(question or "")
    tag_re = re.compile(r"^\s*(\[Q(\d+):([a-z0-9-]+)\])\s*", re.I)
    tags = []
    rest = text
    while True:
        m = tag_re.match(rest)
        if not m:
            break
        tags.append((m.group(1), int(m.group(2)), m.group(3).lower()))
        rest = rest[m.end():]
    if not tags:
        return text
    chosen_tag, chosen_num, chosen_slug = tags[-1]
    if len(tags) > 1:
        same_slug = [t for t in tags if t[2] == tags[-1][2]]
        chosen_tag, chosen_num, chosen_slug = min(same_slug, key=lambda t: t[1])
    if previous:
        pm = tag_re.match(str(previous))
        if pm and pm.group(3).lower() == chosen_slug and int(pm.group(2)) < chosen_num:
            chosen_tag = pm.group(1)
    return f"{chosen_tag} {rest}" if rest else chosen_tag


def parse_decide_by(value: Any) -> Optional[datetime]:
    """``decide_by`` as an aware datetime; None for ""/"none". Raises
    ValueError for a date without a time zone: "Tuesday 9 AM" in which zone
    is exactly the ambiguity this field exists to remove."""
    raw = str(value or "").strip()
    if not raw or raw.lower() == "none":
        return None
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00").replace("z", "+00:00"))
    except ValueError:
        raise ValueError(f"decide-by must be ISO 8601 with a UTC offset "
                         f"(e.g. 2026-11-17T09:00:00-08:00) or 'none', not {raw!r}")
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"decide-by needs a time zone offset (e.g. -08:00 or Z): {raw!r}")
    return dt


def wait_owner_fields(on: str, extra: Optional[Dict[str, Any]]) -> Dict[str, str]:
    """Validate the optional owner-wait context; {} when none was given."""
    on = str(on or "").strip().lower()
    out: Dict[str, str] = {}
    # Dependency waits only: the host whose LOCAL queue holds ``ref``. Local
    # queues are per host, so OPS-12 here and OPS-12 on another machine are
    # different tickets; naming the host stops a same-number ticket on the
    # wrong machine from ever answering this wait.
    ref_host = str((extra or {}).get("ref_host") or "").strip()
    if ref_host:
        if on != "dependency":
            raise ValueError("ref-host names where a dependency's ticket lives: "
                             "pass it with a dependency wait")
        out["ref_host"] = _clip(ref_host, 80)
    given = {k: str((extra or {}).get(k) or "").strip() for k in WAIT_OWNER_FIELDS}
    given = {k: v for k, v in given.items() if v}
    if not given:
        return out
    if on != "owner":
        raise ValueError("root / decide-by / if-unanswered describe an owner wait: "
                         "pass --wait-on owner (or wt wait-on --on owner)")
    if "root" in given:
        out["root"] = _clip(given["root"].upper(), 80)
    if "decide_by" in given:
        parse_decide_by(given["decide_by"])
        out["decide_by"] = "none" if given["decide_by"].lower() == "none" else given["decide_by"]
    if "consequence" in given:
        out["consequence"] = _clip(given["consequence"], 600)
    if "lane" in given:
        lane = given["lane"].lower()
        if lane not in WAIT_OWNER_LANES:
            raise ValueError(f"owner lane must be one of {', '.join(WAIT_OWNER_LANES)}, not {given['lane']!r}")
        out["lane"] = lane
    return out


def wait_record(on: str, actor: str = "", ref: str = "", note: str = "",
                block_at: str = "", by: str = "",
                extra: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Validated ``wait`` metadata for one block generation (CCC-244)."""
    on = str(on or "").strip().lower()
    if on not in WAIT_ON:
        raise ValueError(f"wait-on must be one of {', '.join(WAIT_ON)}, not {on!r}")
    owner_fields = wait_owner_fields(on, extra)
    rec: Dict[str, Any] = {"on": on, "at": _now_iso(), "block_at": str(block_at or ""),
                           "revision": uuid.uuid4().hex,
                           # A local-queue ref means a ticket on THIS host (OPS-230).
                           "host": machine_tag()}
    if actor:
        rec["actor"] = _clip(str(actor).strip(), 120)
    if ref:
        rec["ref"] = _clip(str(ref).strip(), 80)
    if note:
        rec["note"] = _clip(str(note).strip(), 2000)
    if by:
        rec["by"] = _clip(str(by), 120)
    rec.update(owner_fields)
    return rec


def current_wait(item: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """The item's wait record if it describes the CURRENT block, else None."""
    w = item.get("wait") if isinstance(item, dict) else None
    if not item.get("needs_input") or not isinstance(w, dict) or w.get("on") not in WAIT_ON:
        return None
    if str(w.get("block_at") or "") != str(item.get("blocked_at") or ""):
        return None
    return w


def ticket_needs_owner(item: Dict[str, Any]) -> bool:
    """Whether the current ticket block requires an owner decision."""
    from .owner_view import classify

    return bool(item.get("needs_input") and item.get("status") != "closed"
                and not item.get("closed_at") and not item.get("duplicate_of")
                and classify(item) == "owner")


DEP_VERDICTS = ("ok", "waiting", "stuck")
# ``pending_answer.state`` (WT-28). ``none`` = no record; ``affinity_expired``
# is projection-only (``affinity`` past its reservation), never stored.
ANSWER_STATES = ("none", "routing", "delivering", "queued", "delivered", "affinity",
                 "affinity_expired", "handed_off")
ANSWER_SETTLED = ("none", "delivered", "handed_off")
ANSWER_INFLIGHT = ("routing", "delivering", "queued", "affinity", "affinity_expired")
_PA_STORED = ("routing", "delivering", "queued", "delivered", "affinity", "handed_off")
# Plan groups (WT-33). ``group.role``; the projected group plan (``pending``
# until the parent is sealed and its plan accepted/failed); the stored
# ``group.integration.state`` (``gating_stale`` = a gating lease past its TTL
# is projection-only); the parent's completion proof against the live child
# commit map (``forced`` = force-accepted with ``proof: none``).
GROUP_ROLES = ("parent", "child")
GROUP_PLAN_STATES = ("pending", "settled")
INTEGRATION_STATES = ("idle", "gating", "verifying", "reviewing", "fixing", "capped", "done")
GROUP_PROOF_STATES = ("none", "match", "stale", "forced")
VALID_VALUES = ("H", "M", "L", "")
VALID_CONFIDENCES = ("H", "M", "L", "")
# FEAT-NEXT-120 — a filer's best-guess minimum model this ticket needs. Not a
# blocker at filing time (empty is fine, filer never waits for certainty);
# checked against the claiming queue's configured model at claim time (see
# config.model_floor_met). Canonical model ids, not aliases; validity is
# config.is_valid_model_floor (any model a catalog knows), never a fixed list.

# Legacy CCC store — WatchTower reads it if present so it works on this machine
# today, before any WatchTower-native queue exists.
_CCC_LEGACY_STORE = Path.home() / ".claude" / "command-center" / "ux-fixes-queue.json"
# WatchTower's own default home.
_WT_DEFAULT_STORE = Path.home() / ".watchtower" / "queues.json"
# Unified activity log — queue events (enqueue/claim/close) + reconciler (spawn/reap).
_ACTIVITY_LOG = Path.home() / ".watchtower" / "activity.log"


def _resolve_activity_log_path() -> Path:
    """Resolve the active activity-log path. Read fresh each call, mirroring
    ``_resolve_store_path``, so tests can isolate it via $WATCHTOWER_ACTIVITY_LOG
    instead of appending synthetic events to the real shared log."""
    env = os.environ.get("WATCHTOWER_ACTIVITY_LOG")
    if env:
        return Path(env).expanduser()
    return _ACTIVITY_LOG


def _log_many(events: List[tuple]) -> bool:
    """Append multiple activity events with one write.

    Lifecycle audit bundles use this strict return value to fail closed when
    their evidence cannot be recorded. Other activity producers may continue
    to use ``_log()``, whose best-effort behavior is unchanged.
    """
    try:
        from datetime import datetime, timezone
        now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        log_path = _resolve_activity_log_path()
        log_path.parent.mkdir(parents=True, exist_ok=True)
        sid = os.environ.get("CLAUDE_CODE_SESSION_ID", "")
        lines = []
        for verb, detail, queue in events:
            # Append [sid:xxxx] for session-initiated commands so the log shows
            # WHICH worker session triggered each operation. ENQUEUE and CLAIM
            # are excluded because their existing details already identify the
            # initiating actor.
            if sid and str(verb).upper() not in ("ENQUEUE", "CLAIM"):
                detail = f"{detail} [sid:{sid[:8]}]"
            q_col = (queue or "reconciler")
            # Verbs of 9+ chars (SPAWN_PLAN, IDLE_DECISION) fill the column, so
            # force one space or they glue onto the first detail field.
            sep = " " if len(verb) >= 9 else ""
            lines.append(f"{now}  {q_col:<14}  {verb:<9}{sep}{detail}\n")
        with open(log_path, "a") as f:
            f.write("".join(lines))
        return True
    except Exception:
        return False


def _log(verb: str, detail: str, queue: str = "") -> bool:
    """Append one plain-text line to the unified activity log."""
    return _log_many([(verb, detail, queue)])


def _resolve_store_path() -> Path:
    """Resolve the active store path. See module docstring for the order.

    Read fresh each call so tests can flip ``$WATCHTOWER_STORE`` between runs.
    """
    env = os.environ.get("WATCHTOWER_STORE")
    if env:
        return Path(env).expanduser()
    from . import storage
    base = storage.data_dir() / "queues.json"
    db = base.with_suffix(".db")
    if db.exists() or base.exists():
        return base
    with storage.migration_lock(base.parent):
        if not db.exists():
            # Match the previous resolver's precedence. The unused legacy
            # store is left intact, as are the files we import.
            source = next((p for p in (_CCC_LEGACY_STORE, _WT_DEFAULT_STORE)
                           if p.exists() or _is_store_db(p.with_suffix(".db"))), None)
            if source == base:
                return base
            if source is not None:
                with storage.file_lock(source.with_suffix(".lock")):
                    source_db = source.with_suffix(".db")
                    if _is_store_db(source_db):
                        # SQLite backup includes committed WAL pages. A raw
                        # copy of the main file can silently lose tickets.
                        with storage.atomic_destination(db) as temporary:
                            original = sqlite3.connect(source_db.as_uri() + "?mode=ro", uri=True)
                            copied = sqlite3.connect(temporary)
                            try:
                                original.backup(copied)
                                if copied.execute("PRAGMA quick_check").fetchone() != ("ok",):
                                    raise ValueError(f"invalid queue database: {source_db}")
                            finally:
                                copied.close()
                                original.close()
                            snapshot = _read_db(temporary, strict=True)
                            _normalize_items(snapshot["items"])
                    else:
                        data = json.loads(source.read_text())
                        if not isinstance(data, dict) or not isinstance(data.get("items", []), list):
                            raise ValueError(f"invalid queue store: {source}")
                        _normalize_items(data.get("items", []))
                        with storage.atomic_destination(db) as temporary:
                            _create_db(temporary, data)
    return base


def _db_path() -> Path:
    """The SQLite store beside the (possibly legacy) JSON path.

    Once this file exists it is authoritative and the JSON file is frozen;
    checked fresh on every load/save so long-running processes flip to the
    DB the moment a migration creates it, with no restart."""
    return _resolve_store_path().with_suffix(".db")


def store_path() -> Path:
    """Public accessor for the authoritative store file.

    CCC's queue-events SSE stats this path for changes, so it must track the
    live backend: the SQLite DB once it exists, else the JSON file."""
    db = _db_path()
    return db if db.exists() else _resolve_store_path()


def _lock_path() -> Path:
    return _resolve_store_path().with_suffix(".lock")


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# A reachable worker/session id is a UUID. Used to decide whether a value handed
# to us is a reachable id (worth storing as ``claimed_session_id``) or just a
# free-form attribution label.
_SESSION_ID_RE = _re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)


def _coerce_session_uuid(value: Any) -> Optional[str]:
    """Return a reachable session id from ``value`` if one is present, else None.

    Kimi sessions are indexed (by both kimi itself and CCC) under their
    ``session_<uuid>`` prefixed form, so that shape is preserved verbatim --
    extracting the bare UUID would produce an id no consumer can resolve."""
    s = str(value or "").strip()
    if not s:
        return None
    if _SESSION_ID_RE.match(s):
        return s
    if _re.match(
        r"^session_[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
        r"[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$",
        s,
    ):
        return s
    m = _re.search(
        r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        s,
    )
    return m.group(0) if m else None


class _FileLock:
    """Best-effort cross-process advisory lock around the queue file."""

    def __init__(self, path: Path, *, shared: bool = False):
        self._path = path
        self._shared = shared
        self._fh = None

    def __enter__(self):
        if fcntl is None:
            return self
        try:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            self._fh = open(self._path, "w")
            fcntl.flock(self._fh.fileno(), fcntl.LOCK_SH if self._shared else fcntl.LOCK_EX)
        except OSError:
            self._fh = None
        return self

    def __exit__(self, *exc):
        if self._fh is not None:
            try:
                fcntl.flock(self._fh.fileno(), fcntl.LOCK_UN)
            finally:
                self._fh.close()
                self._fh = None
        return False


def _empty_store() -> Dict[str, Any]:
    return {"counter": 0, "items": []}


_NORM_PROJECT_MEMO: Dict[str, str] = {}


def _norm_project(value: Any) -> str:
    """Uppercase, alnum-only short queue code (e.g. 'DEMO'). Empty -> ''.

    Memoized for str input: list_items calls it per item, and the
    per-character generator was ~1.5M steps per daemon tick (WT-113).
    """
    memo = type(value) is str
    if memo and (hit := _NORM_PROJECT_MEMO.get(value)) is not None:
        return hit
    s = "".join(ch for ch in str(value or "").upper() if ch.isalnum() or ch in "-_")
    s = s.strip("-_")
    if memo:
        if len(_NORM_PROJECT_MEMO) >= 4096:
            _NORM_PROJECT_MEMO.clear()
        _NORM_PROJECT_MEMO[value] = s
    return s


def _git_config_path(repo_path: str) -> str:
    """Path of the shared git config for the checkout at ``repo_path``, or ''.

    Handles plain clones (``.git/`` dir) and linked worktrees (``.git`` file
    pointing at ``<common>/worktrees/<name>``, whose ``commondir`` leads back
    to the config that holds the remotes)."""
    dot_git = os.path.join(repo_path, ".git")
    try:
        if os.path.isdir(dot_git):
            git_dir = dot_git
        elif os.path.isfile(dot_git):
            with open(dot_git, encoding="utf-8") as fh:
                line = fh.read().strip()
            if not line.startswith("gitdir:"):
                return ""
            git_dir = line[len("gitdir:"):].strip()
            if not os.path.isabs(git_dir):
                git_dir = os.path.join(repo_path, git_dir)
            commondir = os.path.join(git_dir, "commondir")
            if os.path.isfile(commondir):
                with open(commondir, encoding="utf-8") as fh:
                    common = fh.read().strip()
                git_dir = common if os.path.isabs(common) else os.path.join(git_dir, common)
        else:
            return ""
    except OSError:
        return ""
    cfg = os.path.join(git_dir, "config")
    return cfg if os.path.isfile(cfg) else ""


def _normalize_remote_url(url: str) -> str:
    """``git@github.com:o/r.git`` and ``https://u@github.com/o/r`` -> ``github.com/o/r``."""
    u = str(url or "").strip()
    if not u:
        return ""
    m = _re.match(r"^[a-z][a-z0-9+.-]*://(?:[^@/]*@)?([^/:]+)(?::\d+)?/(.*)$", u, _re.I)
    if m:
        host, path = m.group(1), m.group(2)
    else:
        m = _re.match(r"^(?:[^@/]+@)?([^/:]+):(.*)$", u)  # scp-like ssh
        if not m:
            return ""  # local path or unrecognised: no stable identity
        host, path = m.group(1), m.group(2)
    path = path.strip("/")
    if path.endswith(".git"):
        path = path[:-4]
    return f"{host}/{path}".lower() if path else ""


# config path -> (mtime_ns, identity). Keyed on mtime so a remote added or
# changed after first lookup is picked up without restarting a long-lived daemon.
_REPO_IDENTITY_CACHE: Dict[str, Any] = {}


def _repo_identity(repo_path: str) -> str:
    """Normalised ``origin`` URL of the git checkout at ``repo_path``, else ''."""
    cfg = _git_config_path(repo_path)
    if not cfg:
        return ""
    try:
        mtime = os.stat(cfg).st_mtime_ns
    except OSError:
        return ""
    hit = _REPO_IDENTITY_CACHE.get(cfg)
    if hit and hit[0] == mtime:
        return hit[1]
    ident = ""
    try:
        section = ""
        with open(cfg, encoding="utf-8", errors="replace") as fh:
            for raw in fh:
                line = raw.strip()
                if line.startswith("["):
                    section = line
                    continue
                if section.replace(" ", "") == '[remote"origin"]' and line.startswith("url"):
                    key, _, val = line.partition("=")
                    if key.strip() == "url":
                        ident = _normalize_remote_url(val)
                        break
    except OSError:
        return ""
    _REPO_IDENTITY_CACHE[cfg] = (mtime, ident)
    return ident


def _queue_for_repo_path(repo_path: str) -> str:
    """Return the configured queue whose repo_path matches, else ''.

    Configured queues use short codes (CCC, BYM) that rarely equal the repo
    basename (claude-command-center, BYM+Finie). A client that files by
    repo_path alone must still land in the right queue, so we check the config
    for an exact repo_path match before falling back to the basename.

    A second checkout of the same repository (an app's installed copy such as
    ``~/.ccc/claude-command-center``, a worktree, a symlinked path) is the same
    project, so it matches too: first by resolved path, then by git ``origin``.
    Without this, those filings fell back to the folder name and landed in an
    auto-created queue that has no workers."""
    if not repo_path:
        return ""
    target = str(repo_path).rstrip("/")
    try:
        from . import config
        configured = []
        for name, conf in (config.all_queues(include_archived=True) or {}).items():
            cfg_rp = str((conf or {}).get("repo_path") or "").rstrip("/")
            if not cfg_rp:
                continue
            if cfg_rp == target:
                return _norm_project(name)
            configured.append((name, cfg_rp))
        if not configured:
            return ""
        real_target = os.path.realpath(target)
        for name, cfg_rp in configured:
            if os.path.realpath(cfg_rp) == real_target:
                return _norm_project(name)
        ident = _repo_identity(target)
        if ident:
            for name, cfg_rp in configured:
                if _repo_identity(cfg_rp) == ident:
                    return _norm_project(name)
    except Exception:
        pass
    return ""


def _project_for(source: str = "", repo_path: str = "", project: str = "") -> str:
    """Decide an item's queue: explicit > configured-repo match > repo basename > source > GEN."""
    explicit = _norm_project(project)
    if explicit:
        return explicit
    if repo_path:
        configured = _queue_for_repo_path(repo_path)
        if configured:
            return configured
        base = os.path.basename(str(repo_path).rstrip("/")).lower()
        if base:
            return _norm_project(base)
    src = _norm_project(source)
    return src or "GEN"


def _project_from_ident(ident: Any) -> str:
    """Extract the queue prefix from a human ref like ``WT-20``."""
    s = canonical_ref(ident)
    m = _re.match(r"^([A-Za-z0-9_-]+)-\d+$", s)
    return _norm_project(m.group(1)) if m else ""


def _github_backend_for_project(project: Any):
    """Return a GitHub backend for ``project`` when that queue is configured.

    The file-backed JSON store remains the default. A queue opts into GitHub via
    config.backend(queue) == "github"; then this module's public API delegates
    add/list/get/claim/close to GitHub Issues.
    """
    proj = _norm_project(project)
    if not proj:
        return None
    try:
        from . import config
        if config.backend(proj) != "github":
            return None
        from .github_backend import GitHubIssuesBackend
        repo = config.github_repo(proj)
        return GitHubIssuesBackend(
            proj,
            repo=repo,
            repo_path=config.repo_path(proj),
            assignee=config.github_assignee(proj),
            # Queue-level eligibility inputs, resolved here so the backend
            # judges every item against one policy snapshot per operation.
            auto_drain=config.auto_drain(proj),
            grace_s=config.grace_s(proj),
            auto_drain_from=config.auto_drain_from(proj),
            partition_by_label=len(config.github_queues_for_repo(repo)) > 1,
        )
    except Exception:
        raise


def _github_projects() -> List[str]:
    try:
        from . import config
        return [
            _norm_project(name)
            for name in config.all_queues(include_archived=True)
            if config.backend(name) == "github"
        ]
    except Exception:
        return []


def _normalize_items(items: List[Dict[str, Any]], *, backfill_slugs: bool = True) -> List[Dict[str, Any]]:
    """Ensure every item has project/seq/ref. seq is assigned once (next free
    number in the item's queue) and then persisted, so refs stay stable when
    other tickets move in/out of a queue. An item keeps its stored seq only if
    its stored ref still belongs to its current project and the seq is unique
    there; otherwise (new item, moved item, collision) it gets max+1.
    Frozen source readers disable display-name backfill to preserve raw snapshots.
    """
    ordered = sorted(items, key=lambda x: int(x.get("number", 0)))
    used: Dict[str, set] = {}
    pending: List[Dict[str, Any]] = []
    for it in ordered:
        if backfill_slugs and it.get("status") != "closed" and not it.get("slug"):
            it["slug"] = slug_of(it)
        proj = it.get("project") or _project_for(
            it.get("source", ""), it.get("repo_path", ""), ""
        )
        it["project"] = proj
        try:
            seq = int(it.get("seq") or 0)
        except (TypeError, ValueError):
            seq = 0
        taken = used.setdefault(proj, set())
        if seq > 0 and it.get("ref", "") == f"{proj}-{seq}" and seq not in taken:
            taken.add(seq)
        else:
            pending.append(it)
    for it in pending:
        taken = used.setdefault(it["project"], set())
        seq = max(taken, default=0) + 1
        taken.add(seq)
        it["seq"] = seq
        it["ref"] = f"{it['project']}-{seq}"
    return items


_MATCH_KEYS: Dict[tuple, tuple] = {}


def _match_key(ident: Any) -> tuple:
    """(number or None, uppercased canonical ref) for ``ident``.

    Callers scan every item with the same ident; canonicalizing once per
    ident instead of once per item was ~650k regex calls per tick (WT-113).
    """
    hashable = isinstance(ident, (str, int))
    key = (type(ident), ident) if hashable else None
    if key is not None and (hit := _MATCH_KEYS.get(key)) is not None:
        return hit
    s = canonical_ref(ident)
    out = (int(s) if s.isdigit() else None, s.upper())
    if key is not None:
        if len(_MATCH_KEYS) >= 4096:
            _MATCH_KEYS.clear()
        _MATCH_KEYS[key] = out
    return out


def _matches(it: Dict[str, Any], ident: Any) -> bool:
    """Match an item by global number or by ref ('DEMO-2', case-insensitive)."""
    number, upper = _match_key(ident)
    if number is not None and int(it.get("number", 0)) == number:
        return True
    return str(it.get("ref", "")).upper() == upper


# ---------------------------------------------------------------------------
# SQLite backend (docs/superpowers/specs/2026-08-20-sqlite-store-design.md).
#
# The .db beside the JSON path is authoritative once it exists; the JSON file
# then stays frozen as a migration-time snapshot (kept so path resolution and
# pre-migration readers stay stable). ``item_json`` is the authoritative
# per-item payload; project/ref/status/updated_at are denormalized copies for
# indexes and ad-hoc ``sqlite3`` inspection.

_SCHEMA_VERSION = 1


def _connect(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(path), timeout=5.0)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA busy_timeout=5000")
    return conn


def _ensure_schema(conn: sqlite3.Connection) -> None:
    conn.execute("CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
    conn.execute(
        "CREATE TABLE IF NOT EXISTS items ("
        " number INTEGER PRIMARY KEY,"
        " project TEXT NOT NULL DEFAULT '',"
        " ref TEXT NOT NULL DEFAULT '',"
        " status TEXT NOT NULL DEFAULT 'open',"
        " updated_at TEXT NOT NULL DEFAULT '',"
        " item_json TEXT NOT NULL)"
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_items_project_status ON items(project, status)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_items_ref ON items(ref)")
    _ensure_time_index_schema(conn)
    _ensure_rev_schema(conn)


# Per-row change token (WT-122). Triggers stamp a fresh random ``rev`` on every
# insert and every item_json update, including writes from older binaries and
# direct SQL, so a reader re-fetches only rows whose (number, rev) moved
# instead of every row's JSON (~45 MB) after each store write. Rows untouched
# since the column was added keep rev 0, which is still a stable token.
_REV_TRIGGERS = {
    "items_rev_insert": "AFTER INSERT ON items",
    "items_rev_update": "AFTER UPDATE OF item_json ON items",
}


# Rows that carry a ``duplicate_of`` key (json escapes quotes inside values).
_FOLLOWER_SQL = "instr(item_json, '\"duplicate_of\"') > 0"


def _ensure_rev_schema(conn: sqlite3.Connection) -> None:
    cols = {r[1] for r in conn.execute("PRAGMA table_info(items)")}
    if "rev" not in cols:
        conn.execute("ALTER TABLE items ADD COLUMN rev INTEGER NOT NULL DEFAULT 0")
    for name, when in _REV_TRIGGERS.items():
        conn.execute(f"CREATE TRIGGER IF NOT EXISTS {name} {when} BEGIN "
                     "UPDATE items SET rev = random() WHERE number = NEW.number; END")
    # ``rev`` sits after item_json, so an unindexed read of it walks every
    # row's overflow pages. SQLite maintains both indexes for old writers too.
    conn.execute("CREATE INDEX IF NOT EXISTS idx_items_rev ON items(number, rev)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_items_followers ON items(number) "
                 f"WHERE {_FOLLOWER_SQL}")


# Derived reporting indexes. Triggers record changed primary keys, including writes
# from older binaries; steady reads never scan item_json to detect stale rows.
def _ensure_time_index_schema(conn: sqlite3.Connection) -> None:
    cols = {r[1] for r in conn.execute("PRAGMA table_info(items)")}
    for name, decl in (("closed_ts", "REAL"), ("updated_ts", "REAL"),
                       ("window_seq", "INTEGER"), ("window_client", "TEXT"),
                       ("window_blocked", "INTEGER"), ("window_unresolved", "INTEGER")):
        if name not in cols:
            conn.execute(f"ALTER TABLE items ADD COLUMN {name} {decl}")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_items_closed ON items(project, closed_ts)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_items_updated ON items(project, updated_ts)")
    conn.execute("CREATE TABLE IF NOT EXISTS item_events (number INTEGER NOT NULL, "
                 "project TEXT NOT NULL, event TEXT NOT NULL, at_ts REAL NOT NULL)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_events_lookup ON item_events(project, event, at_ts)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_events_number ON item_events(number)")
    conn.execute("CREATE TABLE IF NOT EXISTS window_dirty (number INTEGER PRIMARY KEY)")
    for action in ("INSERT", "UPDATE OF item_json"):
        name = "window_insert" if action == "INSERT" else "window_update"
        # Plain INSERT OR IGNORE here is overridden by the outer UPSERT's conflict
        # mode and aborts when the row is already dirty; guard with NOT EXISTS.
        if _meta_get(conn, "window_trigger_version") != "2":
            conn.execute(f"DROP TRIGGER IF EXISTS {name}")
        conn.execute(f"CREATE TRIGGER IF NOT EXISTS {name} AFTER {action} ON items BEGIN "
                     "INSERT INTO window_dirty SELECT NEW.number WHERE NOT EXISTS "
                     "(SELECT 1 FROM window_dirty WHERE number=NEW.number); END")
    conn.execute(_META_UPSERT, ("window_trigger_version", "2"))
    conn.execute("CREATE TRIGGER IF NOT EXISTS window_delete AFTER DELETE ON items BEGIN "
                 "DELETE FROM item_events WHERE number=OLD.number; "
                 "DELETE FROM window_dirty WHERE number=OLD.number; END")
    if _meta_get(conn, "window_index_version") != "1":
        conn.execute("INSERT OR IGNORE INTO window_dirty SELECT number FROM items")
        conn.execute(_META_UPSERT, ("window_index_version", "1"))


def _window_ts(value: Any) -> Optional[float]:
    if not isinstance(value, str) or not value:
        return None
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except ValueError:
        return None


def _index_item(conn: sqlite3.Connection, it: Dict[str, Any]) -> None:
    num = int(it.get("number", 0))
    closed = _window_ts(it.get("closed_at")) if it.get("status") == "closed" else None
    conn.execute("UPDATE items SET closed_ts=?, updated_ts=?, window_seq=?, "
                 "window_client=?, window_blocked=?, window_unresolved=? WHERE number=?",
                 (closed, _window_ts(it.get("updated_at")), it.get("seq") or num,
                  it.get("client_id", ""), bool(it.get("needs_input")),
                  bool(_unresolved_for_window(it)), num))
    conn.execute("DELETE FROM item_events WHERE number=?", (num,))
    rows = []
    for event in it.get("history") or []:
        ts = _window_ts(event.get("at"))
        if event.get("event") and ts is not None:
            rows.append((num, it.get("project", ""), event["event"], ts))
    conn.executemany("INSERT INTO item_events VALUES (?,?,?,?)", rows)
    conn.execute("DELETE FROM window_dirty WHERE number=?", (num,))


def _unresolved_for_window(it: Dict[str, Any]) -> bool:
    res = it.get("resolution")
    return (it.get("status") == "closed" and isinstance(res, dict)
            and any(str(x).strip() for x in (res.get("unresolved") or [])))


def _repair_time_index(conn: sqlite3.Connection) -> None:
    for num, blob in conn.execute("SELECT i.number, i.item_json FROM window_dirty d "
                                  "JOIN items i ON i.number=d.number").fetchall():
        _index_item(conn, dict(json.loads(blob), number=num))


def _meta_get(conn: sqlite3.Connection, key: str, default: str = "") -> str:
    try:
        row = conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
    except sqlite3.OperationalError as exc:
        # A store whose meta table never got written (WATCHTOWER-41) still
        # has authoritative items; counter/revision fall back to defaults and
        # the counter is re-derived from the highest item number.
        if "no such table" not in str(exc):
            raise
        return default
    return row[0] if row else default


def _is_store_db(path: Path) -> bool:
    """True when ``path`` holds a WatchTower store (it has an ``items`` table).

    A 0-byte or table-less ``.db`` sidecar (an ad-hoc ``sqlite3.connect``, an
    interrupted first run) is not a store and must not shadow the JSON beside
    it (WATCHTOWER-41). Unreadable files count as stores so a corrupt source
    still fails closed in the migration's backup + quick_check."""
    if not path.exists():
        return False
    try:
        conn = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)
        try:
            return conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'items'"
            ).fetchone() is not None
        finally:
            conn.close()
    except sqlite3.Error:
        return True


def _canon(it: Dict[str, Any]) -> str:
    """Canonical per-item serialization; stable so saves can diff rows."""
    return json.dumps(it, sort_keys=True, separators=(",", ":"))


def _item_row(it: Dict[str, Any]) -> tuple:
    return (
        int(it.get("number", 0)),
        str(it.get("project", "")),
        str(it.get("ref", "")),
        str(it.get("status", "")),
        str(it.get("updated_at", "")),
        _canon(it),
    )


_ITEM_UPSERT = (
    "INSERT INTO items (number, project, ref, status, updated_at, item_json)"
    " VALUES (?, ?, ?, ?, ?, ?)"
    " ON CONFLICT(number) DO UPDATE SET project=excluded.project,"
    " ref=excluded.ref, status=excluded.status,"
    " updated_at=excluded.updated_at, item_json=excluded.item_json"
)
_META_UPSERT = (
    "INSERT INTO meta (key, value) VALUES (?, ?)"
    " ON CONFLICT(key) DO UPDATE SET value=excluded.value"
)


_READ_DB_MEMO: Dict[str, tuple] = {}
_READ_DB_LOCKS: Dict[str, Any] = {}
_READ_DB_LOCKS_GUARD = threading.Lock()


def _read_db_lock(key: str):
    with _READ_DB_LOCKS_GUARD:
        lock = _READ_DB_LOCKS.get(key)
        if lock is None:
            lock = _READ_DB_LOCKS[key] = threading.RLock()
        return lock


# db path -> {number: (token, parsed normalized item, unsaved)} from the last
# read. ``unsaved``: normalization changed the item, so the next save writes it.
_READ_DB_ROWS: Dict[str, Dict[int, tuple]] = {}


def _db_stamp(db: Path) -> tuple:
    """Cheap change token for the store: file stats of the db and its WAL."""
    stamp = []
    for path in (db, db.with_name(db.name + "-wal")):
        try:
            st = path.stat()
            stamp += [st.st_mtime_ns, st.st_size]
        except OSError:
            stamp += [0, 0]
    return tuple(stamp)


def _item_is_normalized(it: Dict[str, Any]) -> bool:
    proj = it.get("project")
    if not isinstance(proj, str) or not proj:
        return False
    try:
        seq = int(it.get("seq") or 0)
    except (TypeError, ValueError):
        return False
    return seq > 0 and it.get("ref") == f"{proj}-{seq}"


# db path -> (memoized store dict, {view name: index over its items}). A warm
# process answers per-queue and per-ticket reads hundreds of times a tick;
# scanning every row (~95% closed archive) each time pinned a core. The entry
# is bound to one memo object by identity, so a reread, replaced or cleared
# memo rebuilds it. Buckets keep store order; never hand one out without
# copying the list.
_READ_INDEX: Dict[str, tuple] = {}


def _build_view(name: str, items: List[Dict[str, Any]]) -> Any:
    if name == "blocked":
        return [it for it in items if _is_blocked(it)]
    if name == "ident":
        numbers: Dict[int, tuple] = {}
        refs: Dict[str, tuple] = {}
        for pos, it in enumerate(items):
            numbers.setdefault(int(it.get("number", 0)), (pos, it))
            refs.setdefault(str(it.get("ref", "")).upper(), (pos, it))
        return numbers, refs
    fields = name.split("+")
    buckets: Dict[Any, List[Dict[str, Any]]] = {}
    for it in items:
        key = (it.get(fields[0]) if len(fields) == 1
               else tuple(it.get(field) for field in fields))
        buckets.setdefault(key, []).append(it)
    return buckets


def _memo_view(data: Dict[str, Any], name: str) -> Any:
    """Index ``name`` over ``data["items"]``, or None unless ``data`` is the
    shared memoized snapshot (private copies and JSON stores are scanned)."""
    key = str(_db_path())
    memo = _READ_DB_MEMO.get(key)
    if memo is None or memo[2] is not data:
        return None
    hit = _READ_INDEX.get(key)
    if hit is None or hit[0] is not data:
        hit = _READ_INDEX[key] = (data, {})
    view = hit[1].get(name)
    if view is None:
        view = hit[1][name] = _build_view(name, data["items"])
    return view


def _cold_db_query(
    sql: str,
    params: tuple = (),
    *,
    strict: bool = False,
) -> Optional[List[Dict[str, Any]]]:
    """Run an indexed SQLite query when this process has no warm row cache.

    Cold CLI invocations (``wt find``, ``wt ls -q``, ``wt blocked``,
    ``wt takeover status``) otherwise parse every archived row (~96% closed)
    from scratch. Long-lived processes with a warm ``_READ_DB_ROWS`` cache keep
    using the in-memory memo. Returns ``None`` to fall back to
    ``_load_unlocked`` when no SQLite store exists, the cache is warm, or an
    unnormalized row requires full-store sequence assignment.
    """
    db = _db_path()
    key = str(db)
    if key in _READ_DB_ROWS or key in _READ_DB_MEMO or not db.exists():
        return None
    try:
        conn = _connect(db)
        try:
            conn.execute("BEGIN")
            if conn.execute("SELECT 1 FROM items WHERE ref = '' LIMIT 1").fetchone() is not None:
                return None
            raw_rows = conn.execute(sql, params).fetchall()
        finally:
            conn.close()
        out: List[Dict[str, Any]] = []
        for (raw,) in raw_rows:
            it = json.loads(raw)
            if not isinstance(it, dict) or not _item_is_normalized(it):
                return None
            if it.get("status") != "closed" and not it.get("slug"):
                it["slug"] = slug_of(it)
            out.append(it)
        return out
    except (sqlite3.Error, ValueError, json.JSONDecodeError):
        if strict:
            raise
        return None


def _read_db(db: Path, *, strict: bool = False, readonly: bool = False) -> Dict[str, Any]:
    # A reconcile tick loads the whole store ~60 times; parsing ~6000 rows of
    # JSON each time dominated it. Keep the parsed store as a pickle keyed by
    # the store's revision + file stamp and hand mutating callers a private copy
    # while read-only counting callers reuse the normalized snapshot directly.
    def snapshot(memo):
        if readonly:
            return memo[2]
        if memo[1] is None:
            memo = (memo[0], pickle.dumps(memo[2], protocol=pickle.HIGHEST_PROTOCOL),
                    memo[2], memo[3])
            _READ_DB_MEMO[key] = memo
        return private(memo[1], memo[3])

    def private(blob, rows):
        return _BasedStore(pickle.loads(blob), _SaveBase(db, rows))

    key = str(db)
    stamp = _db_stamp(db)
    memo = _READ_DB_MEMO.get(key)
    if memo is not None and memo[0][0] == stamp:
        return snapshot(memo)
    # Single flight (WT-113): after any store write, the reconcile thread,
    # the status refresh and each HTTP request all missed the memo at once
    # and each re-read every row; now one re-reads and the rest reuse it.
    # Private copies for mutating callers are made after the lock is released.
    with _read_db_lock(key):
        fresh = _read_db_refresh(db, key, strict)
    if fresh[0] == "memo":
        return snapshot(fresh[1])
    data = fresh[1]
    if data is None:
        return _empty_store()
    # Items are shared with the row cache: mutating callers get a private copy.
    return data if readonly else private(
        pickle.dumps(data, protocol=pickle.HIGHEST_PROTOCOL), fresh[2])


def _read_db_refresh(db: Path, key: str, strict: bool) -> tuple:
    """Under the per-store read lock: ``("memo", memo)`` when the memo is (or
    is now) current, else ``("data", store)`` for a store that moved while it
    was read (not memoized), or ``("data", None)`` for an unreadable store.
    Both carry the row cache their items came from."""
    stamp = _db_stamp(db)
    memo = _READ_DB_MEMO.get(key)
    if memo is not None and memo[0][0] == stamp:
        return ("memo", memo)
    try:
        conn = _connect(db)
        try:
            counter = int(_meta_get(conn, "counter", "0") or 0)
            revision = _meta_get(conn, "revision", "0")
            if memo is not None and memo[0] == (stamp, counter, revision):
                return ("memo", memo)
            # Workers write the store about once a second, so the snapshot
            # memo above rarely survives a tick and a full reparse of every
            # row (~95% closed archive) pinned a core. Only rows that changed
            # since the last read are fetched and decoded (_read_db_rows).
            prev_rows = _READ_DB_ROWS.get(key) or {}
            rows = _read_db_rows(conn, prev_rows)
            items = [row[1] for row in rows.values()]
        finally:
            conn.close()
    except (sqlite3.Error, ValueError, json.JSONDecodeError):
        if strict:
            raise
        return ("data", None, {})
    # The file stamp also moves when SQLite merely creates or removes its WAL.
    # Every row reused and the same counter means the snapshot is still exact:
    # keep it (and its indexes) instead of renormalizing the whole store.
    if (memo is not None and len(items) == len(memo[2]["items"])
            and all(map(operator.is_, items, memo[2]["items"]))
            and max(counter, int(items[-1].get("number", 0)) if items else 0)
            == memo[2]["counter"]):
        _READ_DB_ROWS[key] = rows
        if _db_stamp(db) != stamp:
            return ("data", memo[2], rows)
        memo = ((stamp, memo[2]["counter"], revision), memo[1], memo[2], rows)
        _READ_DB_MEMO[key] = memo
        return ("memo", memo)
    _normalize_rows(rows)
    _READ_DB_ROWS[key] = rows
    if items:
        max_num = max(int(it.get("number", 0)) for it in items)
        if max_num > counter:
            counter = max_num
    data = {"counter": counter, "items": items, "_normalized": True}
    # Only memoize when nothing moved while we were reading.
    if _db_stamp(db) == stamp:
        memo = ((stamp, counter, revision), None, data, rows)
        _READ_DB_MEMO[key] = memo
        return ("memo", memo)
    return ("data", data, rows)


def _normalize_rows(rows: Dict[int, tuple]) -> None:
    """``_normalize_items`` over a row cache, flagging rows it changed."""
    def stored(it):
        return it.get("project"), it.get("seq"), it.get("ref"), it.get("slug")
    before = [stored(row[1]) for row in rows.values()]
    _normalize_items([row[1] for row in rows.values()])
    for (number, row), old in zip(list(rows.items()), before):
        if stored(row[1]) != old:
            rows[number] = (row[0], row[1], True)


def _read_db_rows(conn: sqlite3.Connection, prev_rows: Dict[int, tuple]) -> Dict[int, tuple]:
    """{number: (token, parsed item, unsaved)} in number order, reusing ``prev_rows``.

    With the ``rev`` column (see ``_ensure_rev_schema``) the token is
    ``("rev", rev)`` and only rows whose rev moved are fetched and decoded,
    inside one read transaction so both queries see the same snapshot.
    Without it (a store no new writer has touched yet) the token is the row's
    JSON text, compared byte for byte. Reused items are the normalized
    objects read-only callers already share.
    """
    rows: Dict[int, tuple] = {}
    conn.execute("BEGIN")
    try:
        try:
            revs = conn.execute("SELECT number, rev FROM items ORDER BY number").fetchall()
        except sqlite3.OperationalError:
            revs = None
        if revs is None:
            for number, raw in conn.execute(
                "SELECT number, item_json FROM items ORDER BY number"
            ):
                hit = prev_rows.get(number)
                item = hit[1] if hit is not None and hit[0] == raw else json.loads(raw)
                rows[number] = (raw, item, bool(hit and hit[1] is item and hit[2]))
            return rows
        stale = []
        for number, rev in revs:
            token = ("rev", rev)
            hit = prev_rows.get(number)
            if hit is not None and hit[0] == token:
                rows[number] = hit
            else:
                rows[number] = (token, None, False)
                stale.append(number)
        if stale:
            if len(stale) > len(revs) // 4:
                fetched = conn.execute("SELECT number, item_json FROM items")
            else:
                fetched = []
                for i in range(0, len(stale), 500):
                    chunk = stale[i:i + 500]
                    fetched += conn.execute(
                        "SELECT number, item_json FROM items WHERE number IN ("
                        + ",".join("?" * len(chunk)) + ")", chunk).fetchall()
            for number, raw in fetched:
                row = rows.get(number)
                if row is not None and row[1] is None:
                    rows[number] = (row[0], json.loads(raw), False)
            if any(rows[n][1] is None for n in stale):
                raise ValueError("store rows changed during a snapshot read")
        return rows
    finally:
        conn.rollback()


def _create_db(db: Path, data: Dict[str, Any]) -> None:
    """Build a fresh DB at a temp path and atomically move it into place.

    This IS the JSON→SQLite migration when the loaded ``data`` came from a
    legacy JSON store. Callers hold the writer flock; the temp+replace makes
    the flip atomic for lock-free readers too.

    Duplicate numbers (real stores have them from the CCC/WT dual-writer
    era: distinct tickets sharing an internal number) are renumbered, never
    collapsed — refs are the human-facing ids and stay untouched; the later
    duplicate gets a fresh number past the counter."""
    items = data.get("items", [])
    counter = int(data.get("counter", 0))
    next_num = max([counter] + [int(it.get("number", 0)) for it in items])
    seen: set = set()
    rows = []
    for it in items:
        num = int(it.get("number", 0))
        if num in seen:
            next_num += 1
            it = dict(it, number=next_num)
            num = next_num
        seen.add(num)
        rows.append(_item_row(it))
    counter = max(counter, next_num)

    db.parent.mkdir(parents=True, exist_ok=True)
    tmp = db.with_name(db.name + f".tmp{os.getpid()}")
    try:
        tmp.unlink()
    except FileNotFoundError:
        pass
    conn = sqlite3.connect(str(tmp))
    try:
        _ensure_schema(conn)
        with conn:
            conn.executemany(_ITEM_UPSERT, rows)
            for row in rows:
                _index_item(conn, json.loads(row[5]))
            conn.executemany(
                _META_UPSERT,
                [
                    ("counter", str(counter)),
                    ("revision", "1"),
                    ("schema_version", str(_SCHEMA_VERSION)),
                    ("store_id", data.get("store_id") or str(uuid.uuid4())),
                ],
            )
    finally:
        conn.close()
    os.replace(tmp, db)


def revision() -> int:
    """Monotonic store change-token (0 while the store is still JSON).

    Bumped by every save; lets watchers poll for change cheaply instead of
    stat()ing file mtimes."""
    db = _db_path()
    if not db.exists():
        return 0
    try:
        conn = _connect(db)
        try:
            return int(_meta_get(conn, "revision", "0") or 0)
        finally:
            conn.close()
    except (sqlite3.Error, ValueError):
        return 0


def migrate_store() -> Dict[str, Any]:
    """Ensure the SQLite store exists, importing the JSON store if present.

    Returns ``{"migrated": bool, "items": int, "db": str}``. Raises if the
    JSON source is corrupt (a bad source must never silently become an empty
    authoritative DB)."""
    db = _db_path()
    if db.exists():
        return {"migrated": False, "items": len(_load_unlocked()["items"]), "db": str(db)}
    with _FileLock(_lock_path()):
        data = _load_unlocked(strict=True)
        _save_unlocked(data)
    return {"migrated": True, "items": len(data["items"]), "db": str(db)}


def export_data() -> Dict[str, Any]:
    """The full store in the classic JSON shape — the interchange format."""
    data = _load_unlocked(strict=True)
    return {"counter": int(data.get("counter", 0)), "items": data.get("items", [])}


# Per-process store cost counters (WT-113). Mutable loads deep-copy the whole
# store and saves diff every row while holding the GIL, so HTTP threads in the
# daemon stall behind them; ``GET /api/store-stats`` shows who pays for them.
import threading as _threading

_STORE_STATS_LOCK = _threading.Lock()
_STORE_STATS: Dict[str, Any] = {"since": time.time(), "ops": {}, "callers": {}}
_STORE_STATS_SKIP = frozenset({"_load_unlocked", "_save_unlocked", "_timed_store_op",
                               "_load_shared_unlocked", "_load_ticket_unlocked",
                               "_mutate", "mutate", "__enter__", "__exit__", "wrapper"})


# Generic readers: attribute their store copies to whoever called them.
_STORE_STATS_PASSTHROUGH = frozenset({"list_items", "get", "_items"})


def _store_caller() -> str:
    frame = sys._getframe(2)
    names: List[str] = []
    for _ in range(8):
        if frame is None:
            break
        name = frame.f_code.co_name
        if name not in _STORE_STATS_SKIP:
            module = frame.f_globals.get("__name__", "?").rsplit(".", 1)[-1]
            names.append(f"{module}.{name}")
            if name not in _STORE_STATS_PASSTHROUGH or len(names) == 2:
                break
        frame = frame.f_back
    return "<-".join(names) or "?"


def _record_store_op(op: str, elapsed: float, caller: str) -> None:
    with _STORE_STATS_LOCK:
        total = _STORE_STATS["ops"].setdefault(op, [0, 0.0, 0.0])
        total[0] += 1
        total[1] += elapsed
        total[2] = max(total[2], elapsed)
        callers = _STORE_STATS["callers"]
        key = f"{op} {caller}"
        if key in callers or len(callers) < 300:
            row = callers.setdefault(key, [0, 0.0])
            row[0] += 1
            row[1] += elapsed


def store_stats(top: int = 25) -> Dict[str, Any]:
    """Counts/seconds of mutable loads and saves in this process since start."""
    with _STORE_STATS_LOCK:
        ops = {k: {"count": v[0], "seconds": round(v[1], 3), "max_s": round(v[2], 3)}
               for k, v in _STORE_STATS["ops"].items()}
        callers = sorted(_STORE_STATS["callers"].items(), key=lambda kv: -kv[1][1])[:top]
        return {"pid": os.getpid(), "since": _STORE_STATS["since"],
                "uptime_s": round(time.time() - _STORE_STATS["since"], 1), "ops": ops,
                "top_callers": [{"op_caller": k, "count": v[0], "seconds": round(v[1], 3)}
                                for k, v in callers]}


def _readonly_items() -> List[Dict[str, Any]]:
    """Shared normalized tickets for a lock-free prescan; never modify them.

    Periodic sweeps ask "is there anything to do?" every reconcile tick and
    almost always find nothing. Answering that from a private copy of the
    whole store (~95% closed archive) cost ~1 s of GIL each time and stalled
    the daemon's HTTP threads (WT-113). A prescan that finds a candidate still
    takes the lock and re-checks the authoritative copy; one that misses a row
    changing concurrently sees it on the next tick.
    """
    return _load_unlocked(readonly=True).get("items", [])


def _sent_back_waiting(it: Dict[str, Any], proj: Optional[str] = None) -> bool:
    sb = it.get("sent_back")
    return (isinstance(sb, dict) and it.get("status") == "in_progress"
            and not it.get("needs_input") and not sb.get("progress_at")
            and (not proj or it.get("project") == proj))


def _load_unlocked(*, strict: bool = False, readonly: bool = False) -> Dict[str, Any]:
    if readonly:
        return _load_store(strict=strict, readonly=True)
    started = time.perf_counter()
    try:
        return _load_store(strict=strict, readonly=False)
    finally:
        _record_store_op("mutable_load", time.perf_counter() - started, _store_caller())


def _load_store(*, strict: bool = False, readonly: bool = False) -> Dict[str, Any]:
    db = _db_path()
    if db.exists():
        data = _read_db(db, strict=strict, readonly=readonly)
    else:
        try:
            with open(_resolve_store_path(), "r") as f:
                data = json.load(f)
        except FileNotFoundError:
            return _empty_store()
        except (OSError, json.JSONDecodeError):
            if strict:
                raise
            return _empty_store()
    if not isinstance(data, dict):
        if strict:
            raise ValueError("queue store root must be a JSON object")
        return _empty_store()
    if data.get("_normalized"):
        return data
    data.setdefault("counter", 0)
    items = data.get("items")
    if not isinstance(items, list):
        if strict and items is not None:
            raise ValueError("queue store items must be a JSON list")
        items = []
    data["items"] = items
    _normalize_items(data["items"])
    # WT-2: guard against the stored counter being behind the highest item number
    # already in the file.  This happens when two systems (e.g. CCC's
    # ux_fixes_queue.py and watchtower) share the same store file and write their
    # own counter independently.  Without this bump, enqueue() assigns a number
    # that already belongs to a different item; the final
    # ``next(it for it in items if it["number"] == number)`` then returns the
    # pre-existing item, making the new ticket appear to belong to the wrong queue.
    if data["items"]:
        max_num = max(int(it.get("number", 0)) for it in data["items"])
        if max_num > int(data["counter"]):
            data["counter"] = max_num
    return data


class _SaveBase:
    """The stored rows a mutable load started from, so its save can skip
    everything untouched. ``shared``: items still ARE the row objects (never
    modify one before ``_own_unlocked``). ``written``: numbers a save through
    this load already changed; ``rows`` no longer describes those."""

    __slots__ = ("db", "inode", "rows", "shared", "partial", "written")

    def __init__(self, db: Path, rows: Dict[int, tuple], *, shared: bool = False,
                 partial: bool = False):
        self.db, self.inode, self.rows = str(db), _inode(db), rows
        self.shared, self.partial, self.written = shared, partial, set()


class _BasedStore(dict):
    """An ordinary store dict (it serializes like one) plus its ``_SaveBase``."""

    __slots__ = ("base",)

    def __init__(self, data: Dict[str, Any], base: Optional[_SaveBase] = None):
        super().__init__(data)
        self.base = base

    def __deepcopy__(self, memo):
        return _BasedStore(copy.deepcopy(dict(self), memo), self.base)

    def __reduce__(self):
        return (dict, (dict(self),))  # process-local: a pickled store has no base


def _inode(path: Path) -> Any:
    try:
        st = path.stat()
        return st.st_dev, st.st_ino
    except OSError:
        return None


def _same_item(a: Dict[str, Any], b: Dict[str, Any]) -> bool:
    """Would ``a`` and ``b`` be stored as the same JSON? ``==`` alone reads
    ``1``, ``1.0`` and ``True`` as equal; live tickets are checked exactly.
    (Exact bytes for the whole archive would cost more than the save.)"""
    if a != b:
        return False
    if a.get("status") == "closed":
        return True
    try:
        # Version 2 has no object references: bytes depend on values only.
        return marshal.dumps(a, 2) == marshal.dumps(b, 2)
    except ValueError:
        return False


def _own_unlocked(data: Dict[str, Any], it: Dict[str, Any]) -> Dict[str, Any]:
    """A private, writable ``it`` inside ``data`` (``it`` itself unless
    ``data`` came from ``_load_shared_unlocked`` and still shares it)."""
    base = getattr(data, "base", None)
    if base is None or not base.shared:
        return it
    row = base.rows.get(int(it.get("number", 0)))
    if row is None or row[1] is not it:
        return it
    mine = pickle.loads(pickle.dumps(it, protocol=pickle.HIGHEST_PROTOCOL))
    for pos, other in enumerate(data["items"]):
        if other is it:
            data["items"][pos] = mine
            break
    return mine


def _load_partial(db: Path, ident: Any) -> Optional[Dict[str, Any]]:
    """The rows a one-ticket mutation can read, for a process with no row
    cache: every unclosed ticket, ``ident``, all duplicate followers and what
    any of these depend on. None when only the whole store will do."""
    rows: Dict[int, tuple] = {}
    refs: set = set()

    def take(cursor) -> None:
        for number, ref, raw in cursor.fetchall():
            if number in rows:
                continue
            it = json.loads(raw)
            if not _item_is_normalized(it) or it["ref"] != ref or it.get("number") != number:
                raise ValueError("row needs whole-store normalization")
            unsaved = it.get("status") != "closed" and not it.get("slug")
            if unsaved:
                it["slug"] = slug_of(it)
            rows[number] = (None, it, unsaved)
            refs.add(ref)

    from .dependencies import local_key
    cols = "SELECT number, ref, item_json FROM items WHERE "
    try:
        conn = _connect(db)
        try:
            conn.execute("BEGIN")
            if conn.execute("SELECT 1 FROM items WHERE ref = '' LIMIT 1").fetchone() or conn.execute(
                    "SELECT 1 FROM items GROUP BY ref HAVING count(*) > 1 LIMIT 1").fetchone():
                return None
            take(conn.execute(cols + "status != 'closed'"))
            take(conn.execute(cols + _FOLLOWER_SQL))
            if ident is not None:
                number, upper = _match_key(ident)
                take(conn.execute(cols + "number = ? OR number IN "
                                  "(SELECT number FROM items WHERE upper(ref) = ?)", (number, upper)))
            asked: set = set()
            while True:
                wanted = set()
                for _, it, _ in rows.values():
                    wanted.update(str(ref) for ref in it.get("blocked_by") or [])
                    wanted.update((str(it.get("duplicate_of") or ""), group_parent_ref(it),
                                   _replacement(it)))
                wanted = {local_key(ref) for ref in wanted} - refs - asked - {""}
                if not wanted:
                    break
                asked |= wanted
                todo = sorted(wanted)
                for i in range(0, len(todo), 500):
                    chunk = todo[i:i + 500]
                    take(conn.execute(cols + f"ref IN ({','.join('?' * len(chunk))})", chunk))
            counter = max(int(_meta_get(conn, "counter", "0") or 0),
                          conn.execute("SELECT max(number) FROM items").fetchone()[0] or 0)
        finally:
            conn.close()
    except (sqlite3.Error, ValueError, AttributeError):
        return None  # the whole-store path decides, and reports real damage
    return _BasedStore(
        {"counter": counter, "items": [rows[n][1] for n in sorted(rows)], "_normalized": True},
        _SaveBase(db, rows, shared=True, partial=True))


def _load_shared_unlocked(ident: Any = None, *, strict: bool = False,
                          complete: bool = False) -> Dict[str, Any]:
    """Load for a mutation that changes a few tickets, without copying the store.

    Items are the shared read-only ones: call ``_own_unlocked`` before changing
    any. New items may be appended. A cold process gets only the rows such a
    mutation can read (``_load_partial``) unless ``complete``. A legacy JSON
    store yields an ordinary private copy, for which ``_own_unlocked`` is a
    no-op. Callers hold the store lock and finish with ``_save_unlocked``.
    """
    db = _db_path()
    if not db.exists():
        return _load_unlocked(strict=strict)
    started = time.perf_counter()
    try:
        key = str(db)
        if not complete and key not in _READ_DB_ROWS and key not in _READ_DB_MEMO:
            data = _load_partial(db, ident)
            if data is not None:
                return data
        with _read_db_lock(key):
            fresh = _read_db_refresh(db, key, strict)
        snap, rows = (fresh[1][2], fresh[1][3]) if fresh[0] == "memo" else fresh[1:]
        snap = snap or _empty_store()
        return _BasedStore(
            {"counter": snap["counter"], "items": list(snap["items"]), "_normalized": True},
            _SaveBase(db, rows, shared=True))
    finally:
        _record_store_op("shared_load", time.perf_counter() - started, _store_caller())


def _load_ticket_unlocked(ident: Any, *, strict: bool = False,
                          complete: bool = False) -> Dict[str, Any]:
    """``_load_shared_unlocked`` with ticket ``ident`` already private.

    Only that ticket may be modified. Plan-group tickets change their relatives
    in the same write, so they get a private copy of the whole store.
    """
    data = _load_shared_unlocked(ident, strict=strict, complete=complete)
    it = next((i for i in data["items"] if _matches(i, ident)), None)
    if it is not None:
        if group_role(it):
            return _load_unlocked(strict=strict)
        _own_unlocked(data, it)
    return data


def _save_unlocked(data: Dict[str, Any]) -> None:
    started = time.perf_counter()
    try:
        _save_store(data)
    finally:
        _record_store_op("save", time.perf_counter() - started, _store_caller())


def _save_store(data: Dict[str, Any]) -> None:
    """Persist the store to SQLite, diffing so a mutation writes one row.

    A store loaded from the DB remembers the rows it started from
    (``_SaveBase``): items equal to them are skipped without reading or
    serializing anything. The rest, and every item of a store built any other
    way, are compared with the stored JSON.

    First save on a machine (no .db yet) builds the DB from ``data`` — which
    the caller just loaded from the legacy JSON if one existed, so that
    build is the one-time migration. Callers hold ``_FileLock`` (same
    contract as the JSON era), so load→diff→write is race-free."""
    db = _db_path()
    base = getattr(data, "base", None)
    if base is not None and (base.db != str(db) or base.inode != _inode(db)):
        if base.partial:
            raise RuntimeError("queue store was replaced during a ticket update; retry")
        base = None
    for it in data.get("items", []):
        # Shared rows were given slugs when they were read.
        if it.get("status") != "closed" and not it.get("slug"):
            it["slug"] = slug_of(it)
    _sync_duplicates_unlocked(data)
    if not db.exists():
        _create_db(db, data)
        return
    changed, seen = [], set()
    for it in data.get("items", []):
        number = int(it.get("number", 0))
        seen.add(number)
        row = base.rows.get(number) if base is not None and number not in base.written else None
        if row is None or row[2] or not (
                it is row[1] or (not base.shared and _same_item(it, row[1]))):
            changed.append(it)
    conn = _connect(db)
    try:
        _ensure_schema(conn)
        conn.commit()
        conn.execute("BEGIN IMMEDIATE")
        if base is None:
            existing = dict(conn.execute("SELECT number, item_json FROM items").fetchall())
            gone = set(existing) - seen
        else:
            existing = {}
            for it in changed:
                number = int(it.get("number", 0))
                found = conn.execute("SELECT item_json FROM items WHERE number = ?",
                                     (number,)).fetchone()
                if found:
                    existing[number] = found[0]
            gone = set(base.rows) - seen
        for it in changed:
            row = _item_row(it)
            if existing.get(row[0]) != row[5]:
                if row[3] == "closed" and row[0] in existing:
                    from .eve_delivery import check_close
                    check_close(db, json.loads(existing[row[0]]), it)
                conn.execute(_ITEM_UPSERT, row)
                _index_item(conn, it)
        if gone:
            conn.executemany("DELETE FROM items WHERE number = ?", [(n,) for n in gone])
            conn.executemany("DELETE FROM item_events WHERE number = ?", [(n,) for n in gone])
        rev = int(_meta_get(conn, "revision", "0") or 0) + 1
        conn.executemany(
            _META_UPSERT,
            [
                ("counter", str(int(data.get("counter", 0)))),
                ("revision", str(rev)),
                ("schema_version", str(_SCHEMA_VERSION)),
                ("store_id", _meta_get(conn, "store_id") or str(uuid.uuid4())),
            ],
        )
        conn.commit()
    finally:
        conn.close()
    if base is not None:
        base.written.update(int(it.get("number", 0)) for it in changed)
        base.written.update(gone)
    # WAL commits land in the -wal sidecar, so the DB file's mtime would go
    # stale; bump it so mtime-watchers (CCC's queue-events SSE) keep working.
    try:
        os.utime(db)
    except OSError:
        pass


def _norm_choice(value: Any, valid_values: tuple, default: str = "") -> str:
    """Coerce ``value`` to one of ``valid_values``, or return ``default``."""
    s = str(value or "").strip()
    if s in valid_values:
        return s
    return default


def _norm_model_floor(value: Any) -> str:
    """A known model id, else "" (an unknown floor is dropped, never fatal)."""
    from . import config
    s = str(value or "").strip()
    return s if config.is_valid_model_floor(s) else ""


def _prio_rank(it: Dict[str, Any]) -> int:
    """Numeric rank for priority sorting (lower = higher priority)."""
    return {"p0": 0, "p1": 1, "p2": 2, "p3": 3, "p4": 4}.get(it.get("priority", ""), 5)


def _type_rank(it: Dict[str, Any]) -> int:
    """Bugs before features within same priority tier. Untyped == bug."""
    return {"bug": 0, "feature": 1}.get(effective_type(it), 2)


def _clip(value: Any, max_len: int) -> str:
    s = "" if value is None else str(value)
    s = " ".join(s.split()) if max_len <= 240 else s  # keep prompts multi-line
    return s if len(s) <= max_len else s[:max_len].rstrip() + "…"


TICKET_TEXT_MAX = 24000


def _filing_body(note: str, text: str) -> str:
    body = str(text or note or "")
    if len(body) > TICKET_TEXT_MAX:
        raise ValueError(f"ticket body exceeds {TICKET_TEXT_MAX:,} characters; "
                         "include a link workers can access to read the full source")
    return body


_MACHINE_TAG_CACHE: Optional[str] = None


def machine_tag() -> str:
    """~3-letter tag identifying the machine a worker event was recorded on.

    The queue store is shared, and its tickets are rendered on machines other
    than the one that wrote the event, so the tag is stamped at write time —
    deriving it at render time would show the *viewer's* host instead.
    ``WATCHTOWER_MACHINE`` overrides the hostname-derived default for machines
    with opaque hostnames (cloud VMs, containers); otherwise it's the first
    three alnum chars of the hostname's first label (``hermes`` -> ``her``).
    """
    global _MACHINE_TAG_CACHE
    if _MACHINE_TAG_CACHE is not None:
        return _MACHINE_TAG_CACHE
    raw = str(os.environ.get("WATCHTOWER_MACHINE") or "").strip()
    if not raw:
        import socket
        raw = socket.gethostname().split(".", 1)[0]
    tag = _re.sub(r"[^a-z0-9]", "", raw.lower())[:3]
    _MACHINE_TAG_CACHE = tag
    return tag


# --- machine placement -------------------------------------------------------
# A ticket may say which kind of machine can run it. ``""`` (the legacy value,
# and what every pre-existing ticket has) and ``"any"`` mean "any machine";
# ``"mac"`` waits for a macOS box (Xcode/iOS, simulator, browser/GUI, Mac
# keychain, local-only repos); ``"cloud"`` runs only on a Linux/cloud box.
# Each machine knows its own kind (machine_placement()), and claim filtering
# (_claim_candidates -- the single source of truth) drops tickets that machine
# cannot run, so an always-on VM drains the rest overnight while Mac-bound
# tickets simply wait for the Mac.
VALID_PLACEMENTS = ("any", "mac", "cloud")

# Mac toolchain hints for tickets filed on a Mac. Generic browser automation
# runs on either platform and a Mac filer may be writing into a Linux store.
_MAC_HINT_RE = _re.compile(
    r"\b(xcode|xcodebuild|ios|iphone|ipad|simulator|testflight|swiftui|"
    r"cocoapods|pod install|app ?store ?connect|safari|"
    r"keychain|launchctl|launchd|osascript|macos|mac app|\.app\b)\b",
    _re.IGNORECASE,
)


def machine_placement() -> str:
    """The placement kind of THIS machine: ``mac`` (darwin) or ``cloud``.

    ``WATCHTOWER_PLACEMENT`` overrides (e.g. a Linux desktop that does have the
    GUI toolchain can say ``mac``; a Mac used as a headless runner ``cloud``).
    Read per call -- it is cheap and tests flip it.
    """
    raw = str(os.environ.get("WATCHTOWER_PLACEMENT") or "").strip().lower()
    if raw in ("mac", "cloud"):
        return raw
    return "mac" if sys.platform == "darwin" else "cloud"


def _norm_placement(value: Any) -> str:
    """A valid placement, else "" (unknown/blank = legacy, claimable anywhere)."""
    s = str(value or "").strip().lower()
    return s if s in VALID_PLACEMENTS else ""


def placement_allows(item: Dict[str, Any], machine: Optional[str] = None) -> bool:
    """May a worker on ``machine`` (default: this one) claim ``item``?"""
    p = _norm_placement(item.get("placement"))
    if p in ("", "any"):
        return True
    return p == (machine or machine_placement())


def suggest_placement(*texts: Any) -> str:
    """``"mac"`` when the ticket text mentions Mac-only tooling, else ``""``."""
    blob = "\n".join(str(t or "") for t in texts)
    return "mac" if _MAC_HINT_RE.search(blob) else ""


def with_machine(worker: Any, machine: Any) -> str:
    """``<machine>-<worker>`` for display — e.g. ``her-bym-a1b2``.

    The tag is a separate recorded field (``by.machine`` / ``claimed_machine``)
    so claim/ownership comparisons keep matching the bare worker id; a worker
    id that already carries the tag isn't double-prefixed."""
    w = str(worker or "")
    m = str(machine or "")
    if m and w and not w.startswith(m + "-"):
        return f"{m}-{w}"
    return w


def _by(kind: str = "system", worker: str = "", session_id: str = "", machine: str = "") -> Dict[str, str]:
    kind = kind if kind in ("worker", "human", "system") else "system"
    out = {"kind": kind}
    if worker:
        out["worker"] = str(worker)
    if session_id:
        out["session_id"] = str(session_id)
    if machine:
        out["machine"] = str(machine)
    return out


def _normalize_by(value: Any = None, *, worker: Any = "", session_id: Any = "", machine: Any = "", event: str = "") -> Dict[str, str]:
    if isinstance(value, dict):
        kind = str(value.get("kind") or "").strip()
        out = _by(kind if kind else "system")
        w = value.get("worker") or worker
        sid = value.get("session_id") or session_id
        m = value.get("machine") or machine
        if w:
            out["worker"] = str(w)
        if sid:
            out["session_id"] = str(sid)
        if m:
            out["machine"] = str(m)
        return out
    if isinstance(value, str) and value in ("worker", "human", "system"):
        return _by(value, str(worker or ""), str(session_id or ""), str(machine or ""))
    if worker or session_id:
        kind = "human" if event in ("answer", "comment") else "worker"
        return _by(kind, str(worker or ""), str(session_id or ""), str(machine or ""))
    if event in ("answer", "comment"):
        return _by("human")
    return _by("system")


def _append_history(
    it: Dict[str, Any],
    event: str,
    *,
    by: Any = None,
    at: str = "",
    text: str = "",
    **fields: Any,
) -> None:
    """Append one canonical ticket event."""
    hist = it.get("history")
    if not isinstance(hist, list):
        hist = []
    entry: Dict[str, Any] = {
        "event": event,
        "at": str(at or _now_iso()),
        "by": _normalize_by(by, event=event),
    }
    entry_by = entry["by"]
    if (
        entry_by.get("kind") == "worker"
        and entry_by.get("worker")
        and "machine" not in entry_by
    ):
        tag = machine_tag()
        if tag:
            entry_by["machine"] = tag
    if text:
        entry["text"] = text
    for key, value in fields.items():
        if value is not None and value != "":
            entry[key] = value
    hist.append(entry)
    it["history"] = hist
    from . import usage
    usage.capture(it, usage.on_event, entry)
    if event in ("plan", "plan_review", "verify", "assessment", "stage_death") and it.get("token_usage"):
        _log("USAGE", f"{it.get('ref', '?')} {event} — {usage.summary(it)}", queue=it.get("project", ""))


def _timeline_event(raw: Dict[str, Any], default_at: str = "") -> Optional[Dict[str, Any]]:
    event = str(raw.get("event") or "").strip()
    if not event:
        return None
    at = str(raw.get("at") or default_at or "")
    out: Dict[str, Any] = {
        "event": event,
        "at": at,
        "by": _normalize_by(
            raw.get("by"),
            worker=raw.get("worker") or "",
            session_id=raw.get("session_id") or "",
            machine=raw.get("machine") or "",
            event=event,
        ),
    }
    for key, value in raw.items():
        if key in ("event", "at", "by", "worker", "session_id", "machine"):
            continue
        if value is not None and value != "":
            out[key] = value
    return out


_EVENT_PRECEDENCE = {
    "filed": 0, "claim": 1, "block": 2, "progress": 2,
    "answer": 3, "gate_ack": 3, "gate_nack": 3, "comment": 4, "close": 5, "reopen": 6,
}


def _add_timeline_event(events: List[Dict[str, Any]], raw: Dict[str, Any], *, synthesized: bool = False) -> None:
    ev = _timeline_event(raw)
    if ev is None:
        return
    if synthesized and any(e.get("event") == ev.get("event") and e.get("at") == ev.get("at") for e in events):
        return
    ev["_synthesized"] = synthesized
    ev["_idx"] = len(events)
    events.append(ev)


RETIRED_UNKNOWN = "?retired-unknown"


def history_digest(it: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """The archive digest of a degraded GitHub item when it may be read: only
    with a valid ``dstate``, and never on a resolved or local item (WT-47)."""
    if it.get("history_resolved") is not False:
        return None
    state = it.get("history_archive_state") or {}
    return state.get("digest") if state.get("dstate") == "ok" else None


def history_total(it: Dict[str, Any]) -> int:
    """Logical history length, archived entries included."""
    return int(it.get("history_base") or 0) + len(it.get("history") or [])


def history_issue_total(it: Dict[str, Any]) -> int:
    """history_total without the sidecar overlay entries."""
    return history_total(it) - int(it.get("history_overlay") or 0)


def history_count(it: Dict[str, Any], kind: str, pred: Any = None) -> "tuple[int, bool]":
    """(count of ``kind`` entries, exact). Degraded, a digest count is added
    for its fixed kinds; anything else is a lower bound, ``exact=False``."""
    seen = sum(1 for h in it.get("history") or [] if isinstance(h, dict)
               and h.get("event") == kind and (pred is None or pred(h)))
    if it.get("history_resolved") is not False:
        return seen, True
    digest = history_digest(it)
    from . import github_history_archive as gha
    if digest is None or pred is not None or kind not in gha.K_DIGEST:
        return seen, False
    return seen + int((digest.get("counts", {}).get(kind) or [0])[0]), True


def history_last_at(it: Dict[str, Any], kind: str) -> "tuple[Optional[str], bool]":
    """(latest time of event ``kind`` or clock class, exact). A visible match
    is exact, because the tail is newer than the archive."""
    from . import github_history_archive as gha
    is_class = kind in gha.CLOCK_CLASSES
    hits = [str(h.get("at") or "") for h in it.get("history") or [] if isinstance(h, dict)
            and (kind in gha._class_of(h) if is_class else h.get("event") == kind)]
    if hits:
        return max(hits), True
    if it.get("history_resolved") is not False:
        return None, True
    digest = history_digest(it)
    if digest is None:
        return None, False
    if is_class:
        if "clocks" not in digest:
            return None, False       # another classifier version wrote them
        return digest["clocks"].get(kind) or None, True
    if kind not in gha.K_DIGEST:
        return None, False
    return (digest.get("counts", {}).get(kind) or [0, None])[1] or None, True


def timeline(item: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Return the canonical chronological activity stream for any ticket shape.

    New tickets store this directly in ``history``. Old tickets may still have
    append-only ``answers``/``progress_notes`` or only snapshot fields; those
    are normalized here at read time without mutating the item.
    """
    events: List[Dict[str, Any]] = []

    if item.get("history_resolved") is False:
        state = item.get("history_archive_state") or {}
        _add_timeline_event(events, {
            "event": "comment", "at": item.get("created_at") or "",
            "text": f"[{item.get('history_base') or 0} earlier entries archived; "
                    f"unresolved: {state.get('err') or 'unknown'}]"})

    if item.get("github_repo") and item.get("ref"):
        from . import related
        for note in related.github_rechecks(item["ref"]):
            _add_timeline_event(events, note)

    hist = item.get("history")
    if isinstance(hist, list):
        for raw in hist:
            if isinstance(raw, dict):
                _add_timeline_event(events, raw)

    notes = item.get("progress_notes")
    if isinstance(notes, list):
        for note in notes:
            if not isinstance(note, dict):
                continue
            by = str(note.get("by") or "")
            text = _clip(note.get("text", ""), 24000)
            if by == "human-comment":
                _add_timeline_event(events, {
                    "event": "comment",
                    "at": note.get("at") or "",
                    "by": _by("human"),
                    "text": text,
                })
            elif by == "human-reopen":
                _add_timeline_event(events, {
                    "event": "reopen",
                    "at": note.get("at") or "",
                    "by": _by("human"),
                    "reason": text,
                })
            else:
                _add_timeline_event(events, {
                    "event": "progress",
                    "at": note.get("at") or "",
                    "by": _normalize_by(note.get("by"), event="progress"),
                    "text": text,
                })

    answers = item.get("answers")
    if isinstance(answers, list):
        for ans in answers:
            if not isinstance(ans, dict):
                continue
            by_raw = ans.get("by") or ""
            _add_timeline_event(events, {
                "event": "answer",
                "at": ans.get("at") or "",
                "by": _by("human", str(by_raw or "")),
                "text": _clip(ans.get("text", ""), 24000),
            })

    created_at = str(item.get("created_at") or "")
    if created_at and not any(e.get("event") == "filed" for e in events):
        _add_timeline_event(events, {
            "event": "filed",
            "at": created_at,
            "by": _by("system"),
            "source": item.get("source") or "",
            "project": item.get("project") or "",
        }, synthesized=True)

    if item.get("claimed_at") and not any(e.get("event") == "claim" for e in events):
        _add_timeline_event(events, {
            "event": "claim",
            "at": item.get("claimed_at"),
            "by": _by("worker", str(item.get("claimed_by") or ""), str(item.get("claimed_session_id") or "")),
        }, synthesized=True)

    if item.get("block_question") and item.get("blocked_at") and not any(e.get("event") == "block" for e in events):
        _add_timeline_event(events, {
            "event": "block",
            "at": item.get("blocked_at"),
            "by": _by("worker", str(item.get("claimed_by") or ""), str(item.get("claimed_session_id") or "")),
            "question": _clip(item.get("block_question"), 4000),
        }, synthesized=True)

    if item.get("closed_at") and not any(e.get("event") == "close" for e in events):
        norm = _normalize_resolution(item.get("resolution"))
        _add_timeline_event(events, {
            "event": "close",
            "at": item.get("closed_at"),
            "by": _by("worker", str(item.get("closed_by") or item.get("claimed_by") or ""), str(item.get("claimed_session_id") or "")),
            "resolution": norm,
        }, synthesized=True)

    def _sort_key(e: Dict[str, Any]) -> tuple:
        ts = str(e.get("at") or "")
        if e.get("_synthesized"):
            # Synthesized events (from snapshot fields) sort BEFORE real history
            # events at the same timestamp, ordered by causal precedence.
            return (ts, 0, _EVENT_PRECEDENCE.get(str(e.get("event") or ""), 99), 0)
        # Real history events sort after synthesized ones at the same timestamp,
        # preserving their original insertion order (causal ground truth).
        return (ts, 1, 0, e.get("_idx", 0))

    result = sorted(events, key=_sort_key)
    # Timeline consumers use the filed event's submitter as a display label.
    # For GitHub issues, use the projected attribution even on older events.
    filer = ticket_filer(item)
    if filer:
        for e in result:
            if e.get("event") == "filed" and (item.get("filed_by") or not e.get("submitter")):
                e["submitter"] = filer
    for e in result:
        e.pop("_synthesized", None)
        e.pop("_idx", None)
    return result


def ticket_filer(item: Dict[str, Any]) -> str:
    return str(item.get("filed_by") or item.get("submitter") or item.get("github_author") or "")


# Verb shown in a push-back notification for each state transition. Kept
# separate from the internal event names (see ``_append_history``'s "claim"/
# "close"/"block") since this text is user-facing, sent verbatim to whoever
# filed the ticket or subscribed to the queue.
_NOTIFY_VERBS = {
    "claimed": "claimed",
    "closed": "closed",
    "needs_input": "needs input",
    "awaits_decision": "awaits product decision",
    "in_review": "awaits review",
}


def _actor_identities(*values: Any) -> set:
    """The set of addressable strings that all mean "the actor who did this".

    A transition's actor is known by up to two names -- a worker id
    (``claimed_by``, ``wt close --worker``) and a harness session UUID
    (``claimed_session_id``) -- and either one may be the string a submitter
    or subscriber was registered under. Collecting both lets
    ``_notify_ticket_event`` recognise its own actor whichever name the
    target list happens to use.
    """
    out: set = set()
    for value in values:
        raw = str(value or "").strip()
        if not raw:
            continue
        out.add(raw)
        coerced = _coerce_session_uuid(raw)
        if coerced:
            out.add(coerced)
    return out


def _submitter_wants(item: Dict[str, Any], event: str, _config: Any) -> bool:
    """Filer identity is attribution; only --subscribe opts into notices.

    Queue subscriptions and successor forwarding are independent of this flag.
    Old tickets without it are silent too (WT-78).
    """
    if not item.get("submitter_subscribed"):
        return False
    try:
        return event in _config.notify_events(str(item.get("project") or ""))
    except Exception:
        return False


def _local_submitter_node(submitter: Any) -> str:
    """The CCC node id to record beside an auto/explicit ``submitter``.

    A session id names a session on ONE host. On a backend several hosts
    share (GitHub), the ticket is later blocked/closed by workers elsewhere,
    and their notice to a bare id searched only their own host and
    dead-lettered after 20 attempts (WATCHTOWER-42). Recording the filing
    node lets them address it as ``<node>:<sid>`` through CCC federation.
    "" when there is no submitter, it is already node-qualified, or the
    identity cannot be read -- notification is best-effort, filing is not."""
    sub = str(submitter or "").strip()
    if not sub:
        return ""
    try:
        from . import messages
        if messages.split_node_ref(sub)[0]:
            return ""
        ids = messages.local_node_ids()
    except Exception:  # noqa: BLE001
        return ""
    return ids[0] if ids else ""


def submitter_address(item: Optional[Dict[str, Any]]) -> str:
    """Where to deliver to ``item``'s submitter from THIS host: the bare id
    when it was filed here (or on an unknown node), else ``<node>:<sid>``."""
    item = item or {}
    sub = str(item.get("submitter") or "").strip()
    try:
        from . import messages
        return messages.node_qualified(item.get("submitter_node"), sub)
    except Exception:  # noqa: BLE001
        return sub


def ticket_subscribers(item: Dict[str, Any]) -> List[str]:
    """Explicit ticket targets, including the opt-in filer (not queue watchers)."""
    targets = [submitter_address(item)] if item.get("submitter_subscribed") else []
    from . import messages
    targets.extend(messages.node_qualified(record.get("node"), target)
                   for target, record in (item.get("ticket_subscribers") or {}).items()
                   if record.get("enabled"))
    return list(dict.fromkeys(t for t in targets if t))


def _apply_ticket_subscription(item: Dict[str, Any], target: str, enabled: bool) -> None:
    """Called under the backend's edit lock; preserve attribution and other targets.

    Each target retains its owning node for cross-host delivery. Disabled
    records remain explicit opt-outs, without touching queue subscriptions.
    """
    from . import messages
    target = str(target or "").strip()
    if not target:
        raise ValueError("subscription target is required (pass a target outside a session)")
    address = messages.node_qualified(_local_submitter_node(target), target)
    # Reuse the legacy filer flag when addressing the original filing identity.
    if address == submitter_address(item):
        item["submitter_subscribed"] = enabled
    else:
        subs = dict(item.get("ticket_subscribers") or {})
        matching = [key for key, record in subs.items()
                    if messages.node_qualified(record.get("node"), key) == address]
        if matching:
            for key in matching:
                subs[key] = dict(subs[key], enabled=enabled)
        else:
            subs[target] = {"enabled": enabled, "node": _local_submitter_node(target)}
        item["ticket_subscribers"] = subs
    _append_history(item, "subscribe" if enabled else "unsubscribe",
                    by=_by("system"), target=address)


def _notify_ticket_event(
    item: Optional[Dict[str, Any]], event: str, detail: str = "",
    actor: Any = None,
) -> None:
    """Best-effort push-back to whoever should hear about a ticket's state
    change.

    Targets = {ticket's own ``submitter`` (captured at file time, see
    ``enqueue``'s ``submitter`` param) and explicit ticket subscriptions,
    for queue-configured status events} UNION {this queue's ``subscribers``
    (``config.subscribers`` -- see ``wt subscribe``/``wt unsubscribe``)},
    MINUS ``actor`` -- the identity that performed this transition.
    Deduplicated so a target that is both gets exactly one send. Delivery
    reuses the exact path ``--report-to`` already uses: ``messages.send``
    (resolve + deliver, parking in the outbox on transient failure) -- this
    is intentionally the *only* place that talks to ``messages``/``config``
    for this purpose -- but with ``notify=True`` (WATCHTOWER-22): a status
    notice is informational and must never be worth a whole model turn, so
    it goes over live transports only (uds -> fifo -> delegate) and never
    over ``_deliver_resume``, which used to spawn a headless
    ``claude -p --resume`` per notice. Unreachable simply means the notice
    waits in the outbox for the target to come back.

    ``actor`` is one or more identity strings (worker id and/or session
    UUID; see ``_actor_identities``). A session that files a ticket is its
    own submitter, and a session that subscribes to a queue it also works
    is its own subscriber -- so without this a worker got "[watchtower]
    Q-1 claimed" for its own claim and "Q-1 closed" for its own close, i.e.
    steered mid-turn by an echo of the command it just ran (same class as
    WATCHTOWER-21's comment echo). Telling somebody what they just did is
    never news. Notification of *other* people's transitions is unchanged.
    Matching is by exact string, so an actor reached only under an unrelated
    ``@agent`` alias is not recognised and still gets the echo.

    Called from ``claim_next``/``claim_by_ref``/``close``/``block`` -- the
    four choke points every state transition already funnels through for
    both the file and the GitHub backend, so no other caller (``cli.py``,
    ``dashboard.py``, the reconciler) needs to know this exists.

    ``event`` is one of ``"claimed"`` / ``"closed"`` / ``"needs_input"``.
    Never raises: a missing/unresolvable target, an import hiccup, or a
    delivery failure must never fail the underlying claim/close/block --
    notification is strictly best-effort, exactly like the rest of this
    module's optional side effects (see ``_log``).
    """
    if not item or not event:
        return
    if event == "closed" and item.get("status") == "closed":
        try:
            from . import related
            related.flag_waiting_siblings(item)
        except Exception as exc:
            _log("RELATED_RECHECK_FAILED", f"{item.get('ref')}: {exc}")
    if event in ("needs_input", "awaits_decision") and (current_wait(item) or {}).get("on") == "dependency":
        return  # Legacy dependency blocks never ask anyone a question.
    try:
        from . import messages
        from . import config as _config
    except Exception:
        return
    targets: List[str] = []
    seen: set = set()
    actors = _actor_identities(*(actor if isinstance(actor, (list, tuple, set)) else (actor,)))

    def _add(raw: Any) -> None:
        t = str(raw or "").strip()
        if t and t not in seen and t not in actors:
            seen.add(t)
            targets.append(t)

    project = str(item.get("project") or "")
    if event == "closed" and _config.is_tracker(project):
        return
    if event in _config.notify_events(project):
        for target in ticket_subscribers(item):
            # Match both the stored address and a local actor's bare identity.
            _, native = messages.split_node_ref(target)
            if native not in actors:
                _add(target)
    try:
        for target in _config.subscribers(project):
            _add(target)
    except Exception:
        pass
    if not targets:
        return
    ref = display_ref(item)
    verb = _NOTIFY_VERBS.get(event, event)
    text = f"[watchtower] {ref} {verb}"
    if detail:
        # Decisions and results must retain their options, recommendation,
        # and verification evidence (including line breaks). The short
        # claim preview is the only detail that can be safely abbreviated.
        notice_detail = str(detail)
        if event == "claimed":
            notice_detail = _clip(detail, 200)
            if len(" ".join(str(detail).split())) > 200:
                notice_detail += f" (full text: wt find {ref})"
        text += f" — {notice_detail}"
    for target in targets:
        # MEMORY-5: a submitter/subscriber that has since been manually
        # rebound or continued to a new session (`ccc rebind-report-to`,
        # `ccc spawn --continue-from`) still has its old sid written down
        # here -- ask CCC (the one source of truth for the forward map)
        # whether it should really go to a successor instead.
        try:
            remote_node, native = messages.split_node_ref(target)
        except Exception:
            remote_node, native = "", target
        try:
            # Forwards are the owning CCC's lineage map; this host's CCC only
            # knows its own sessions, and the owner applies its map on arrival.
            deliver_target = target if remote_node else (messages.ccc_forward_target(target) or target)
        except Exception:
            deliver_target = target
        try:
            from . import sender_envelope as envelope
            attr = envelope.service("wt:notify", native if remote_node else deliver_target) if envelope.enabled("wt") else None
            if attr and remote_node:
                attr["intended_recipient"] = {"id": native, "node": remote_node}
            messages.send(deliver_target, text, notify=True, start_new_if_needed=True,
                          **({"attr": attr} if attr else {}))
        except Exception:
            pass  # best-effort -- a delivery hiccup never fails the transition


def _placement_fields(placement: str, *texts: Any) -> Dict[str, Any]:
    """Item fields for a new ticket's placement. An explicit value always wins
    (``any`` included: that is the override of the heuristic). With none, a
    darwin filer gets the keyword suggestion (``placement_source: auto``). A
    non-darwin filer gets none: it cannot tell what the Mac has, and a
    standalone Linux box must not strand its own tickets behind ``mac``."""
    explicit = _norm_placement(placement)
    if explicit:
        return {"placement": explicit}
    if sys.platform == "darwin" and machine_placement() == "mac":
        guess = suggest_placement(*texts)
        if guess:
            return {"placement": guess, "placement_source": "auto"}
    return {}


def norm_depth(depth: Any) -> str:
    """``deep`` or ``quick``; raises ValueError on anything else non-empty."""
    raw = str(depth or "").strip().lower()
    if not raw:
        return "quick"
    if raw not in VALID_DEPTHS:
        raise ValueError(f"depth must be one of {', '.join(VALID_DEPTHS)}")
    return raw


def _depth_fields(depth: Any, budget_min: Any = 0) -> Dict[str, Any]:
    """Stored depth fields: nothing for quick (the default), else
    ``depth``/``budget_min`` (positive minutes, default 90)."""
    if norm_depth(depth) != "deep":
        return {}
    try:
        minutes = int(budget_min or 0)
    except (TypeError, ValueError):
        raise ValueError("budget must be a whole number of minutes")
    if minutes < 0:
        raise ValueError("budget must be a positive number of minutes")
    return {"depth": "deep", "budget_min": minutes or DEEP_DEFAULT_BUDGET_MIN}


def _depth_edit(item: Dict[str, Any], depth: Any, budget_min: Any) -> Dict[str, Any]:
    """The depth fields ``item`` should store after ``wt edit --depth/--budget-min``
    (None = flag not given, keep the current value)."""
    want = norm_depth(depth if depth is not None else item.get("depth"))
    if want != "deep" and budget_min is not None and depth is None:
        raise ValueError(f"{item.get('ref')} is not a deep ticket; "
                         "set --depth deep to give it a budget")
    return _depth_fields(want, budget_min if budget_min is not None
                         else item.get("budget_min"))


def is_deep(item: Dict[str, Any]) -> bool:
    return str((item or {}).get("depth") or "").lower() == "deep"


def _new_item_unlocked(data: Dict[str, Any], *, note: str, text: str, source: str,
                       proj: str, annotation_id: str, url: str, title: str,
                       selector: str, screenshot_path: str, repo_path: str,
                       lane: str, item_type: str, readiness: str, priority: str,
                       value: str, confidence: str, model_floor: str,
                       planner_model: str, verifier_model: str, submitter: str,
                       submitter_explicit: bool, pre_ack: bool,
                       blocked_by: Optional[List[str]], gates: Optional[List[str]],
                       accept_line: str, assessment_origin: str = "",
                       placement: str = "", depth: str = "",
                       budget_min: int = 0, submitter_subscribed: bool = False,
                       dependency_items: Optional[List[Dict[str, Any]]] = None,
                       blocked_by_until_closed: Optional[List[str]] = None) -> Dict[str, Any]:
    """Append a new ``open`` item to an already-loaded local store (the caller
    holds the store lock and saves). Shared by :func:`enqueue` and the
    post-fix-assessment filer so both create identical tickets."""
    dependencies = _validate_dependency_fields(
        data["items"] + (dependency_items or []), "", blocked_by or [], blocked_by_until_closed
    )
    data["counter"] = int(data.get("counter", 0)) + 1
    number = data["counter"]
    now = _now_iso()
    item = {
        "number": number,
        "project": proj,
        "id": str(annotation_id or ""),
        "status": "open",
        "lane": lane,
        "source": str(source or "wt"),
        "note": note,
        "text": _clip(text or note, TICKET_TEXT_MAX),
        "url": _clip(url, 1000),
        "title": _clip(title, 200),
        "slug": ticket_slug(title or note),
        "selector": _clip(selector, 1000),
        "screenshot_path": str(screenshot_path or ""),
        "repo_path": str(repo_path or ""),
        "type": effective_type(item_type),
        "readiness": _norm_choice(readiness, VALID_READINESS),
        "priority": _norm_choice(priority, VALID_PRIORITIES),
        "value": _norm_choice(value, VALID_VALUES),
        "confidence": _norm_choice(confidence, VALID_CONFIDENCES),
        "model_floor": _norm_model_floor(model_floor),
        "needs_input": False,
        "block_question": "",
        # The two ticket-level eligibility inputs (2026-07-26 design). The
        # GitHub backend stores these as labels; here they are plain
        # booleans, so both backends hand downstream code the same shape.
        "no_auto_drain": False,
        "run_requested": False,
        "pre_ack": bool(pre_ack),
        "blocked_by": dependencies["blocked_by"],
        **({"blocked_by_until_closed": dependencies["blocked_by_until_closed"]}
           if dependencies["blocked_by_until_closed"] else {}),
        **({"planner_model": str(planner_model).strip()} if str(planner_model or "").strip() else {}),
        **({"verifier_model": str(verifier_model).strip()} if str(verifier_model or "").strip() else {}),
        **({"gates": validate_gates(gates)} if gates else {}),
        **({"accept": str(accept_line).strip()} if str(accept_line or "").strip() else {}),
        **_depth_fields(depth, budget_min),
        **_placement_fields(placement, note, text, title),
        "submitter": str(submitter or ""),
        "submitter_explicit": bool(submitter_explicit),
        "submitter_subscribed": bool(submitter_subscribed),
        **({"submitter_node": node} if (node := _local_submitter_node(submitter)) else {}),
        "claimed_by": None,
        "claimed_at": None,
        "closed_at": None,
        "claimed_session_id": None,
        "created_at": now,
        "updated_at": now,
    }
    if assessment_origin:
        item["assessment_origin"] = str(assessment_origin)
    _append_history(item, "filed", by=_by("system"), at=now, source=item["source"], project=proj,
                    submitter=str(submitter or ""))
    data["items"].append(item)
    _normalize_items(data["items"])  # assign this item's seq/ref
    return next(it for it in data["items"] if it.get("number") == number)


_OPS_INFRA_RE = _re.compile(
    r"\b(?:launchd|systemd|disk|inode|oauth|refresh_token|invalid_grant|"
    r"notarytool|keychain|certificate|ssh|tailscale|runner|daemon|"
    r"credentials?|secrets?|tokens?|passwords?|api[_ -]?key|vault|bws|"
    r"gh auth|claude auth|permissions?|chmod|quota|oom|ssl|tls|dns|"
    r"nginx|socket|pid)\b",
    _re.IGNORECASE,
)
_OPS_NON_INFRA_RULES = (
    (
        _re.compile(
            r"apps/bookyourmat|vercel\.json|/api/cron/|billing truth|"
            r"prisma/migrations|milestone_celebrations|\bpilates_[a-z_]+\b|"
            r"studio-facing",
            _re.IGNORECASE,
        ),
        "Queue scope hint: OPS is for machine/infra mechanics only; BYM app, "
        "cron, billing, or migration work belongs in BYMOPS (or BECKY / SMALL-BUGS).",
    ),
    (
        _re.compile(
            r"\bclaude-command-center\b|\bapps/watchtower\b|"
            r"\bwatchtower/(?:queue|cli|related|workers)\.py\b|\bstatic/app\.js\b",
            _re.IGNORECASE,
        ),
        "Queue scope hint: OPS is for machine/infra mechanics only; CCC or "
        "WatchTower repo changes belong in CCC or WT.",
    ),
    (
        _re.compile(
            r"\beve/(?:scripts|gateway)/|\bwhatsapp_client_comms_guard\b|"
            r"\bclient_comms_gate\b",
            _re.IGNORECASE,
        ),
        "Queue scope hint: OPS is for machine/infra mechanics only; EVE or "
        "WhatsApp bridge changes belong in INTAKE.",
    ),
)


def ops_scope_warning(project: str, *, title: str = "", note: str = "", text: str = "") -> str:
    """Non-blocking hint when a clearly app/repo ticket is filed into OPS."""
    if _norm_project(project) != "OPS":
        return ""
    headline = "\n".join(part for part in (title, note) if part)
    blob = "\n".join(part for part in (title, note, text) if part)
    if not blob or (headline and _OPS_INFRA_RE.search(headline)):
        return ""
    for pattern, message in _OPS_NON_INFRA_RULES:
        if pattern.search(blob):
            return message
    return ""


def _append_filing_hints(item, hints):
    """Store one event per warning category, only on initial creation."""
    for kind, refs in (hints or {}).items():
        _append_history(item, "filing_hint", by=_by("system"), at=item.get("created_at"),
                        kind=kind, refs=refs)


def enqueue(
    *,
    note: str,
    text: str = "",
    source: str = "wt",
    project: str = "",
    annotation_id: str = "",
    client_id: str = "",
    dedupe_key: str = "",
    dedupe_while_active: str = "",
    url: str = "",
    title: str = "",
    selector: str = "",
    screenshot_path: str = "",
    repo_path: str = "",
    lane: str = "normal",
    item_type: str = "",
    readiness: str = "",
    priority: str = "",
    value: str = "",
    confidence: str = "",
    model_floor: str = "",
    planner_model: str = "",
    verifier_model: str = "",
    submitter: str = "",
    submitter_explicit: bool = False,
    submitter_subscribed: bool = False,
    pre_ack: bool = False,
    blocked_by: Optional[List[str]] = None,
    blocked_by_until_closed: Optional[List[str]] = None,
    gates: Optional[List[str]] = None,
    accept_line: str = "",
    assessment_origin: str = "",
    group_parent: bool = False,
    group: str = "",
    children: Optional[List[str]] = None,
    placement: str = "",
    depth: str = "",
    budget_min: int = 0,
    filing_hints: Optional[Dict[str, List[str]]] = None,
) -> Dict[str, Any]:
    """Append a new ``open`` item and return it (with its assigned ref).

    ``dedupe_while_active`` is a predecessor ref in the same local queue.
    Reuse it while it is active, unless the new dedupe key already exists.

    ``depth``: ``quick`` (default) or ``deep`` -- a deep ticket's claim carries
    the deep-work brief (watchtower/deep.py); ``budget_min`` is its active-work
    checkpoint interval in minutes (default 90).

    ``placement``: ``mac`` | ``cloud`` | ``any`` -- which kind of machine may
    claim it (see ``VALID_PLACEMENTS``). Blank lets a Mac filer's keyword
    heuristic decide; existing tickets without the field stay claimable
    anywhere.

    Plan groups (WT-33, local store only): ``group_parent`` files a group
    parent (gates always include ``plan``; ``verify`` unless ``gates`` omits
    it); ``children`` attaches those tickets and seals the group in the same
    write. ``group`` files a new member of that unsealed parent.

    ``blocked_by``: refs of tickets that must finish source work before this one
    is claimable. ``blocked_by_until_closed`` adds refs that must close successfully.
    Unknown refs raise ValueError.

    ``submitter``: an addressable target (worker id / ``@agent`` name /
    session UUID -- the same shape ``messages.resolve_target`` already
    resolves for ``--report-to``) identifying whoever filed this ticket, so
    ``_notify_ticket_event`` can push claim/close/needs-input status back to
    them. Optional and best-effort: a caller with no addressable identity at
    filing time (a legacy caller, an anonymous annotate-widget POST) leaves it
    "" and the ticket simply gets no submitter notifications -- this never
    blocks filing.

    ``submitter_explicit`` records attribution from ``--submitter``. Neither
    it nor ``pre_ack`` enables notices. ``submitter_subscribed`` (``wt add
    --subscribe``) opts into the queue-configured status events."""
    from . import config as _config

    text = _filing_body(note, text)
    note = _clip(note, 4000)
    if not note and not text:
        raise ValueError("note or text is required")
    lane = lane if lane in VALID_LANES else "normal"
    _depth_fields(depth, budget_min)  # validate before any write
    proj = _project_for(source, repo_path, project)
    # Registration for the reconciler (WT-131, see mark_runnable's docstring)
    # happens lazily at run/drain time, not here -- OPS-563: registering on
    # every enqueue persisted a config row for every ephemeral queue name a
    # caller ever derived, even ones that were never run (observed: a
    # session-tracking queue re-derived per invocation left 4 dead config
    # entries behind). A queue that is never run or drain-enabled leaves no
    # trace in queue-config.json.
    backend = _github_backend_for_project(proj)
    if dedupe_key and backend is not None:
        raise ValueError("dedupe keys currently require a local queue")
    if dedupe_while_active and not dedupe_key:
        raise ValueError("an active dedupe predecessor requires a dedupe key")
    grouped = bool(group_parent or group or children)
    if grouped:
        if backend is not None:
            raise ValueError("plan groups are not supported on GitHub-backed queues")
        if group_parent and group:
            raise ValueError("a ticket is either a group parent (--group-parent) or a member "
                             "(--group), not both")
        if children and not group_parent:
            raise ValueError("--children needs --group-parent")
        if group_parent and (blocked_by or blocked_by_until_closed):
            raise ValueError("a group parent's dependencies are its members; use --children "
                             "or `wt group attach`")
        if group_parent:
            gates = _parent_gates(gates)
    if backend is not None:
        if str(accept_line or "").strip() or str(planner_model or "").strip() \
                or str(verifier_model or "").strip():
            # OPS-201: the issue metadata cannot carry them; refuse, don't drop.
            raise ValueError("--accept, --planner-model and --verifier-model need a local "
                             "queue (GitHub-backed gates live in this host's pipeline sidecar)")
        gates = validate_gates(gates) if gates else None
        saved = backend.enqueue(
            client_id=client_id,
            note=note,
            text=text,
            source=source,
            annotation_id=annotation_id,
            url=url,
            title=title,
            selector=selector,
            screenshot_path=screenshot_path,
            repo_path=repo_path,
            lane=lane,
            item_type=item_type,
            readiness=readiness,
            priority=priority,
            value=value,
            confidence=confidence,
            submitter=submitter,
            submitter_explicit=submitter_explicit, submitter_subscribed=submitter_subscribed,
            blocked_by=blocked_by,
            blocked_by_until_closed=blocked_by_until_closed,
            depth_fields=_depth_fields(depth, budget_min),
            filing_hints=filing_hints,
        )
        if gates:
            # OPS-204: the gates go to this host's sidecar once the issue exists.
            from . import github_pipeline
            try:
                saved = github_pipeline.set_gates(saved.get("ref"), list(gates)) or saved
            except (ValueError, github_pipeline.SidecarCorrupt) as exc:
                raise ValueError(f"{saved.get('ref')} was filed but NOT gated: {exc}; "
                                 f"retry with `wt edit {saved.get('ref')} --gate ...`") from exc
        _log("ENQUEUE", f"{saved.get('ref', '?')} — {saved.get('title') or saved.get('note', '')[:60]}", queue=saved.get('project', ''))
        _config.restore_queue_for_ticket(saved)
        return saved
    dependencies = _dependency_snapshot(
        refs=[*(blocked_by or []), *(blocked_by_until_closed or [])], transitive=True
    )
    with _FileLock(_lock_path()):
        # Plan-group filings rewrite members; any other only appends a ticket.
        data = _load_unlocked() if grouped else _load_shared_unlocked(complete=True)
        if dedupe_key:
            existing = next((i for i in data["items"] if i.get("project") == proj
                             and i.get("dedupe_key") == dedupe_key), None)
            if existing is None and dedupe_while_active:
                existing = next((i for i in data["items"] if i.get("project") == proj
                                 and i.get("ref") == dedupe_while_active
                                 and i.get("status") != "closed"), None)
            if existing is not None:
                _config.restore_queue_for_ticket(existing)
                return copy.deepcopy(existing)
        saved = _new_item_unlocked(
            data, note=note, text=text, source=source, proj=proj, annotation_id=annotation_id,
            url=url, title=title, selector=selector, screenshot_path=screenshot_path,
            repo_path=repo_path, lane=lane, item_type=item_type, readiness=readiness,
            priority=priority, value=value, confidence=confidence, model_floor=model_floor,
            planner_model=planner_model, verifier_model=verifier_model, submitter=submitter,
            submitter_explicit=submitter_explicit, submitter_subscribed=submitter_subscribed, pre_ack=pre_ack, blocked_by=blocked_by,
            gates=gates, accept_line=accept_line, assessment_origin=assessment_origin,
            placement=placement, depth=depth, budget_min=budget_min,
            dependency_items=dependencies, blocked_by_until_closed=blocked_by_until_closed)
        saved["client_id"] = client_id
        peers = topics.matches(saved, data["items"])
        _append_filing_hints(saved, topics.hints(filing_hints, peers))
        if dedupe_key:
            saved["dedupe_key"] = dedupe_key
        if grouped:
            # Raising here leaves the store untouched (nothing saved yet).
            _group_enqueue_unlocked(data, saved, group_parent, group, list(children or []))
        _save_unlocked(data)
    topics.steer(saved, peers)
    _config.restore_queue_for_ticket(saved)
    _log("ENQUEUE", f"{saved.get('ref', '?')} — {saved.get('title') or saved.get('note', '')[:60]}", queue=saved.get('project', ''))
    if group_parent and children:
        _group_wake([str(saved.get("ref"))], "seal")
    return saved


def _group_enqueue_unlocked(data: Dict[str, Any], saved: Dict[str, Any], group_parent: bool,
                            group: str, children: List[str]) -> None:
    now = _now_iso()
    items = data["items"]
    if group_parent:
        saved["group"] = {"role": "parent", "members": [], "fixes": [], "sealed": False,
                          "membership_version": 0, "integration": _new_integration()}
        _append_history(saved, "group_parent", by=_by("system"), at=now)
        for raw in children:
            _group_add_member_unlocked(data, saved, _find_unlocked(items, raw), now)
        if children:
            _group_seal_unlocked(saved, now)
        _validate_group_unlocked(items, saved)
        return
    parent = next((it for it in items if _matches(it, group)), None)
    if parent is None or group_role(parent) != "parent":
        raise ValueError(f"{group} is not a group parent")
    if str(parent.get("ref")) in (saved.get("blocked_by") or []):
        raise ValueError(f"a member cannot be blocked by its own group parent {parent.get('ref')}")
    _group_add_member_unlocked(data, parent, saved, now)
    _validate_group_unlocked(items, parent)


class WindowSpec:
    """Selectors for a bounded read (union semantics). Times are epoch floats;
    ``*_until`` bounds are exclusive, ``*_since`` inclusive."""

    def __init__(self, *, closed_since=None, closed_until=None, updated_since=None,
                 events=(), event_since=None, event_until=None, refs=()):
        self.closed_since, self.closed_until = closed_since, closed_until
        self.updated_since = updated_since
        self.events = tuple(events or ())
        self.event_since, self.event_until = event_since, event_until
        self.refs = tuple(canonical_ref(r) for r in (refs or ()))

    def matches(self, it: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Reference evaluation for comparing indexed reads with full scans."""
        hit = str(it.get("ref", "")).upper() in self.refs
        if (self.closed_since is not None or self.closed_until is not None) \
                and it.get("status") == "closed":
            t = _window_ts(it.get("closed_at"))
            if t is not None and (self.closed_since is None or t >= self.closed_since) \
                    and (self.closed_until is None or t < self.closed_until):
                hit = True
        if self.updated_since is not None:
            t = _window_ts(it.get("updated_at"))
            if t is not None and t >= self.updated_since:
                hit = True
        if self.events:
            matched = self.window_events(it)
            if matched:
                hit = True
                it = dict(it, window_events=matched)
        return it if hit else None

    def window_events(self, it: Dict[str, Any]) -> List[Dict[str, Any]]:
        out = []
        for e in it.get("history") or []:
            if e.get("event") not in self.events:
                continue
            t = _window_ts(e.get("at"))
            if t is not None and (self.event_since is None or t >= self.event_since) \
                    and (self.event_until is None or t < self.event_until):
                out.append(e)
        return out


def window_items(project: str, spec: "WindowSpec", *, offset: int = 0, limit: int = 0,
                 fresh: bool = False, status: str = "all", client_id: Optional[str] = None
                 ) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """Read a page from local time indexes; selector union, then filters and
    pagination. Since is inclusive, until exclusive. complete covers both
    pagination and source coverage; no per-ticket remote reads are made."""
    proj = _norm_project(project)
    offset, limit = max(0, offset), max(0, limit)
    backend = _github_backend_for_project(proj)
    if backend is not None:
        from . import reporting_cache
        return reporting_cache.window_items(backend, spec, offset=offset, limit=limit,
                                             status=status, client_id=client_id)
    db = _db_path()
    with _FileLock(_lock_path()):
        if not db.exists():
            # One-time legacy JSON migration. Subsequent reads touch only the index.
            _create_db(db, _load_unlocked(strict=True))
        page, total = _window_from_index(db, proj, spec, offset, limit,
                                         status=status, client_id=client_id)
    return page, _window_meta(total, offset, limit, len(page), "sqlite")


def _window_meta(total: int, offset: int, limit: int, returned: int, index: str):
    end = offset + returned
    return {"total": total, "offset": offset, "limit": limit or max(total - offset, 0),
            "returned": returned, "complete": end >= total,
            "next_offset": end if end < total else None, "index": index}


def _window_query(proj, spec, status, client_id):
    queries, args = [], []
    if spec.closed_since is not None or spec.closed_until is not None:
        sql = "SELECT number FROM items WHERE project=? AND closed_ts IS NOT NULL"
        args.append(proj)
        if spec.closed_since is not None:
            sql += " AND closed_ts>=?"
            args.append(spec.closed_since)
        if spec.closed_until is not None:
            sql += " AND closed_ts<?"
            args.append(spec.closed_until)
        queries.append(sql)
    if spec.updated_since is not None:
        queries.append("SELECT number FROM items WHERE project=? AND updated_ts>=?")
        args.extend((proj, spec.updated_since))
    if spec.events:
        ph = ",".join("?" for _ in spec.events)
        sql = f"SELECT number FROM item_events WHERE project=? AND event IN ({ph})"
        args.extend((proj, *spec.events))
        if spec.event_since is not None:
            sql += " AND at_ts>=?"
            args.append(spec.event_since)
        if spec.event_until is not None:
            sql += " AND at_ts<?"
            args.append(spec.event_until)
        queries.append(sql)
    if spec.refs:
        ph = ",".join("?" for _ in spec.refs)
        queries.append(f"SELECT number FROM items WHERE project=? AND ref IN ({ph})")
        args.extend((proj, *spec.refs))
    union = " UNION ".join(queries) or "SELECT number FROM items WHERE 0"
    sql = f"FROM items i JOIN ({union}) hits ON hits.number=i.number WHERE i.project=?"
    args.append(proj)
    if status == "active":
        sql += " AND i.status IN ('open','in_progress','in_review','awaiting_answer')"
    elif status == "blocked":
        sql += " AND i.window_blocked=1"
    elif status == "unresolved":
        sql += " AND i.window_unresolved=1"
    elif status != "all":
        sql += " AND i.status=?"
        args.append(status)
    if client_id is not None:
        sql += " AND i.window_client=?"
        args.append(client_id)
    return sql, args


def _window_from_index(db: Path, proj: str, spec: "WindowSpec", offset: int, limit: int,
                       *, status: str = "all", client_id: Optional[str] = None):
    conn = _connect(db)
    try:
        # Schema installation/backfill is one-time. Dirty keys are maintained
        # by triggers, including updates from older writers with unchanged clocks.
        if _meta_get(conn, "window_index_version") != "1":
            _ensure_schema(conn)
            conn.commit()
        conn.execute("BEGIN IMMEDIATE")
        _repair_time_index(conn)
        sql, args = _window_query(proj, spec, status, client_id)
        total = conn.execute("SELECT count(*) " + sql, args).fetchone()[0]
        rows = conn.execute("SELECT i.item_json " + sql +
                            " ORDER BY i.window_seq, i.ref LIMIT ? OFFSET ?",
                            [*args, limit or -1, offset]).fetchall()
        page = [json.loads(row[0]) for row in rows]
        for it in page:
            events = spec.window_events(it)
            if events:
                it["window_events"] = events
        conn.commit()
        return page, total
    finally:
        conn.close()


def items_by_refs(refs: List[str]) -> Dict[str, Dict[str, Any]]:
    """Resolve only named dependencies from local stores and GitHub mirrors."""
    wanted = {canonical_ref(r) for r in refs if r}
    out: Dict[str, Dict[str, Any]] = {}
    while wanted:
        found = _items_by_refs_once(wanted)
        out.update(found)
        wanted = {redirect for item in found.values() if (redirect := _replacement(item))}
        wanted.difference_update(out)
    return out


def _items_by_refs_once(wanted: set[str]) -> Dict[str, Dict[str, Any]]:
    qualified = {ref for ref in wanted if "/" in ref}
    from .dependencies import resolve
    out = {ref: item for ref, item in resolve([], qualified, fresh=False).items() if ref in qualified}
    by_project = {}
    for ref in wanted - qualified:
        by_project.setdefault(_project_from_ident(ref), []).append(ref)
    for proj, names in by_project.items():
        backend = _github_backend_for_project(proj)
        if backend is not None:
            page, _ = window_items(proj, WindowSpec(refs=names))
        else:
            db = _db_path()
            if not db.exists():
                continue
            conn = _connect(db)
            try:
                ph = ",".join("?" for _ in names)
                page = [json.loads(row[0]) for row in conn.execute(
                    f"SELECT item_json FROM items WHERE ref IN ({ph})", names)]
            finally:
                conn.close()
        out.update((str(it["ref"]).upper(), it) for it in page)
    return out


def dispatch_snapshot(project: str, ref: str = "") -> List[Dict[str, Any]]:
    """Read the dispatched ticket and busy claims, without loading the archive.

    Advisory notification input only: staffing and claiming must still perform
    their own fresh reads under their existing locks. Like items_by_refs, the
    indexed path returns independent persisted payloads without renumbering a
    subset of the store.
    """
    proj = _norm_project(project)
    ref = canonical_ref(ref) if ref else ""
    db = _db_path()
    if _github_backend_for_project(proj) is not None or not db.exists():
        return [it for it in list_items(project=proj)
                if it.get("status") == "in_progress" or (ref and _matches(it, ref))]
    conn = _connect(db)
    try:
        return [json.loads(row[0]) for row in conn.execute(
            "SELECT item_json FROM items WHERE project = ? "
            "AND (status = 'in_progress' OR ref = ?) ORDER BY number", (proj, ref))]
    finally:
        conn.close()


def list_items(
    status: Optional[str] = None,
    lane: Optional[str] = None,
    project: Optional[str] = None,
    *,
    fresh: bool = False,
    strict: bool = False,
    blocked_only: bool = False,
    raise_on_error: bool = False,
    snapshot_only: bool = False,
    readonly: bool = False,
    require_complete_open: bool = False,
    needs_owner: bool = False,
) -> List[Dict[str, Any]]:
    """List tickets; snapshot_only is a best-effort local hint, never write authority.

    ``readonly=True`` returns the shared parsed tickets (in a fresh list)
    instead of a private copy of the whole store. Only for callers that
    never modify a returned ticket; an unscoped copy costs ~0.25 s.
    ``require_complete_open=True`` rejects a potentially capped GitHub open
    list. Combine it with ``fresh=True, strict=True`` for release decisions.
    ``needs_owner=True`` selects only outstanding owner decisions.
    """
    if project:
        backend = _github_backend_for_project(project)
        if backend is not None:
            return backend.list_items(
                status=status, lane=lane, fresh=fresh, strict=strict,
                **({"blocked_only": True} if blocked_only else {}),
                **({"snapshot_only": True} if snapshot_only else {}),
                **({"require_complete_open": True} if require_complete_open else {}),
                **({"needs_owner": True} if needs_owner else {}),
            )
    # Scoped readers need private results, not a private copy of every queue's
    # archive. The normalized memo is immutable to this filtering operation.
    scoped = bool(project or status or lane or needs_owner)
    cold_rows = None
    if project or status or blocked_only:
        clauses: List[str] = []
        params: List[Any] = []
        if project:
            clauses.append("project = ?")
            params.append(_norm_project(project))
        if status:
            clauses.append("status = ?")
            params.append(status)
        if blocked_only:
            clauses.append(
                "(status = ? OR (instr(item_json, '\"needs_input\"') > 0"
                " AND instr(item_json, '\"needs_input\":false') = 0"
                " AND instr(item_json, '\"needs_input\":null') = 0))"
            )
            params.append(PARKED_STATUS)
        cold_rows = _cold_db_query(
            "SELECT item_json FROM items WHERE " + " AND ".join(clauses) + " ORDER BY number",
            tuple(params),
            strict=strict or raise_on_error,
        )
    if cold_rows is not None:
        items = [it for it in cold_rows if _is_blocked(it)] if blocked_only else cold_rows
    else:
        data = _load_unlocked(strict=strict or raise_on_error,
                              **({"readonly": True} if blocked_only or scoped or readonly else {}))
        items = data.get("items", [])
        view = None
        if project:
            if status:
                view, bucket = _memo_view(data, "project+status"), (_norm_project(project), status)
            else:
                view, bucket = _memo_view(data, "project"), _norm_project(project)
        elif status:
            view, bucket = _memo_view(data, "status"), status
        if view is not None:
            items = list(view.get(bucket, ()))
        elif blocked_only and (blocked := _memo_view(data, "blocked")) is not None:
            items = blocked
        if readonly and not (blocked_only or scoped):
            items = list(items)  # GitHub rows are appended below; never to the memo
        if blocked_only:
            import copy
            items = [copy.deepcopy(it) for it in items if _is_blocked(it)]
    github_projects = set(_github_projects()) if not project else set()
    if github_projects:
        items = [
            it for it in items
            if _norm_project(it.get("project") or "") not in github_projects
        ]
    if status:
        items = [it for it in items if it.get("status") == status]
    if lane:
        items = [it for it in items if it.get("lane") == lane]
    if project:
        proj = _norm_project(project)
        items = [it for it in items if it.get("project") == proj]
    if needs_owner:
        items = [it for it in items if ticket_needs_owner(it)]
    if cold_rows is None and scoped and not blocked_only and not readonly:
        import copy
        items = copy.deepcopy(items)
    if not project:
        for gh_project in github_projects:
            backend = _github_backend_for_project(gh_project)
            if backend is not None:
                try:
                    items.extend(
                        backend.list_items(
                            status=status, lane=lane, fresh=fresh, strict=strict,
                            **({"blocked_only": True} if blocked_only else {}),
                            **({"snapshot_only": True} if snapshot_only else {}),
                            **({"require_complete_open": True} if require_complete_open else {}),
                            **({"needs_owner": True} if needs_owner else {}),
                        )
                    )
                except Exception as e:
                    if strict or raise_on_error:
                        raise
                    if getattr(e, "cached", False):
                        continue
                    import sys
                    print(
                        f"Warning: failed to list items for GitHub-backed queue {gh_project}: {e}",
                        file=sys.stderr,
                    )
                    _log("ERROR", f"GitHub list failed: {e}", queue=gh_project)
    return items


def _set_run_requested(ident: Any, requested: bool, event: str) -> Optional[Dict[str, Any]]:
    """Flip a file-backed ticket's ``run_requested`` flag, recording the event."""
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident)
        for it in data["items"]:
            if _matches(it, ident):
                if bool(it.get("run_requested", False)) == requested:
                    return it
                now = _now_iso()
                it["run_requested"] = requested
                it["updated_at"] = now
                _append_history(it, event, by=_by("system"), at=now)
                _save_unlocked(data)
                return it
    return None


def detach_tracker_claims(project: str) -> List[str]:
    """Remove legacy task ownership while preserving records, waits and supervision."""
    from . import config
    if not config.is_tracker(project):
        raise ValueError("queue must be a tracker before detaching claims")
    changed = []
    with _FileLock(_lock_path()):
        data = _load_unlocked()
        for it in data["items"]:
            if it.get("project") != project or it.get("status") == "closed":
                continue
            if not any(it.get(k) for k in ("claimed_by", "claimed_session_id", "claim_proc", "parked", "run_requested")):
                continue
            it.update(claimed_by="", claimed_session_id="", claimed_at=None, claimed_machine="", run_requested=False)
            it.pop("claim_proc", None)
            it.pop("parked", None)
            if it.get("status") in ("in_progress", PARKED_STATUS):
                it["status"] = "open"
            it["updated_at"] = _now_iso()
            _append_history(it, "tracker_detach", by=_by("system"))
            changed.append(it["ref"])
        if changed:
            _save_unlocked(data)
    return changed


def mark_runnable(ident: Any) -> Optional[Dict[str, Any]]:
    """Request a run for this ticket — the ▶ / ``wt run`` path.

    Sets ``run_requested``, the eligibility input that beats auto_drain being
    off, the no-auto-drain opt-out, the grace period (2026-07-26 design), and
    the queue's claim_types restriction (WT-193).
    The GitHub backend stores it as a label; here it is a boolean on the item,
    so both backends leave the same observable state behind. A closed
    file-backed ticket is reopened first — asking to run a closed ticket can
    only mean "work it again", and there is nothing to run while it is closed.

    Registers the queue with config.ensure_entry() first (OPS-563): a queue
    with no config entry is invisible to workers._reconcile_once_locked()
    (it only iterates config.all_queues()), so running its very first ticket
    would otherwise silently no-op forever -- dispatch_after_enqueue() nudges
    no live worker (there's never been one), falls through to
    reconcile_once(), which skips an unregistered queue entirely, not even
    into its own `skipped` list (WT-131). auto_drain stays default-off; this
    only makes the queue exist for the reconciler to see.
    """
    from . import config
    config.require_work_queue(_project_from_ident(ident))
    proj = _project_from_ident(ident)
    if proj:
        try:
            from . import config
            config.ensure_entry(proj)
        except Exception:
            pass
    backend = _github_backend_for_project(proj)
    if backend is not None:
        item = backend.mark_runnable(ident)
        if item:
            _log("RUN", f"{item.get('ref', ident)} — run requested", queue=item.get("project", ""))
        return item
    item = get(ident)
    if item is None:
        return None
    config.require_work_queue(item.get("project", ""))
    if item.get("status") == "closed":
        update_status(ident, "open", reason="marked runnable")
    item = _set_run_requested(ident, True, "run_requested")
    if item:
        _log("RUN", f"{item.get('ref', ident)} — run requested", queue=item.get("project", ""))
    return item


def clear_run_request(ident: Any) -> Optional[Dict[str, Any]]:
    """Cancel a pending run request (pressing ▶ again while still queued).

    The inverse of ``mark_runnable``. It only withdraws the request: nothing
    else about the ticket changes, and a ticket a worker has already claimed
    keeps running — the request has served its purpose by then.
    """
    backend = _github_backend_for_project(_project_from_ident(ident))
    if backend is not None:
        item = backend.clear_run_request(ident)
        if item:
            _log("RUN", f"{item.get('ref', ident)} — run request cleared", queue=item.get("project", ""))
        return item
    item = _set_run_requested(ident, False, "run_request_cleared")
    if item:
        _log("RUN", f"{item.get('ref', ident)} — run request cleared", queue=item.get("project", ""))
    return item


def queues() -> Dict[str, Dict[str, int]]:
    """Per-queue counts: ``{queue: {open, in_progress, closed, total}}``."""
    out: Dict[str, Dict[str, int]] = {}
    for it in list_items():
        proj = it.get("project") or "GEN"
        row = out.setdefault(
            proj, {"open": 0, "in_progress": 0, "closed": 0, "total": 0}
        )
        st = it.get("status", "open")
        if st == "awaiting_release":
            row[st] = row.get(st, 0) + 1
        elif st in row:
            row[st] += 1
        row["total"] += 1
    return out


def get(ident: Any) -> Optional[Dict[str, Any]]:
    backend = _github_backend_for_project(_project_from_ident(ident))
    if backend is not None:
        return backend.get(ident)
    number, upper = _match_key(ident)
    if number is not None:
        rows = _cold_db_query(
            "SELECT item_json FROM items WHERE number = ? OR ref = ? ORDER BY number LIMIT 1",
            (number, upper),
        )
    else:
        rows = _cold_db_query(
            "SELECT item_json FROM items WHERE ref = ? ORDER BY number LIMIT 1",
            (upper,),
        )
        if rows == []:
            rows = _cold_db_query(
                "SELECT item_json FROM items WHERE UPPER(ref) = ? ORDER BY number LIMIT 1",
                (upper,),
            )
    if rows is not None:
        if not rows:
            return None
        from . import usage
        return usage.attach(rows[0])
    data = _load_unlocked(readonly=True)
    view = _memo_view(data, "ident")
    if view is None:
        found = next((it for it in data.get("items", []) if _matches(it, ident)), None)
    else:
        hits = [hit for hit in (view[0].get(number), view[1].get(upper)) if hit]
        found = min(hits, key=lambda hit: hit[0])[1] if hits else None
    if found is None:
        return None
    import copy
    from . import usage
    return usage.attach(copy.deepcopy(found))


_EXTERNAL_ID = _re.compile(r"^[A-Za-z][A-Za-z0-9_]*(?:-[A-Za-z0-9]+)+$")


def find_by_external_id(token: str) -> List[Dict[str, Any]]:
    """Local tickets naming ``token`` (an outside system's id such as
    REQ-93cccf) as a whole word in their text, note or comments.

    Only for tokens that are not ticket refs: a ref-shaped miss stays a miss.
    Filers make their ids findable by writing them into the ticket.
    """
    token = str(token or "").strip()
    if not _EXTERNAL_ID.match(token) or _project_from_ident(token):
        return []
    word = _re.compile(r"(?<![\w-])" + _re.escape(token) + r"(?![\w-])")
    hits = []
    for it in _load_unlocked(readonly=True).get("items", []):
        texts = [it.get("text"), it.get("note")]
        texts += [h.get("text") for h in it.get("history") or [] if isinstance(h, dict) and h.get("event") == "comment"]
        if any(isinstance(t, str) and word.search(t) for t in texts):
            import copy
            from . import usage
            hits.append(usage.attach(copy.deepcopy(it)))
    return hits


def update(ident: Any, **fields: Any) -> Optional[Dict[str, Any]]:
    """Patch arbitrary fields on an item. Used for triage edits (priority,
    readiness, value, etc.).

    Allowed fields: item_type, readiness, priority, value, confidence,
    model_floor, note, text, title, url, selector, screenshot_path,
    repo_path, needs_input, block_question, blocked_by (list of refs; validated
    -- unknown refs and cycles raise ValueError). Supply blocked_by_until_closed
    alongside blocked_by to replace the subset requiring successful closure.

    Disallowed (managed by state machine): status, claimed_by, claimed_at,
    closed_at, claimed_session_id, number, project, ref, seq, created_at.

    ``item_type`` and ``"type"`` are aliases — both are stored as ``"type"``.
    Returns the updated item, or None if not found.
    """
    if "blocked_by_until_closed" in fields and "blocked_by" not in fields:
        raise ValueError("blocked_by_until_closed requires blocked_by")
    backend = _github_backend_for_project(_project_from_ident(ident))
    if backend is not None:
        if "depth" in fields or "budget_min" in fields:
            fields = dict(fields)
            want_depth, want_budget = fields.pop("depth", None), fields.pop("budget_min", None)
            if want_depth is not None:
                norm_depth(want_depth)
            current = backend.get(ident)
            if current is None:
                return None
            fields["depth_fields"] = _depth_edit(current, want_depth, want_budget)
        if "gates" in fields:
            # OPS-201: gates live in the local pipeline sidecar, not the issue.
            fields = dict(fields)
            from . import github_pipeline
            out = github_pipeline.set_gates(ident, list(fields.pop("gates") or []))
            if not fields or out is None:
                return out
        dependency_wait = bool(fields.get("_dependency_wait"))
        saved = backend.update(ident, **fields)
        if saved and dependency_wait:
            if saved.get("pipeline_local"):
                from . import github_pipeline
                def release_park(cur):
                    _reopen_pending_unlocked(cur, _now_iso(), "handoff", "waiting on ticket dependencies")
                    cur.pop("parked", None)
                github_pipeline.mutate(ident, release_park)
                saved = backend.get(ident)
            _supersede_outbox(ident)
        return saved
    if "claim_for" in fields:
        raise ValueError("--claim-for is only supported for GitHub-backed queues")
    dependency_wait = bool(fields.pop("_dependency_wait", False))
    ALLOWED = frozenset({
        "item_type", "type", "readiness", "priority", "value", "confidence",
        "note", "text", "title", "slug", "url", "selector", "screenshot_path", "repo_path",
        "needs_input", "block_question", "model_floor", "blocked_by", "blocked_by_until_closed",
        "gates", "accept",
        "planner_model", "verifier_model", "placement", "client_id",
    })
    if "slug" in fields:
        fields["slug"] = ticket_slug(fields["slug"])
    if "placement" in fields:
        raw = str(fields["placement"] or "").strip().lower()
        if raw and raw not in VALID_PLACEMENTS:
            raise ValueError(f"placement must be one of {', '.join(VALID_PLACEMENTS)} (or empty to clear)")
        fields = dict(fields)
        fields["placement"] = raw
    depth_edit = None
    if "depth" in fields or "budget_min" in fields:
        fields = dict(fields)
        depth_edit = (fields.pop("depth", None), fields.pop("budget_min", None))
        if depth_edit[0] is not None:
            norm_depth(depth_edit[0])
    dependencies = _dependency_snapshot(
        refs=[*(fields.get("blocked_by") or []), *(fields.get("blocked_by_until_closed") or [])],
        transitive=True,
    )
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident, complete=True)
        for it in data["items"]:
            if _matches(it, ident):
                now = _now_iso()
                if depth_edit is not None:
                    new = _depth_edit(it, *depth_edit)
                    old = {k: it.get(k) for k in ("depth", "budget_min") if k in it}
                    it.pop("depth", None)
                    it.pop("budget_min", None)
                    it.update(new)
                    if new != old:
                        _append_history(it, "edit", by=_by("system"), at=now,
                                        fields={"depth": new.get("depth", "quick"),
                                                **({"budget_min": new["budget_min"]}
                                                   if "budget_min" in new else {})})
                if "_subscription" in fields:
                    _apply_ticket_subscription(it, *fields["_subscription"])
                if "gates" in fields:
                    fields = dict(fields)
                    fields["gates"] = (_parent_gates(fields["gates"]) if group_role(it) == "parent"
                                       else validate_gates(fields["gates"]))
                if "blocked_by" in fields:
                    if group_role(it) == "parent":
                        raise ValueError(f"{it.get('ref')} is a group parent: its dependencies "
                                         "are its members (wt group attach / detach)")
                    fields = dict(fields)
                    fields.update(_validate_dependency_fields(
                        data["items"] + dependencies, str(it.get("ref") or ""),
                        list(fields["blocked_by"] or []),
                        fields.get("blocked_by_until_closed"), it.get("blocked_by_until_closed") or [],
                    ))
                    if group_parent_ref(it) and group_parent_ref(it) in fields["blocked_by"]:
                        raise ValueError(f"{it.get('ref')} cannot be blocked by its own group "
                                         f"parent {group_parent_ref(it)}")
                if dependency_wait:
                    _dependency_wait_check(it)
                edge_from = _pa_edge_start(it)
                for k, v in fields.items():
                    if k in ALLOWED:
                        # "item_type" and "type" are aliases — store as "type"
                        key = "type" if k == "item_type" else k
                        it[key] = v
                if dependency_wait:
                    _dependency_wait_unlocked(it, now)
                superseded = bool(fields.get("needs_input")) and edge_from is not None
                if superseded:
                    # A new block supersedes the pending answer, as block() does (E17).
                    _supersede_pending_unlocked(it, now)
                    _check_answer_edge_from(it, edge_from)
                changed = {
                    ("type" if k == "item_type" else k): v
                    for k, v in fields.items()
                    if k in ALLOWED
                }
                if changed:
                    _append_history(it, "edit", by=_by("system"), at=now, fields=changed)
                it["updated_at"] = now
                _save_unlocked(data)
                if superseded or dependency_wait:
                    _supersede_outbox(it.get("ref"))
                return it
    return None


def move(ident: Any, new_project: str) -> Optional[Dict[str, Any]]:
    """Move a ticket to a different queue in place (WT-83): reassigns its ref
    within the target queue (next free seq there, persisted; other tickets'
    refs do not shift, see _normalize_items) but preserves status/claim state/notes/history. Avoids
    the refile-new-ticket + close-original workaround, which churns refs and
    inflates the closed count.

    Only supported between file-backed queues -- a GitHub-backed queue's
    tickets are GitHub issues living in that queue's configured repo, so
    there's no in-place move across backends.
    """
    from . import config
    new_project = _norm_project(new_project)
    if not new_project:
        raise ValueError("new queue name is required")
    if config.backend(new_project) == "github":
        raise ValueError(
            f"{new_project} is a GitHub-backed queue; cross-backend moves aren't supported"
        )
    if _github_backend_for_project(_project_from_ident(ident)) is not None:
        raise ValueError(
            f"{ident} is in a GitHub-backed queue; cross-backend moves aren't supported"
        )
    with _FileLock(_lock_path()):
        data = _load_unlocked()
        for it in data["items"]:
            if _matches(it, ident):
                if group_role(it):
                    raise ValueError(f"{it.get('ref')} is in a plan group; a group lives in "
                                     "one queue (detach it first)")
                old_ref = it.get("ref", "")
                old_project = it.get("project", "")
                it["project"] = new_project
                now = _now_iso()
                it["updated_at"] = now
                _normalize_items(data["items"])
                _append_history(
                    it,
                    "move",
                    by=_by("system"),
                    at=now,
                    from_ref=old_ref,
                    to_ref=it.get("ref", ""),
                    from_project=old_project,
                    to_project=new_project,
                )
                _save_unlocked(data)
                _log("MOVE", f"{old_ref} -> {it.get('ref', '?')}", queue=new_project)
                return it
    return None


def _blocker_state(blocker: Dict[str, Any], *, require_closed: bool = False) -> str:
    """The ONE predicate for "is this blocker satisfied" (WT-4).

    ``satisfied``: closed (or code complete awaiting release, if allowed)
    without a product decline or unresolved items.
    ``waiting``: work is not complete yet. ``stuck``: complete, but declined
    or with unresolved items, so the dependent must NOT auto-unblock; a human decides. Unresolved items the owner
    already acknowledged (`wt unresolved-ack`) no longer count. Extend here (e.g. with
    a review/accept state), nowhere else."""
    status = blocker.get("status")
    if status != "closed" and (status != "awaiting_release" or require_closed):
        return "waiting"
    if blocker.get("product_nack"):
        return "stuck"
    res = blocker.get("resolution")
    if isinstance(res, dict) and any(
        str(x).strip() and not is_acked(res, "unresolved", i)
        for i, x in enumerate(res.get("unresolved") or [])
    ):
        return "stuck"
    return "satisfied"


def _effective_blocker(ref: str, by_ref: Dict[str, Dict[str, Any]]) -> Tuple[str, Dict[str, Any]]:
    """Follow closed supersessions; a missing target or cycle stays waiting."""
    seen = set()
    while ref not in seen:
        seen.add(ref)
        item = by_ref.get(ref) or {}
        redirect = _replacement(item)
        if not redirect or _blocker_state(item) == "stuck":
            return ref, item
        ref = redirect
    return ref, {}


def blocker_verdict(
    it: Dict[str, Any], by_ref: Dict[str, Dict[str, Any]]
) -> Tuple[str, str]:
    """``(state, blocker_ref)`` for one ticket: ``ok`` (claimable as far as
    dependencies go), ``waiting`` (a blocker is still open) or ``stuck`` (a
    blocker closed declined/unresolved). ``stuck`` wins over ``waiting``. A
    stuck blocker a human already answered for (``blocker_escalated`` and
    ``needs_input`` cleared) counts as satisfied; a blocker that no longer
    exists keeps the dependent waiting. An unfinished duplicate follower (``duplicate_of``)
    waits on its original, whatever that original's state (WT-49): it
    completes only through the duplicate sync, never by claim."""
    waiting = ""
    if it.get("duplicate_of") and it.get("status") != "closed":
        waiting = str(it["duplicate_of"])
    require_closed = it.get("blocked_by_until_closed") or []
    for edge in it.get("blocked_by") or []:
        ref, blocker = _effective_blocker(str(edge), by_ref)
        state = _blocker_state(blocker, require_closed=edge in require_closed)
        if state == "stuck":
            if str(ref) in (it.get("blocker_escalated") or []) and not it.get("needs_input"):
                continue
            return "stuck", str(ref)
        if state == "waiting" and not waiting:
            waiting = str(ref)
    return ("waiting", waiting) if waiting else ("ok", "")


def waiting_on(it: Dict[str, Any], by_ref: Dict[str, Dict[str, Any]]) -> List[str]:
    """Blocker refs of ``it`` not yet completed (WT-9), in ``blocked_by`` order.

    Uses ``_blocker_state`` so display and the claim gate share one rule: a
    blocker counts as completed when closed or, if allowed, awaiting release, not declined,
    and with no unresolved items. A stuck blocker a human already answered for counts as
    completed (same as ``blocker_verdict``); a missing blocker keeps the dependent waiting.
    Empty when unblocked and for tickets that are not open/in-flight."""
    if it.get("status") in ("closed", "awaiting_release"):
        return []
    out: List[str] = [str(it["duplicate_of"])] if it.get("duplicate_of") else []
    require_closed = it.get("blocked_by_until_closed") or []
    for edge in it.get("blocked_by") or []:
        ref, blocker = _effective_blocker(str(edge), by_ref)
        state = _blocker_state(blocker, require_closed=edge in require_closed)
        if state == "satisfied":
            continue
        if (
            state == "stuck"
            and str(ref) in (it.get("blocker_escalated") or [])
            and not it.get("needs_input")
        ):
            continue
        if ref not in out:
            out.append(ref)
    return out


def _refs_index(items: List[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    from .dependencies import local_key

    by_ref = {str(it["ref"]): it for it in items if it.get("ref")}
    for ref in by_ref:
        if "/" in ref and (bare := local_key(ref)) != ref and bare in by_ref:
            # A local transaction may have re-read the owning record since the
            # dependency snapshot. A qualified self-host edge uses that row.
            by_ref[ref] = by_ref[bare]
    return by_ref


def _escalate_stuck_blockers(data: Dict[str, Any],
                             dependencies: Optional[List[Dict[str, Any]]] = None) -> bool:
    """Flag every open ticket whose blocker closed declined/unresolved as
    ``needs_input`` (once per blocker) so it shows under ``wt blocked``
    instead of silently never being claimed. Mutates ``data``; returns
    whether anything changed. Caller holds the lock and saves."""
    items = list(data["items"])
    by_ref = _refs_index(items + (dependencies or []))
    changed = False
    for it in items:
        if it.get("status") != "open" or it.get("needs_input") or not it.get("blocked_by"):
            continue
        # WT-31: an answer in flight settles first (block ∧ INFLIGHT is
        # unreachable); a settled one stays with the ticket.
        if (it.get("pending_answer") or {}).get("state") in ANSWER_INFLIGHT:
            continue
        state, ref = blocker_verdict(it, by_ref)
        if state != "stuck":
            continue
        blocker = by_ref[ref]
        why = "declined" if blocker.get("product_nack") else "closed with unresolved items"
        question = (
            f"Blocker {ref} was {why}. Proceed anyway (wt answer), or change "
            f"the dependency (wt edit --clear-after)?"
        )
        now = _now_iso()
        it = _own_unlocked(data, it)
        it["needs_input"] = True
        it["block_question"] = question
        it["block_kind"] = "input"
        it["blocked_at"] = now
        it["updated_at"] = now
        it["blocker_escalated"] = list(it.get("blocker_escalated") or []) + [ref]
        _append_history(it, "block", by=_by("system"), at=now, question=question, kind="input")
        changed = True
    return changed


def _validate_blocked_by(
    items: List[Dict[str, Any]], ref: str, blocked_by: List[str]
) -> List[str]:
    """Normalise ``blocked_by`` for ticket ``ref`` (may be "" for a not-yet-
    filed ticket): every blocker must exist, none may be the ticket itself,
    and no cycle may result. Raises ValueError."""
    from .dependencies import local_key

    by_ref = _refs_index(items)
    target = local_key(ref)
    out: List[str] = []
    for raw in blocked_by:
        found = next((it for it in items if _matches(it, raw)), None)
        if found is None:
            raise ValueError(f"blocker {raw} does not exist")
        b = str(found.get("ref"))
        if ref and local_key(b) == target:
            raise ValueError(f"{ref} cannot be blocked by itself")
        if b not in out:
            out.append(b)
    if ref:
        # A cycle exists iff ref is reachable from any of its new blockers.
        seen = set()
        stack = list(out)
        while stack:
            cur = stack.pop()
            if local_key(cur) == target:
                raise ValueError(f"dependency cycle: {ref} would (transitively) block itself")
            if cur in seen:
                continue
            seen.add(cur)
            if cur not in by_ref:
                raise ValueError(f"blocker {cur} does not exist in the dependency snapshot; retry")
            stack.extend(str(x) for x in (by_ref[cur].get("blocked_by") or []))
            if redirect := _replacement(by_ref[cur], pending=True):
                stack.append(redirect)
    return out


def _validate_dependency_fields(
    items: List[Dict[str, Any]], ref: str, blocked_by: List[str],
    require_closed: Optional[List[str]], existing_closed: Optional[List[str]] = None,
) -> Dict[str, List[str]]:
    """Keep all edges in blocked_by for graph traversal and validation."""
    new_closed = _validate_blocked_by(items, "", require_closed) if require_closed else []
    blockers = _validate_blocked_by(items, ref, [*blocked_by, *new_closed])
    closed = new_closed if require_closed is not None else (existing_closed or [])
    return {
        "blocked_by": blockers,
        "blocked_by_until_closed": [ref for ref in blockers if ref in closed],
    }


def type_allows(it: Dict[str, Any], item_types: Optional[Iterable[str]]) -> bool:
    """Does a ``claim_types`` / ``--type`` restriction let a worker take ``it``?

    The restriction limits what workers pick up on their own. An explicit run
    request (▶, ``wt run``, or the reopen for a release live check, which sets
    ``run_requested``) names one ticket, so it beats the restriction the same
    way it beats auto_drain being off (WT-193)."""
    return (not item_types or bool(it.get("run_requested"))
            or effective_type(it) in item_types)


def eve_request(item):
    """Eve's file_request path, excluding team, onboarding and practice work."""
    client = item.get("client_id")
    return bool(client and item.get("submitter") == "site-agent-pilot"
                and str(item.get("dedupe_key") or "").startswith(f"site-request:{client}:")
                and not item.get("no_auto_drain")
                and not str(item.get("text") or "").startswith("Request from Amir (team)"))


def _claim_candidates(
    items: List[Dict[str, Any]],
    *,
    project: Optional[str] = None,
    lane: Optional[str] = None,
    shaping: bool = False,
    oldest: bool = False,
    item_types: Optional[List[str]] = None,
    readiness_filters: Optional[List[str]] = None,
    all_items: Optional[List[Dict[str, Any]]] = None,
    worker_model: Optional[str] = None,
    claimer: Optional[Tuple[str, str]] = None,
    machine: Optional[str] = None,
    requested_only: bool = False,
) -> List[Dict[str, Any]]:
    """Return ``items`` filtered + sorted exactly as claim_next() would pick
    from them — the single source of truth for "is this ticket claimable
    right now", shared by claim_next, peek_next, and count_claimable. Any
    caller that needs to know what a worker COULD claim (without claiming it)
    goes through here instead of re-implementing the filter, so it can never
    silently drift out of sync (``project`` is expected pre-normalized).

    ``worker_model`` (canonical id, WT-10): when not None, tickets whose
    ``model_floor`` that model does not meet are skipped, so a weaker worker
    just takes the next ticket instead of claiming and parking it. None
    disables the filter.

    ``machine`` (``mac``/``cloud``, default: this machine's
    machine_placement()): tickets whose ``placement`` names the other kind of
    machine are skipped, so a Mac-bound ticket waits for the Mac and an
    always-on VM only ever takes what it can actually run.
    """
    from . import config
    candidates = [it for it in items if (not project or it.get("project") == project)
                  and it.get("status") == "open" and not it.get("duplicate_of") and not supervision_owns(it)
                  and not config.is_tracker(it.get("project", ""))]
    candidates = topics.available(candidates, items)
    if requested_only:
        # OPS-1492: a dispatcher on a manually drained queue only wants what
        # a human pressed ▶ on (``run_requested``), not the whole open pool.
        candidates = [it for it in candidates if it.get("run_requested", False)]
    if any(it.get("placement") for it in candidates):
        _m = machine or machine_placement()
        candidates = [it for it in candidates if placement_allows(it, _m)]
    # WT-28: a ticket whose answer is reserved for its parked worker
    # (affinity) is claimable only by that worker until the reservation
    # expires; everyone else, and every counting caller, drops it.
    _now_ts = time.time()
    candidates = [it for it in candidates
                  if not _affinity_reserved(it, _now_ts)
                  or (claimer is not None and _affinity_owner(it, claimer[0], claimer[1]))]
    # Plan gate (WT-22): a ticket is planned BEFORE a build worker claims it,
    # so one whose plan has not settled is not claimable yet.
    candidates = [it for it in candidates if not plan_pending(it)]
    if any(group_role(it) for it in candidates):
        # Plan groups (WT-33): a parent is never claimed; a member waits for
        # its parent's plan (and its own dependencies).
        gref = _refs_index(all_items if all_items is not None else items)
        candidates = [it for it in candidates
                      if not group_role(it) or not _group_claim_refusal_unlocked(it, gref)]
    if worker_model is not None:
        from . import config
        candidates = [
            it for it in candidates
            if config.model_meets_floor(worker_model, it.get("model_floor") or "")
        ]
    if any(it.get("blocked_by") for it in candidates):
        # Dependencies (WT-4): waiting/stuck tickets are not claimable. Blockers
        # may live in other queues, so resolve against ``all_items`` if given.
        by_ref = _refs_index(all_items if all_items is not None else items)
        candidates = [
            it for it in candidates
            if not it.get("blocked_by") or blocker_verdict(it, by_ref)[0] == "ok"
        ]
    if lane:
        candidates = [it for it in candidates if it.get("lane") == lane]
    if readiness_filters:
        candidates = [it for it in candidates if it.get("readiness", "") in readiness_filters]
    elif not shaping:
        candidates = [it for it in candidates if it.get("readiness", "") not in UNCLAIMABLE_READINESS]
    candidates = [it for it in candidates if type_allows(it, item_types)]
    _own = ((lambda it: 0 if _affinity_reserved(it, _now_ts) else 1)
            if claimer is not None else (lambda it: 1))
    if oldest:
        candidates = sorted(candidates, key=lambda it: (_own(it), int(it.get("number", 0))))
    else:
        candidates = sorted(
            candidates,
            key=lambda it: (
                _own(it),
                0 if eve_request(it) else 1,
                0 if it.get("lane") == "express" else 1,
                _prio_rank(it),
                0 if it.get("sent_back_released") else 1,  # WT-34
                _type_rank(it),
                int(it.get("number", 0)),
            ),
        )
    return candidates


def _sqlite_open_items(conn: sqlite3.Connection, project: str) -> List[Dict[str, Any]]:
    items = [json.loads(row[0]) for row in conn.execute(
        "SELECT item_json FROM items WHERE project = ? AND status = 'open' ORDER BY number",
        (project,),
    )]
    for item in items:
        if not item.get("slug"):
            item["slug"] = slug_of(item)
    return items


def open_staffing_items(project: str) -> Optional[List[Dict[str, Any]]]:
    """Indexed backlog read for a scoped local staffing pass with no live workers."""
    db = _db_path()
    try:
        conn = sqlite3.connect(db.absolute().as_uri() + "?mode=ro", uri=True)
        try:
            return _sqlite_open_items(conn, project)
        finally:
            conn.close()
    except (sqlite3.Error, ValueError):
        return None  # Legacy or unreadable store: use the normal listing.


def _indexed_local_candidates(
    project: Optional[str], **filters: Any,
) -> Optional[List[Dict[str, Any]]]:
    """Read advisory depth from one committed SQLite snapshot.

    BEGIN keeps candidates and prerequisites consistent even during a writer.
    The actual claim still repeats selection under the store lock.

    Remote dependency refreshes use the normal path outside the lock. The
    indexed path shares the claim filter and does not modify queue state.
    """
    from . import config

    if not project:
        return None
    db = _db_path()
    if not db.exists():
        return None
    try:
        conn = sqlite3.connect(db.absolute().as_uri() + "?mode=ro", uri=True)
        try:
            conn.execute("BEGIN")
            items = _sqlite_open_items(conn, project)
            if items:
                items.extend(json.loads(row[0]) for row in conn.execute(
                    "SELECT item_json FROM items WHERE project = ? AND status = 'in_progress'",
                    (project,)))
            related_refs = {ref for item in items for ref in item.get("blocked_by") or []}
            related_refs.update(filter(None, (group_parent_ref(item) for item in items)))
            if any(config.backend(_project_from_ident(ref)) == "github"
                   for ref in related_refs):
                return None
            related_refs.difference_update(item.get("ref") for item in items)
            related = [
                json.loads(row[0])
                for ref in related_refs
                for row in conn.execute("SELECT item_json FROM items WHERE ref = ?", (ref,))
            ]
        finally:
            conn.close()
        return _claim_candidates(items, all_items=items + related, project=project, **filters)
    except (sqlite3.Error, ValueError):
        return None


def count_claimable(
    project: Optional[str] = None,
    lane: Optional[str] = None,
    item_types: Optional[List[str]] = None,
    worker_model: Optional[str] = None,
    client_only: bool = False,
    eve_only: bool = False,
) -> int:
    """How many tickets claim_next() would currently pick from for ``project``,
    in default (non-shaping) mode. Used by the reconciler to decide whether a
    queue has real, claimable work before spawning a worker for it — reusing
    claim_next's exact candidate filter instead of a hand-rolled copy means it
    can never think a ticket is spawn-worthy when a worker couldn't actually
    claim it (the WT SPAWN/REAP churn bug: needs-spec tickets counted as
    claimable depth even though claim_next excludes them by default).
    ``client_only`` counts just the tickets a client asked for (``client_id``)."""
    from . import config
    if config.is_tracker(project):
        return 0
    backend = _github_backend_for_project(project)
    if backend is not None:
        if eve_only:  # Eve files local tickets.
            return 0
        if client_only:
            return backend.count_claimable(lane=lane, item_types=item_types, client_only=True)
        return backend.count_claimable(lane=lane, item_types=item_types)
    proj = _norm_project(project) if project else None
    candidates = _indexed_local_candidates(
        proj, lane=lane, item_types=item_types, worker_model=worker_model,
    )
    if candidates is not None:
        return sum(1 for it in candidates if (not client_only or it.get("client_id"))
                   and (not eve_only or eve_request(it)))
    dependencies = _dependency_snapshot(project=proj, fresh=False)
    with _FileLock(_lock_path()):
        data = _load_unlocked(readonly=True)
        candidates = _claim_candidates(
            data["items"], all_items=data["items"] + dependencies,
            project=proj, lane=lane, item_types=item_types,
            worker_model=worker_model,
        )
        return sum(1 for it in candidates if (not client_only or it.get("client_id"))
                   and (not eve_only or eve_request(it)))


def count_manual_eligible(
    project: Optional[str] = None,
    lane: Optional[str] = None,
    item_types: Optional[List[str]] = None,
) -> int:
    """How many claimable tickets a human explicitly asked to run (``▶``).

    ``count_claimable`` answers "does this queue want unattended workers", so it
    is deliberately blind to run requests. This is the other half: what the
    reconciler must still staff on a queue with auto_drain off, because
    auto_drain=off means "no *automatic* work", not "ignore what I pressed".
    Same candidate filter as claim_next, so a run request on a ticket no worker
    could claim (needs-shaping, open dependency) still spawns nothing. The
    queue's claim_types does not hold a run request back (see type_allows)."""
    from . import config
    if config.is_tracker(project):
        return 0
    backend = _github_backend_for_project(project)
    if backend is not None:
        return backend.count_manual_eligible(lane=lane, item_types=item_types)
    proj = _norm_project(project) if project else None
    candidates = _indexed_local_candidates(
        proj, lane=lane, item_types=item_types, requested_only=True,
    )
    if candidates is not None:
        return len(candidates)
    dependencies = _dependency_snapshot(project=proj, fresh=False)
    with _FileLock(_lock_path()):
        data = _load_unlocked(readonly=True)
        candidates = _claim_candidates(
            data["items"], all_items=data["items"] + dependencies,
            project=proj, lane=lane, item_types=item_types
        )
        return len([it for it in candidates if it.get("run_requested", False)])


def _hosted_codex_thread_owns_worker(worker_id: str, session_uuid: str) -> bool:
    """Return whether a hosted Codex thread proves its worker continuity.

    A Codex thread can outlive the short-lived ``codex exec`` process that WT
    spawned.  In that state the thread id is the durable identity; require the
    shared registry and its WT metadata to agree before bypassing the normal
    dead-worker guard.
    """
    real_sid = _coerce_session_uuid(session_uuid)
    if not real_sid:
        return False
    try:
        from . import codex_registry
        entry = codex_registry.entry(real_sid) or {}
        wt_meta = entry.get("wt") if isinstance(entry.get("wt"), dict) else {}
        return (
            entry.get("engine") == "codex"
            and str(entry.get("worker_id") or "") == worker_id
            and str(wt_meta.get("worker_id") or "") == worker_id
        )
    except Exception:
        return False


def _verify_worker_live(session_id: str, session_uuid: str = "") -> None:
    """Raise ValueError if the claim ``session_id`` is about to make would be
    bound to a process the claim_owner resolver judges ``dead`` (WT-31).

    The probe is exactly the ``claim_proc`` the claim would write
    (``_claim_proc_for``): a live worker record, a live Claude registry
    session or another live WT record for the session all read ``alive``;
    ambient claimers (no record: never spawned, or pruned) and anything the
    engine checks cannot prove dead read ``unproven``. Only ``dead`` is
    rejected -- those are the claims the orphan sweep would requeue, so
    failing loudly at claim time is strictly better UX. A resumed session of a
    dead worker whose session is alive in the registry is let through.
    """
    try:
        from . import workers as _workers
        from . import liveness as _lv
        known = _workers.list_workers(prune=False)
        if any(str(w.get("worker_id", "")) == session_id and w.get("alive") for w in known):
            return  # fast path: its record is running
        if _hosted_codex_thread_owns_worker(session_id, session_uuid):
            return
        real_sid = _coerce_session_uuid(session_uuid)
        cp = _claim_proc_for(session_id, real_sid)
        if cp.get("bound") == "ambient":
            return  # no record: an ambient claimer is never dead (OPS-104)
        ctx = _lv.ResolverContext()
        sids = [str(cp.get("session_id") or "")]
        rec_sid = next((str(w.get("session_id") or "") for w in reversed(known)
                        if str(w.get("worker_id", "")) == str(cp.get("worker_id") or "")), "")
        if rec_sid and rec_sid not in sids:
            sids.append(rec_sid)   # the worker's own session may be the resumed one
        verdict = None
        for sid in sids:
            probe = {"status": "in_progress", "claimed_by": session_id,
                     "claimed_session_id": sid, "claim_proc": dict(cp, session_id=sid)}
            verdict = _lv.claim_owner(probe, ctx)
            if verdict.verdict != "dead":
                return
        pid_hint = (
            f" (recorded pid {cp['pid']} — verify with `ps -p {cp['pid']}`)"
            if cp.get("pid")
            else ""
        )
        raise ValueError(
            f"worker {session_id!r} is registered as a spawned worker but is "
            f"not currently alive{pid_hint}: {verdict.evidence if verdict else 'dead'} — "
            "claim rejected to prevent a "
            "silent requeue. This almost always means the worker was "
            "released/reaped and its process exited; the reconciler spawns "
            "a fresh worker with a new id when staffing is needed. If you "
            "are a resumed session from that dead worker: do not retry the "
            "claim and do not file a bug about this message — end your turn."
        )
    except ValueError:
        raise
    except Exception:
        pass  # import/I/O failure → do not block the claim


def _github_bind_answer(item: Dict[str, Any], worker_id: str, real_sid: str) -> Optional[Dict[str, Any]]:
    """WT-40 (E12): a successful claim of a sidecar-owned ticket carrying an
    answer settles it as delivered, exactly like the local claim does."""
    from . import github_pipeline
    gen = (item.get("pending_answer") or {}).get("gen")

    def _fn(it: Dict[str, Any]) -> Any:
        pa = it.get("pending_answer")
        if not pa or pa.get("gen") != gen or pa.get("state") not in ("affinity", "handed_off"):
            return "skip"
        _bind_pending_unlocked(it, worker_id, real_sid, _now_iso())
        return None
    try:
        return github_pipeline.mutate(item.get("ref"), _fn)
    except (ValueError, github_pipeline.SidecarCorrupt):
        return None


def claim_next(
    session_id: str,
    lane: Optional[str] = None,
    project: Optional[str] = None,
    session_uuid: str = "",
    shaping: bool = False,
    oldest: bool = False,
    item_types: Optional[List[str]] = None,
    readiness_filters: Optional[List[str]] = None,
    worker_model: Optional[str] = None,
    requested_only: bool = False,
) -> Optional[Dict[str, Any]]:
    """Atomically move the next ``open`` item to ``in_progress`` and return it.

    Scoped to ``project`` when given, so a worker only drains its own queue.
    Default sort: express lane → priority (p0 first) → bugs before features →
    oldest within tier. Pass ``oldest=True`` for pure FIFO regardless of priority.

    ``item_types``: if non-empty, only claim items whose type is in the list,
    plus any ticket with an explicit run request (see type_allows).
    ``requested_only``: only claim tickets a human marked ``run_requested``
      (▶ / `wt ready`); everything else stays open (OPS-1492).
    ``worker_model``: canonical model id of the claiming worker; tickets with a
      higher ``model_floor`` are skipped (WT-10). None = no floor filtering.
    ``readiness_filters``: if non-empty, only claim items whose readiness is in
      the list (bypasses default exclusion of unready items). If empty/None,
      excludes needs-shaping/needs-spec unless ``shaping=True``.

    Returns ``None`` when nothing matches.

    Raises ``ValueError`` if ``session_id`` still holds an active (non-blocked)
    claim on this queue: a ticket ends with ``close`` or ``block``, never with
    a bare commit, and only the claim boundary can catch a worker that skipped
    that step.

    Stop signal: if a reconciler has requested this worker to stop (by placing
    a sentinel file in the stop-signals directory keyed to ``session_id``), the
    file is deleted and ``{"stop": True}`` is returned so the conversation is
    detached from this queue without claiming a new ticket. It may continue
    unrelated work.
    """
    if not session_id:
        raise ValueError("session_id is required")
    from . import config, workers
    config.require_work_queue(project)
    _verify_worker_live(session_id, session_uuid)
    with workers.claim_stop_lock(session_id):
        if workers.consume_claim_stop(session_id):
            return {"stop": True}
        return _claim_next_locked(
            session_id, lane=lane, project=project, session_uuid=session_uuid,
            shaping=shaping, oldest=oldest, item_types=item_types,
            readiness_filters=readiness_filters, worker_model=worker_model,
            requested_only=requested_only,
        )


def _claim_next_locked(
    session_id: str, *, lane: Optional[str], project: Optional[str], session_uuid: str,
    shaping: bool, oldest: bool, item_types: Optional[List[str]],
    readiness_filters: Optional[List[str]], worker_model: Optional[str], requested_only: bool,
) -> Optional[Dict[str, Any]]:
    from . import workers as _workers

    # Context-budget recycle: a drain worker that chain-claims tickets grows
    # its conversation without bound (observed: 800K/1M tokens ≈ 6.2MB
    # transcript). The claim boundary is the only safe recycle point — never
    # mid-ticket — so an over-budget worker is stopped here exactly like a
    # reconciler release; deficit staffing then spawns a fresh worker.
    # One ticket at a time. Committing a fix is not the same thing as
    # finishing a ticket: a worker that commits and then claims again leaves
    # the previous ticket silently ``in_progress``, and its own end-of-turn
    # narrative ("committed, so it's done") reads as complete to the human.
    # The claim boundary is the only place that can catch it, so resolve what
    # this worker still holds before anything else decides what to hand it.
    held = worker_active_claims(session_id, project)
    if held:
        # On a GitHub-backed queue the list above can be a stale snapshot:
        # the worker's own `wt close` invalidates only ITS process's caches,
        # while the poller's in-process copy (plus fetch caps / quota guards)
        # can re-persist the pre-close listing seconds later -- the ticket
        # then reads closed in `wt find` but this guard still refuses the
        # next claim on it (OPS-854). Re-read each held ticket directly
        # (a strict single-issue read) and trust that over the snapshot.
        held = _reverify_held_claims(held)
    # WT-34: a sent-back claim is handed back first (decided in the claim lock
    # below), so it never counts as a stale "you still hold X" here.
    sb_pre = [h for h in held if h.get("sent_back")]
    held = [h for h in held if not h.get("sent_back")]
    real_sid = _coerce_session_uuid(session_uuid) or _coerce_session_uuid(session_id)
    try:
        over = _workers.context_budget_exceeded(
            session_id, str(session_uuid or "")
        )
    except Exception:
        over = ()
    # Only early refusal or recycle needs a preview. Normal claims check
    # sent-back work under the mutation lock, including session-only matches.
    if (held or over) and not sb_pre and _github_backend_for_project(project) is None:
        with _FileLock(_lock_path()):
            sb_pre = _sent_back_held_unlocked(
                (dispatch_snapshot(project) if project else _load_unlocked(readonly=True)["items"]),
                str(session_id), str(real_sid or ""),
                _norm_project(project) if project else None)

    if over:
        # A worker only reaches claim_next() again after closing or blocking
        # its previous ticket -- by protocol it should never still hold an
        # active (non-blocked) claim here. But if it does (a protocol slip,
        # a retried close, etc.), recycling now would tell it to "exit
        # immediately" while that ticket sits in_progress and unfinished.
        # requeue_orphaned_tickets() only reopens a stranded ticket once its
        # worker's pid is dead -- a recycled worker is merely released (kept
        # alive, same as an idle release), so the ticket would sit stuck
        # until the released process is eventually reaped by
        # RELEASED_TTL_S, up to hours later. Defer the recycle to the next
        # clean boundary instead of stranding it -- the guard below then
        # tells the worker exactly which ticket to finish first.
        if not held and not sb_pre:
            # This path itself tells the worker to exit, so persist the same
            # queue detachment that a reconciler stop signal establishes.
            # Without it, the worker remains countable and receives
            # stuck-queue nudges after it has correctly honored the recycle
            # stop.
            _workers._mark_worker_released(session_id)
            _log(
                "STOP",
                f"{session_id} — recycle limit {over[0]} reached "
                f"({over[1]}); recycling worker",
                queue=project or "",
            )
            return {"stop": True, "reason": "context_budget"}

    if held:
        _raise_claim_refused(held, session_id, sb_pre[0] if sb_pre else None)

    backend = _github_backend_for_project(project)
    if backend is not None:
        item = backend.claim_next(
            session_id,
            lane=lane,
            session_uuid=session_uuid,
            shaping=shaping,
            oldest=oldest,
            item_types=item_types,
            readiness_filters=readiness_filters,
            requested_only=requested_only,
        )
        if item and not item.get("stop") and (item.get("pending_answer") or {}).get("state") in (
                "affinity", "handed_off"):
            item = _github_bind_answer(item, str(session_id), str(session_uuid or "")) or item
        if item and not item.get("stop"):
            _log("CLAIM", f"{item.get('ref', '?')} by {session_id[:16]} — {item.get('title') or item.get('note', '')[:60]}", queue=item.get('project', ''))
            _notify_ticket_event(
                item, "claimed",
                actor=(item.get("claimed_by"), item.get("claimed_session_id")),
            )
        return item

    proj = _norm_project(project) if project else None
    dependencies = _dependency_snapshot(project=proj)
    with _FileLock(_lock_path()):
        data = _load_shared_unlocked()
        if _escalate_stuck_blockers(data, dependencies):
            _save_unlocked(data)
        # WT-28: one-ticket-at-a-time re-checked inside the lock (the pre-lock
        # read above can be stale when a resume/affinity claim lands between).
        held_now = [h for h in _held_unlocked(data["items"], str(session_id),
                                              str(real_sid or ""), proj)
                    if not h.get("sent_back")]
        # WT-34: a sent-back claim comes first -- hand it back (same lock).
        sb_now = _sent_back_held_unlocked(data["items"], str(session_id),
                                          str(real_sid or ""), proj)
        if held_now:
            _raise_claim_refused(held_now, session_id, sb_now[0] if sb_now else None)
        if sb_now:
            return _handback_unlocked(data, _own_unlocked(data, sb_now[0]))
        candidates = _claim_candidates(
            data["items"], all_items=data["items"] + dependencies,
            project=proj, lane=lane, shaping=shaping, oldest=oldest,
            item_types=item_types, readiness_filters=readiness_filters,
            worker_model=worker_model, claimer=(str(session_id), str(real_sid or "")),
            requested_only=requested_only,
        )
        if not candidates:
            return None
        item = _own_unlocked(data, candidates[0])
        item["status"] = "in_progress"
        item["claimed_by"] = str(session_id)
        item["claimed_machine"] = machine_tag()
        item.pop("resume", None)  # WT-30: evidence belongs to the previous claim
        _clear_sent_back_unlocked(item)
        if real_sid:
            item["claimed_session_id"] = real_sid
        item["claimed_at"] = _now_iso()
        item["updated_at"] = item["claimed_at"]
        gfields = _stamp_claim_unlocked(item, data["items"], "claim_next", item["claimed_at"])
        _append_history(item, "claim", by=_by("worker", str(session_id), str(real_sid or "")),
                        at=item["claimed_at"], **gfields)
        item["claim_proc"] = _claim_proc_for(session_id, real_sid or "")
        _bind_pending_unlocked(item, str(session_id), str(real_sid or ""), item["claimed_at"])
        _save_unlocked(data)
    _log("CLAIM", f"{item.get('ref', '?')} by {session_id[:16]} — {item.get('title') or item.get('note', '')[:60]}", queue=item.get('project', ''))
    _notify_ticket_event(
        item, "claimed",
        actor=(item.get("claimed_by"), item.get("claimed_session_id")),
    )
    return topics.claim_context(item, data["items"])


def _handback_unlocked(data: Dict[str, Any], it: Dict[str, Any]) -> Dict[str, Any]:
    """Return the held sent-back ticket as this claim (idempotent); the release
    clock restarts once, at the first hand-back."""
    sb = it["sent_back"]
    now = _now_iso()
    if not sb.get("handed_back_at"):
        sb["handed_back_at"] = now
        it["updated_at"] = now
        _append_history(it, "handback", by=_by("system"), at=now,
                        reason="sent-back claim handed back before any new ticket")
        _save_unlocked(data)
    age = _age_min(sb.get("at"))
    _log("CLAIM", f"{it.get('ref', '?')} by {str(it.get('claimed_by') or '')[:16]} "
                  f"(handback: sent back {age}m ago)", queue=it.get("project", ""))
    out = dict(it)
    out["handed_back"] = True
    return out


def claim_by_ref(
    ref: str,
    session_id: str,
    session_uuid: str = "",
    *,
    honor_stop: bool = False,
) -> Optional[Dict[str, Any]]:
    """Atomically claim a specific ticket by its ref (e.g. 'CCC-42').

    Returns the claimed item, None if the ref doesn't exist, or the stop
    result when the worker CLI requests ``honor_stop`` and was released.
    Raises ValueError if the ticket is already in_progress or closed.
    """
    if not session_id:
        raise ValueError("session_id is required")
    from . import config, workers
    config.require_work_queue(_project_from_ident(ref))
    _verify_worker_live(session_id, session_uuid)
    with workers.claim_stop_lock(session_id):
        if honor_stop and workers.consume_claim_stop(session_id):
            return {"stop": True}
        return _claim_by_ref_locked(ref, session_id, session_uuid)


def _claim_by_ref_locked(ref: str, session_id: str, session_uuid: str) -> Optional[Dict[str, Any]]:
    from . import config

    backend = _github_backend_for_project(_project_from_ident(ref))
    if backend is not None:
        if is_session_agent(session_id, session_uuid):   # WT-219
            held = [h for h in _reverify_held_claims(worker_active_claims(
                session_id, _project_from_ident(ref))) if not h.get("sent_back")]
            if held:
                _raise_claim_refused(held, session_id)
        item = backend.claim_by_ref(ref, session_id, session_uuid=session_uuid)
        if item:
            _log("CLAIM", f"{item.get('ref', '?')} by {session_id[:16]} — {item.get('title') or item.get('note', '')[:60]}", queue=item.get('project', ''))
            _notify_ticket_event(
                item, "claimed",
                actor=(item.get("claimed_by"), item.get("claimed_session_id")),
            )
        return item
    real_sid = _coerce_session_uuid(session_uuid) or _coerce_session_uuid(session_id)
    dependencies = _dependency_snapshot(ident=ref)
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ref)
        item = next((it for it in data["items"] if it.get("ref") == ref), None)
        if item is None:
            return None
        # Recheck inside the store transaction: a concurrent kind conversion
        # may have detached this ticket after the entry check above.
        config.require_work_queue(item.get("project", ""))
        if supervision_owns(item):
            raise ValueError("ticket retains same-session takeover ownership")
        status = item.get("status", "open")
        sb_held = _sent_back_held_unlocked(data["items"], str(session_id),
                                           str(real_sid or ""), item.get("project"))
        if sb_held:  # WT-34
            if any(item is h for h in sb_held):
                return _handback_unlocked(data, item)
            _raise_sent_back_refused(sb_held[0], session_id)
        if status != "open":
            raise ValueError(f"{ref} is not open (status={status})")
        if item.get("duplicate_of"):   # WT-49: an open follower is not work
            raise ValueError(f"{ref} follows duplicate original {item['duplicate_of']}; "
                             "clear the link before independent work")
        topics.check_claim(item, data["items"])
        state, bref = blocker_verdict(item, _refs_index(data["items"] + dependencies))
        if state != "ok":
            raise ValueError(f"{ref} waits on {bref} ({state})")
        _group_claim_check_unlocked(data["items"] + dependencies, item)   # WT-33
        reserved = _affinity_gate_unlocked(item, str(session_id), str(real_sid or ""), time.time())
        if reserved:
            raise ValueError(reserved)
        # WT-28: in-lock worker-or-session exclusivity on every claim path.
        held_now = _held_unlocked(data["items"], str(session_id), str(real_sid or ""),
                                  item.get("project"))
        if held_now:
            _raise_claim_refused(held_now, session_id)
        item["status"] = "in_progress"
        item["claimed_by"] = str(session_id)
        item["claimed_machine"] = machine_tag()
        item.pop("resume", None)  # WT-30: evidence belongs to the previous claim
        _clear_sent_back_unlocked(item)
        if real_sid:
            item["claimed_session_id"] = real_sid
        item["claimed_at"] = _now_iso()
        item["updated_at"] = item["claimed_at"]
        gfields = _stamp_claim_unlocked(item, data["items"], "claim_by_ref", item["claimed_at"])
        _append_history(item, "claim", by=_by("worker", str(session_id), str(real_sid or "")),
                        at=item["claimed_at"], **gfields)
        item["claim_proc"] = _claim_proc_for(session_id, real_sid or "")
        _bind_pending_unlocked(item, str(session_id), str(real_sid or ""), item["claimed_at"])
        _save_unlocked(data)
    _log("CLAIM", f"{item.get('ref', '?')} by {session_id[:16]} — {item.get('title') or item.get('note', '')[:60]}", queue=item.get('project', ''))
    _notify_ticket_event(
        item, "claimed",
        actor=(item.get("claimed_by"), item.get("claimed_session_id")),
    )
    return topics.claim_context(item, data["items"])


def peek_next(
    project: Optional[str] = None,
    lane: Optional[str] = None,
    item_types: Optional[List[str]] = None,
    worker_model: Optional[str] = None,
) -> Optional[Dict[str, Any]]:
    """Return a copy of the next claimable open item without claiming it.

    Uses the same smart sort as claim_next (priority → type → age).
    Returns None when nothing is open and claimable."""
    from copy import deepcopy
    from . import config
    if config.is_tracker(project):
        return None
    backend = _github_backend_for_project(project)
    if backend is not None:
        return backend.peek_next(lane=lane, item_types=item_types)
    proj = _norm_project(project) if project else None
    candidates = _indexed_local_candidates(
        proj, lane=lane, item_types=item_types, worker_model=worker_model,
    )
    if candidates is not None:
        return candidates[0] if candidates else None
    dependencies = _dependency_snapshot(project=proj)
    with _FileLock(_lock_path()):
        data = _load_unlocked(readonly=True)
        candidates = _claim_candidates(
            data["items"], all_items=data["items"] + dependencies,
            project=proj, lane=lane, item_types=item_types,
            worker_model=worker_model,
        )
        return deepcopy(candidates[0]) if candidates else None


def floor_routed_candidates(
    project: str,
    queue_model: str,
    item_types: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """Claimable open tickets whose ``model_floor`` ``queue_model`` does not
    meet, in claim order (WT-10). The reconciler spawns one floor-model
    run-once worker per entry. File-backed queues only; a GitHub-backed queue
    returns [] (its backend has no floor filter)."""
    if _github_backend_for_project(project) is not None:
        return []
    proj = _norm_project(project)
    from . import config

    def above_model(data: Dict[str, Any]) -> List[Dict[str, Any]]:
        view = _memo_view(data, "project+status")
        rows = data["items"] if view is None else view.get((proj, "open"), ())
        return [
            it for it in rows
            if it.get("project") == proj and it.get("status") == "open"
            and it.get("model_floor")
            and not config.model_meets_floor(queue_model, it["model_floor"])
        ]

    # Read-only snapshot: the reconciler calls this once per queue per tick,
    # and a private copy each time was ~4 s of CPU (WT-12). Almost no queue has
    # a ticket above its model, so answer that before resolving dependencies.
    if not above_model(_load_unlocked(readonly=True)):
        return []
    dependencies = _dependency_snapshot(project=proj, fresh=False)
    with _FileLock(_lock_path()):
        data = _load_unlocked(readonly=True)
        every = _claim_candidates(
            above_model(data), project=proj, item_types=item_types,
            all_items=data["items"] + dependencies,
        )
        return [dict(it) for it in every]


def _normalize_resolution(resolution: Any) -> Optional[Dict[str, Any]]:
    """Coerce a resolution into the stored shape, or None when empty.

    Accepts a bare string (treated as the summary) or a dict with any of
    ``summary`` / ``commit`` / ``no_code`` / ``caveats`` / ``follow_ups`` /
    ``unresolved`` / ``session_id`` / ``engine`` / ``transcript_path`` /
    ``machine``. The last four attribute the close to the session and
    machine that did the work, so CCC's ``ccc shipped``/``ccc brief`` can
    resolve "session X on node Y" even for an ephemeral queue-worker
    sandbox whose transcript never lands on the local machine. List fields
    are coerced to lists of clipped strings; empty fields are dropped.
    Returns None when nothing meaningful was supplied (so close stays
    back-compatible)."""
    if resolution is None:
        return None
    if isinstance(resolution, str):
        resolution = {"summary": resolution}
    if not isinstance(resolution, dict):
        return None
    out: Dict[str, Any] = {}
    summary = _clip(resolution.get("summary", ""), 4000)
    if summary:
        out["summary"] = summary
    commit = _clip(resolution.get("commit", ""), 128)
    if commit:
        out["commit"] = commit
    if resolution.get("no_code") is True:
        out["no_code"] = True
    for field, max_len in (
        ("session_id", 128),
        ("engine", 32),
        ("transcript_path", 1024),
        ("machine", 16),
        ("superseded_by", 256),
    ):
        val = _clip(resolution.get(field, ""), max_len)
        if val:
            out[field] = val
    if resolution.get("watches"):
        out["watches"] = [dict(w) for w in resolution["watches"]]
    for field in ("caveats", "follow_ups", "unresolved"):
        raw = resolution.get(field)
        if raw is None:
            continue
        if isinstance(raw, str):
            raw = [raw]
        vals = [_clip(v, 4000) for v in raw if str(v or "").strip()]
        if vals:
            out[field] = vals
    # Acknowledgements (see ``ack_resolution``) live alongside their list as
    # ``<field>_ack``; carry them through so re-normalizing a stored
    # resolution doesn't silently un-acknowledge every chip a human cleared.
    for field in ("caveats", "follow_ups", "unresolved"):
        acks = resolution.get(f"{field}_ack")
        if isinstance(acks, dict) and acks and out.get(field):
            out[f"{field}_ack"] = {
                str(k): v for k, v in acks.items()
                if str(k).isdigit() and int(k) < len(out[field])
            }
            if not out[f"{field}_ack"]:
                out.pop(f"{field}_ack")
    return out or None


def backfill_session_id(ident: Any, session_id: str) -> Optional[Dict[str, Any]]:
    """Record a worker's real cloud session UUID on the ticket it holds.

    A WatchTower worker claims with its non-UUID worker_id, so ``claimed_by`` is
    e.g. ``ccc-fbbe9e53`` and ``claimed_session_id`` starts empty. The worker's
    actual session UUID is only knowable once its engine process has started and
    written its log, so WT backfills it into workers.json later. This propagates
    that UUID onto the in_progress ticket so any consumer (e.g. CCC's queue
    health) can resolve the worker to a reachable session instead of treating it
    as unresolvable ("WAITING"/"STUCK" despite a live worker).

    Only writes when the item is in_progress and the field is empty/different —
    idempotent and a no-op once set. Returns the item, or None if not found."""
    real = _coerce_session_uuid(session_id)
    if not real:
        return None
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident)
        for it in data["items"]:
            if _matches(it, ident):
                if it.get("status") != "in_progress":
                    return it
                if it.get("claimed_session_id") == real:
                    return it
                it["claimed_session_id"] = real
                it["updated_at"] = _now_iso()
                _save_unlocked(data)
                return it
    return None


def claim_expect_holds(item: Dict[str, Any], expect: Any) -> bool:
    """WT-39: may a write fenced on ``expect`` go ahead against ``item`` (the
    fresh read)? Only if ``expect`` is a dict naming a claim (a claimer or a
    session) and every field still matches. A malformed or identity-less
    fence cannot tell one claim from another, so it refuses."""
    if not isinstance(expect, dict):
        return False
    if not (expect.get("claimed_by") or expect.get("claimed_session_id")):
        return False
    return all(item.get(k) == v for k, v in expect.items())


def update_status(
    ident: Any,
    status: str,
    session_id: str = "",
    session_uuid: str = "",
    resolution: Any = None,
    quiet: bool = False,
    require_status: Optional[str] = None,
    reason: str = "",
    expect_owner: str = "",
    by_kind: str = "worker",
    hold_review: str = "",
    extras: Optional[Dict[str, Any]] = None,
    answer_fate: str = "handoff",
    orphan: Optional[Dict[str, str]] = None,
    close_owner: str = "",
    group_force: bool = False,
    expect: Optional[Dict[str, Any]] = None,
    close_contract: Optional[Dict[str, Any]] = None,
    release_expect: Optional[Dict[str, Any]] = None,
    private_review: str = "",
) -> Optional[Dict[str, Any]]:
    """``close_contract``: a ``conditional_closes`` request for a close. Store
    identity, the observed question and the idempotency key are checked under
    this write's lock, and the receipt is saved with the close. Refuses to run
    on a remote backend or without a real lock.

    ``expect`` (WT-39): fields the current item must still carry, checked
    alongside ``require_status`` (on GitHub, against the fresh read under the
    body lock); a mismatch, or a fence naming no claimer and no session
    (``claim_expect_holds``), makes the write a no-op returning None. The orphan
    sweep passes the claim identity it judged dead, so a claim taken over
    since -- e.g. by a live worker on another host -- is never reopened.

    ``group_force`` (WT-33 D9): taking a closed group child out of
    ``closed`` while its parent integrates raises ``GroupChildLocked`` unless
    set, which invalidates that integration in the same write. A group parent
    never moves through here (its plan and integration own its status); a
    group child claimed here passes the group claim check.

    ``close_owner`` (WT-34): run the close-ownership guard
    (``_close_owner_guard_unlocked``) in the lock for ANY target status -- the
    failed-gate reopen of a worker-attributed close passes it. ``expect_owner``
    is the same guard, applied only when ``status == "closed"``.

    ``orphan`` (WT-30): ``{"session_id", "claimed_by"}`` of the claim the
    orphan sweep is displacing; recorded on the reopen event so a later resume of
    that session can be told to STOP even after a fresh worker re-claims.

    ``answer_fate`` (WT-28): what a reopen does with a ticket's
    ``pending_answer``: ``handoff`` keeps it as ``handed_off`` for the next
    claimer, ``discard`` (forced release/reopen) drops it to history.

    ``hold_review`` (close only, WT-5): land the ticket in ``in_review``
    instead of ``closed`` -- the same close bookkeeping runs, but it does not
    count as done until ``accept``. ``extras`` are extra ticket fields
    (gate results) written in the same locked step.

    ``require_status``, when set, makes this a compare-and-swap: the
    transition is only applied if the item's *current* status (read fresh,
    inside the lock) still matches. Without it, a caller that decided to
    transition an item based on a stale snapshot (e.g. the orphan-ticket
    reconciler, which reads ``list_items()`` before deciding) can clobber a
    legitimate concurrent transition — e.g. reopening a ticket that was
    closed a moment after the snapshot was taken (OPS-72).

    ``expect_owner``, when set (close path only), makes the close refuse to
    re-close an already-closed ticket or close a live claim owned by a
    different worker, raising ``ValueError``. This is the
    durable stop for reap-induced duplicate work: a worker reaped mid-ticket
    (idle past the prompt-cache TTL) gets its claim reopened and re-drained by
    a fresh worker; when the reaped session later resumes from checkpoint with
    stale context and tries to close, the ticket is already closed by the fresh
    worker, so this guard refuses and tells it the work is a duplicate — rather
    than silently re-closing and overwriting the real resolution (observed:
    CCC-502 closed twice, once by the reaped session after the fresh worker had
    already fixed and closed it). A worker also cannot close another worker's
    still-open claim. ``expect_owner`` is left empty by non-worker closes
    (e.g. dedup-close by ref) so those are unaffected. The same guard is
    forwarded to GitHub-backed queues.

    ``reason`` (optional) is recorded on the appended ``history`` entry, e.g.
    the orphan-ticket sweep passes "worker gone" for a reopen.

    ``by_kind`` selects the actor recorded on the appended history entry;
    worker-driven transitions keep the default "worker", while human triage
    verbs (``reopen``) pass "human" so the timeline attributes the event
    correctly. Ignored by the GitHub backend's history mirroring."""
    if status not in VALID_STATUSES:
        raise ValueError(f"status must be one of {VALID_STATUSES}")
    from . import config
    if status == "in_progress":
        config.require_work_queue(_project_from_ident(ident))
    backend = _github_backend_for_project(_project_from_ident(ident))
    conditional = None
    if close_contract is not None:
        from . import conditional_closes as conditional
        if status != "closed" or backend is not None:
            raise conditional.Unsupported("conditional closes need a local close")
    if backend is not None:
        item = backend.update_status(
            ident,
            status,
            session_id=session_id,
            session_uuid=session_uuid,
            resolution=resolution,
            reason=reason,
            expect_owner=expect_owner,
            require_status=require_status,
            expect=expect,
            **({"release_expect": release_expect, "extras": extras} if release_expect is not None else {}),
        )
        if item:
            verbs = {"open": "REOPEN", "in_progress": "CLAIM", "closed": "CLOSE"}
            verb = verbs.get(status, status.upper())
            summary = ""
            if status == "closed":
                res = item.get("resolution") or {}
                if isinstance(res, dict):
                    summary = res.get("summary", "")
                elif isinstance(res, str):
                    summary = res
            detail = f"{item.get('ref', '?')} — {summary or item.get('title') or item.get('note', '')[:60]}"
            if status == "closed" and item.get("token_usage"):
                from . import usage
                detail += " — " + usage.summary(item)
            if not quiet:
                _log(verb, detail, queue=item.get('project', ''))
        return item
    replacement = _supersession_ref(resolution) if status == "closed" else ""
    dependencies = _dependency_snapshot(refs=[replacement], transitive=True) if replacement else []
    real_sid = _coerce_session_uuid(session_uuid) or _coerce_session_uuid(session_id)
    with _FileLock(_lock_path()) as status_lock:
        if conditional is not None:
            if status_lock._fh is None:
                raise conditional.Unsupported("source write lock unavailable")
            conditional.check_store_unlocked(_resolve_store_path(), close_contract["expected_store_id"])
        data = _load_ticket_unlocked(ident, strict=conditional is not None, complete=bool(replacement))
        for it in data["items"]:
            if _matches(it, ident):
                if conditional is not None:
                    conditional.prepare_unlocked(it, close_contract)
                if require_status is not None and it.get("status") != require_status:
                    return None
                if expect is not None and not claim_expect_holds(it, expect):
                    return None
                if release_expect is not None and (it.get("status") != "awaiting_release"
                        or it.get("release_wait") != release_expect):
                    return None
                if release_expect is not None and status == "closed" and effective_gates(it):
                    return None
                # Ownership guard for close (see expect_owner docstring). Runs
                # inside the lock against the fresh item, so it's race-free with
                # a concurrent close by the fresh worker that re-drained the
                # ticket after a reap, and with a replacement claim that lands
                # while a failing gate runs (WT-34).
                owner = close_owner or (expect_owner if status == "closed" else "")
                if private_review:
                    from . import eve_delivery
                    if status_lock._fh is None or status != "closed" or hold_review or not owner:
                        raise ValueError("Invalid private close transition.")
                    proof = eve_delivery.worker_review(_db_path().with_suffix(".eve-delivery.json"),
                                                       it, resolution, private_review, owner)
                    # Only a verified private-completion wait may be settled
                    # by a reviewer other than the parked worker.
                    _append_history(it, "private_review", by=_by("worker", owner, str(real_sid or "")),
                                    key=private_review, proof=proof)
                if not private_review or it.get("status") != PARKED_STATUS:
                    _close_owner_guard_unlocked(it, ident, owner, str(real_sid or ""))
                if group_role(it) == "parent":
                    raise ValueError(
                        f"{it.get('ref')} is a group parent: its status moves only through its "
                        f"plan and integration (`wt group show {it.get('ref')}`)")
                if status == "in_progress":
                    config.require_work_queue(it.get("project", ""))
                    topics.check_claim(it, data["items"])
                    _group_claim_check_unlocked(data["items"], it)
                if it.get("duplicate_of"):
                    raise ValueError(f"{it.get('ref', ident)} follows duplicate original {it['duplicate_of']}; clear the link before changing status")
                if replacement:
                    if group_role(it):
                        raise ValueError(f"{it['ref']} is a plan-group member; detach it before superseding it")
                    replacement, = _validate_blocked_by(data["items"] + dependencies, it["ref"], [replacement])
                _group_child_change_unlocked(data["items"], it, status, group_force)
                if status in ("open", "closed"):
                    it.pop("release_wait", None)
                    it.pop("release_sweep", None)
                gfields: Dict[str, Any] = {}
                it["status"] = status
                now = _now_iso()
                it["updated_at"] = now
                if status != "in_progress" or session_id:
                    it.pop("resume", None)  # WT-30: claim left/replaced
                    _clear_sent_back_unlocked(it)
                if status == "closed":
                    _clear_parked_unlocked(it)
                    it.pop("sent_back_released", None)
                if status == "in_progress" and session_id:
                    it["claimed_by"] = str(session_id)
                    it["claimed_machine"] = machine_tag()
                    it["claimed_at"] = now
                    if real_sid:
                        it["claimed_session_id"] = real_sid
                    it["claim_proc"] = _claim_proc_for(session_id, real_sid or "")
                    gfields = _stamp_claim_unlocked(it, data["items"], "update_status", now)
                    _append_history(it, "claim", by=_by("worker", str(session_id), str(real_sid or "")),
                                    at=now, **gfields)
                if status == "closed" and not hold_review:
                    _drop_claim_proc_unlocked(it)   # hold_review keeps it (WT-30)
                if status == "closed":
                    it["closed_at"] = now
                    _clear_block(it)
                    # Attribute the close so a worker that closed by ref
                    # (without a prior claim) still gets credited.
                    if session_id:
                        it["closed_by"] = str(session_id)
                        it["closed_machine"] = machine_tag()
                        # Backfill claimed_by on a never-claimed ticket so
                        # consumers that attribute by claimant (wt find, the
                        # dashboard's in-progress column) don't show a blank.
                        # Never overwrites a real claimant (WT-81).
                        if not it.get("claimed_by") and not config.is_tracker(it.get("project", "")):
                            it["claimed_by"] = str(session_id)
                            it["claimed_machine"] = it["closed_machine"]
                            if real_sid and not it.get("claimed_session_id"):
                                it["claimed_session_id"] = real_sid
                    elif it.get("claimed_by"):
                        it["closed_by"] = it["claimed_by"]
                        if it.get("claimed_machine"):
                            it["closed_machine"] = it["claimed_machine"]
                    # Record HOW it was fixed — the trust-layer signal. Optional:
                    # absent resolution leaves the item without the key.
                    norm = _normalize_resolution(resolution)
                    if replacement:
                        norm["superseded_by"] = replacement
                    elif isinstance(it.get("resolution"), dict):
                        it["resolution"].pop("superseded_by", None)
                    close_machine = it.get("closed_machine") or machine_tag()
                    close_sid = real_sid or it.get("claimed_session_id") or ""
                    if norm is not None:
                        norm.setdefault("machine", close_machine)
                        if close_sid:
                            norm.setdefault("session_id", close_sid)
                        it["resolution"] = norm
                    _append_history(
                        it,
                        "close",
                        by=_by(
                            "human" if conditional is not None else "worker",
                            str(session_id or it.get("closed_by") or ""),
                            str(real_sid or ""),
                            close_machine,
                        ),
                        at=now,
                        resolution=norm,
                    )
                    if hold_review:
                        it["status"] = "in_review"
                        it["closed_at"] = None
                        it["gate_pending"] = hold_review
                        if hold_review == "verify":
                            # WT-24: the supervision key for the verifier stage;
                            # closed_at is cleared here so it cannot serve.
                            if it.get("verifier"):
                                it["verifier_history"] = (
                                    list(it.get("verifier_history") or [])
                                    + [it["verifier"]])[-10:]
                                it.pop("verifier", None)
                            it["verify_cycle"] = int(it.get("verify_cycle") or 0) + 1
                        _append_history(it, "in_review", by=_by("system"), at=now,
                                        reviewer=hold_review,
                                        **({"verify_cycle": it["verify_cycle"]}
                                           if hold_review == "verify" else {}))
                if extras:
                    it.update(extras)
                if status == "open":
                    it["claimed_by"] = None
                    it["claimed_machine"] = None
                    it["claimed_at"] = None
                    it["closed_at"] = None
                    _drop_claim_proc_unlocked(it)
                    # Back to the pool: the stale close attribution and
                    # resolution must not survive on a claimable ticket
                    # (parity with the GitHub backend's reopen, which pops
                    # closed_by/closed_at/resolution_* from the body meta).
                    it.pop("closed_by", None)
                    it.pop("closed_machine", None)
                    it.pop("resolution", None)
                    it.pop("gate_pending", None)
                    # Keep claimed_session_id: reopening drops the claim *lock*
                    # (so a new worker can claim) but preserves the handle to the
                    # session that last worked this ticket, so `wt discuss` can
                    # still resume that context for a follow-up. A re-claim with a
                    # real session id overwrites it in claim_next.
                    # reopening drops any block — it's back in the pool
                    _clear_block(it)
                    it.pop("parked", None)
                    # WT-163: a release reopen is the live check of built
                    # work; an unready readiness would hide it from every claim.
                    if release_expect is not None and it.get("readiness") in UNCLAIMABLE_READINESS:
                        it["readiness"] = "ready"
                    _reopen_pending_unlocked(it, now, answer_fate, reason)
                    _orphan_fields = ({
                        "orphan": True,
                        "displaced_session_id": str((orphan or {}).get("session_id") or ""),
                        "displaced_claimed_by": str((orphan or {}).get("claimed_by") or ""),
                    } if orphan else {})
                    _append_history(it, "reopen", by=_by(by_kind, str(session_id or ""), str(real_sid or "")), at=now, reason=_clip(reason, 4000), **_orphan_fields)
                _save_unlocked(data)
                if status == "closed" or (status == "open" and answer_fate == "discard"):
                    _supersede_outbox(it.get("ref"))
                verbs = {"open": "REOPEN", "in_progress": "CLAIM", "closed": "CLOSE"}
                verb = "REVIEW" if it.get("status") == "in_review" else verbs.get(status, status.upper())
                summary = ""
                if status == "closed":
                    res = it.get("resolution") or {}
                    if isinstance(res, dict):
                        summary = res.get("summary", "")
                    elif isinstance(res, str):
                        summary = res
                detail = f"{it.get('ref', '?')} — {summary or it.get('title') or it.get('note', '')[:60]}"
                if status == "closed" and it.get("token_usage"):
                    from . import usage
                    detail += " — " + usage.summary(it)
                # ``quiet`` suppresses this primitive transition line when the
                # caller emits its own higher-level log for the same event (e.g.
                # the orphan sweep logs REQUEUE and owns the single line — see
                # requeue_orphaned_tickets), avoiding a duplicate REOPEN.
                if not quiet:
                    _log(verb, detail, queue=it.get('project', ''))
                return it
    return None


# --- Acceptance gates (WT-5) -------------------------------------------------
# A gate list is ordered; kinds: ``cmd:<command>`` (WT runs it in the ticket's
# repo at the closing commit -- the worker cannot self-report a pass),
# ``review`` / ``review:<target>`` (the submitter, or <target>, must
# ``wt accept`` / ``wt reject``), ``verify`` (an independent verifier session
# checks the ticket's ``accept`` line -- or its text -- and files its verdict
# with ``wt verdict``, never through the worker). cmd gates run first, then
# verify, then review; each later stage fires only once the earlier ones pass.
GATE_OUTPUT_TAIL = 2000
GATE_CMD_TIMEOUT_S = 900


def validate_gates(gates: Any) -> List[str]:
    """Normalise a gate list (or a comma-free list of strings); raises
    ValueError on an unknown kind or an empty ``cmd:``."""
    if isinstance(gates, str):
        gates = [gates]
    out: List[str] = []
    for raw in gates or []:
        g = str(raw or "").strip()
        if not g:
            continue
        if g.startswith("cmd:"):
            if not g[4:].strip():
                raise ValueError("gate 'cmd:' needs a command, e.g. cmd:pytest -q")
            g = "cmd:" + g[4:].strip()
        elif g.startswith("plan:"):
            if not g[5:].strip():
                raise ValueError("gate 'plan:' needs a model, e.g. plan:claude-opus-5-5")
            g = "plan:" + g[5:].strip()
        elif g not in ("review", "verify", "plan") and not (
            g.startswith("review:") and g[7:].strip()
        ):
            raise ValueError(
                f"unknown gate {g!r}: use cmd:<command>, plan, plan:<model>, "
                f"verify, review or review:<target>"
            )
        out.append(g)
    return out


def effective_gates(item: Dict[str, Any]) -> List[str]:
    """Per-ticket ``gates`` override the queue's ``wt config --gate`` list."""
    if item.get("gates") is not None:
        return list(item.get("gates") or [])
    try:
        from . import config as _config
        return list(_config.gates(str(item.get("project") or "")))
    except Exception:
        return []


# --- Plan stage (WT-11) ------------------------------------------------------
# ``plan`` / ``plan:<model>`` gate: BEFORE the build, a planner session (role
# ``planner``, WT-14) writes a plan onto the ticket, a spawned plan reviewer
# (role ``plan_reviewer``, a different family by default) accepts or rejects it,
# and the build worker gets the accepted plan. A rejected plan is revised up to
# PLAN_MAX_REVISIONS times; the ticket blocks only if they still disagree. No
# human step. State lives on ``item["plan"]``:
#   {status: planning|reviewing|discussing|accepted|blocked|failed, round, text,
#    version, accepted_version, discussion: {status, round, objections, ...},
#    reviews: [{round, accepted, reasons, by, at}], planner: {...}, reviewer: {...}}
PLAN_MAX_REVISIONS = 2
# WT-26: after the FIRST rejection the planner and reviewer talk directly
# (status ``discussing``, state in ``plan["discussion"]``); up to this many
# discussion rounds (one per reviewer rejection) before a bounded human block.
PLAN_DISCUSSION_ROUNDS = 3
PLAN_DISCUSSION_MAX_NUDGES = 3


def plan_gate(item: Dict[str, Any]) -> Optional[str]:
    """None when the ticket has no plan gate; else the gate's planner model
    ("" when the gate is a bare ``plan``). A group child never plans alone,
    and a group parent plans only once sealed (WT-33)."""
    grp = item.get("group") if isinstance(item.get("group"), dict) else None
    if grp:
        if grp.get("role") == "child":
            return None
        if grp.get("role") == "parent" and not grp.get("sealed"):
            return None
    for g in effective_gates(item):
        if g == "plan":
            return ""
        if g.startswith("plan:"):
            return g[5:].strip()
    return None


def plan_pending(item: Dict[str, Any]) -> bool:
    """True while a plan-gated ticket's plan has not settled (not yet started,
    planning, reviewing, or blocked on a human): no build worker may claim it.
    ``accepted`` and ``failed`` (the build proceeds, loudly) release it."""
    if plan_gate(item) is None:
        return False
    return (item.get("plan") or {}).get("status", "") not in ("accepted", "failed")


def _plan_update(ident: Any, fn) -> Optional[Dict[str, Any]]:
    """Run ``fn(item, plan)`` under the store lock; one save. ``fn`` returning
    ``"skip"`` leaves the store untouched and returns None (a failed CAS)."""
    if _github_backend_for_project(_project_from_ident(ident)) is not None:
        from . import github_pipeline

        def _gh(it):
            plan = dict(it.get("plan") or {})
            if fn(it, plan) == "skip":
                return "skip"
            it["plan"] = plan
        return github_pipeline.mutate(ident, _gh)
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident)
        for it in data["items"]:
            if _matches(it, ident):
                plan = dict(it.get("plan") or {})
                if fn(it, plan) == "skip":
                    return None
                it["plan"] = plan
                it["updated_at"] = _now_iso()
                _save_unlocked(data)
                return it
    return None


def plan_start(ident: Any) -> Optional[Dict[str, Any]]:
    """Begin planning (idempotent: a ticket already past ``planning`` keeps its
    state). Returns the item with ``item["plan"]``; ``item["_plan_started"]``
    is True only when this call started a fresh round the caller must spawn a
    planner for."""
    fresh = []

    def _do(it, plan):
        if plan.get("status") in ("planning", "reviewing", "discussing", "accepted", "failed", "blocked"):
            return
        if group_role(it) == "parent" and not (it.get("group") or {}).get("sealed"):
            return   # WT-33: a group is planned only once its membership is sealed
        plan.update(status="planning", round=1, text="", reviews=[])
        if group_role(it) == "parent":
            plan["membership_version"] = group_mv(it)
        _append_history(it, "plan_start", by=_by("system"), at=_now_iso())
        fresh.append(True)

    item = _plan_update(ident, _do)
    if item is not None:
        item = dict(item, _plan_started=bool(fresh))
    return item


def plan_set_role(ident: Any, role: str, info: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Record which planner/reviewer (engine/model/source/worker) was spawned.
    During an active discussion the new session also becomes the participant."""
    def _do(it, plan):
        plan[role] = dict(info)
        disc = plan.get("discussion")
        if disc and disc.get("status") == "active" and info.get("worker_id"):
            disc["participants"] = dict(disc.get("participants") or {},
                                        **{role: info["worker_id"]})
            plan["discussion"] = disc
    return _plan_update(ident, _do)


def plan_fail(ident: Any, reason: str) -> Optional[Dict[str, Any]]:
    """The plan stage could not run (e.g. blocked model, engine missing): the
    build proceeds without a plan, loudly (history event)."""
    def _do(it, plan):
        plan.update(status="failed", reason=_clip(reason, 1000))
        _append_history(it, "plan_failed", by=_by("system"), at=_now_iso(),
                        text=_clip(reason, 500))
    return _plan_update(ident, _do)


PLAN_TEXT_MAX = 24000


def plan_submit(ident: Any, text: str, by: str = "planner",
                expect_mv: Optional[int] = None) -> Optional[Dict[str, Any]]:
    """The planner files (or revises) the plan; moves to ``reviewing``. Each
    submission is a new ``version``; during a discussion (WT-26) the amended
    plan goes back to the same reviewer for an explicit verdict on it.

    A group parent (WT-33 D3) takes ``## Shared`` + one ``## Section: <REF>``
    per member (``_split_group_plan``) under ``expect_mv`` (fenced)."""
    text = str(text or "").strip()
    if not text:
        raise ValueError("plan text is empty")
    current = get(ident)
    is_parent = current is not None and group_role(current) == "parent"
    if not is_parent and len(text) > PLAN_TEXT_MAX:
        # Clipping silently stored a plan cut mid-sentence (OPS-1300) that the
        # reviewer then judged as if complete; make the planner condense it.
        raise ValueError(f"plan text is {len(text)} chars, over the {PLAN_TEXT_MAX} "
                         f"limit; condense it (keep test and rollout sections) and resubmit")
    if current is None:
        return None
    if is_parent:
        _group_fence_mv(current, expect_mv)
        _split_group_plan(text, list(current["group"].get("members") or []),
                          (current.get("plan") or {}).get("sections") or {})
    if (current.get("plan") or {}).get("status") not in ("planning", "discussing"):
        raise ValueError(f"{current.get('ref', ident)} is not waiting for a plan "
                         f"(plan status {(current.get('plan') or {}).get('status') or 'none'})")

    def _do(it, plan):
        if plan.get("status") not in ("planning", "discussing"):   # #9: recheck in the lock
            raise ValueError(f"{it.get('ref', ident)} is not waiting for a plan "
                             f"(plan status {plan.get('status') or 'none'})")
        if it.get("pipeline_local"):
            from . import github_pipeline
            github_pipeline.fence_stale_stage(it, str(by))
        stored = _clip(text, 24000)
        if is_parent:
            _group_fence_mv(it, expect_mv)
            stored, sections = _split_group_plan(
                text, list(it["group"].get("members") or []), plan.get("sections") or {})
            plan["sections"] = sections
            plan["membership_version"] = group_mv(it)
        disc = plan.get("discussion")
        if not (disc and disc.get("status") == "active"):
            _plan_archive_role(plan, "reviewer")
        plan.update(status="reviewing", text=stored,
                    version=int(plan.get("version") or 0) + 1)
        disc = plan.get("discussion")
        if disc and disc.get("status") == "active":
            disc.update(awaiting="reviewer", nudges=0, updated_at=_now_iso())
            plan["discussion"] = disc
        _append_history(it, "plan", by=_by("system"), at=_now_iso(),
                        text=_clip(text, GROUP_PLAN_TEXT_MAX if is_parent else PLAN_TEXT_MAX),
                        round=plan.get("round", 1), version=plan["version"], planner=str(by),
                        **({"mv": group_mv(it)} if is_parent else {}))
    return _plan_update(ident, _do)


def _plan_archive_role(plan: Dict[str, Any], role: str) -> None:
    """Move a finished stage's role metadata into ``role_history`` so the next
    supervision key never adopts it (WT-24)."""
    info = plan.pop(role, None)
    if info:
        plan["role_history"] = (list(plan.get("role_history") or [])
                                + [dict(info, role=role)])[-10:]


def _plan_reachable(plan: Dict[str, Any]) -> bool:
    return bool((plan.get("planner") or {}).get("worker_id")
                and (plan.get("reviewer") or {}).get("worker_id"))


def plan_verdict(ident: Any, accepted: bool, reasons: str = "",
                 by: str = "plan-reviewer",
                 version_seen: Optional[int] = None, expect_mv: Optional[int] = None,
                 sections: Optional[List[str]] = None) -> Optional[Dict[str, Any]]:
    """The plan reviewer's verdict on plan ``version_seen`` (default: current).
    Accept -> ``accepted`` (records ``accepted_version``). The first reject
    with both roles reachable opens a planner<->reviewer discussion
    (``discussing``, WT-26); each further reject is another discussion round
    until PLAN_DISCUSSION_ROUNDS, then ``blocked`` with a recorded reason (the
    caller blocks the ticket for a human). Without reachable roles: back to
    ``planning`` (round + 1) while revisions remain, else ``blocked``.

    A group parent (WT-33 D4) is fenced on ``expect_mv``; a reject may name
    the rejected member ``sections`` (recorded in ``section_reviews``; any
    rejected section rejects the whole group plan)."""
    current = get(ident)
    if current is None:
        return None
    _group_fence_mv(current, expect_mv)
    if sections and group_role(current) != "parent":
        raise ValueError("--section applies only to a group parent's plan")
    if sections and accepted:
        raise ValueError("--section names rejected sections; use it with --reject")
    if (current.get("plan") or {}).get("status") != "reviewing":
        raise ValueError(f"{current.get('ref', ident)} has no plan under review "
                         f"(plan status {(current.get('plan') or {}).get('status') or 'none'})")

    def _do(it, plan):
        _group_fence_mv(it, expect_mv)
        if plan.get("status") != "reviewing":   # #9: recheck in the lock
            raise ValueError(f"{it.get('ref', ident)} has no plan under review "
                             f"(plan status {plan.get('status') or 'none'})")
        if it.get("pipeline_local"):
            from . import github_pipeline
            github_pipeline.fence_stale_stage(it, str(by))
        rnd = int(plan.get("round") or 1)
        version = int(plan.get("version") or rnd)
        if version_seen is not None and int(version_seen) != version:
            raise ValueError(f"verdict is for plan v{version_seen} but the ticket holds "
                             f"v{version}; review the current plan")
        rejected: List[str] = []
        if group_role(it) == "parent":
            members = list(it["group"].get("members") or [])
            canon = {m.upper(): m for m in members}
            for s in sections or []:
                if str(s).upper() not in canon:
                    raise ValueError(f"--section {s} is not a member of {it.get('ref')} "
                                     f"({', '.join(members)})")
                rejected.append(canon[str(s).upper()])
            now_r = _now_iso()
            plan["section_reviews"] = {
                m: {"version": version, "accepted": bool(accepted) or m not in rejected,
                    **({"reasons": _clip(reasons, 3000)} if m in rejected else {}),
                    "at": now_r}
                for m in members}
        plan["reviews"] = list(plan.get("reviews") or []) + [
            {"round": rnd, "version": version, "accepted": bool(accepted),
             "reasons": _clip(reasons, 3000), "by": str(by), "at": _now_iso(),
             **({"sections": rejected} if rejected else {})}]
        disc = plan.get("discussion") or None
        now = _now_iso()
        if accepted:
            plan.update(status="accepted", accepted_version=version)
            if disc:
                disc.update(status="agreed", awaiting="", updated_at=now,
                            reason=f"reviewer accepted v{version}")
        elif disc or _plan_reachable(plan):
            drnd = int((disc or {}).get("round") or 0) + 1
            disc = disc or {"started_at": now, "started_by": str(by), "messages": [],
                            "participants": {
                                "planner": plan["planner"]["worker_id"],
                                "reviewer": plan["reviewer"]["worker_id"]}}
            disc.update(round=drnd, objections=_clip(reasons, 3000), updated_at=now,
                        awaiting="planner", nudges=0)
            cap = int(plan.get("discussion_rounds", PLAN_DISCUSSION_ROUNDS))
            if drnd > cap:
                disc.update(status="escalated", awaiting="",
                            reason=f"no agreement after {cap} discussion rounds")
                plan["status"] = "blocked"
            else:
                disc["status"] = "active"
                plan["status"] = "discussing"
            plan["discussion"] = disc
        elif rnd > int(plan.get("revision_limit", PLAN_MAX_REVISIONS)):
            plan["status"] = "blocked"
        else:
            _plan_archive_role(plan, "planner")
            _plan_archive_role(plan, "reviewer")
            plan.update(status="planning", round=rnd + 1)
        _append_history(it, "plan_review", by=_by("system"), at=now,
                        passed=bool(accepted), text=_clip(reasons, 1000), round=rnd,
                        version=version)
    return _plan_update(ident, _do)


def plan_discuss(ident: Any, role: str, text: str,
                 expect_mv: Optional[int] = None) -> Optional[Dict[str, Any]]:
    """Record one peer message in the planner<->reviewer discussion (WT-26).
    The CLI forwards it to the counterpart; state only keeps the transcript
    (last 30) so a restart can re-deliver it. No state transition. Fenced on
    ``expect_mv`` for a group parent (WT-33)."""
    role = str(role or "").strip().lower()
    if role not in ("planner", "reviewer"):
        raise ValueError("role must be 'planner' or 'reviewer'")
    text = str(text or "").strip()
    if not text:
        raise ValueError("discussion message is empty")
    current = get(ident)
    if current is None:
        return None
    _group_fence_mv(current, expect_mv)
    plan = current.get("plan") or {}
    if not plan.get("discussion") or plan["discussion"].get("status") != "active":
        raise ValueError(f"{current.get('ref', ident)} has no active plan discussion")

    def _do(it, plan):
        _group_fence_mv(it, expect_mv)
        if (plan.get("discussion") or {}).get("status") != "active":
            raise ValueError(f"{it.get('ref', ident)} has no active plan discussion")
        disc = plan["discussion"]
        disc["messages"] = (list(disc.get("messages") or []) + [
            {"round": disc.get("round"), "from": role, "text": _clip(text, 3000),
             "at": _now_iso()}])[-30:]
        disc["updated_at"] = _now_iso()
        plan["discussion"] = disc
        _append_history(it, "plan_discussion", by=_by("system"), at=_now_iso(),
                        text=_clip(text, 1000), role=role, round=disc.get("round"))
    return _plan_update(ident, _do)


# A fallback reminder whose delivery the ledger has not settled yet holds off
# the next one; past this age (ledger row pruned / no sweep) it is ignored.
PLAN_REMINDER_PENDING_S = 3600.0


def plan_discussion_due(ident: Any, stale_s: float = 900.0) -> Optional[str]:
    """Read-only: the role a stalled active discussion is waiting on (silent
    for ``stale_s``), else None. None while a reminder's delivery is still
    awaiting its receipt (WT-31 D4: the ledger settles it)."""
    current = get(ident)
    if current is None:
        return None
    plan = current.get("plan") or {}
    disc = plan.get("discussion") or {}
    if disc.get("status") != "active" or not disc.get("awaiting"):
        return None
    pending = disc.get("reminder") if isinstance(disc.get("reminder"), dict) else {}
    if pending and time.time() - _iso_ts(pending.get("at")) < PLAN_REMINDER_PENDING_S:
        return None
    try:
        age = time.time() - datetime.fromisoformat(
            str(disc.get("updated_at") or plan.get("updated_at") or "").replace("Z", "+00:00")
        ).timestamp()
    except Exception:
        age = stale_s
    if age < stale_s:
        return None
    return str(disc["awaiting"])


def plan_discussion_reminder_sent(ident: Any, delivery_id: str,
                                  role: str = "") -> Optional[Dict[str, Any]]:
    """A fallback reminder went out and awaits its receipt (WT-31 D4): note
    the delivery so no second reminder is sent meanwhile. ``nudges`` is left
    alone -- only the ledger's confirmed handler counts a reminder."""
    def _do(it, plan):
        disc = dict(plan.get("discussion") or {})
        if disc.get("status") != "active":
            return "skip"
        disc["reminder"] = {"delivery_id": str(delivery_id), "role": str(role or ""),
                            "at": _now_iso()}
        plan["discussion"] = disc
    return _plan_update(ident, _do)


def plan_discussion_record_nudge(ident: Any, delivered: bool,
                                 reason: str = "",
                                 delivery_id: str = "") -> Optional[Dict[str, Any]]:
    """Record the outcome of a reminder to the awaited party (WT-29). A
    delivered reminder bumps ``nudges`` and blocks the plan once it exceeds
    PLAN_DISCUSSION_MAX_NUDGES; an undelivered one blocks right away with
    ``reason`` (nobody is there to remind) and leaves ``nudges`` alone.

    With ``delivery_id`` (the delivery ledger settling a sent reminder,
    WT-31 D4) it is a compare-and-swap on the pending reminder: a stale
    outcome (the discussion moved on, or another reminder is pending)
    returns None and changes nothing."""
    def _do(it, plan):
        disc = plan.get("discussion") or {}
        if disc.get("status") != "active":
            return "skip" if delivery_id else None
        pending = disc.get("reminder") if isinstance(disc.get("reminder"), dict) else {}
        if delivery_id and str(pending.get("delivery_id") or "") != str(delivery_id):
            return "skip"
        disc.pop("reminder", None)
        role = disc.get("awaiting")
        disc["updated_at"] = _now_iso()
        if delivered:
            disc["nudges"] = int(disc.get("nudges") or 0) + 1
            if disc["nudges"] <= PLAN_DISCUSSION_MAX_NUDGES:
                plan["discussion"] = disc
                return
            reason_txt = (f"{role} unresponsive after "
                          f"{PLAN_DISCUSSION_MAX_NUDGES} delivered reminders")
        else:
            reason_txt = reason or f"{role} unreachable"
        disc.update(status="escalated", reason=reason_txt)
        plan["status"] = "blocked"
        _append_history(it, "plan_discussion", by=_by("system"), at=_now_iso(),
                        text=reason_txt, role="system", round=disc.get("round"))
        plan["discussion"] = disc
    return _plan_update(ident, _do)


def plan_decide(ident: Any, decision: str, text: str = "", retries: int = 1,
                by: str = "human", session_id: str = "",
                expect_mv: Optional[int] = None) -> Optional[Dict[str, Any]]:
    """Human decision on a plan gate blocked by exhausted review (WT-25).

    ``accept`` settles the plan as ``accepted`` (``text``, when given, replaces
    the plan text); ``retry`` resumes planning with ``retries`` further review
    rounds. Either clears the human block (reopening a ticket that has no
    resumable session, like ``answer``) and is recorded in ``plan["decisions"]``
    and history. A free-text ``answer`` never does this implicitly."""
    decision = str(decision or "").strip().lower()
    if decision not in ("accept", "retry"):
        raise ValueError("plan decision must be 'accept' or 'retry'")
    if decision == "retry" and int(retries) < 1:
        raise ValueError("retries must be at least 1")
    current = get(ident)
    if current is None:
        return None
    _group_fence_mv(current, expect_mv)
    cur_status = (current.get("plan") or {}).get("status")
    if cur_status != "blocked":
        raise ValueError(f"{current.get('ref', ident)} has no blocked plan "
                         f"(plan status {cur_status or 'none'})")
    text = str(text or "").strip()
    now = _now_iso()
    who = _by("human", str(by or ""), str(session_id or ""))

    def _do(it, plan):
        _group_fence_mv(it, expect_mv)
        if plan.get("status") != "blocked":   # #9: recheck in the lock
            raise ValueError(f"{it.get('ref', ident)} has no blocked plan "
                             f"(plan status {plan.get('status') or 'none'})")
        rnd = int(plan.get("round") or 1)
        if decision == "accept":
            if text and group_role(it) == "parent":
                plan["text"], plan["sections"] = _split_group_plan(
                    text, list(it["group"].get("members") or []), plan.get("sections") or {})
            elif text:
                plan["text"] = _clip(text, 24000)
            plan["status"] = "accepted"
        else:
            plan.update(status="planning", round=rnd + 1,
                        revision_limit=rnd + int(retries) - 1,
                        discussion_rounds=int(retries))
            plan.pop("discussion", None)
        plan["decisions"] = list(plan.get("decisions") or []) + [
            {"decision": decision, "round": rnd, "by": str(by or "human"), "at": now,
             "text": _clip(text, 3000), **({"retries": int(retries)} if decision == "retry" else {})}]
        _append_history(it, "plan_decision", by=who, at=now, decision=decision,
                        text=_clip(text, 4000), round=rnd)
        if it.get("status") == PARKED_STATUS and it.get("parked"):
            _write_pending_answer_unlocked(it, text or decision, now)
        it["needs_input"] = False
        it["answered_at"] = now
        it["block_question"] = ""
        it["block_kind"] = ""
        it["blocked_at"] = None
        if it.get("status") == "in_progress" and not it.get("claimed_session_id"):
            it["status"] = "open"
            it["claimed_by"] = None
            it["claimed_machine"] = None
            it["claimed_at"] = None
            it["block_commit"] = ""
            _append_history(it, "reopen", by=who, at=now,
                            reason="plan_decision_without_resumable_session")
    return _plan_update(ident, _do)


def plan_restore(ident: Any, by: str = "human",
                 session_id: str = "") -> Optional[Dict[str, Any]]:
    """Human repair of an ACCEPTED plan that a stage failure flipped to
    ``failed`` (OPS-240: before 8626be4 an unspawnable supplement reviewer
    called plan_fail on the accepted plan). Restores ``accepted`` with the
    accepted text/version untouched, so an open supplement gets its review on
    the next stage tick. The build's claim and any block are left alone: the
    restore is not an answer to the builder."""
    current = get(ident)
    if current is None:
        return None

    def _check(plan, ref):
        if plan.get("status") != "failed" or not plan.get("accepted_version"):
            raise ValueError(f"{ref} has no failed plan that was accepted "
                             f"(plan status {plan.get('status') or 'none'}, "
                             f"accepted_version {plan.get('accepted_version')})")

    _check(current.get("plan") or {}, current.get("ref", ident))
    now = _now_iso()
    who = _by("human", str(by or ""), str(session_id or ""))

    def _do(it, plan):
        _check(plan, it.get("ref", ident))   # #9: recheck in the lock
        reason = str(plan.pop("reason", "") or "")
        plan["status"] = "accepted"
        plan["decisions"] = list(plan.get("decisions") or []) + [
            {"decision": "restore", "round": int(plan.get("round") or 1),
             "by": str(by or "human"), "at": now, "text": _clip(reason, 3000)}]
        _append_history(it, "plan_decision", by=who, at=now, decision="restore",
                        text=_clip(f"restored accepted v{plan['accepted_version']} "
                                   f"after: {reason}", 4000),
                        round=int(plan.get("round") or 1))
    return _plan_update(ident, _do)


# OPS-232: a supplement is reviewed AFTER acceptance without reopening the
# plan. ``plan["supplements"]`` holds ``{n, text, by, at, base_version,
# status: reviewing|accepted|rejected|failed, review, reviewer}``; the plan's
# status, text, accepted_version and the build claim are never touched, so the
# implementation stays exactly as claimable as before.


def plan_open_supplement(item: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """The supplement awaiting an independent verdict, if any."""
    for s in reversed((item.get("plan") or {}).get("supplements") or []):
        if isinstance(s, dict) and s.get("status") == "reviewing":
            return s
    return None


def plan_supplement_submit(ident: Any, text: str, by: str = "") -> Optional[Dict[str, Any]]:
    """File a review-only supplement to an ACCEPTED plan (one open at a time)."""
    text = str(text or "").strip()
    if not text:
        raise ValueError("supplement text is empty")
    if len(text) > PLAN_TEXT_MAX:
        raise ValueError(f"supplement text is {len(text)} chars, over the {PLAN_TEXT_MAX} "
                         f"limit; condense it and resubmit")
    current = get(ident)
    if current is None:
        return None
    if group_role(current):
        raise ValueError("plan supplements are not supported for plan groups")

    def _do(it, plan):
        if plan.get("status") != "accepted":
            raise ValueError(f"{it.get('ref', ident)} has no accepted plan to supplement "
                             f"(plan status {plan.get('status') or 'none'})")
        owner = str(it.get("claimed_by") or "")
        if it.get("status") == "in_progress" and owner and str(by) != owner:
            raise ValueError(f"{it.get('ref', ident)} is claimed by {owner}; only the "
                             f"claimant may file a supplement (you are {by or 'unnamed'})")
        open_sup = plan_open_supplement(it)
        if open_sup and open_sup.get("text") == text and open_sup.get("by") == str(by):
            return "skip"   # idempotent re-submit of the supplement already under review
        if open_sup:
            raise ValueError(f"{it.get('ref', ident)} already has supplement "
                             f"s{open_sup['n']} under review")
        if it.get("pipeline_local"):
            from . import github_pipeline
            github_pipeline.fence_stale_stage(it, str(by))
        sups = list(plan.get("supplements") or [])
        n = len(sups) + 1
        now = _now_iso()
        sups.append({"n": n, "text": text, "by": str(by), "at": now, "status": "reviewing",
                     "base_version": int(plan.get("accepted_version") or plan.get("version") or 1)})
        plan["supplements"] = sups
        _append_history(it, "plan_supplement", by=_by("system"), at=now, n=n,
                        text=_clip(text, 1000), submitter=str(by))
    return _plan_update(ident, _do) or get(ident)


def plan_supplement_set_reviewer(ident: Any, n: int, info: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    def _do(it, plan):
        for s in plan.get("supplements") or []:
            if int(s.get("n") or 0) == int(n):
                s["reviewer"] = dict(info)
                return
        return "skip"
    return _plan_update(ident, _do)


def plan_supplement_verdict(ident: Any, accepted: bool, reasons: str = "", by: str = "",
                            n: Optional[int] = None,
                            status: str = "") -> Optional[Dict[str, Any]]:
    """An independent verdict on the open supplement. The submitter and the
    ticket's build claimant may not judge it. ``status="failed"`` is the
    stage supervisor giving up (no verdict)."""
    current = get(ident)
    if current is None:
        return None

    def _do(it, plan):
        sup = plan_open_supplement(dict(it, plan=plan))
        if sup is None:
            raise ValueError(f"{it.get('ref', ident)} has no plan supplement under review")
        if n is not None and int(n) != int(sup["n"]):
            raise ValueError(f"verdict is for supplement s{n} but s{sup['n']} is under review")
        if status != "failed":
            who = str(by or "")
            if not who:
                raise ValueError("a supplement verdict needs --by <reviewer id>")
            if who in (str(sup.get("by") or ""), str(it.get("claimed_by") or "")):
                raise ValueError(f"{who} submitted the supplement or holds the build claim; "
                                 f"the verdict must come from an independent reviewer")
            if it.get("pipeline_local"):
                from . import github_pipeline
                github_pipeline.fence_stale_stage(it, who)
        now = _now_iso()
        sup["status"] = status or ("accepted" if accepted else "rejected")
        sup["review"] = {"accepted": bool(accepted) and not status, "reasons": _clip(reasons, 3000),
                         "by": str(by or "system"), "at": now}
        _append_history(it, "plan_supplement_review", by=_by("system"), at=now, n=sup["n"],
                        passed=sup["status"] == "accepted", outcome=sup["status"],
                        text=_clip(reasons, 1000))
    return _plan_update(ident, _do)


def _pinned_setup_failed(command: str, commit: str, why: str, started: float) -> Dict[str, Any]:
    return {"gate": "cmd:" + command, "passed": False, "exit_code": -1,
            "output_tail": f"gate setup failed: {why}"[-GATE_OUTPUT_TAIL:],
            "commit": commit or "", "at": _now_iso(),
            "seconds": round(time.time() - started, 1), "setup_failed": True}


def _gate_worktree_path(repo: str) -> str:
    """The persistent gate worktree for ``repo``: a ``<repo>-wt-wtgate``
    sibling (the ``../<repo>-wt-<name>`` worktree convention)."""
    real = os.path.realpath(repo).rstrip(os.sep)
    return os.path.join(os.path.dirname(real), os.path.basename(real) + "-wt-wtgate")


def _acquire_persistent_gate_worktree(repo: str, commit: str) -> Tuple[str, Any]:
    """WATCHTOWER-38: check out ``commit`` in the repo's reusable gate worktree
    and return ``(path, lock_fh)``; ``("", None)`` when it can't be used, and the
    caller then falls back to a fresh worktree. The checkout is forced and
    untracked files are cleaned, but gitignored ones (node_modules, build
    caches) survive, so a Node gate doesn't need a full install every run.
    Accepted only when HEAD is ``commit`` and ``git status`` is clean. One gate
    at a time per repo: a busy lock falls back rather than waiting."""
    import subprocess
    if fcntl is None:
        return "", None

    def git(*a: str, at: str = repo) -> "subprocess.CompletedProcess[str]":
        return subprocess.run(["git", "-C", at, *a], capture_output=True, text=True)

    common = git("rev-parse", "--path-format=absolute", "--git-common-dir").stdout.strip()
    full = git("rev-parse", "--verify", "--quiet", f"{commit}^{{commit}}").stdout.strip()
    if not common or not full:
        return "", None
    try:
        fh = open(os.path.join(common, "wt-gate-worktree.lock"), "a")
    except OSError:
        return "", None
    try:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        fh.close()
        return "", None
    path = _gate_worktree_path(repo)
    ok = False
    try:
        if not os.path.isdir(path):
            git("worktree", "prune")
            ok = git("worktree", "add", "--detach", path, full).returncode == 0
        else:
            theirs = git("rev-parse", "--path-format=absolute", "--git-common-dir",
                         at=path).stdout.strip()
            # never reset a directory that is not this repo's worktree
            ok = bool(theirs) and os.path.realpath(theirs) == os.path.realpath(common) \
                and git("checkout", "--quiet", "--detach", "--force", full,
                        at=path).returncode == 0 \
                and git("clean", "-ffdq", at=path).returncode == 0
        if ok:
            st = git("status", "--porcelain", at=path)
            ok = git("rev-parse", "HEAD", at=path).stdout.strip() == full \
                and st.returncode == 0 and not st.stdout.strip()
    finally:
        if not ok:
            fh.close()
    return (path, fh) if ok else ("", None)


def _run_cmd_gate(command: str, repo_path: str, commit: str, ref: str,
                  pinned: bool = False, persistent: bool = False) -> Dict[str, Any]:
    """Run one cmd gate; at the closing commit when it differs from the repo's
    checked-out HEAD (via a throwaway detached worktree).

    ``pinned`` (WT-33 D7.6, a group integration): ALWAYS in a fresh detached
    worktree at ``commit`` (the checkout may be dirty even when it is at that
    commit), verified by ``rev-parse HEAD``; any setup failure returns
    ``setup_failed`` without ever running the command in the checkout.

    ``persistent`` (WATCHTOWER-38, ``wt config --gate-worktree persistent``):
    wherever a fresh worktree would be made, first try the repo's reusable gate
    worktree (see ``_acquire_persistent_gate_worktree``); it is left in place
    afterwards. The command gets ``WT_GATE_REPO`` (the checkout) either way."""
    import shutil
    import subprocess
    import tempfile
    cwd = os.path.expanduser(repo_path) if repo_path else os.getcwd()
    tmp = ""
    kept, lock = "", None
    started = time.time()
    if pinned:
        if not (commit and repo_path and os.path.isdir(cwd)):
            return _pinned_setup_failed(command, commit, f"no checkout at {repo_path or '(none)'} "
                                        f"or no commit", started)
        if persistent:
            kept, lock = _acquire_persistent_gate_worktree(cwd, commit)
        if kept:
            cwd = kept
        else:
            tmp = tempfile.mkdtemp(prefix="wt-gate-")
            add = subprocess.run(["git", "-C", cwd, "worktree", "add", "--detach", tmp, commit],
                                 capture_output=True, text=True)
            at = subprocess.run(["git", "-C", tmp, "rev-parse", "HEAD"], capture_output=True,
                                text=True).stdout.strip() if add.returncode == 0 else ""
            full = subprocess.run(["git", "-C", cwd, "rev-parse", commit], capture_output=True,
                                  text=True).stdout.strip()
            if add.returncode != 0 or not at or at != full:
                subprocess.run(["git", "-C", cwd, "worktree", "remove", "--force", tmp],
                               capture_output=True)
                shutil.rmtree(tmp, ignore_errors=True)
                why = (add.stderr or "").strip()[-400:] if add.returncode != 0 else \
                    f"worktree HEAD {at or '?'} is not {full or commit}"
                return _pinned_setup_failed(command, commit, why, started)
            cwd = tmp
    try:
        if commit and repo_path and os.path.isdir(cwd) and not pinned:
            head = subprocess.run(["git", "-C", cwd, "rev-parse", "HEAD"],
                                  capture_output=True, text=True).stdout.strip()
            full = subprocess.run(["git", "-C", cwd, "rev-parse", commit],
                                  capture_output=True, text=True).stdout.strip()
            if full and head and full != head:
                if persistent:
                    kept, lock = _acquire_persistent_gate_worktree(cwd, full)
                if kept:
                    cwd = kept
                else:
                    tmp = tempfile.mkdtemp(prefix="wt-gate-")
                    add = subprocess.run(
                        ["git", "-C", cwd, "worktree", "add", "--detach", tmp, full],
                        capture_output=True, text=True)
                    if add.returncode == 0:
                        cwd = tmp
                    else:
                        shutil.rmtree(tmp, ignore_errors=True)
                        tmp = ""
        env = dict(os.environ, WT_GATE_COMMIT=commit or "", WT_TICKET_REF=ref,
                   WT_GATE_REPO=os.path.expanduser(repo_path) if repo_path else "")
        try:
            proc = subprocess.run(command, shell=True, cwd=cwd, env=env,
                                  capture_output=True, text=True,
                                  timeout=GATE_CMD_TIMEOUT_S)
            ok, out = proc.returncode == 0, (proc.stdout or "") + (proc.stderr or "")
            code = proc.returncode
        except subprocess.TimeoutExpired:
            ok, out, code = False, f"timed out after {GATE_CMD_TIMEOUT_S}s", -1
        except OSError as exc:
            ok, out, code = False, str(exc), -1
    finally:
        if lock is not None:
            lock.close()
        if tmp:
            subprocess.run(["git", "-C", os.path.expanduser(repo_path), "worktree",
                            "remove", "--force", tmp], capture_output=True)
            shutil.rmtree(tmp, ignore_errors=True)
    res = {"gate": "cmd:" + command, "passed": ok, "exit_code": code,
           "output_tail": out[-GATE_OUTPUT_TAIL:], "commit": commit or "",
           "at": _now_iso(), "seconds": round(time.time() - started, 1)}
    if kept:
        res["worktree"] = kept
    return res


def evaluate_gates(item: Dict[str, Any], commit: str = "",
                   pinned: bool = False) -> Tuple[List[Dict[str, Any]], List[str]]:
    """Run the cmd gates in order, stopping at the first failure. Returns
    ``(results, stages)``: ``stages`` is the ordered list still owed once all
    cmd gates passed (``"verify"`` then ``"review"`` / ``"review:<target>"``),
    empty when the ticket can close outright. A failed result has ``passed``
    False (and ``stages`` is then empty). ``pinned``: see ``_run_cmd_gate``."""
    results: List[Dict[str, Any]] = []
    gates = effective_gates(item)
    persistent = False
    if any(g.startswith("cmd:") for g in gates):
        try:
            from . import config as _config
            persistent = _config.gate_worktree(str(item.get("project") or "")) == "persistent"
        except Exception:
            persistent = False
    for g in gates:
        if g.startswith("cmd:"):
            r = _run_cmd_gate(g[4:], str(item.get("repo_path") or ""), commit,
                              str(item.get("ref") or ""), pinned=pinned,
                              persistent=persistent)
            results.append(r)
            if not r["passed"]:
                return results, []
    stages: List[str] = []
    if "verify" in gates:
        stages.append("verify")
    for g in gates:
        if g == "review" or g.startswith("review:"):
            stages.append(g)
            break
    return results, stages


def gate_stage_label(stage: str) -> str:
    """Who/what a pending stage waits on, for prose."""
    if stage == "verify":
        return "independent verifier"
    return stage[7:].strip() if stage.startswith("review:") else "submitter"


def verifier_target(item: Dict[str, Any]) -> Dict[str, Any]:
    """Engine/model the verify gate's verifier runs on (WT-6, WT-14): the
    ``verifier`` role from :func:`roles.effective_role_model` (ticket override,
    else the queue's ``--verifier-engine/--verifier-model``, else a different
    family than the builder). The builder is the claiming worker's recorded
    engine+model when known. Returns ``{engine, model, source, blocked}``;
    ``blocked`` is True when the resolved model is on the policy deny-list
    (the caller must then not spawn -- never substitute)."""
    return _role_target(item, "verifier")


def assessor_target(item: Dict[str, Any]) -> Dict[str, Any]:
    """Engine/model the post-fix assessor runs on (WT-21): the ``assessor``
    role, a different family than the builder unless configured."""
    return _role_target(item, "assessor")


def _role_target(item: Dict[str, Any], role: str) -> Dict[str, Any]:
    """Resolve ``role`` for a ticket against the claiming worker's recorded
    engine+model as builder. Returns ``{engine, model, source, blocked}``."""
    from . import config as _config, roles as _roles
    queue = str(item.get("project") or "")
    ticket = dict(item)
    wid = str(item.get("claimed_by") or "")
    if not wid and group_role(item) == "parent":
        # A parent is never claimed (WT-33): its builder is the claimant of
        # the most recently closed member.
        kids = set(group_children(item))
        by_ref = {str(i.get("ref")): i for i in _readonly_items()
                  if i.get("ref") in kids}
        last = sorted((m for m in (by_ref.get(r) for r in kids)
                       if m and m.get("claimed_by")),
                      key=lambda m: str(m.get("closed_at") or m.get("updated_at") or ""))
        wid = str(last[-1].get("claimed_by") or "") if last else ""
    if wid and not ticket.get("model_floor"):
        try:
            from . import workers as _workers
            rec = next((w for w in _workers._load().get("workers", [])
                        if isinstance(w, dict) and w.get("worker_id") == wid
                        and w.get("engine")), None)
        except Exception:
            rec = None
        if rec and rec.get("model"):
            # The worker that built it is the builder, whatever the queue says now.
            ticket["model_floor"] = str(rec["model"])
    engine, model, source = _roles.effective_role_model(queue, ticket, role)
    model = _config.canonical_model(engine, model) if model else ""
    return {"engine": engine, "model": model, "source": source,
            "blocked": bool(model and _config.is_blocked_model(model))}


def stage_session_update(ident: Any, fn) -> Optional[Dict[str, Any]]:
    """Run ``fn(item, stage_session_dict)`` under the store lock (WT-24); one
    save. ``fn`` returning ``"skip"`` leaves the store untouched."""
    if _github_backend_for_project(_project_from_ident(ident)) is not None:
        from . import github_pipeline

        def _gh(it):
            ss = dict(it.get("stage_session") or {})
            if fn(it, ss) == "skip":
                return "skip"
            it["stage_session"] = ss
        return github_pipeline.mutate(ident, _gh, skip_returns_item=True)
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident)
        for it in data["items"]:
            if _matches(it, ident):
                ss = dict(it.get("stage_session") or {})
                if fn(it, ss) == "skip":
                    return it
                previous = it.get("stage_session") or {}
                it["stage_session"] = ss
                it["updated_at"] = _now_iso()
                from . import usage
                usage.capture(it, usage.track_stage, previous, ss, it["updated_at"])
                _save_unlocked(data)
                return it
    return None


def retry_stage(ident: Any, expected_cycle: int) -> Dict[str, Any]:
    """Atomically reset an exhausted local stage, fenced against stale callers.

    Uses the daemon's dispatch lock so a stage cannot spawn between validation
    and reset. This only queues state for the next supervisor pass.
    """
    if expected_cycle < 0:
        raise ValueError("expected cycle must be nonnegative")
    if _github_backend_for_project(_project_from_ident(ident)) is not None:
        raise ValueError("stage retry supports local queue storage only")
    from . import stages, workers
    dependencies = _dependency_snapshot(ident=ident)
    with (_FileLock(workers.WORKERS_FILE.parent / "reconcile-maintenance.lock") as maintenance_lock,
          _FileLock(workers.WORKERS_FILE.parent / "reconcile.lock") as dispatch_lock,
          _FileLock(_lock_path()) as queue_lock):
        if any(lock._fh is None for lock in (maintenance_lock, dispatch_lock, queue_lock)):
            raise ValueError("recovery requires exclusive dispatch and queue locks")
        data = _load_ticket_unlocked(ident, strict=True)
        it = next((i for i in data["items"] if _matches(i, ident)), None)
        if it is None:
            raise ValueError("ticket not found")
        ss = it.get("stage_session") or {}
        if int(ss.get("retry_cycle") or 0) != expected_cycle:
            raise ValueError("stale stage retry cycle")
        if not ss.get("escalated"):
            raise ValueError("stage is not escalated (or already retried)")
        if it.get("duplicate_of") or it.get("parked") or it.get("status") == PARKED_STATUS:
            raise ValueError("duplicate or parked ticket cannot retry a stage")
        if (it.get("supervision") or {}).get("state") not in (None, "cancelled", "completed"):
            raise ValueError("active supervision owns the ticket")
        if (it.get("pending_answer") or {}).get("state", "none") not in ("none", "delivered"):
            raise ValueError("pending or unknown answer delivery owns the ticket")
        if it.get("needs_input") and it.get("block_origin") != "stage":
            raise ValueError("resolve unrelated ticket wait before retrying")
        wait = current_wait(it)
        if wait and wait.get("on") != "owner":
            raise ValueError("resolve dependency wait before retrying")
        if ss.get("worker_id") and stages.session_alive(str(ss["worker_id"])):
            raise ValueError("stage session is still alive")
        if ss.get("pid") and workers._pid_alive(int(ss["pid"])):
            raise ValueError("stage process is still alive")
        if blocker_verdict(it, _refs_index(data["items"] + dependencies))[0] != "ok":
            raise ValueError("ticket has unresolved dependency gates")
        now = _now_iso()
        _stage_retry_reset(it, "Explicit stage retry", now)
        if it.get("needs_input"):
            it.update(needs_input=False, block_question="", block_kind="", blocked_at=None)
            it.pop("wait", None)
        desired = stages.desired([it])
        if not desired or desired[0]["role"] != ss.get("role"):
            raise ValueError("ticket no longer calls for the escalated stage")
        # Membership/pipeline changes also fence old escalations. Assessors
        # intentionally advance their own key when starting a fresh cycle.
        if ss.get("role") != "assessor" and desired[0]["key"] != ss.get("key"):
            raise ValueError("stage key changed since escalation")
        it["updated_at"] = now
        _append_history(it, "stage_retry_requested", by=_by("system"), at=now,
                        expected_cycle=expected_cycle, previous_claim=it.get("claimed_by"))
        _save_unlocked(data)
        return {"ok": True, "ref": it["ref"], "retried": True,
                "cycle": it["stage_session"]["retry_cycle"],
                "stage_session": copy.deepcopy(it["stage_session"])}


def _stage_retry_reset(it: Dict[str, Any], text: str, now: str) -> bool:
    """Human ``answer`` on a stage escalation (WT-24), same store transaction:
    per-role retry transition + a fresh attempt budget. True when it applied."""
    ss = it.get("stage_session") or {}
    if not ss.get("escalated"):
        return False
    role = str(ss.get("role") or "")
    if role in ("planner", "plan_reviewer"):
        plan = dict(it.get("plan") or {})
        if plan.get("escalated") == "stage_watch":
            plan["status"] = ss.get("escalated_from") or (
                "planning" if role == "planner" else "reviewing")
            plan.pop("escalated", None)
            it["plan"] = plan
    elif role == "assessor":
        a = dict(it.get("assessment") or {})
        if a.get("status") == "failed":
            _assessment_new_cycle(a, "human retry")
            it["assessment"] = a
            _append_history(it, "assessment", by=_by("system"), at=now, outcome="retry")
    it["stage_session"] = {
        "retry_cycle": int(ss.get("retry_cycle") or 0) + 1,
        "key": ss.get("key", ""), "role": role, "attempt": 0, "escalated": False,
        "deaths": list(ss.get("deaths") or [])[-10:], "retry_at": now,
        "retry_note": _clip(text, 2000),
    }
    _append_history(it, "stage_retry", by=_by("human"), at=now, role=role,
                    text=_clip(text, 500))
    return True


def set_verifier_info(ident: Any, info: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Record which verifier (engine/model/worker) was spawned for a ticket."""
    if _github_backend_for_project(_project_from_ident(ident)) is not None:
        from . import github_pipeline
        return github_pipeline.set_verifier(ident, info)
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident)
        for it in data["items"]:
            if _matches(it, ident):
                it["verifier"] = dict(info)
                _save_unlocked(data)
                return it
    return None


def checks_block(item: Dict[str, Any]) -> str:
    """Plain-words "Checks after you close" block for a ticket with gates
    (empty string when it has none). Told to the worker at claim time so it
    does not run its own independent verifier."""
    if item.get("duplicate_of"):
        return f"Completion follows {item['duplicate_of']}; no separate verifier. Clear the duplicate link for independent work."
    gates = effective_gates(item)
    if not gates:
        return ""
    lines = ["Checks after you close:"]
    has_verify = False
    for g in gates:
        if g.startswith("cmd:"):
            lines.append(f"- WatchTower runs: {g[4:]}")
        elif (g == "plan" or g.startswith("plan:")) and group_role(item) == "child":
            pref = group_parent_ref(item)
            lines.append(f"- Group plan: {pref}'s accepted plan covers this ticket "
                         f"(shared section + your own section, shown above); "
                         f"`wt plan show {pref}` prints it. {pref} then runs one "
                         f"integration check across the whole group.")
        elif g == "plan" or g.startswith("plan:"):
            lines.append(f"- Plan first: a planner writes and a reviewer accepts a plan "
                         f"before you build; `wt plan wait {item.get('ref', '<ref>')}` "
                         f"prints it. Follow the accepted plan.")
        elif g == "verify":
            has_verify = True
            what = str(item.get("accept") or "").strip() or "the ticket text"
            try:
                vt = verifier_target(item)
                who = f" ({vt['engine']}{'/' + vt['model'] if vt['model'] else ''})"
            except Exception:
                who = ""
            lines.append(f"- An independent verifier{who} checks: {what}")
        else:
            lines.append(f"- Review by {gate_stage_label(g)} (wt accept / wt reject)")
    lines.append("Still your job: write and run tests for this change.")
    if has_verify:
        lines.append("Don't launch your own independent verifier; this ticket "
                     "already gets one.")
    return "\n".join(lines)


def _reviewer_target(item: Dict[str, Any], stage: str) -> str:
    target = gate_stage_label(stage)
    return submitter_address(item) if target == "submitter" else target


def _dependents_of(ref: str) -> List[str]:
    try:
        return [str(i.get("ref")) for i in list_items(snapshot_only=True)
                if ref in (i.get("blocked_by") or [])
                and i.get("status") not in ("closed", "awaiting_release")]
    except Exception:
        return []


def _notify_review(item: Dict[str, Any], reviewer: str, actor: Any,
                   attempt: int = 1) -> Optional[Dict[str, Any]]:
    """Ask the review stage's agent for a verdict, verified (WT-31 D4,
    ``review:<ref>:<cycle>``): a request that never lands -- or whose send
    failed outright -- is renotified once, then the ticket is blocked for a
    human (``liveness._h_review``, run by the delivery sweep). An
    unresolvable target (no session/agent by that name) gets nothing, as
    before. Returns the ``liveness.deliver`` result, or None when nothing
    was sent."""
    if reviewer == "verify":
        return None  # the verifier is spawned by the CLI; nobody to notify yet
    target = _reviewer_target(item, reviewer)
    ref = str(item.get("ref") or "?")
    if not target:
        return None
    res = item.get("resolution") or {}
    deps = _dependents_of(ref)
    label = display_ref(item)
    text = (f"[watchtower] {label} awaits your review -- "
            f"{_clip(str(res.get('summary') or item.get('title') or ''), 200)}. "
            f"Run `wt accept {label}` or `wt reject {label} --reason \"...\"`."
            + (f" Accepting unblocks: {', '.join(deps)}." if deps else ""))
    try:
        from . import liveness, messages
        if target in _actor_identities(actor):
            return None
        dest = messages.ccc_forward_target(target) or target
        try:
            messages.resolve_target(dest)
        except ValueError:
            return None  # nobody by that name: nothing can deliver it
        res = liveness.deliver(dest, text, purpose="review",
                               dedupe_key=f"review:{ref}:{len(item.get('gate_results') or [])}",
                               ref=ref, queue=str(item.get("project") or ""),
                               transports=("message",), message={"fn": "send", "notify": True},
                               meta={"gate": str(item.get("gate_pending") or reviewer)},
                               attempt=attempt)
    except Exception as exc:  # noqa: BLE001 - a notification never breaks the close
        _log("REVIEW_NOTIFY", f"{ref} -> {target}: error {type(exc).__name__}: {exc}",
             queue=str(item.get("project") or ""))
        return None
    if not res.get("ok") and res.get("state") == "failed":
        # Honoured, not dropped: the failed ledger row is settled by the
        # review handler (renotify once, then block for a human).
        _log("REVIEW_NOTIFY", f"{ref} -> {target}: send failed (attempt {attempt}): "
             f"{res.get('error')}; the delivery sweep renotifies once, then blocks",
             queue=str(item.get("project") or ""))
    return res


def accept(ident: Any, by: str = "human", force: bool = False,
           no_proof: bool = False, actor: Any = None) -> Optional[Dict[str, Any]]:
    """Accept an ``in_review`` ticket: it becomes ``closed`` (its dependents
    unblock). Raises ValueError when it is not awaiting review, or while the
    independent verifier's verdict is still pending (``force`` overrides).

    ``actor`` is the accepting session's own identity (``wt accept`` passes
    the caller's session UUID / codex @name), added to ``by`` when skipping
    the "closed" echo -- ``by`` is a free-text label ("human" by default),
    so without it a session that accepts its own review gate got its own
    accept pushed back as a "[watchtower] Q-1 closed" message (WATCHTOWER-37).

    A group parent (WT-33 D7.5/D9) closes only through the proof-checking
    ``_group_close_unlocked``; ``force`` also applies to an ``open`` parent
    once every child is closed, and ``no_proof`` is required when no
    integration commit contains every member."""
    if _github_backend_for_project(_project_from_ident(ident)) is not None:
        from . import github_pipeline
        cur = get(ident)
        if cur is None:
            return None
        if not cur.get("review_hold"):
            raise ValueError(f"{cur.get('ref', ident)} is {cur.get('status')}, "
                             "not in_review -- nothing to accept")
        item = github_pipeline.accept(ident, str(by), force)
        if item is not None and item.get("status") == "closed":
            _after_accept(item, by, actor)
        return item
    refused = ""
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident)
        for it in data["items"]:
            if _matches(it, ident) and group_role(it) == "parent":
                refused = _group_accept_unlocked(data, it, str(by), force, no_proof)
                _save_unlocked(data)
                item = it
                break
            if _matches(it, ident):
                if it.get("status") != "in_review":
                    raise ValueError(f"{it.get('ref', ident)} is {it.get('status')}, "
                                     "not in_review -- nothing to accept")
                if it.get("gate_pending") == "verify" and not force:
                    raise ValueError(
                        f"{it.get('ref', ident)} is waiting on its independent "
                        f"verifier's verdict (wt verdict); --force overrides")
                now = _now_iso()
                it["status"] = "closed"
                _clear_block(it)
                it["closed_at"] = now
                it["updated_at"] = now
                it.pop("gate_pending", None)
                it.pop("gate_stages", None)
                _drop_claim_proc_unlocked(it)
                it["gate_accepted_by"] = str(by)
                _append_history(it, "accept", by=_by("human", str(by)), at=now)
                _escalate_stuck_blockers(data)
                _save_unlocked(data)
                item = it
                break
        else:
            return None
    if refused:
        raise GroupFenced(refused)
    actors = [by] + (list(actor) if isinstance(actor, (list, tuple, set)) else [actor])
    if group_role(item) == "parent":
        _after_group_close(item, str(by), actors)
        return get(item.get("ref") or ident) or item
    _after_accept(item, by, actor)
    return get(item.get("ref") or ident) or item


def _after_accept(item: Dict[str, Any], by: str, actor: Any) -> None:
    actors = [by] + (list(actor) if isinstance(actor, (list, tuple, set)) else [actor])
    _group_wake([str(p.get("ref")) for p in _group_due_for(item)], "integration")
    _log("ACCEPT", f"{item.get('ref', '?')}", queue=item.get("project", ""))
    res = item.get("resolution") or {}
    _notify_ticket_event(item, "closed", detail=res.get("summary", "") if isinstance(res, dict) else "",
                         actor=actors)
    assessment_mark_due(item.get("ref") or "")


def verdict(ident: Any, passed: bool, findings: str = "", by: str = "verifier",
            expect_verify_cycle: Optional[int] = None) -> Optional[Dict[str, Any]]:
    """File the independent verifier's verdict on an ``in_review`` ticket
    whose pending stage is ``verify``. Pass: advance to the next stage (a
    review) or close. Fail: back to open with the findings and the original
    worker session re-bound (the CLI resumes it). On a group parent
    (WT-33) ``expect_verify_cycle`` is required and fenced (``GroupFenced``)."""
    current = get(ident)
    if current is None:
        return None
    if group_role(current) == "parent":   # WT-33: one locked write, fenced
        return _group_verdict(ident, passed, findings, by, expect_verify_cycle)
    if _github_backend_for_project(_project_from_ident(ident)) is not None:
        from . import github_pipeline   # OPS-204: cycle-fenced, one issue write
        item = github_pipeline.verdict(ident, passed, findings, str(by), expect_verify_cycle)
        if item is not None and item.get("_next_stage"):
            _notify_review(item, item["_next_stage"], by)
        elif item is not None and item.get("status") == "closed":
            _after_accept(item, f"verifier:{by}", None)
        return item
    if current.get("status") != "in_review" or current.get("gate_pending") != "verify":
        raise ValueError(f"{current.get('ref', ident)} is not waiting on a verifier "
                         f"(status {current.get('status')})")
    entry = {"gate": "verify", "passed": bool(passed), "output_tail": _clip(findings, GATE_OUTPUT_TAIL),
             "by": str(by), "at": _now_iso()}
    v = current.get("verifier") or {}
    if v.get("engine"):
        entry["engine"], entry["model"] = v.get("engine"), v.get("model", "")
    if not passed:
        why = f"independent verification failed: {_clip(findings, 3000) or '(no findings given)'}"
        item = reject_with(ident, why, by_label=str(by), results_add=entry)
        return item
    nxt = ""
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident)
        for it in data["items"]:
            if _matches(it, ident):
                it["gate_results"] = list(it.get("gate_results") or []) + [entry]
                stages = [x for x in (it.get("gate_stages") or []) if x != "verify"]
                it["gate_stages"] = stages
                it["updated_at"] = _now_iso()
                _append_history(it, "verify", by=_by("system"), at=it["updated_at"],
                                passed=True, findings=_clip(findings, 500))
                if stages:
                    it["gate_pending"] = nxt = stages[0]
                _save_unlocked(data)
                item = it
                break
        else:
            return None
    if nxt:
        _notify_review(item, nxt, by)
        return item
    return accept(ident, by=f"verifier:{by}", force=True)


def reject_with(ident: Any, why: str, by_label: str = "human",
                results_add: Optional[Dict[str, Any]] = None) -> Optional[Dict[str, Any]]:
    """Shared reject path: back to open (session re-bound when known) with
    ``why`` on ``gate_feedback``."""
    current = get(ident)
    if current is None:
        return None
    if current.get("review_hold"):   # OPS-204: a GitHub review hold
        from . import github_pipeline
        return github_pipeline.reject(ident, why)
    sid = str(current.get("claimed_session_id") or "")
    deferred = ""
    rebind = bool(sid) and _github_backend_for_project(_project_from_ident(ident)) is None
    if rebind:
        # WT-30 D1: keep the ORIGINAL claimer (worker id) so the orphan sweep
        # can tell a spawned builder from an ambient session; the session id
        # rides in claimed_session_id.
        # WT-31: the re-bind inherits the builder's process (kept through
        # hold_review), so its death is provable even after its record is pruned.
        try:
            item = reopen_and_claim(ident, str(current.get("claimed_by") or sid),
                                    session_uuid=sid, reason=why,
                                    sent_back_reason=why, sent_back_by=by_label,
                                    claim_proc=_inheritable_proc(current, sid))
        except GroupClaimRefused as exc:
            # WT-33: a group child that may not be re-claimed right now goes
            # back to open (claimed_session_id stays as resume evidence).
            item, deferred = None, str(exc)
        if item is None and not deferred:
            return None
        if item is not None:
            with _FileLock(_lock_path()):
                data = _load_ticket_unlocked(ident)
                for it in data["items"]:
                    if _matches(it, ident):
                        it["resume"] = {"sid": sid, "state": "pending", "at": _now_iso()}
                        _save_unlocked(data)
                        break
    if deferred:
        item = update_status(ident, "open", reason=why, by_kind="human")
        if item is None:
            return None
        with _FileLock(_lock_path()):
            data = _load_ticket_unlocked(ident)
            for it in data["items"]:
                if _matches(it, ident):
                    _append_history(it, "group_reclaim_deferred", by=_by("system"),
                                    at=_now_iso(), reason=_clip(deferred, 1000))
                    _save_unlocked(data)
                    break
    elif not rebind:
        item = update_status(ident, "open", reason=why, by_kind="human")
        if item is None:
            return None
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident)
        for it in data["items"]:
            if _matches(it, ident):
                it.pop("gate_pending", None)
                it.pop("gate_stages", None)
                it["gate_feedback"] = _clip(why, 4000)
                if results_add:
                    it["gate_results"] = list(it.get("gate_results") or []) + [results_add]
                _save_unlocked(data)
                return it
    return item


RESUME_TERMINAL_STATES = ("failed", "skipped")


def set_resume_state(ident: Any, sid: str, state: str, transport: str = "",
                     error: str = "", outbox_id: str = "",
                     at: Optional[str] = None) -> Optional[Dict[str, Any]]:
    """Record resume evidence on an in_progress ticket (WT-30 D3).

    Guarded: the ticket must still be in_progress under ``sid`` and the current
    state must not be terminal (failed/skipped). A write-back from the outbox
    drain (``outbox_id`` with a non-``queued`` state) only applies when the
    ticket's ``resume.outbox_id`` is that row. Creates the record when absent
    (``wt reopen --resume`` / answers have no reject stamp)."""
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident)
        for it in data["items"]:
            if not _matches(it, ident):
                continue
            if it.get("status") != "in_progress" or str(it.get("claimed_session_id") or "") != str(sid):
                return None
            cur = it.get("resume") if isinstance(it.get("resume"), dict) else None
            if cur and cur.get("state") in RESUME_TERMINAL_STATES:
                return None
            if outbox_id and state != "queued" and (not cur or cur.get("outbox_id") != outbox_id):
                return None
            rec = dict(cur or {"sid": str(sid)})
            rec["state"] = state
            rec["at"] = at or _now_iso()
            if transport:
                rec["transport"] = transport
            if error:
                rec["error"] = _clip(error, 500)
            if outbox_id:
                rec["outbox_id"] = outbox_id
            it["resume"] = rec
            _save_unlocked(data)
            return it
    return None


def reject(ident: Any, reason: str, by: str = "human") -> Optional[Dict[str, Any]]:
    """Reject an ``in_review`` ticket: back to ``open`` with ``reason`` kept
    on ``gate_feedback`` (the caller resumes the original session)."""
    if not str(reason or "").strip():
        raise ValueError("reject needs a --reason")
    current = get(ident)
    if current is None:
        return None
    if current.get("status") != "in_review":
        raise ValueError(f"{current.get('ref', ident)} is {current.get('status')}, "
                         "not in_review -- nothing to reject")
    if group_role(current) == "parent":   # WT-33 D7.4: never reject_with
        return _group_reject(ident, f"rejected by {by}: {reason}")
    return reject_with(ident, f"rejected by {by}: {reason}", by_label=str(by))


def _reopen_with_feedback(ident: Any, reason: str, results: List[Dict[str, Any]],
                          by_kind: str = "worker", close_owner: str = "",
                          session_id: str = "", session_uuid: str = "",
                          require_status: Optional[str] = None) -> Optional[Dict[str, Any]]:
    item = update_status(ident, "open", session_id, session_uuid=session_uuid,
                         reason=reason, by_kind=by_kind,
                         close_owner=close_owner, require_status=require_status,
                         extras={"gate_feedback": _clip(reason, 4000),
                                 "gate_results": results})
    return item


def _note_worker_ticket_done(session_id: Any) -> None:
    """Bump the registered worker's tickets_done (WATCHTOWER_RECYCLE_TICKETS)."""
    if not session_id:
        return
    try:
        from . import workers as _workers
        _workers.note_ticket_done(str(session_id))
    except Exception:  # noqa: BLE001 - recycle accounting is best-effort
        pass



def _duplicate_proven(original: Dict[str, Any], required: List[str]) -> bool:
    """Current local close has proof for every inherited gate."""
    results = {r.get("gate"): r for r in (original.get("gate_results") or [])}
    history = original.get("history") or []
    last_close = max((n for n, e in enumerate(history) if e.get("event") == "close"), default=-1)
    after_close = history[last_close + 1:]

    def proven(g):
        if g == "verify":
            return (results.get(g, {}).get("passed") and any(
                e.get("event") == "verify" and e.get("passed") for e in after_close))
        if g == "review" or g.startswith("review:"):
            return any(e.get("event") == "accept" for e in after_close)
        if g == "plan" or g.startswith("plan:"):
            return (original.get("plan") or {}).get("status") == "accepted"
        return results.get(g, {}).get("passed")

    return bool(original.get("status") == "closed" and not original.get("gate_pending")
                and not _replacement(original)
                and original.get("history_resolved") is not False
                and all(proven(g) for g in required))


def sync_duplicates(only_ref: str = "") -> List[str]:
    """Repair legacy local links even when no other queue mutation occurs."""
    # Dry-run the repair on private copies of the followers and their
    # originals (all it reads); only a real change pays for the store copy.
    items = _readonly_items()
    followers = [i for i in items if i.get("duplicate_of") and (not only_ref or only_ref in
                 (i.get("ref"), i.get("duplicate_of")))]
    if not followers:
        return []
    by_ref = _refs_index(items)
    subset = {id(i): i for i in followers}
    for i in followers:
        original = by_ref.get(i["duplicate_of"])
        if original is not None:
            subset.setdefault(id(original), original)
    probe = {"items": copy.deepcopy(list(subset.values()))}
    before = [json.dumps(i, sort_keys=True) for i in probe["items"]]
    _sync_duplicates_unlocked(probe)
    if before == [json.dumps(i, sort_keys=True) for i in probe["items"]]:
        return []
    with _FileLock(_lock_path()):
        data = _load_unlocked()
        before = {i["ref"]: json.dumps(i, sort_keys=True) for i in data["items"]
                  if i.get("duplicate_of") and (not only_ref or only_ref in
                      (i.get("ref"), i.get("duplicate_of")))}
        if not before:
            return []
        _sync_duplicates_unlocked(data)
        changed = [i["ref"] for i in data["items"] if i.get("ref") in before
                   and json.dumps(i, sort_keys=True) != before[i["ref"]]]
        if changed:
            _save_unlocked(data)
        return changed


def _sync_duplicates_unlocked(data: Dict[str, Any],
                              remote: Optional[Dict[str, Dict[str, Any]]] = None) -> None:
    """Duplicate followers share their original's completion, in the same write.

    An explicit relationship is required; shared commits or summary text never
    imply equivalence. Force-closing an original without its gates is not proof.
    A GitHub original is not readable under this lock: github_duplicates
    supplies a fresh read of it as ``remote`` (WT-191).
    """
    by_ref = _refs_index(data.get("items", []))

    def own(it):
        mine = by_ref[str(it.get("ref"))] = _own_unlocked(data, it)
        return mine

    for it in list(data.get("items", [])):
        ref = it.get("duplicate_of")
        if not ref:
            continue
        original = by_ref.get(ref)
        if original is None:
            original = (remote or {}).get(ref)
            if original is None and _github_backend_for_project(_project_from_ident(ref)) is not None:
                continue
        required = sorted(set(effective_gates(it)) | set(effective_gates(original or {})))
        if original and original.get("github_repo"):
            from . import github_duplicates
            complete = (original.get("status") == "closed" and not original.get("gate_pending")
                        and github_duplicates.proven(original, required))
        else:
            complete = bool(original and _duplicate_proven(original, required))
        snapshot = {"ref": ref, "status": (original or {}).get("status", "missing"),
                    "verify_cycle": (original or {}).get("verify_cycle", 0),
                    "closed_at": (original or {}).get("closed_at"),
                    "feedback": (original or {}).get("gate_feedback", ""),
                    "complete": complete}
        if (original and original.get("status") == "closed"
                and not original.get("gate_pending") and not complete):
            # A terminal unverified close cannot ever satisfy this wait.
            # Release independent work, retaining ALL inherited gate requirements.
            it = own(it)
            it.pop("duplicate_of", None)
            it["duplicate_result"] = dict(snapshot, released=True)
            it["gates"] = required
            it["status"], it["closed_at"], it["resolution"] = "open", None, None
            it["gate_results"] = []
            it.pop("closed_by", None)
            it.pop("closed_machine", None)
            it["gate_feedback"] = (
                f"Duplicate original {ref} closed without passing all required gates; "
                "released for independent work. Original result: "
                + str((original.get("resolution") or {}).get("summary") or "no summary"))
            it["updated_at"] = _now_iso()
            _append_history(it, "duplicate_release", by=_by("system"),
                            original=ref, result=snapshot, reason=it["gate_feedback"])
            continue
        # An unfinished follower stays ``open`` (a declared status, WT-49):
        # claim paths skip ``duplicate_of`` and liveness/health read it as a
        # dependency wait on the original (blocker_verdict), the same shape
        # as a GitHub follower's pipeline hold.
        target_status = "closed" if complete else "open"
        if it.get("duplicate_result") == snapshot and it.get("status") == target_status:
            continue
        it = own(it)
        now = _now_iso()
        it["duplicate_result"] = snapshot
        it["status"] = target_status
        it["updated_at"] = now
        it["closed_at"] = now if complete else None
        if complete:
            _clear_block(it)
        else:
            # Still waiting on the original: keep the recorded wait.
            it["needs_input"] = False
            it["block_question"] = ""
        it["gate_feedback"] = snapshot["feedback"] if not complete else ""
        it.pop("gate_pending", None)
        it.pop("gate_stages", None)
        if not complete:
            it["resolution"] = None
            it["gate_results"] = []
            it.pop("closed_by", None)
            it.pop("closed_machine", None)
        if complete:
            it["closed_by"] = f"duplicate:{ref}"
            it["resolution"] = {**((original or {}).get("resolution") or {}),
                                "summary": f"Duplicate of {ref}; completion inherited from the original"}
            it["gate_results"] = [dict(r, inherited_from=ref) for r in (original.get("gate_results") or [])]
        _append_history(it, "duplicate_result", by=_by("system"), at=now,
                        original=ref, passed=complete, original_status=snapshot["status"],
                        verify_cycle=snapshot["verify_cycle"], feedback=_clip(snapshot["feedback"], 1000))


def exact_duplicate_key(item: Dict[str, Any]) -> str:
    """Conservative identity for automatic dedup, never a semantic match.

    Only filing identity/times may differ. Keep complete text, punctuation,
    Unicode, source context, attachments, acceptance criteria and unknown
    fields: an unfamiliar field is not evidence that it is safe to discard.
    Discussion and prior work are not automatically merged. Advisory filing
    hints can differ even for identical submissions as the active queue changes.
    """
    if (item.get("status") != "open" or item.get("claimed_by")
            or item.get("needs_input") or item.get("pending_answer")
            or item.get("duplicate_of") or group_role(item)
            or any(h.get("event") not in ("filed", "filing_hint")
                   for h in item.get("history", []))):
        return ""
    if not any(str(item.get(k) or "").strip() for k in ("title", "note", "text")):
        return ""
    ignored = {"ref", "number", "seq", "created_at", "updated_at",
               "claimed_at", "closed_at", "history"}
    content = {k: v for k, v in item.items() if k not in ignored}
    filed = [{k: v for k, v in h.items() if k != "at"}
             for h in item.get("history", []) if h.get("event") == "filed"]
    return json.dumps({"content": content, "filed": filed,
                       "effective_gates": effective_gates(item)},
                      sort_keys=True, ensure_ascii=False)


def link_duplicate(ident: Any, original_ref: str, worker: str = "", *,
                   exact_key: str = "") -> Optional[Dict[str, Any]]:
    """Explicitly declare the same incident; wait for its original, never spawn.

    Both tickets must be in the same queue, outside plan groups; a local ticket
    may also follow one on a GitHub-backed queue (WT-191). Refuse
    chains/cycles and weaker original gates. Clearing the link reopens the
    follower for independent work. GitHub refs: github_duplicates (OPS-208).
    """
    if _github_backend_for_project(_project_from_ident(ident)) is not None:
        if exact_key:
            raise ValueError("automatic exact dedup requires a local queue")
        from . import github_duplicates
        return github_duplicates.link(ident, original_ref, worker)
    remote = None
    if original_ref and _github_backend_for_project(_project_from_ident(original_ref)) is not None:
        if exact_key:
            raise ValueError("automatic exact dedup requires a local queue")
        from . import github_duplicates
        remote = github_duplicates.local_original(original_ref)   # network read, before the lock
        if remote is not None:
            original_ref = str(remote["ref"])
    with _FileLock(_lock_path()):
        data = _load_unlocked()
        it = next((i for i in data["items"] if _matches(i, ident)), None)
        if it is None:
            return None
        if worker:
            _close_owner_guard_unlocked(it, ident, worker, "")
        if group_role(it):
            raise ValueError("plan-group tickets cannot be linked as duplicates")
        if not original_ref:
            if not it.get("duplicate_of"):
                return it
            it.pop("duplicate_of", None)
            it.pop("duplicate_result", None)
            it["status"], it["closed_at"], it["resolution"] = "open", None, None
            it["gate_results"] = []
            it["gate_feedback"] = ""
            _append_history(it, "duplicate_clear", by=_by("human"), at=_now_iso())
        else:
            original = remote or next((i for i in data["items"] if i.get("ref") == original_ref), None)
            if original is None or original is it:
                raise ValueError("duplicate original must exist and be a different ticket")
            if exact_key and (exact_duplicate_key(it) != exact_key
                              or exact_duplicate_key(original) != exact_key):
                raise ValueError("tickets changed since the exact-duplicate scan; nothing linked")
            if remote is None and original.get("project") != it.get("project"):
                raise ValueError("duplicate original must be in the same queue")
            if original.get("duplicate_of") or any(i.get("duplicate_of") == it.get("ref") for i in data["items"]):
                raise ValueError("duplicate chains and cycles are not allowed")
            if group_role(original):
                raise ValueError("plan-group tickets cannot be duplicate originals")
            if not set(effective_gates(it)).issubset(effective_gates(original)):
                raise ValueError("duplicate original must cover every gate required by the follower")
            if (original.get("status") == "closed" and not original.get("gate_pending")
                    and not (github_duplicates.proven if remote else _duplicate_proven)(
                        original, effective_gates(original))):
                raise ValueError(f"duplicate original {original_ref} is closed without passing "
                                 "all required gates; keep this ticket independent or reopen "
                                 "the original and complete its gates before linking")
            if (it.get("pending_answer") or {}).get("state") in ANSWER_INFLIGHT:
                raise ValueError("settle the pending answer before linking a duplicate")
            _retire_sessions_unlocked(it, ("verifier", "assessor", "planner", "plan_reviewer"),
                                      f"duplicate of {original_ref}")
            it["duplicate_of"] = original_ref
            it.pop("duplicate_result", None)
            _append_history(it, "duplicate_link", by=_by("human", worker), at=_now_iso(),
                            original=original_ref)
        _drop_claim_proc_unlocked(it)
        # Linking (or clearing) a duplicate leaves awaiting_answer. Its wait
        # now belongs to the original, not the old parked worker session.
        it.pop("parked", None)
        it["claimed_by"] = ""
        it["claimed_session_id"] = ""
        it["updated_at"] = _now_iso()
        if remote is not None:
            _sync_duplicates_unlocked(data, {original_ref: remote})
        _save_unlocked(data)
        return it


def _github_gated_close(ident: Any, session_id: str, session_uuid: str, resolution: Any,
                        force: bool) -> Tuple[Optional[Dict[str, Any]], List[Dict[str, Any]]]:
    """Gates of a GitHub ticket (OPS-204). Only this host's sidecar gates
    count (``pipeline_local``); queue-config gates never gate a GitHub close.
    Returns ``(item, [])`` when the close was handled here (reopened by a
    failed cmd gate, or held for review with the issue left open), else
    ``(None, cmd_results)`` for the caller's ordinary close."""
    from . import github_pipeline
    current = get(ident)
    if current is None:
        return None, []
    if (current.get("status") == "in_review"
            and (current.get("review_hold") or current.get("pipeline_foreign"))):
        gate = current.get("gate_pending") or f"on {current.get('pipeline_owner_host')}"
        raise ValueError(f"{current.get('ref', ident)} is in review "
                         f"({gate}); it closes through "
                         f"wt verdict / wt accept, not wt close")
    if force or not current.get("pipeline_local") or current.get("status") == "closed":
        return None, []
    gates = [g for g in (current.get("gates") or []) if not (g == "plan" or g.startswith("plan:"))]
    if not gates:
        return None, []
    norm = _normalize_resolution(resolution) or {}
    if replacement := _supersession_ref(resolution):
        backend = _github_backend_for_project(current["project"])
        norm["superseded_by"] = backend.validate_supersession(current["ref"], replacement)
        resolution = norm
    results, stages = evaluate_gates(current, str(norm.get("commit") or ""))
    failed = [r for r in results if not r["passed"]]
    if failed:
        f = failed[0]
        why = (f"gate {f['gate']} failed (exit {f['exit_code']}): "
               f"{f['output_tail'][-600:].strip()}")
        item = update_status(ident, "open", session_id, session_uuid=session_uuid,
                             reason=why, expect_owner=str(session_id or ""),
                             require_status=current.get("status"))
        if item is None:
            now_it = get(ident) or {}
            raise ValueError(
                f"{current.get('ref', ident)} changed while its gates ran "
                f"(was {current.get('status')}, now {now_it.get('status')}); "
                "nothing was written. Re-check with "
                f"`wt find {current.get('ref', ident)}` before closing again.")
        return github_pipeline.record_results(ident, results, _clip(why, 4000)) or item, []
    if not stages:
        return None, results
    item = github_pipeline.hold_review(ident, resolution, str(session_id or ""),
                                       str(session_uuid or ""), results, stages)
    if item is not None:
        _notify_review(item, stages[0], session_id)
    return item, []


def close(
    ident: Any, session_id: str = "", resolution: Any = None, force: bool = False,
    declined: bool = False, session_uuid: str = "",
    close_contract: Optional[Dict[str, Any]] = None,
    private_review: str = "",
) -> Optional[Dict[str, Any]]:
    """Close a ticket, optionally recording HOW it was fixed.

    ``declined``: this close IS the product-gate Nack — exempt from the gate guard.

    ``close_contract``: a ``conditional_closes`` request, checked and receipted
    in the same locked write as the close (see ``update_status``).

    ``resolution`` may be a bare summary string or a dict with any of
    ``summary`` / ``caveats`` / ``follow_ups`` / ``unresolved``. Absent ->
    closes with no resolution (back-compatible).

    When ``session_id`` identifies a worker (and ``force`` is not set), the
    close is ownership-checked: a ticket already closed, or a still-open claim
    owned by a different worker, raises ``ValueError``. This blocks reap-induced
    duplicate closes and cross-worker resolution theft (see ``update_status``'s
    ``expect_owner``). Callers that close by ref without asserting ownership
    (e.g. dedup-close) pass no ``session_id`` and are unaffected. ``force=True``
    bypasses the guard for a human deliberately force-closing someone's ticket."""
    replacement = _supersession_ref(resolution)
    cur = get(ident)
    if private_review and (not cur or force or declined or close_contract or replacement
                           or cur.get("github_repo") or effective_gates(cur)):
        raise ValueError("Private review is only for ordinary local no-code closures.")
    if isinstance(resolution, dict) and resolution.get("watches"):
        from . import watches
        resolution = dict(resolution, watches=watches.snapshots(
            [w["name"] for w in resolution["watches"]], (cur or {}).get("ref", str(ident))))
    if cur is not None and cur.get("duplicate_of"):
        raise ValueError(f"{cur.get('ref', ident)} follows duplicate original {cur['duplicate_of']}; clear the link before independent work")
    backend = _github_backend_for_project(_project_from_ident(ident))
    if backend is None:
        if cur is not None and replacement and group_role(cur):
            raise ValueError(f"{cur['ref']} belongs to a plan group; settle its membership before superseding it")
        if cur is not None and group_role(cur) == "parent":
            raise ValueError(f"{cur.get('ref', ident)} is a group parent: it closes through its "
                             f"integration once every member is closed (`wt group show "
                             f"{cur.get('ref', ident)}`; `wt accept --force` overrides)")
    if not force and not declined:
        current = get(ident)
        if current is not None:
            try:
                from . import config as _config
                gated = _config.product_gate(str(current.get("project") or ""))
            except Exception:
                gated = False
            if (
                gated
                and not current.get("product_ack")
                and not current.get("pre_ack")
            ):
                raise ValueError(
                    f"{current.get('ref', ident)}: this queue has the product "
                    f"gate on and the ticket was never Acked. Post your pitch "
                    f"and wait for the decision: `wt block "
                    f"{current.get('ref', ident)} --worker <your-id> --kind "
                    f"rationale --question \"<pitch>\"`. (--force overrides "
                    f"deliberately.)"
                )
    hold_review, extras = "", None
    gh_results: List[Dict[str, Any]] = []
    if backend is not None:
        gh, gh_results = _github_gated_close(ident, session_id, session_uuid, resolution, force)
        if gh is not None:
            return gh
    elif not force:
        current = get(ident)
        if current is not None and current.get("status") != "closed" and effective_gates(current):
            if replacement:
                data = _load_unlocked(readonly=True)
                dependencies = _dependency_snapshot(refs=[replacement], transitive=True)
                _validate_blocked_by(data["items"] + dependencies, current["ref"], [replacement])
            norm = _normalize_resolution(resolution) or {}
            results, stages = evaluate_gates(current, str(norm.get("commit") or ""))
            failed = [r for r in results if not r["passed"]]
            if failed:
                f = failed[0]
                why = (f"gate {f['gate']} failed (exit {f['exit_code']}): "
                       f"{f['output_tail'][-600:].strip()}")
                # WT-34: the writeback re-checks ownership and the pre-gate
                # status in its own lock (gates can run for minutes).
                item = _reopen_with_feedback(
                    ident, why, results,
                    close_owner="" if force else str(session_id or ""),
                    session_id=str(session_id or ""), session_uuid=session_uuid,
                    require_status=current.get("status"))
                if item is None:
                    now_it = get(ident) or {}
                    raise ValueError(
                        f"{current.get('ref', ident)} changed while its gates ran "
                        f"(was {current.get('status')}, now {now_it.get('status')}); "
                        "nothing was written. Re-check with "
                        f"`wt find {current.get('ref', ident)}` before closing again.")
                return item
            extras = {"gate_results": results, "gate_stages": stages}
            hold_review = stages[0] if stages else ""
    item = update_status(
        ident, "closed", session_id, session_uuid=session_uuid, resolution=resolution,
        expect_owner="" if force else str(session_id or ""),
        hold_review=hold_review, extras=extras, close_contract=close_contract, private_review=private_review,
    )
    if item and item.get("status") == "in_review":
        _notify_review(item, hold_review, session_id)
        return item
    if item and item.get("status") == "closed" and gh_results:
        from . import github_pipeline
        item = github_pipeline.record_results(ident, gh_results) or item
    if item and item.get("status") == "closed":
        _note_worker_ticket_done(session_id)
        try:
            from . import messages
            messages.ledger_clear_ref(str(item.get("ref") or ident))
        except Exception:  # noqa: BLE001 - ledger rows are best-effort hygiene
            pass
        try:
            with _FileLock(_lock_path()):
                data = _load_shared_unlocked()
                if _escalate_stuck_blockers(data):
                    _save_unlocked(data)
        except Exception:  # noqa: BLE001 - claim_next re-runs this sweep anyway
            pass
        _group_wake([str(p.get("ref")) for p in _group_due_for(item)], "integration")
        res = item.get("resolution") or {}
        summary = res.get("summary", "") if isinstance(res, dict) else (
            res if isinstance(res, str) else ""
        )
        _notify_ticket_event(item, "closed", detail=summary, actor=session_id)
        if not declined:
            assessment_mark_due(item.get("ref") or ident)
            item = get(item.get("ref") or ident) or item
    return item


# ---------------------------------------------------------------------------
# Plan groups (WT-33)
#
# A group is an ordinary ticket (the *parent*) that owns ONE plan: a shared
# section plus one section per *member*. Members never plan alone; they read
# their section from the parent at claim/verify time, build in ``blocked_by``
# order and verify alone. The parent is never claimed: once every child is
# closed it runs its own gates once, at one integration commit. Local store
# only; opt-in (``wt add --group-parent`` / ``--group``). Data model:
#   parent["group"] = {role: parent, members: [ref], fixes: [ref], sealed,
#                      membership_version, integration: {...}}
#   child["group"]  = {role: child, parent: ref, kind: member|integration_fix}
# docs/worker-lifecycle.md "Plan groups" has the full lifecycle.
# ---------------------------------------------------------------------------

GROUP_MAX_MEMBERS = 6
GROUP_PLAN_TEXT_MAX = 96000
GROUP_INTEGRATION_ALLOWANCE = 2
GROUP_MAX_FIXES = 8
STAGE_RETIRED_MAX = 20


class GroupClaimRefused(ValueError):
    """A claim of a group parent, or of a member whose group plan has not
    settled (or whose dependencies are not met)."""


class GroupFenced(ValueError):
    """A write from a superseded group stage: the membership version or the
    integration verify cycle moved on. Stage runners treat it as a no-op."""


class GroupChildLocked(ValueError):
    """A closed group child is part of an integration in progress."""


def group_role(item: Dict[str, Any]) -> str:
    g = item.get("group") if isinstance(item, dict) else None
    return str(g.get("role") or "") if isinstance(g, dict) else ""


def group_parent_ref(item: Dict[str, Any]) -> str:
    g = item.get("group")
    return str(g.get("parent") or "") if isinstance(g, dict) and g.get("role") == "child" else ""


def group_children(parent: Dict[str, Any]) -> List[str]:
    """Members then integration fixes, in order."""
    g = parent.get("group") or {}
    return [str(r) for r in list(g.get("members") or []) + list(g.get("fixes") or [])]


def group_mv(item: Dict[str, Any]) -> int:
    return int((item.get("group") or {}).get("membership_version") or 0)


def group_mv_suffix(item: Dict[str, Any]) -> str:
    """``:m<mv>`` on a group parent's plan supervision keys (a membership
    change restarts the plan under a fresh key), else ''."""
    return f":m{group_mv(item)}" if group_role(item) == "parent" else ""


def _new_integration() -> Dict[str, Any]:
    return {"state": "idle", "cycle": 0, "allowance": GROUP_INTEGRATION_ALLOWANCE,
            "sha": "", "commits": {}, "proven": None, "verify_cycle": 0,
            "snapshot_mv": 0, "lease": None, "blocked": ""}


def group_integration(parent: Dict[str, Any]) -> Dict[str, Any]:
    """Read-only view of a parent's integration record."""
    integ = (parent.get("group") or {}).get("integration")
    return integ if isinstance(integ, dict) else {}


def _integration(parent: Dict[str, Any]) -> Dict[str, Any]:
    g = parent.setdefault("group", {})
    if not isinstance(g.get("integration"), dict):
        g["integration"] = _new_integration()
    return g["integration"]


def group_plan_settled(parent: Dict[str, Any]) -> bool:
    """The parent is sealed and its plan accepted (or failed: build proceeds
    without one, loudly) -- members may be claimed."""
    return bool((parent.get("group") or {}).get("sealed")) and \
        (parent.get("plan") or {}).get("status") in ("accepted", "failed")


def _group_lookup(ref: str, by_ref: Optional[Dict[str, Dict[str, Any]]]) -> Optional[Dict[str, Any]]:
    if not ref:
        return None
    if by_ref is not None and ref in by_ref:
        return by_ref[ref]
    for it in _readonly_items():
        if it.get("ref") == ref:
            return it
    return None


def group_parent_of(item: Dict[str, Any],
                    by_ref: Optional[Dict[str, Dict[str, Any]]] = None) -> Optional[Dict[str, Any]]:
    return _group_lookup(group_parent_ref(item), by_ref)


def group_current_map(parent: Dict[str, Any],
                      by_ref: Optional[Dict[str, Dict[str, Any]]] = None) -> Dict[str, Any]:
    """``{child: commit}`` for every member and fix: the closing commit, ``""``
    for a no-code close, None while the child is not complete. A child
    awaiting release contributes its verified release commit."""
    out: Dict[str, Any] = {}
    for ref in group_children(parent):
        ch = _group_lookup(ref, by_ref)
        if ch is None or ch.get("status") not in ("closed", "awaiting_release"):
            out[ref] = None
            continue
        res = (ch.get("release_wait") if ch.get("status") == "awaiting_release"
               else ch.get("resolution"))
        commit = str(res.get("commit") or "") if isinstance(res, dict) else ""
        out[ref] = (commit or None) if ch.get("status") == "awaiting_release" else commit
    return out


def group_proof_state(parent: Dict[str, Any],
                      by_ref: Optional[Dict[str, Dict[str, Any]]] = None) -> str:
    """``forced`` (force-accepted with ``proof: none``), ``none`` (no
    integration proof yet), ``match`` / ``stale`` (the live child map equals /
    differs from the proven one)."""
    integ = group_integration(parent)
    if integ.get("proof") == "none":
        return "forced"
    proven = integ.get("proven")
    if not isinstance(proven, dict):
        return "none"
    return "match" if group_current_map(parent, by_ref) == dict(proven.get("commits") or {}) \
        else "stale"


def group_lease_ttl(parent: Dict[str, Any]) -> float:
    n_cmd = sum(1 for g in effective_gates(parent) if g.startswith("cmd:"))
    return float(GATE_CMD_TIMEOUT_S * (n_cmd + 1) + 300)


def group_integration_state(parent: Dict[str, Any], now: Optional[float] = None) -> str:
    """The stored state, except a ``gating`` lease past its TTL reads
    ``gating_stale`` (the sweep retakes it)."""
    integ = group_integration(parent)
    st = str(integ.get("state") or "idle")
    if st == "gating":
        lease = integ.get("lease") if isinstance(integ.get("lease"), dict) else {}
        if (time.time() if now is None else now) - _iso_ts(lease.get("at")) > group_lease_ttl(parent):
            return "gating_stale"
    return st


def _group_claim_refusal_unlocked(it: Dict[str, Any], by_ref: Dict[str, Dict[str, Any]]) -> str:
    """Why ``it`` may not be claimed as a group ticket ('' = it may)."""
    role = group_role(it)
    ref = str(it.get("ref") or "")
    if role == "parent":
        return (f"{ref} is a group parent: it is never claimed; its members are "
                f"(`wt group show {ref}`)")
    if role != "child":
        return ""
    pref = group_parent_ref(it)
    parent = by_ref.get(pref)
    if parent is None:
        return f"{ref}'s group parent {pref} does not exist"
    if not group_plan_settled(parent):
        why = "not sealed" if not (parent.get("group") or {}).get("sealed") else \
            f"plan {(parent.get('plan') or {}).get('status') or 'not started'}"
        return f"{ref} waits for its group plan ({pref}: {why})"
    state, bref = blocker_verdict(it, by_ref)
    if state != "ok":
        return f"{ref} waits on {bref} ({state})"
    return ""


def _group_claim_check_unlocked(items: List[Dict[str, Any]], it: Dict[str, Any]) -> None:
    if group_role(it):
        why = _group_claim_refusal_unlocked(it, _refs_index(items))
        if why:
            raise GroupClaimRefused(why)


def claim_blocked_by_plan(it: Dict[str, Any],
                          by_ref: Optional[Dict[str, Dict[str, Any]]] = None) -> bool:
    """``plan_pending`` extended to plan groups (WT-33): a group parent is
    never claimable and a member waits for its parent's plan."""
    if plan_pending(it):
        return True
    role = group_role(it)
    if role == "parent":
        return True
    if role != "child":
        return False
    parent = group_parent_of(it, by_ref)
    return parent is None or not group_plan_settled(parent)


def _stamp_claim_unlocked(it: Dict[str, Any], items: List[Dict[str, Any]], via: str,
                          now: str) -> Dict[str, Any]:
    """Record which group plan version a child was claimed under; returns the
    extra fields for the claim history event ({} for a non-group ticket)."""
    if group_role(it) != "child":
        return {}
    parent = _refs_index(items).get(group_parent_ref(it)) or {}
    plan = parent.get("plan") or {}
    stamp = {"parent": group_parent_ref(it),
             "plan_version": int(plan.get("accepted_version") or plan.get("version") or 0),
             "mv": group_mv(parent), "via": via, "at": now}
    if (it.get("group") or {}).get("kind") == "integration_fix":
        stamp["integration_cycle"] = int(group_integration(parent).get("cycle") or 0)
    it["group_claim"] = stamp
    it["claimed_plan_version"] = stamp["plan_version"]
    return {"group_plan_version": stamp["plan_version"], "group_mv": stamp["mv"]}


def _validate_group_unlocked(items: List[Dict[str, Any]], parent: Dict[str, Any]) -> None:
    """Every group writer ends here: same queue, no nesting, caps, and the
    parent's ``blocked_by`` is exactly members + fixes. Raises ValueError."""
    by_ref = _refs_index(items)
    ref = str(parent.get("ref") or "")
    g = parent.get("group") or {}
    if g.get("role") != "parent":
        raise ValueError(f"{ref} is not a group parent")
    if _github_backend_for_project(parent.get("project")) is not None:
        raise ValueError("plan groups are not supported on GitHub-backed queues")
    members, fixes = list(g.get("members") or []), list(g.get("fixes") or [])
    if len(members) > GROUP_MAX_MEMBERS:
        raise ValueError(f"{ref} has {len(members)} members; a group holds at most "
                         f"{GROUP_MAX_MEMBERS}")
    allowance = int(group_integration(parent).get("allowance") or GROUP_INTEGRATION_ALLOWANCE)
    if not len(fixes) <= allowance <= GROUP_MAX_FIXES:
        raise ValueError(f"{ref}: {len(fixes)} integration fixes, allowance {allowance} "
                         f"(max {GROUP_MAX_FIXES})")
    if len(set(members + fixes)) != len(members + fixes):
        raise ValueError(f"{ref}: a child is listed twice")
    for cref in members + fixes:
        ch = by_ref.get(cref)
        if ch is None:
            raise ValueError(f"{ref}: child {cref} does not exist")
        if ch.get("project") != parent.get("project"):
            raise ValueError(f"{cref} is in {ch.get('project')}, not {parent.get('project')}: "
                             "a group lives in one queue")
        cg = ch.get("group") or {}
        if cg.get("role") != "child" or cg.get("parent") != ref:
            raise ValueError(f"{cref} is not a child of {ref}")
        want = "member" if cref in members else "integration_fix"
        if cg.get("kind", "member") != want:
            raise ValueError(f"{cref} is listed as a {want} but is a {cg.get('kind')}")
        if ref in (ch.get("blocked_by") or []):
            raise ValueError(f"{cref} cannot be blocked by its own group parent {ref}")
    if list(parent.get("blocked_by") or []) != members + fixes:
        raise ValueError(f"{ref}: blocked_by must be its members + fixes")


def _group_sync_blockers_unlocked(items: List[Dict[str, Any]], parent: Dict[str, Any]) -> None:
    parent["blocked_by"] = _validate_blocked_by(items, str(parent.get("ref") or ""),
                                                group_children(parent))


def _retire_sessions_unlocked(item: Dict[str, Any], roles: Tuple[str, ...],
                              reason: str) -> List[str]:
    """Record the live handles of ``roles``' stage sessions in
    ``item["stage_retired"]`` (D10) so the reconciler's kill pass stops them.
    Runs BEFORE any archiving/clearing, in the same write as the state change
    that makes them obsolete. Dedupe by worker_id. Returns the added ids."""
    now = _now_iso()
    entries = [e for e in (item.get("stage_retired") or []) if isinstance(e, dict)]
    have = {str(e.get("worker_id") or "") for e in entries}
    found: List[Dict[str, Any]] = []
    ss = item.get("stage_session") or {}
    if ss.get("role") in roles and ss.get("worker_id"):
        found.append({"worker_id": str(ss["worker_id"]), "pid": ss.get("pid"),
                      "pid_started": str(ss.get("pid_started") or ""), "role": ss["role"],
                      "key": str(ss.get("key") or "")})
    plan = item.get("plan") or {}
    metas = {"planner": [plan.get("planner")], "plan_reviewer": [plan.get("reviewer")],
             "verifier": [item.get("verifier")]}
    for prole, wid in ((plan.get("discussion") or {}).get("participants") or {}).items():
        metas["planner" if prole == "planner" else "plan_reviewer"].append({"worker_id": wid})
    for role in roles:
        for meta in metas.get(role, []):
            if isinstance(meta, dict) and meta.get("worker_id"):
                found.append({"worker_id": str(meta["worker_id"]), "pid": None,
                              "pid_started": "", "role": role,
                              "key": str(meta.get("stage_key") or "")})
    added: List[str] = []
    for e in found:
        if e["worker_id"] in have:
            continue
        have.add(e["worker_id"])
        entries.append(dict(e, reason=str(reason), at=now))
        added.append(e["worker_id"])
    if added:
        item["stage_retired"] = entries[-STAGE_RETIRED_MAX:]
    return added


def stage_retired_ids(item: Dict[str, Any]) -> set:
    """Worker ids retired from this ticket's stages (pending or done): never
    adopted again."""
    ids = {str(e.get("worker_id") or "") for e in (item.get("stage_retired") or [])
           if isinstance(e, dict)}
    ids |= {str(h.get("worker_id") or "") for h in (item.get("history") or [])
            if isinstance(h, dict) and h.get("event") == "stage_retired"}
    ids.discard("")
    if item.get("history_resolved") is False:
        ids.add(RETIRED_UNKNOWN)  # the archive may hold more: adopt nothing (WT-47)
    return ids


def stage_retired_done(ident: Any, worker_id: str, outcome: str) -> Optional[Dict[str, Any]]:
    """The kill pass handled one retired session: drop its entry and record
    ``stage_retired`` (killed | already_gone | token_mismatch)."""
    if _github_backend_for_project(_project_from_ident(ident)) is not None:
        from . import github_pipeline

        def _gh(it):
            entries = [e for e in (it.get("stage_retired") or []) if isinstance(e, dict)]
            hit = [e for e in entries if str(e.get("worker_id")) == str(worker_id)]
            if not hit:
                return "skip"
            it["stage_retired"] = [e for e in entries if str(e.get("worker_id")) != str(worker_id)]
            if not it["stage_retired"]:
                it.pop("stage_retired")
            _append_history(it, "stage_retired", by=_by("system"), at=_now_iso(),
                            worker_id=str(worker_id), outcome=str(outcome),
                            role=hit[0].get("role"), key=hit[0].get("key"),
                            reason=hit[0].get("reason"))
        return github_pipeline.mutate(ident, _gh)
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident)
        for it in data["items"]:
            if not _matches(it, ident):
                continue
            entries = [e for e in (it.get("stage_retired") or []) if isinstance(e, dict)]
            hit = [e for e in entries if str(e.get("worker_id")) == str(worker_id)]
            if not hit:
                return None
            it["stage_retired"] = [e for e in entries if str(e.get("worker_id")) != str(worker_id)]
            if not it["stage_retired"]:
                it.pop("stage_retired")
            _append_history(it, "stage_retired", by=_by("system"), at=_now_iso(),
                            worker_id=str(worker_id), outcome=str(outcome),
                            role=hit[0].get("role"), key=hit[0].get("key"),
                            reason=hit[0].get("reason"))
            _save_unlocked(data)
            return it
    return None


def _group_block_unlocked(parent: Dict[str, Any], question: str, now: str) -> None:
    """A legacy block on a parent: never changes status, never binds a claimant."""
    parent["needs_input"] = True
    parent["block_question"] = _clip(question, 4000)
    parent["block_kind"] = "input"
    parent["blocked_at"] = now
    parent["updated_at"] = now
    _append_history(parent, "block", by=_by("system"), at=now,
                    question=_clip(question, 4000), kind="input")


def _archive_verifier(it: Dict[str, Any]) -> None:
    if it.get("verifier"):
        it["verifier_history"] = (list(it.get("verifier_history") or [])
                                  + [it["verifier"]])[-10:]
        it.pop("verifier", None)


def _group_integration_invalidate_unlocked(parent: Dict[str, Any], reason: str,
                                           retire: str = "child_reopened",
                                           child: str = "") -> None:
    """Drop the current integration (D9): no lease, no proof, back to ``idle``
    and ``open``; ``verify_cycle`` moves on so a late verdict is fenced."""
    now = _now_iso()
    integ = _integration(parent)
    old = str(integ.get("sha") or "")
    _retire_sessions_unlocked(parent, ("verifier",), retire)
    integ.update(lease=None, state="idle", proven=None, sha="")
    if parent.get("status") == "in_review":
        parent["status"] = "open"
    parent.pop("gate_pending", None)
    parent.pop("gate_stages", None)
    parent.pop("resolution", None)
    parent["verify_cycle"] = int(parent.get("verify_cycle") or 0) + 1
    _archive_verifier(parent)
    parent["updated_at"] = now
    _append_history(parent, "group_integration_invalidated", by=_by("system"), at=now,
                    child=child, sha=old, reason=_clip(reason, 1000),
                    verify_cycle=parent["verify_cycle"])


def _group_child_change_unlocked(items: List[Dict[str, Any]], child: Dict[str, Any],
                                 action: str, force: bool) -> None:
    """A writer is about to take a closed group child out of ``closed`` (or
    rewrite its resolution). During an integration that is refused
    (``GroupChildLocked``, nothing written) unless forced, which invalidates
    the integration in the same write. A finished group only notes it."""
    if group_role(child) != "child" or child.get("status") not in ("closed", "awaiting_release"):
        return
    parent = _refs_index(items).get(group_parent_ref(child))
    if parent is None:
        return
    ref, pref = str(child.get("ref") or ""), str(parent.get("ref") or "")
    integ = group_integration(parent)
    now = _now_iso()
    if parent.get("status") == "closed":
        _append_history(parent, "group_member_reopened_after_close", by=_by("system"), at=now,
                        child=ref, action=action)
        parent["updated_at"] = now
        return
    if not (integ.get("state") in ("gating", "verifying", "reviewing")
            or parent.get("status") == "in_review"):
        return
    if not force:
        sha = (integ.get("commits") or {}).get(ref) or \
            ((child.get("resolution") or {}).get("commit") if isinstance(child.get("resolution"), dict) else "") \
            or "no-code"
        raise GroupChildLocked(f"{pref} is integrating {ref}@{sha}; wt reopen --force "
                               f"invalidates that integration")
    _group_integration_invalidate_unlocked(parent, f"{ref} {action} (forced)", child=ref)


def _group_file_fix_unlocked(data: Dict[str, Any], parent: Dict[str, Any], findings: str,
                             guidance: str = "") -> Dict[str, Any]:
    """File one ``integration_fix`` child (system-owned: never planned, not
    counted in the member cap, membership_version unchanged)."""
    integ = _integration(parent)
    pref = str(parent.get("ref") or "")
    commits = integ.get("commits") or {}
    cmap = "\n".join(f"- {r}: {s or '(no code)'}" for r, s in commits.items()) or "- (none)"
    text = (f"Integration fix for group {pref} (integration cycle {integ.get('cycle', 0)}).\n\n"
            f"Findings:\n{findings or '(none recorded)'}\n\n"
            f"Integration commit: {integ.get('sha') or 'none'}\nPer-child commits:\n{cmap}"
            + (f"\n\nHuman guidance:\n{guidance}" if guidance else "")
            + f"\n\nFix the integration in one commit on top of all of them; `wt plan show "
            f"{pref}` has the group plan.")
    gates = [g for g in effective_gates(parent) if g != "plan" and not g.startswith("plan:")]
    fix = _new_item_unlocked(
        data, note=f"Integration fix for {pref}", text=text, source="wt",
        proj=str(parent.get("project") or ""), annotation_id="", url="",
        title=_clip(f"Integration fix {pref}: {parent.get('title') or parent.get('note') or ''}", 200),
        selector="", screenshot_path="", repo_path=str(parent.get("repo_path") or ""),
        lane=str(parent.get("lane") or "normal"), item_type=str(parent.get("type") or ""),
        readiness="", priority=str(parent.get("priority") or ""), value="", confidence="",
        model_floor="", planner_model="", verifier_model=str(parent.get("verifier_model") or ""),
        submitter=str(parent.get("submitter") or ""), submitter_explicit=False,
        pre_ack=bool(parent.get("pre_ack") or parent.get("product_ack")), blocked_by=None,
        gates=None, accept_line=str(parent.get("accept") or ""))
    fix["gates"] = gates
    if parent.get("submitter_node"):
        fix["submitter_node"] = parent["submitter_node"]  # same filer, same host
    fix["group"] = {"role": "child", "parent": pref, "kind": "integration_fix"}
    g = parent["group"]
    g["fixes"] = list(g.get("fixes") or []) + [fix["ref"]]
    _group_sync_blockers_unlocked(data["items"], parent)
    return fix


def _group_integration_failed_unlocked(data: Dict[str, Any], parent: Dict[str, Any],
                                       findings: str) -> Optional[Dict[str, Any]]:
    """D7.4 (verify fail, ``wt reject P``, cmd fail, divergence): never
    reject_with. File a fix while the allowance lasts, else cap and block the
    parent for a human. Closed children are never reopened."""
    now = _now_iso()
    pref = str(parent.get("ref") or "")
    integ = _integration(parent)
    _retire_sessions_unlocked(parent, ("verifier",), "integration_failed")
    integ.update(lease=None, findings=_clip(findings, 4000))
    if parent.get("status") == "in_review":
        parent["status"] = "open"
    _archive_verifier(parent)
    parent.pop("gate_pending", None)
    parent.pop("gate_stages", None)
    parent.pop("resolution", None)
    parent["gate_feedback"] = _clip(findings, 4000)
    parent["updated_at"] = now
    fixes = list((parent.get("group") or {}).get("fixes") or [])
    allowance = int(integ.get("allowance") or GROUP_INTEGRATION_ALLOWANCE)
    if len(fixes) < allowance:
        fix = _group_file_fix_unlocked(data, parent, findings)
        integ["state"] = "fixing"
        _append_history(parent, "group_integration_failed", by=_by("system"), at=now,
                        text=_clip(findings, 1000), cycle=integ.get("cycle"), fix=fix["ref"])
        return fix
    integ["state"] = "capped"
    _append_history(parent, "group_integration_failed", by=_by("system"), at=now,
                    text=_clip(findings, 1000), cycle=integ.get("cycle"), capped=True)
    _group_block_unlocked(parent, (
        f"Integration of {pref} failed after {len(fixes)} fix(es) (cycle "
        f"{integ.get('cycle')}): {_clip(findings, 1500)} Decide: `wt answer {pref} "
        f"\"<guidance>\"` or `wt group fix {pref} --text \"...\"` files one more fix; "
        f"`wt accept {pref} --force` closes it (add --no-proof when no integration "
        f"commit contains every member)."), now)
    return None


def _group_fix_unlocked(data: Dict[str, Any], parent: Dict[str, Any], guidance: str) -> Dict[str, Any]:
    """Capped -> one more fix (``allowance + 1``) with the latest findings and
    the human's guidance."""
    pref = str(parent.get("ref") or "")
    integ = _integration(parent)
    if integ.get("state") != "capped":
        raise ValueError(f"{pref}'s integration is {integ.get('state') or 'idle'}, not capped: "
                         "nothing to override")
    allowance = int(integ.get("allowance") or GROUP_INTEGRATION_ALLOWANCE)
    if allowance >= GROUP_MAX_FIXES:
        raise ValueError(f"{pref} already had {GROUP_MAX_FIXES} integration fixes; only "
                         f"`wt accept {pref} --force [--no-proof]` closes it now")
    integ["allowance"] = allowance + 1
    fix = _group_file_fix_unlocked(data, parent, str(integ.get("findings") or ""), guidance)
    integ["state"] = "fixing"
    _clear_block(parent)
    now = _now_iso()
    parent["updated_at"] = now
    _append_history(parent, "group_fix_override", by=_by("human"), at=now, fix=fix["ref"],
                    allowance=integ["allowance"], text=_clip(guidance, 1000))
    return fix


def _group_refuse_completion_unlocked(parent: Dict[str, Any], problem: str) -> str:
    _group_integration_invalidate_unlocked(parent, f"completion refused: {problem}",
                                           retire="completion_refused")
    _append_history(parent, "group_completion_refused", by=_by("system"), at=_now_iso(),
                    reason=_clip(problem, 1000))
    ref = str(parent.get("ref") or "")
    return (f"{ref}: completion refused ({problem}); the integration was invalidated "
            "and re-runs once every child is closed")


def _group_close_unlocked(data: Dict[str, Any], parent: Dict[str, Any], *, forced: bool = False,
                          no_proof: bool = False, by: str = "system") -> str:
    """The ONLY way a parent reaches ``closed`` (D9). Requires, under the
    lock, every member and fix closed and the live child map equal to the
    proven one with ``resolution.commit == proven.sha`` (``no_proof`` skips
    only the map/sha part). On failure it invalidates, writes
    ``group_completion_refused`` and returns the refusal (the caller saves,
    then raises GroupFenced); '' when closed."""
    by_ref = _refs_index(data["items"])
    integ = _integration(parent)
    cur = group_current_map(parent, by_ref)
    open_kids = [r for r, v in cur.items() if v is None]
    proven = integ.get("proven") if isinstance(integ.get("proven"), dict) else None
    proven_ok = bool(proven) and cur == dict(proven.get("commits") or {})
    if open_kids:
        return _group_refuse_completion_unlocked(parent, f"children not closed: {', '.join(open_kids)}")
    if no_proof and not proven_ok:
        parent["resolution"] = {
            "summary": _clip("force-accepted WITHOUT an integration commit containing all "
                             f"members: {integ.get('findings') or 'no integration proof'}", 4000),
            "commit": ""}
        integ["proof"] = "none"
    else:
        if not proven:
            return _group_refuse_completion_unlocked(parent, "no integration proof")
        if not proven_ok:
            return _group_refuse_completion_unlocked(
                parent, "the child commit map changed since the integration proof")
        if forced:
            parent["resolution"] = {"summary": "force-accepted after integration failures",
                                    "commit": str(proven.get("sha") or "")}
        res = parent.get("resolution") if isinstance(parent.get("resolution"), dict) else {}
        if str(res.get("commit") or "") != str(proven.get("sha") or ""):
            return _group_refuse_completion_unlocked(
                parent, "resolution commit is not the proven integration commit")
    now = _now_iso()
    parent["status"] = "closed"
    parent["closed_at"] = now
    parent["updated_at"] = now
    parent.pop("gate_pending", None)
    parent.pop("gate_stages", None)
    _clear_block(parent)
    integ.update(state="done", lease=None)
    _drop_claim_proc_unlocked(parent)
    parent["gate_accepted_by"] = str(by)
    _append_history(parent, "accept", by=_by("human" if forced else "system", str(by)), at=now,
                    forced=True if forced else None,
                    proof="none" if integ.get("proof") == "none" else "proven",
                    commit=str((parent.get("resolution") or {}).get("commit") or ""))
    _escalate_stuck_blockers(data)
    return ""


def _after_group_close(item: Dict[str, Any], by: str, actors: Any = None) -> None:
    ref = str(item.get("ref") or "")
    _log("ACCEPT", f"{ref} (group integration)", queue=item.get("project", ""))
    try:
        from . import messages
        messages.ledger_clear_ref(ref)
    except Exception:  # noqa: BLE001 - ledger rows are best-effort hygiene
        pass
    res = item.get("resolution") or {}
    _notify_ticket_event(item, "closed", detail=res.get("summary", "") if isinstance(res, dict) else "",
                         actor=actors if actors is not None else by)
    assessment_mark_due(ref)


def _group_wake(refs: List[str], why: str) -> None:
    try:
        from . import stages as _stages
        for ref in refs:
            _stages.request(ref, why)
    except Exception:  # noqa: BLE001 - the daemon tick recovers from state
        pass


def _group_due_unlocked(items: List[Dict[str, Any]], now: Optional[float] = None) -> List[Dict[str, Any]]:
    """Parents whose integration should run now (D7.1): open, sealed, plan
    settled, no open question, every child done, and idle/fixing with no
    open fix -- or gating with a lease past its TTL."""
    from . import config
    by_ref = _refs_index(items)
    out: List[Dict[str, Any]] = []
    for it in items:
        if group_role(it) != "parent" or it.get("status") != "open" or it.get("needs_input"):
            continue
        if config.ticket_is_archived(it) or config.is_tracker(it.get("project", "")):
            continue
        if not group_plan_settled(it) or blocker_verdict(it, by_ref)[0] != "ok":
            continue
        st = group_integration_state(it, now)
        if st in ("idle", "fixing"):
            if any(_blocker_state(by_ref.get(f) or {}) != "satisfied"
                   for f in (it.get("group") or {}).get("fixes") or []):
                continue
            out.append(it)
        elif st == "gating_stale":
            out.append(it)
    return out


def _group_due_for(item: Optional[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The parent of a just-closed child when its integration is now due
    (the close sites wake the daemon for it)."""
    pref = group_parent_ref(item or {})
    if not pref:
        return []
    try:
        with _FileLock(_lock_path()):
            return [p for p in _group_due_unlocked(_readonly_items())
                    if str(p.get("ref")) == pref]
    except Exception:  # noqa: BLE001 - the daemon tick finds it anyway
        return []


def group_due_refs() -> List[str]:
    with _FileLock(_lock_path()):
        return [str(p.get("ref")) for p in _group_due_unlocked(_readonly_items())]


def group_sweep(only_ref: str = "") -> List[Tuple[str, str]]:
    """Run every due integration (D7.1): take a lease (lock), find the one
    commit containing every child and run the parent's gates there (no
    lock), then commit the outcome (lock, CAS on the lease and the child map).
    Returns ``(ref, outcome)`` pairs."""
    import uuid
    leases: List[Tuple[str, str, Dict[str, Any], Dict[str, str]]] = []
    if not any(not only_ref or str(p.get("ref")) == only_ref
               for p in _group_due_unlocked(_readonly_items())):
        return []
    with _FileLock(_lock_path()):
        data = _load_unlocked()
        due = [p for p in _group_due_unlocked(data["items"])
               if not only_ref or str(p.get("ref")) == only_ref]
        if not due:
            return []
        by_ref = _refs_index(data["items"])
        now = _now_iso()
        for p in due:
            integ = _integration(p)
            if integ.get("state") == "gating":
                _append_history(p, "group_lease_retaken", by=_by("system"), at=now,
                                token=str((integ.get("lease") or {}).get("token") or ""))
            token = uuid.uuid4().hex[:12]
            commits = {r: str(v or "") for r, v in group_current_map(p, by_ref).items()}
            integ.update(state="gating", lease={"token": token, "at": now},
                         snapshot_mv=group_mv(p), commits=commits, blocked="")
            p["updated_at"] = now
            leases.append((str(p["ref"]), token, json.loads(json.dumps(p)), commits))
        _save_unlocked(data)
    acted: List[Tuple[str, str]] = []
    for ref, token, snap, commits in leases:
        sha, source, problem = "", "", ""
        results: List[Dict[str, Any]] = []
        stages: List[str] = []
        try:
            from . import integration_git
            repo = str(snap.get("repo_path") or "")
            if not repo:
                from . import config as _config
                repo = str(_config.repo_path(str(snap.get("project") or "")) or "")
            sha, source, problem = integration_git.containing_sha(repo, commits)
            if sha and not problem:
                snap["repo_path"] = repo
                results, stages = evaluate_gates(snap, sha, pinned=True)
        except Exception as exc:  # noqa: BLE001 - recorded as a setup failure
            problem = f"gate_setup: {exc}"
        acted.append((ref, _group_integration_commit(ref, token, commits, sha, source,
                                                     problem, results, stages)))
    return acted


def _group_integration_commit(ref: str, token: str, commits: Dict[str, str], sha: str,
                              source: str, problem: str, results: List[Dict[str, Any]],
                              stages: List[str]) -> str:
    notify, closed, refused = "", None, ""
    with _FileLock(_lock_path()):
        data = _load_unlocked()
        by_ref = _refs_index(data["items"])
        p = by_ref.get(ref)
        if p is None:
            return "gone"
        integ = _integration(p)
        now = _now_iso()
        lease = integ.get("lease") if isinstance(integ.get("lease"), dict) else {}
        why = ""
        if lease.get("token") != token:
            why = "lease lost"
        elif integ.get("state") != "gating":
            why = f"state {integ.get('state')}"
        elif p.get("status") != "open":
            why = f"status {p.get('status')}"
        elif p.get("needs_input"):
            why = "needs input"
        elif int(integ.get("snapshot_mv") or 0) != group_mv(p):
            why = "membership changed"
        elif group_current_map(p, by_ref) != commits:
            why = "child commits changed"
        if why:
            if lease.get("token") == token:
                integ.update(state="idle", lease=None)
            _append_history(p, "group_integration_discarded", by=_by("system"), at=now,
                            reason=why, token=token)
            _save_unlocked(data)
            return "discarded"
        integ["cycle"] = int(integ.get("cycle") or 0) + 1
        integ["lease"] = None
        setup = next((r for r in results if r.get("setup_failed")), None)
        outcome = ""
        if problem.startswith("commit_missing") or problem.startswith("no_repo") \
                or problem.startswith("gate_setup") or setup is not None:
            kind = "commit_missing" if problem.startswith("commit_missing") else "gate_setup"
            integ.update(state="idle", blocked=kind)
            detail = problem or str((setup or {}).get("output_tail") or "")
            _append_history(p, "group_integration_blocked", by=_by("system"), at=now,
                            kind=kind, text=_clip(detail, 1000), cycle=integ["cycle"])
            if kind == "commit_missing":
                _, cref, csha = (problem.split(" ", 2) + ["", ""])[:3]
                question = (f"commit {csha} of {cref} not found in "
                            f"{p.get('repo_path') or 'the queue repo'}; push/fetch it, then "
                            f"`wt answer {ref} \"retry\"`.")
            else:
                question = (f"The integration gates for {ref} could not be set up at "
                            f"{sha or 'the integration commit'}: {_clip(detail, 800)}. Fix it, "
                            f"then `wt answer {ref} \"retry\"`.")
            _group_block_unlocked(p, question, now)
            outcome = kind
        elif not sha:
            findings = ("commits diverge: "
                        + ", ".join(f"{r}@{s}" for r, s in commits.items() if s)
                        + "; produce one commit containing all of them")
            _group_integration_failed_unlocked(data, p, findings)
            outcome = "diverged"
        else:
            integ.update(sha=sha, sha_source=source,
                         proven={"sha": sha, "commits": dict(commits)})
            p["resolution"] = {"summary": _clip(f"integration of {', '.join(commits)}", 4000),
                               "commit": sha}
            p["gate_results"] = list(p.get("gate_results") or []) + list(results)
            _append_history(p, "group_integrate", by=_by("system"), at=now, sha=sha,
                            source=source, cycle=integ["cycle"], commits=dict(commits))
            failed = [r for r in results if not r.get("passed")]
            if failed:
                f = failed[0]
                _group_integration_failed_unlocked(
                    data, p, f"gate {f['gate']} failed at {sha[:12]} (exit {f['exit_code']}): "
                             f"{str(f.get('output_tail') or '')[-600:].strip()}")
                outcome = "gate_failed"
            elif stages:
                p["status"] = "in_review"
                p["gate_stages"] = list(stages)
                p["gate_pending"] = stages[0]
                p["closed_at"] = None
                extra: Dict[str, Any] = {}
                if stages[0] == "verify":
                    _archive_verifier(p)
                    p["verify_cycle"] = int(p.get("verify_cycle") or 0) + 1
                    integ.update(state="verifying", verify_cycle=p["verify_cycle"])
                    extra["verify_cycle"] = p["verify_cycle"]
                else:
                    integ["state"] = "reviewing"
                _append_history(p, "in_review", by=_by("system"), at=now, reviewer=stages[0],
                                **extra)
                notify = stages[0]
                outcome = integ["state"]
            else:
                refused = _group_close_unlocked(data, p)
                closed = None if refused else p
                outcome = "refused" if refused else "closed"
        p["updated_at"] = now
        _save_unlocked(data)
    if notify:
        _notify_review(p, notify, "system")
        _group_wake([ref], "integration")
    if closed is not None:
        _after_group_close(closed, "system")
    _log("INTEGRATE", f"{ref} cycle {integ.get('cycle')}: {outcome}"
         + (f" at {sha[:12]}" if sha else ""), queue=str(p.get("project") or ""))
    return outcome


def _group_add_member_unlocked(data: Dict[str, Any], parent: Dict[str, Any],
                               child: Dict[str, Any], now: str) -> None:
    pref, cref = str(parent.get("ref") or ""), str(child.get("ref") or "")
    g = parent.get("group") or {}
    if g.get("role") != "parent":
        raise ValueError(f"{pref} is not a group parent")
    if g.get("sealed"):
        raise ValueError(f"{pref} is sealed: members change only by `wt group detach`")
    if len(g.get("members") or []) >= GROUP_MAX_MEMBERS:
        raise ValueError(f"{pref} already has {GROUP_MAX_MEMBERS} members (the cap)")
    if child.get("project") != parent.get("project"):
        raise ValueError(f"{cref} is in {child.get('project')}, not {parent.get('project')}: "
                         "a group lives in one queue")
    if group_role(child):
        raise ValueError(f"{cref} is already in a group ({group_role(child)})")
    if child.get("status") != "open" or child.get("claimed_by") or child.get("parked"):
        raise ValueError(f"{cref} must be open, unclaimed and not parked to join a group "
                         f"(status {child.get('status')})")
    if pref in (child.get("blocked_by") or []):
        raise ValueError(f"{cref} cannot be blocked by its own group parent {pref}")
    g["members"] = list(g.get("members") or []) + [cref]
    g["membership_version"] = int(g.get("membership_version") or 0) + 1
    child["group"] = {"role": "child", "parent": pref, "kind": "member"}
    child["updated_at"] = now
    _group_sync_blockers_unlocked(data["items"], parent)
    _append_history(child, "group_attach", by=_by("human"), at=now, parent=pref)
    _append_history(parent, "group_attach", by=_by("human"), at=now, child=cref,
                    mv=g["membership_version"])


def _group_seal_unlocked(parent: Dict[str, Any], now: str) -> None:
    g = parent.get("group") or {}
    pref = str(parent.get("ref") or "")
    if g.get("sealed"):
        raise ValueError(f"{pref} is already sealed")
    if len(g.get("members") or []) < 2:
        raise ValueError(f"{pref} has {len(g.get('members') or [])} member(s); a group "
                         "needs at least 2 to seal")
    g["sealed"] = True
    g["membership_version"] = int(g.get("membership_version") or 0) + 1
    parent["updated_at"] = now
    _append_history(parent, "group_seal", by=_by("human"), at=now,
                    members=list(g.get("members") or []), mv=g["membership_version"])


def _parent_gates(gates: Optional[List[str]]) -> List[str]:
    """A parent's gates always include ``plan``; ``verify`` unless an explicit
    gate list omits it."""
    out = validate_gates(gates) if gates else ["verify"]
    if not any(g == "plan" or g.startswith("plan:") for g in out):
        out = ["plan"] + out
    return out


def _find_unlocked(items: List[Dict[str, Any]], ident: Any) -> Dict[str, Any]:
    found = next((it for it in items if _matches(it, ident)), None)
    if found is None:
        raise ValueError(f"{ident} does not exist")
    return found


def _group_write(fn) -> Any:
    """Run ``fn(data)`` under the store lock; one save."""
    with _FileLock(_lock_path()):
        data = _load_unlocked()
        out = fn(data)
        _save_unlocked(data)
        return out


def group_attach(parent_ref: Any, refs: List[str], replan: bool = False,
                 seal: bool = False) -> Dict[str, Any]:
    """Adopt open, unclaimed, unparked same-queue tickets as members of an
    unsealed group (one write). A ticket with its own plan needs ``replan``
    (the plan moves to history ``plan_superseded``)."""
    def _do(data):
        items = data["items"]
        parent = _find_unlocked(items, parent_ref)
        if group_role(parent) != "parent":
            raise ValueError(f"{parent.get('ref')} is not a group parent")
        now = _now_iso()
        for raw in refs:
            child = _find_unlocked(items, raw)
            if (child.get("plan") or {}).get("status"):
                if not replan:
                    raise ValueError(f"{child.get('ref')} has a plan of its own (status "
                                     f"{child['plan'].get('status')}); --replan moves it to "
                                     "history and plans it with the group")
                _retire_sessions_unlocked(child, ("planner", "plan_reviewer"), "replan")
                _append_history(child, "plan_superseded", by=_by("human"), at=now,
                                text=_clip(child["plan"].get("text") or "", 24000),
                                status=child["plan"].get("status"),
                                parent=str(parent.get("ref")))
                child.pop("plan", None)
                child.pop("stage_session", None)
            _group_add_member_unlocked(data, parent, child, now)
        if seal:
            _group_seal_unlocked(parent, now)
        _validate_group_unlocked(items, parent)
        return parent
    parent = _group_write(_do)
    if seal:
        _group_wake([str(parent["ref"])], "seal")
    return parent


def group_seal(parent_ref: Any) -> Dict[str, Any]:
    """Seal the membership (>= 2 members) and start the group plan."""
    def _do(data):
        parent = _find_unlocked(data["items"], parent_ref)
        if group_role(parent) != "parent":
            raise ValueError(f"{parent.get('ref')} is not a group parent")
        _group_seal_unlocked(parent, _now_iso())
        _validate_group_unlocked(data["items"], parent)
        return parent
    parent = _group_write(_do)
    _group_wake([str(parent["ref"])], "seal")
    return parent


def _group_plan_restart_unlocked(parent: Dict[str, Any], reason: str) -> None:
    """Membership changed while the plan was in flight: retire the live plan
    sessions (first), archive the roles, end any discussion and plan afresh
    under the new ``:m<mv>`` keys."""
    now = _now_iso()
    _retire_sessions_unlocked(parent, ("planner", "plan_reviewer"), "mv")
    plan = dict(parent.get("plan") or {})
    _plan_archive_role(plan, "planner")
    _plan_archive_role(plan, "reviewer")
    disc = plan.pop("discussion", None)
    if disc:
        plan["discussion_history"] = (list(plan.get("discussion_history") or [])
                                      + [dict(disc, ended="superseded", ended_at=now)])[-5:]
    plan.update(status="planning", membership_version=group_mv(parent))
    plan.pop("escalated", None)
    parent["plan"] = plan
    parent.pop("stage_session", None)
    _append_history(parent, "group_plan_restart", by=_by("system"), at=now,
                    mv=group_mv(parent), reason=_clip(reason, 500))


def group_detach(ident: Any) -> Dict[str, Any]:
    """Take a member out of its group (members only; closed members and
    integration fixes never). See the D2 detach table in
    docs/worker-lifecycle.md."""
    def _do(data):
        items = data["items"]
        child = _find_unlocked(items, ident)
        cref = str(child.get("ref") or "")
        cg = child.get("group") or {}
        if cg.get("role") != "child":
            raise ValueError(f"{cref} is not a group member")
        if cg.get("kind") == "integration_fix":
            raise ValueError(f"{cref} is an integration fix: fixes are not detachable "
                             "(close it no-code to drop it; integration re-runs)")
        if child.get("status") == "closed":
            raise ValueError(f"{cref} is closed: closed members never detach")
        parent = _find_unlocked(items, cg.get("parent"))
        pref = str(parent.get("ref") or "")
        g = parent["group"]
        integ = _integration(parent)
        pst = str((parent.get("plan") or {}).get("status") or "")
        if parent.get("status") == "closed":
            raise ValueError(f"{pref} is closed; the group is finished")
        if integ.get("state") in ("gating", "verifying", "reviewing") \
                or parent.get("status") == "in_review":
            raise ValueError(f"{pref} is integrating; detach is refused until it finishes")
        sealed = bool(g.get("sealed"))
        if sealed and len(g.get("members") or []) <= 1:
            raise ValueError(f"{cref} is the last member of sealed {pref}")
        if sealed and pst in ("accepted", "failed") and child.get("status") != "open":
            raise ValueError(f"{cref} is {child.get('status')}: after the plan is accepted "
                             "only an open member detaches")
        now = _now_iso()
        g["members"] = [r for r in g.get("members") or [] if r != cref]
        child.pop("group", None)
        child["updated_at"] = now
        _group_sync_blockers_unlocked(items, parent)
        _append_history(child, "group_detach", by=_by("human"), at=now, parent=pref)
        if sealed:
            g["membership_version"] = int(g.get("membership_version") or 0) + 1
            plan = dict(parent.get("plan") or {})
            sections = dict(plan.get("sections") or {})
            if cref in sections:
                _append_history(parent, "group_section_removed", by=_by("system"), at=now,
                                child=cref, text=_clip(sections.pop(cref), 24000))
            plan["sections"] = sections
            reviews = dict(plan.get("section_reviews") or {})
            reviews.pop(cref, None)
            plan["section_reviews"] = reviews
            parent["plan"] = plan
            if pst == "blocked":
                # Exhausted: the latest text minus REF goes back to review
                # (budget kept); the human block is answered by the detach.
                _retire_sessions_unlocked(parent, ("planner", "plan_reviewer"), "mv")
                _plan_archive_role(plan, "reviewer")
                plan.update(status="reviewing", version=int(plan.get("version") or 0) + 1,
                            membership_version=group_mv(parent))
                plan.pop("escalated", None)
                parent.pop("stage_session", None)
                _clear_block(parent)
                _append_history(parent, "group_detach_unblock", by=_by("human"), at=now,
                                child=cref, version=plan["version"], mv=group_mv(parent))
            elif pst in ("planning", "reviewing", "discussing"):
                _group_plan_restart_unlocked(parent, f"{cref} detached")
        parent["updated_at"] = now
        _append_history(parent, "group_detach", by=_by("human"), at=now, child=cref,
                        mv=group_mv(parent))
        _validate_group_unlocked(items, parent)
        return child, pref, sealed
    child, pref, sealed = _group_write(_do)
    if sealed:
        _group_wake([pref], "detach")
    return child


def group_fix(parent_ref: Any, text: str = "") -> Dict[str, Any]:
    """Capped integration -> one more fix with the human's guidance."""
    def _do(data):
        parent = _find_unlocked(data["items"], parent_ref)
        if group_role(parent) != "parent":
            raise ValueError(f"{parent.get('ref')} is not a group parent")
        fix = _group_fix_unlocked(data, parent, str(text or ""))
        _validate_group_unlocked(data["items"], parent)
        return fix
    return _group_write(_do)


def group_show(parent_ref: Any) -> Dict[str, Any]:
    """Read-only summary of a group (``wt group show``)."""
    items = _load_unlocked()["items"]
    by_ref = _refs_index(items)
    it = _find_unlocked(items, parent_ref)
    if group_role(it) == "child":
        it = by_ref.get(group_parent_ref(it)) or it
    if group_role(it) != "parent":
        raise ValueError(f"{it.get('ref')} is not in a group")
    g = it.get("group") or {}
    integ = group_integration(it)

    def _kid(r):
        ch = by_ref.get(r) or {}
        res = ch.get("resolution") if isinstance(ch.get("resolution"), dict) else {}
        return {"ref": r, "title": ch.get("title") or ch.get("note", "")[:80],
                "status": ch.get("status"), "commit": str(res.get("commit") or ""),
                "blocked_by": list(ch.get("blocked_by") or []),
                "kind": (ch.get("group") or {}).get("kind", "member")}
    return {"ref": it.get("ref"), "title": it.get("title") or "", "status": it.get("status"),
            "sealed": bool(g.get("sealed")), "membership_version": group_mv(it),
            "plan_status": (it.get("plan") or {}).get("status") or "",
            "plan_version": (it.get("plan") or {}).get("version") or 0,
            "members": [_kid(r) for r in g.get("members") or []],
            "fixes": [_kid(r) for r in g.get("fixes") or []],
            "integration": dict(integ, state=group_integration_state(it)),
            "proof": group_proof_state(it, by_ref),
            "needs_input": bool(it.get("needs_input")),
            "block_question": it.get("block_question") or ""}


# --- group plan text --------------------------------------------------------
_GROUP_HEADING_RE = _re.compile(r"^##[ \t]+(Shared|Section:[ \t]*(\S+))[ \t]*$", _re.M | _re.I)
GROUP_PLAN_UNCHANGED = "(unchanged)"


def _split_group_plan(text: str, members: List[str],
                      prior: Optional[Dict[str, str]] = None) -> Tuple[str, Dict[str, str]]:
    """``## Shared`` then one ``## Section: <REF>`` per member, in any order.
    Raises on a missing/unknown/duplicate section; a body of ``(unchanged)``
    copies the prior section. No silent clip (OPS-1300): each section is at
    most PLAN_TEXT_MAX and the whole plan GROUP_PLAN_TEXT_MAX."""
    text = str(text or "").strip()
    if len(text) > GROUP_PLAN_TEXT_MAX:
        raise ValueError(f"group plan is {len(text)} chars, over the {GROUP_PLAN_TEXT_MAX} "
                         "limit; condense it and resubmit")
    heads = list(_GROUP_HEADING_RE.finditer(text))
    fmt = ("a group plan is `## Shared` followed by one `## Section: <REF>` per member ("
           + ", ".join(members) + ")")
    if not heads or heads[0].group(1).lower() != "shared":
        raise ValueError(f"missing `## Shared`: {fmt}")
    canon = {m.upper(): m for m in members}
    shared: Optional[str] = None
    sections: Dict[str, str] = {}
    pre = text[:heads[0].start()].strip()
    for i, m in enumerate(heads):
        body = text[m.end():heads[i + 1].start() if i + 1 < len(heads) else len(text)].strip()
        if m.group(1).lower() == "shared":
            if shared is not None:
                raise ValueError(f"duplicate `## Shared`: {fmt}")
            shared = (pre + "\n\n" + body).strip() if pre else body
            continue
        ref = canon.get(str(m.group(2)).upper())
        if ref is None:
            raise ValueError(f"section for unknown member {m.group(2)}: {fmt}")
        if ref in sections:
            raise ValueError(f"duplicate section for {ref}: {fmt}")
        if body == GROUP_PLAN_UNCHANGED:
            if not (prior or {}).get(ref):
                raise ValueError(f"section {ref} says {GROUP_PLAN_UNCHANGED} but has no prior text")
            body = str(prior[ref])
        sections[ref] = body
    missing = [m for m in members if m not in sections]
    if missing:
        raise ValueError(f"missing section(s) for {', '.join(missing)}: {fmt}")
    for name, body in [("Shared", shared or "")] + list(sections.items()):
        if len(body) > PLAN_TEXT_MAX:
            raise ValueError(f"section {name} is {len(body)} chars, over the {PLAN_TEXT_MAX} "
                             "limit; condense it and resubmit")
    if len(shared or "") + sum(len(v) for v in sections.values()) > GROUP_PLAN_TEXT_MAX:
        raise ValueError(f"group plan sections total over {GROUP_PLAN_TEXT_MAX} chars; condense")
    return shared or "", {m: sections[m] for m in members}


def render_plan(item: Dict[str, Any], by_ref: Optional[Dict[str, Dict[str, Any]]] = None,
                sections: Any = "all") -> str:
    """One renderer for goals, ``wt plan show``, the claim note and the
    verifier: a non-group ticket's plan text unchanged; a parent's shared
    section plus ``sections`` (``"all"``, one member ref, or None for shared
    only); a child's shared + own section."""
    role = group_role(item)
    if role == "child":
        parent = group_parent_of(item, by_ref) or {}
        if not parent:
            return ""
        return render_plan(parent, by_ref, sections=str(item.get("ref") or "")
                           if sections == "all" else sections)
    plan = item.get("plan") or {}
    if role != "parent":
        text = str(plan.get("text") or "")
        for s in plan.get("supplements") or []:
            if isinstance(s, dict) and s.get("status") == "accepted":
                text += (f"\n\n## Accepted supplement s{s.get('n')} (reviewed after "
                         f"v{s.get('base_version')} was accepted)\n{s.get('text', '')}")
        return text
    out = [f"## Shared\n{str(plan.get('text') or '').strip()}"]
    secs = dict(plan.get("sections") or {})
    members = list((item.get("group") or {}).get("members") or [])
    if sections == "all":
        want = members
    elif sections:
        want = [str(sections)]
    else:
        want = []
    for ref in want:
        out.append(f"## Section: {ref}\n{str(secs.get(ref) or '(no section)').strip()}")
    return "\n\n".join(out)


def _group_fence_mv(it: Dict[str, Any], expect_mv: Optional[int]) -> None:
    """Group-parent plan writes carry the membership version they were
    written for; a stale one is fenced (D2)."""
    if group_role(it) != "parent":
        return
    cur = group_mv(it)
    if expect_mv is None:
        raise ValueError(f"{it.get('ref')} is a group parent: pass --mv {cur} "
                         "(its membership version)")
    if int(expect_mv) != cur:
        raise GroupFenced(f"stale: group membership changed (v{int(expect_mv)}→v{cur})")


def _group_accept_unlocked(data: Dict[str, Any], it: Dict[str, Any], by: str, force: bool,
                           no_proof: bool) -> str:
    ref = str(it.get("ref") or "")
    st = it.get("status")
    if not force:
        if st != "in_review":
            raise ValueError(f"{ref} is {st}, not in_review -- nothing to accept")
        if it.get("gate_pending") == "verify":
            raise ValueError(f"{ref} is waiting on its integration verifier's verdict "
                             "(wt verdict); --force overrides")
        return _group_close_unlocked(data, it, by=by)
    if st not in ("open", "in_review"):
        raise ValueError(f"{ref} is {st}; nothing to force-accept")
    if not group_plan_settled(it):
        raise ValueError(f"{ref}'s group plan has not settled; nothing to accept")
    by_ref = _refs_index(data["items"])
    cur = group_current_map(it, by_ref)
    open_kids = [r for r, v in cur.items() if v is None]
    if open_kids:
        raise ValueError(f"{ref} still has open children: {', '.join(open_kids)}")
    integ = _integration(it)
    proven = integ.get("proven") if isinstance(integ.get("proven"), dict) else None
    proven_ok = bool(proven) and cur == dict(proven.get("commits") or {})
    if not proven_ok and not no_proof:
        why = "no integration commit was found" if not proven else \
            "its integration proof predates a later child commit"
        raise ValueError(f"{ref} is not proven ({why}); `wt accept {ref} --force --no-proof` "
                         "closes it without an integration commit containing every member")
    integ["lease"] = None
    if st == "in_review":
        it["verify_cycle"] = int(it.get("verify_cycle") or 0) + 1
    _retire_sessions_unlocked(it, ("verifier",), "force_accept")
    _archive_verifier(it)
    it.pop("gate_pending", None)
    it.pop("gate_stages", None)
    return _group_close_unlocked(data, it, forced=True, no_proof=not proven_ok, by=by)


def _group_verdict(ident: Any, passed: bool, findings: str, by: str,
                   expect_verify_cycle: Optional[int]) -> Optional[Dict[str, Any]]:
    """The integration verifier's verdict: one locked write (fence, then
    advance to review / close / D7.4)."""
    refused, nxt, closed = "", "", None
    with _FileLock(_lock_path()):
        data = _load_unlocked()
        it = next((x for x in data["items"] if _matches(x, ident)), None)
        if it is None:
            return None
        ref = str(it.get("ref") or "")
        integ = _integration(it)
        vc = int(it.get("verify_cycle") or 0)
        if expect_verify_cycle is None:
            raise ValueError(f"{ref} is a group parent: pass --verify-cycle {vc} "
                             "(the integration verify cycle)")
        n = int(expect_verify_cycle)
        if not (n == vc == int(integ.get("verify_cycle") or 0) and integ.get("state") == "verifying"
                and it.get("status") == "in_review" and it.get("gate_pending") == "verify"):
            raise GroupFenced(f"stale: {ref} is at integration verify cycle {vc} (state "
                              f"{integ.get('state')}, status {it.get('status')}); this verdict "
                              f"is for cycle {n}")
        now = _now_iso()
        entry = {"gate": "verify", "passed": bool(passed),
                 "output_tail": _clip(findings, GATE_OUTPUT_TAIL), "by": str(by), "at": now,
                 "commit": str(integ.get("sha") or "")}
        v = it.get("verifier") or {}
        if v.get("engine"):
            entry["engine"], entry["model"] = v.get("engine"), v.get("model", "")
        it["gate_results"] = list(it.get("gate_results") or []) + [entry]
        _append_history(it, "verify", by=_by("system"), at=now, passed=bool(passed),
                        findings=_clip(findings, 500), verify_cycle=vc)
        if not passed:
            _group_integration_failed_unlocked(
                data, it, f"independent verification failed at {str(integ.get('sha'))[:12]}: "
                          f"{_clip(findings, 3000) or '(no findings given)'}")
        else:
            stages = [x for x in (it.get("gate_stages") or []) if x != "verify"]
            it["gate_stages"] = stages
            if stages:
                cur = group_current_map(it, _refs_index(data["items"]))
                proven = integ.get("proven") if isinstance(integ.get("proven"), dict) else {}
                if cur != dict(proven.get("commits") or {}):
                    refused = _group_refuse_completion_unlocked(
                        it, "the child commit map changed since the integration proof")
                else:
                    it["gate_pending"] = nxt = stages[0]
                    integ["state"] = "reviewing"
            else:
                refused = _group_close_unlocked(data, it, by=f"verifier:{by}")
                closed = None if refused else it
        it["updated_at"] = now
        _save_unlocked(data)
        item = it
    if refused:
        raise GroupFenced(refused)
    if nxt:
        _notify_review(item, nxt, by)
    if closed is not None:
        _after_group_close(closed, f"verifier:{by}")
    return get(item.get("ref") or ident) or item


def _group_reject(ident: Any, why: str) -> Optional[Dict[str, Any]]:
    """``wt reject P``: an integration failure (D7.4), never reject_with."""
    with _FileLock(_lock_path()):
        data = _load_unlocked()
        it = next((x for x in data["items"] if _matches(x, ident)), None)
        if it is None:
            return None
        if it.get("status") != "in_review":
            raise ValueError(f"{it.get('ref')} is {it.get('status')}, not in_review -- "
                             "nothing to reject (its integration is not under review)")
        _group_integration_failed_unlocked(data, it, why)
        _save_unlocked(data)
        return it


# ---------------------------------------------------------------------------
# Post-fix assessment (WT-21)
#
# A queue opted in with ``wt config --post-fix-assessment on`` gets, for every
# bug ticket that closes as completed, an independent assessor session that
# answers six questions about the fix and WatchTower files the follow-ups.
# State lives on ``item["assessment"]``; every transition is one store
# transaction (lock + a single _save_unlocked), and filing is one transaction
# per op so concurrent/repeat runners cannot double-write.
# ---------------------------------------------------------------------------

ASSESSMENT_POINTS = ("logging", "ui_message", "automation", "monitoring", "auditors", "other")
ASSESSMENT_QUESTIONS = {
    "logging": "Was logging adequate to diagnose this without guessing?",
    "ui_message": "Was the message the user saw adequate?",
    "automation": "Can it be fully automated (detect -> ask -> act -> recover -> notify)?",
    "monitoring": "Did internal monitoring alert the owner?",
    "auditors": "Would the auditors / self-healing have caught it?",
    "other": "Any other small improvements?",
}
_ASSESS_TYPE = {"logging": "bug", "ui_message": "bug", "automation": "feature",
                "monitoring": "feature", "auditors": "feature", "other": "feature"}
ASSESSMENT_SOURCE = "post-fix-assessment"
# Follow-ups are filed unclaimable until a human approves them.
ASSESSMENT_FOLLOWUP_READINESS = "needs-rationale"


def assessment_approve(ident: Any, by: str = "human") -> Optional[Dict[str, Any]]:
    """Approve one post-fix-assessment follow-up: make it claimable (readiness
    ready). Raises ValueError for a ticket the assessment did not file."""
    it = get(ident)
    if not it:
        return None
    if it.get("source") != ASSESSMENT_SOURCE and not it.get("assessment_origin"):
        raise ValueError(f"{it.get('ref')} is not a post-fix-assessment follow-up")
    if it.get("readiness", "") == "ready":
        return it
    return update(ident, readiness="ready")
_ASSESS_MAX_PER_POINT = 3
_ASSESS_MAX_TOTAL = 8
# Test hook: called as hook(stage, idx) at "before_lock" / "after_commit".
_ASSESS_OP_HOOK = None


class AssessmentFenced(Exception):
    """The attempt this runner belongs to is no longer current."""


def _assessment_title_key(title: Any) -> str:
    import re as _re2
    return " ".join(_re2.sub(r"[^a-z0-9 ]", "", str(title or "").lower()).split())


def assessment_due(item: Dict[str, Any]) -> bool:
    """True when a just-closed ``item`` should get a post-fix assessment."""
    from . import config as _config
    if item.get("duplicate_of"):
        return False
    if item.get("status") != "closed" or item.get("assessment"):
        return False
    proj = str(item.get("project") or "")
    try:
        if not _config.post_fix_assessment(proj):
            return False
    except Exception:  # noqa: BLE001
        return False
    if _github_backend_for_project(proj) is not None:
        return False
    if effective_type(item) != "bug":
        return False
    if item.get("source") == ASSESSMENT_SOURCE or item.get("assessment_origin"):
        return False
    if item.get("product_nack"):
        return False
    res = item.get("resolution") or {}
    summary = str(res.get("summary", "") if isinstance(res, dict) else res).strip().lower()
    if summary.startswith(("duplicate of", "dup of", "duplicate:")):
        return False
    return True


def assessment_mark_due(ident: Any) -> Optional[Dict[str, Any]]:
    """Best-effort: flag a freshly closed ticket ``due`` (idempotent)."""
    try:
        with _FileLock(_lock_path()):
            data = _load_ticket_unlocked(ident)
            for it in data["items"]:
                if _matches(it, ident):
                    if not assessment_due(it):
                        return None
                    it["assessment"] = {"status": "due", "attempt": 0, "token": "",
                                        "cycle": 1}
                    it["updated_at"] = _now_iso()
                    _save_unlocked(data)
                    return it
    except Exception:  # noqa: BLE001 - never break a close
        return None
    return None


def _assessment_new_cycle(a: Dict[str, Any], reason: str = "") -> None:
    """Start a new assessment cycle inside a store transaction (WT-24): fence
    the current token, archive the assessor, and go back to ``due``. Every
    human retry / forced run goes through here so no path carries a stale
    assessor into the next cycle. ``attempt`` is kept for display only."""
    if a.get("token"):
        a["fenced_tokens"] = (list(a.get("fenced_tokens") or []) + [a["token"]])[-10:]
    if a.get("assessor"):
        a["assessor_history"] = (list(a.get("assessor_history") or []) + [a["assessor"]])[-10:]
    a.pop("assessor", None)
    a.pop("token", None)
    a.pop("reason", None)
    a.pop("reserved_at", None)
    a["cycle"] = int(a.get("cycle") or 1) + 1
    a["status"] = "due"
    if reason:
        a["cycle_reason"] = reason


def assessment_rotate(ident: Any, old_token: str) -> Optional[str]:
    """Respawn within a cycle (WT-24): while ``running`` on ``old_token``, fence
    it, mint a new token, ``attempt += 1`` and clear the assessor metadata, in
    one transaction. None when the ticket moved on (submitted / forced)."""
    import uuid as _uuid
    out: List[str] = []

    def _do(it, a, data):
        if a.get("status") != "running" or a.get("token") != old_token:
            return "skip"
        a["fenced_tokens"] = (list(a.get("fenced_tokens") or []) + [old_token])[-10:]
        if a.get("assessor"):
            a["assessor_history"] = (list(a.get("assessor_history") or []) + [a["assessor"]])[-10:]
        a.pop("assessor", None)
        a["token"] = _uuid.uuid4().hex
        a["attempt"] = int(a.get("attempt", 0)) + 1
        a["reserved_at"] = _now_iso()
        out.append(a["token"])

    _assessment_update(ident, _do)
    return out[0] if out else None


def _assessment_update(ident: Any, fn) -> Optional[Dict[str, Any]]:
    """Run ``fn(item, assessment_dict)`` under the store lock; one save. ``fn``
    returning ``"skip"`` leaves the store untouched."""
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident)
        for it in data["items"]:
            if _matches(it, ident):
                a = dict(it.get("assessment") or {})
                if fn(it, a, data) == "skip":
                    return it
                it["assessment"] = a
                it["updated_at"] = _now_iso()
                _save_unlocked(data)
                return it
    return None


def assessment_reserve(ident: Any, force: bool = False) -> Optional[str]:
    """Reserve the next assessment attempt and return its token, or None when
    another actor already holds it (or it is finished). The only route to
    ``running``."""
    import uuid as _uuid
    out: List[str] = []

    def _do(it, a, data):
        st = a.get("status", "")
        if it.get("status") != "closed":
            return "skip"
        if not (st in ("due", "failed") or force):
            return "skip"
        if force and st == "filing":
            done = [{"attempt": a.get("attempt", 0), "ref": o.get("result_ref"), "kind": o.get("kind")}
                    for o in (a.get("pending") or {}).get("ops", []) if o.get("result_ref")
                    and o.get("outcome") == "filed"]
            a["abandoned"] = list(a.get("abandoned") or []) + done
        a.pop("pending", None)
        a.pop("assessor", None)
        a.setdefault("cycle", 1)
        a["attempt"] = int(a.get("attempt", 0)) + 1
        a["token"] = _uuid.uuid4().hex
        a["status"] = "running"
        a["reserved_at"] = _now_iso()
        a.pop("reason", None)
        out.append(a["token"])

    _assessment_update(ident, _do)
    return out[0] if out else None


def assessment_set_running(ident: Any, token: str, info: Dict[str, Any]) -> None:
    def _do(it, a, data):
        if a.get("token") != token or a.get("assessor"):
            return "skip"
        a["assessor"] = dict(info)
    _assessment_update(ident, _do)


def assessment_fail(ident: Any, token: str, reason: str) -> None:
    def _do(it, a, data):
        if token and a.get("token") != token:
            return "skip"
        a["status"] = "failed"
        a["reason"] = _clip(reason, 500)
        a["at"] = _now_iso()
        _append_history(it, "assessment", by=_by("system"), outcome="failed",
                        text=_clip(reason, 500))
    _assessment_update(ident, _do)


def assessment_release_due(ident: Any, token: str) -> None:
    """Dead assessor on its first attempt: back to ``due`` for a fresh token."""
    def _do(it, a, data):
        if a.get("token") != token or a.get("status") != "running":
            return "skip"
        a["status"] = "due"
    _assessment_update(ident, _do)


def _norm_followup(f: Any, default_queue: str) -> Dict[str, str]:
    if isinstance(f, str):
        f = {"title": f}
    if not isinstance(f, dict):
        raise ValueError("a follow-up must be an object with a title")
    title = _clip(f.get("title", ""), 200).strip()
    if not title:
        raise ValueError("a follow-up needs a title")
    return {"title": title, "note": _clip(f.get("note", "") or f.get("text", ""), 4000),
            "queue": _norm_project(f.get("queue") or default_queue) or default_queue}


def _validate_assessment_payload(data: Dict[str, Any], bug: Dict[str, Any],
                                 payload: Any) -> Dict[str, Dict[str, Any]]:
    """Normalise + validate; raises ValueError (nothing written)."""
    if not isinstance(payload, dict):
        raise ValueError("assessment payload must be a JSON object")
    pts = payload.get("points", payload)
    if not isinstance(pts, dict):
        raise ValueError("'points' must be an object")
    unknown = set(pts) - set(ASSESSMENT_POINTS)
    if unknown:
        raise ValueError(f"unknown point(s): {sorted(unknown)}; expected {list(ASSESSMENT_POINTS)}")
    missing = [p for p in ASSESSMENT_POINTS if p not in pts]
    if missing:
        raise ValueError(f"missing point(s): {missing}")
    default_queue = str(bug.get("project") or "")
    by_ref = {str(i.get("ref")): i for i in data["items"]}
    out: Dict[str, Dict[str, Any]] = {}
    total = 0
    for p in ASSESSMENT_POINTS:
        raw = pts[p]
        if isinstance(raw, str):
            raw = {"verdict": "adequate", "note": raw}
        if not isinstance(raw, dict):
            raise ValueError(f"point {p!r} must be an object")
        extra = set(raw) - {"verdict", "note", "followups", "existing"}
        if extra:
            raise ValueError(f"point {p!r}: unknown key(s) {sorted(extra)}")
        verdict = str(raw.get("verdict") or "adequate").strip().lower()
        if verdict not in ("adequate", "gap"):
            raise ValueError(f"point {p!r}: verdict must be 'adequate' or 'gap'")
        fups = [_norm_followup(f, default_queue) for f in (raw.get("followups") or [])]
        existing = [str(r).strip() for r in (raw.get("existing") or []) if str(r).strip()]
        if verdict == "gap" and not fups and not existing:
            raise ValueError(f"point {p!r} is a gap but has no follow-up and no existing ref")
        if len(fups) > _ASSESS_MAX_PER_POINT:
            raise ValueError(f"point {p!r}: at most {_ASSESS_MAX_PER_POINT} follow-ups")
        total += len(fups)
        for f in fups:
            if _github_backend_for_project(f["queue"]) is not None:
                raise ValueError(f"follow-up queue {f['queue']} is GitHub-backed; not supported")
            if f["queue"] != default_queue and not any(
                    _norm_project(i.get("project")) == f["queue"] for i in data["items"]):
                from . import config as _config
                if f["queue"] not in _config.all_queues():
                    raise ValueError(f"unknown follow-up queue {f['queue']!r}")
        for r in existing:
            t = by_ref.get(r)
            if t is None:
                raise ValueError(f"existing ref {r} is unknown")
            if t.get("status") == "closed":
                raise ValueError(f"{r} is closed; file a new follow-up instead")
        note = _clip(raw.get("note", ""), 2000).strip()
        if not note and verdict == "adequate":
            note = "nothing to add"
        out[p] = {"verdict": verdict, "note": note, "followups": fups, "existing": existing}
    if total > _ASSESS_MAX_TOTAL:
        raise ValueError(f"at most {_ASSESS_MAX_TOTAL} follow-ups in total (got {total})")
    return out


def _assessment_summary_text(ref: str, points: Dict[str, Dict[str, Any]]) -> str:
    lines = [f"Post-fix assessment of {ref}:"]
    for p in ASSESSMENT_POINTS:
        v = points[p]
        bits = [f"{f['queue']}: {f['title']}" for f in v["followups"]] + v["existing"]
        lines.append(f"- {p} [{v['verdict']}]: {v['note']}"
                     + (f" -> {'; '.join(bits)}" if bits else ""))
    return "\n".join(lines)


def assessment_accept_submission(ident: Any, token: str, payload: Any) -> List[Dict[str, Any]]:
    """Phase 1: fence, validate, and persist the op list; ``running`` ->
    ``filing``. A resubmission of the same payload on the same token is a
    resume and returns the stored ops."""
    import hashlib as _hashlib
    out: List[List[Dict[str, Any]]] = []
    phash = _hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode()).hexdigest()

    def _do(it, a, data):
        if a and token and token in (a.get("fenced_tokens") or []):
            raise AssessmentFenced("superseded by a respawn")
        if not a or a.get("token") != token:
            raise AssessmentFenced("stale or unknown assessment token")
        st = a.get("status")
        if st == "filing":
            if (a.get("pending") or {}).get("payload_hash") != phash:
                raise ValueError("an assessment submission is already being filed; "
                                 "resubmit the same payload to resume")
            out.append(a["pending"]["ops"])
            return "skip"
        if st != "running":
            raise AssessmentFenced(f"assessment is {st or 'not started'}, not running")
        points = _validate_assessment_payload(data, it, payload)
        ref, attempt = str(it.get("ref")), int(a.get("attempt", 1))
        ops: List[Dict[str, Any]] = []
        seen = set()
        for p in ASSESSMENT_POINTS:
            for i, f in enumerate(points[p]["followups"]):
                k = (f["queue"], _assessment_title_key(f["title"]))
                if k in seen:
                    continue
                seen.add(k)
                ops.append({"kind": "file", "point": p, "key": f"{ref}#a{attempt}#{p}#{i}", **f})
            for r in points[p]["existing"]:
                ops.append({"kind": "link", "point": p, "target": r,
                            "marker": f"[wt-assess {ref}#a{attempt}#{p}]",
                            "note": points[p]["note"]})
        ops.append({"kind": "summary", "target": ref,
                    "marker": f"[wt-assess {ref}#a{attempt}#summary]",
                    "text": _assessment_summary_text(ref, points)})
        a["points"] = points
        a["pending"] = {"payload_hash": phash, "submitted_at": _now_iso(), "ops": ops}
        a["status"] = "filing"
        out.append(ops)

    if _assessment_update(ident, _do) is None:
        raise ValueError(f"no item {ident}")
    return out[0]


def _has_marker(item: Dict[str, Any], marker: str) -> bool:
    return any(h.get("event") == "comment" and marker in str(h.get("text", ""))
               for h in (item.get("history") or []))


def _assessment_apply_op(ident: Any, token: str, idx: int) -> Dict[str, Any]:
    """Phase 2: fenced check + write + done-record in ONE store transaction."""
    hook = _ASSESS_OP_HOOK
    if hook:
        hook("before_lock", idx)
    logs: List[tuple] = []
    with _FileLock(_lock_path()):
        data = _load_unlocked()
        bug = next((i for i in data["items"] if _matches(i, ident)), None)
        if bug is None:
            raise ValueError(f"no item {ident}")
        a = dict(bug.get("assessment") or {})
        if a.get("status") != "filing" or a.get("token") != token:
            raise AssessmentFenced(
                f"superseded by attempt {a.get('attempt')}" if a.get("token") != token
                else f"assessment is {a.get('status')}")
        ops = a["pending"]["ops"]
        op = ops[idx]
        if op.get("done"):
            return op
        ref = str(bug.get("ref"))
        now = _now_iso()
        if op["kind"] == "file":
            adopted = next((i for i in data["items"]
                            if i.get("assessment_origin") == op["key"]), None)
            if adopted is not None:
                op.update(result_ref=adopted.get("ref"), outcome="adopted")
            else:
                tk = _assessment_title_key(op["title"])
                match = next((i for i in data["items"]
                              if i is not bug
                              and _norm_project(i.get("project")) == op["queue"]
                              and i.get("status") in ("open", "in_progress", "in_review")
                              and _assessment_title_key(i.get("title") or i.get("note")) == tk), None)
                if match is not None:
                    marker = f"[wt-assess {op['key']}]"
                    if not _has_marker(match, marker):
                        _append_history(match, "comment", by=_by("system"), at=now,
                                        text=f"{marker} Also raised by the post-fix assessment of {ref} "
                                             f"({op['point']}): {op['note'] or op['title']}")
                        match["updated_at"] = now
                    op.update(result_ref=match.get("ref"), outcome="linked")
                else:
                    new = _new_item_unlocked(
                        data, note=op["title"],
                        text=(f"{op['note']}\n\n(Filed by the post-fix assessment of {ref}, "
                              f"point: {op['point']} -- {ASSESSMENT_QUESTIONS[op['point']]})").strip(),
                        source=ASSESSMENT_SOURCE, proj=op["queue"], annotation_id="", url="",
                        title=op["title"], selector="", screenshot_path="",
                        repo_path=str(bug.get("repo_path") or "") if op["queue"] == _norm_project(bug.get("project")) else "",
                        lane="normal", item_type=_ASSESS_TYPE[op["point"]],
                        # Icebox until a human approves (`wt assess approve REF`):
                        # workers skip UNCLAIMABLE_READINESS, so follow-ups cannot
                        # fan out and keep a drain-until-empty worker alive.
                        readiness=ASSESSMENT_FOLLOWUP_READINESS,
                        priority="", value="", confidence="", model_floor="", planner_model="",
                        verifier_model="", submitter="", submitter_explicit=False, pre_ack=False,
                        blocked_by=[ref], gates=None, accept_line="", assessment_origin=op["key"])
                    op.update(result_ref=new.get("ref"), outcome="filed")
                    logs.append(("ENQUEUE", f"{new.get('ref')} — {op['title']}", op["queue"]))
        else:
            target = bug if op["kind"] == "summary" else next(
                (i for i in data["items"] if str(i.get("ref")) == op["target"]), None)
            if target is None:
                op.update(outcome="skipped")
            elif _has_marker(target, op["marker"]):
                op.update(result_ref=op.get("target"), outcome="skipped")
            else:
                text = op["text"] if op["kind"] == "summary" else (
                    f"{op['marker']} Post-fix assessment of {ref} ({op['point']}): {op['note']}")
                _append_history(target, "comment", by=_by("system"), at=now, text=text)
                target["updated_at"] = now
                op.update(result_ref=op.get("target"), outcome="commented")
        op["done"] = True
        bug["assessment"] = a
        bug["updated_at"] = now
        _save_unlocked(data)
    for verb, detail, qn in logs:
        _log(verb, detail, queue=qn)
    if hook:
        hook("after_commit", idx)
    return op


def assessment_finalize(ident: Any, token: str) -> Optional[Dict[str, Any]]:
    def _do(it, a, data):
        if a.get("status") != "filing" or a.get("token") != token:
            raise AssessmentFenced("assessment is no longer filing under this token")
        ops = a["pending"]["ops"]
        if not all(o.get("done") for o in ops):
            raise ValueError("not every assessment op is done; resume")
        files = [o["result_ref"] for o in ops if o["kind"] == "file" and o.get("result_ref")]
        a["followups"] = files
        a["existing"] = [o["target"] for o in ops if o["kind"] == "link"]
        a["status"] = "done"
        a["at"] = _now_iso()
        _append_history(it, "assessment", by=_by("system"), outcome="done",
                        text=f"{len(files)} follow-up(s) filed: {', '.join(files) or 'none'}")
    return _assessment_update(ident, _do)


def assessment_run_ops(ident: Any, token: str = "") -> Optional[Dict[str, Any]]:
    """Phases 2+3 for whatever is pending; token defaults to the stored one
    (resume). Raises AssessmentFenced when superseded."""
    item = get(ident)
    if item is None:
        return None
    a = item.get("assessment") or {}
    token = token or a.get("token", "")
    if a.get("status") != "filing":
        raise ValueError(f"{item.get('ref')} assessment is {a.get('status') or 'absent'}, not filing")
    for idx in range(len(a["pending"]["ops"])):
        _assessment_apply_op(ident, token, idx)
    return assessment_finalize(ident, token)


def assessment_targets_for_sweep(now_ts: Optional[float] = None) -> Dict[str, List[Dict[str, Any]]]:
    """Items the reconcile sweep should act on: ``due``, stale ``filing`` (>5
    min) and ``running`` older than 10 min (caller checks worker liveness)."""
    import time as _time
    now_ts = now_ts if now_ts is not None else _time.time()

    def age(iso: str) -> float:
        try:
            return now_ts - datetime.strptime(
                iso, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp()
        except Exception:  # noqa: BLE001
            return 0.0

    res: Dict[str, List[Dict[str, Any]]] = {"due": [], "filing": [], "running": []}
    from . import config
    for it in list_items(readonly=True):
        if config.is_tracker(it.get("project", "")):
            continue
        a = it.get("assessment") or {}
        st = a.get("status")
        if st == "due":
            res["due"].append(it)
        elif st == "filing" and age(it.get("updated_at", "")) > 300:
            res["filing"].append(it)
        elif st == "running" and age(a.get("reserved_at", "")) > 600:
            res["running"].append(it)
    return res


def release(ident: Any, session_id: str = "", force: bool = False, *,
            reserve_for: str = "", reserve_session: str = "",
            ttl: float = 300) -> Optional[Dict[str, Any]]:
    """Give up a claim without closing it, e.g. a ticket claimed defensively
    (to stop other workers grabbing it mid-investigation) that turns out
    better left for the normal worker pool to pick up and fix.

    Refuses a ticket that is currently ``needs_input`` unless ``force=True``:
    the reopen path this calls clears ``needs_input``/``block_question`` (see
    ``update_status``), so releasing a blocked ticket silently erases the
    open question. A fresh worker then re-claims it with no memory of what
    was asked, re-investigates from scratch, and re-blocks with the same
    question -- an endless investigate/block/release/reclaim loop that burns
    a full worker session every cycle for zero progress (observed on
    BYM-GH-FINIE-571 and 9 sibling tickets, each recycled 3 times over 6
    hours). ``requeue_orphaned_tickets`` already carries the equivalent
    guard for its own reopen path; this brings the plain release path in
    line with it. ``wt answer`` is the intentional unblock: it clears
    ``needs_input`` together with the human's answer, not just the claim.

    ``require_status="in_progress"`` is a compare-and-swap guard so a stale
    ref that's already closed or reopened by someone else is left alone
    rather than clobbered (WT-86, same pattern as the OPS-72 orphan-reopen
    guard).

    ``reserve_for`` (OPS-1332): release to ``open`` while reserving the
    ticket for ``reserve_for``/``reserve_session`` for ``ttl`` seconds,
    reusing the WT-28 affinity gate (``_affinity_gate_unlocked``) so only
    that worker/session may claim it until expiry -- then the reconciler's
    existing generic affinity-expiry sweep (``route_pending_answers``) hands
    it back to the open pool for anyone (E11). The release and the
    reservation are written in the same store lock (``_release_with_reservation``)
    so no other claimer can land in the gap between them."""
    if reserve_for and _github_backend_for_project(_project_from_ident(ident)) is not None:
        raise ValueError("--reserve-for is not supported for GitHub-backed queues")
    current = get(ident)
    if current is not None and current.get("status") == PARKED_STATUS:
        if not force:
            raise ValueError(
                f"{current.get('ref', ident)} is parked awaiting an answer: "
                f"{current.get('block_question') or '(no question recorded)'} "
                f"-- releasing would discard it. Use `wt answer "
                f"{current.get('ref', ident)} \"...\"`, or --force if the park is stale.")
        return update_status(ident, "open", session_id, require_status=PARKED_STATUS,
                             reason="released (forced)", answer_fate="discard")
    if not force:
        if current is not None and current.get("needs_input"):
            raise ValueError(
                f"{current.get('ref', ident)} is blocked awaiting human input: "
                f"{current.get('block_question') or '(no question recorded)'} "
                f"-- releasing would erase that question and hand it to a "
                f"fresh worker with no memory of it. Use `wt answer "
                f"{current.get('ref', ident)} \"...\"` to resolve it, or pass "
                f"force=True (--force on the CLI) if the block is stale."
            )
    if (not force and session_id and current and current.get("status") == "in_progress"
            and current.get("claimed_by") and current["claimed_by"] != session_id):
        raise ValueError(
            f"{current.get('ref', ident)} is claimed by {current['claimed_by']}, "
            f"not {session_id}; only its owner may release it. "
            "Use --force only for an intentional recovery.")
    if reserve_for:
        return _release_with_reservation(ident, reserve_for, reserve_session, ttl)
    # The snapshot can change while acquiring the cross-host write lock.
    # Never release the replacement claim, even when both are in_progress.
    expect = ({key: current.get(key) for key in
               ("claimed_by", "claimed_session_id", "claimed_machine", "claimed_at")}
              if current else None)
    return update_status(ident, "open", session_id, require_status="in_progress",
                          reason="released", expect=expect)


def _release_with_reservation(ident: Any, reserve_for: str, reserve_session: str,
                              ttl: float) -> Optional[Dict[str, Any]]:
    """One locked step (E18): drop the claim to ``open``
    (``_release_claim_to_open_unlocked``), then write a fresh ``affinity``
    reservation (``_write_pending_answer_unlocked``) so the two never race."""
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident)
        for it in data["items"]:
            if not _matches(it, ident):
                continue
            if it.get("status") != "in_progress":
                return None
            now = _now_iso()
            _release_claim_to_open_unlocked(it, now, "released (reserved for a worker)")
            until = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + max(float(ttl), 0.0)))
            _write_pending_answer_unlocked(it, "", now, reserve_for=reserve_for,
                                           reserve_session=reserve_session, affinity_until=until)
            it["updated_at"] = now
            _save_unlocked(data)
            return it
    return None


def reopen(ident: Any, reason: str = "", session_id: str = "",
           force: bool = False) -> Optional[Dict[str, Any]]:
    """Reopen a closed or in-progress ticket, returning it to the open pool.

    This is the human triage verb (``wt reopen``) — the CCC reopen button's
    CLI equivalent. Unlike ``release`` it also applies to *closed* tickets,
    and unlike ``ready`` it does not mark the ticket run_requested or
    dispatch its queue: the ticket just goes back to open for the normal
    claim pool. On GitHub-backed projects the transition is mirrored to
    ``gh issue reopen``.

    Refuses a ticket that is currently ``needs_input`` unless ``force=True``:
    the reopen path clears ``needs_input``/``block_question`` (see
    ``update_status``), so reopening a blocked ticket silently erases the
    open question — same guard and rationale as ``release``; ``wt answer``
    is the intentional unblock.
    """
    current = get(ident)
    if current is None:
        return None
    if group_role(current) == "parent":
        raise ValueError(f"{current.get('ref', ident)} is a group parent: it is never "
                         "reopened; reopen a member (`wt group show`) instead")
    if current.get("status") == "open":
        raise ValueError(
            f"{current.get('ref', ident)} is already open — nothing to reopen"
        )
    if current.get("status") == PARKED_STATUS:
        if not force:
            raise ValueError(
                f"{current.get('ref', ident)} is parked awaiting an answer: "
                f"{current.get('block_question') or '(no question recorded)'} "
                f"-- reopening would discard it. Use `wt answer "
                f"{current.get('ref', ident)} \"...\"`, or pass --force if the park is stale.")
        return update_status(ident, "open", session_id, reason=reason or "reopened (forced)",
                             by_kind="worker" if session_id else "human",
                             answer_fate="discard")
    if not force and current.get("needs_input"):
        raise ValueError(
            f"{current.get('ref', ident)} is blocked awaiting human input: "
            f"{current.get('block_question') or '(no question recorded)'} "
            f"-- reopening would erase that question and hand it to a fresh "
            f"worker with no memory of it. Use `wt answer "
            f"{current.get('ref', ident)} \"...\"` to resolve it, or pass "
            f"--force if the block is stale."
        )
    by_kind = "worker" if session_id else "human"
    # WT-33 D9: --force also invalidates a group integration that holds this
    # closed child (without it the reopen is refused, nothing written).
    return update_status(ident, "open", session_id, reason=reason or "reopened",
                         by_kind=by_kind, group_force=force)


def client_close_revision(item: Dict[str, Any]) -> str:
    """Identify one closure, including legacy tickets and same-second recloses."""
    closed_at = item.get("closed_at")
    if item.get("status") != "closed" or not closed_at or not item.get("client_id"):
        return ""
    history = item.get("history") or []
    last_close = next((i for i in range(len(history) - 1, -1, -1)
                       if isinstance(history[i], dict)
                       and history[i].get("event") in ("close", "accept")), -1)
    identity = [item.get("ref"), item.get("number"), item["client_id"], closed_at, last_close]
    return hashlib.sha256(json.dumps(identity).encode()).hexdigest()


def reopen_client(ref: str, text: str, worker: str, *, client_id: str,
                  close_revision: str) -> Optional[Dict[str, Any]]:
    """Consume an observed local client closure and preserve the incoming reply."""
    if not all(value.strip() for value in (text, worker, client_id, close_revision)):
        raise ValueError("reply, worker, client ID and closure revision are required")
    return reopen_and_claim(canonical_ref(ref), "", reason="client re-engaged",
                            sent_back_reason=text, sent_back_by=worker,
                            client_close=(client_id, close_revision))


def _past_resume_budget(session_id: str) -> bool:
    from . import answers, workers
    limit = answers.requeue_bytes()
    return limit > 0 and workers._claude_transcript_bytes(session_id) >= limit


def reopen_and_claim(
    ident: Any,
    session_id: str,
    session_uuid: str = "",
    reason: str = "",
    force: bool = False,
    sent_back_reason: str = "",
    sent_back_by: str = "",
    claim_proc: Optional[Dict[str, Any]] = None,
    *,
    client_close: Optional[Tuple[str, str]] = None,
) -> Optional[Dict[str, Any]]:
    """``sent_back_reason`` / ``sent_back_by`` (WT-34): mark the re-bound claim
    as sent back (see ``_sent_back_held_unlocked``), file store only.

    ``claim_proc`` (WT-31): the prior claim's process record; the re-bind
    inherits it (``bound: inherited``). Without it the claim binds fresh.

    Reopen a closed/blocked ticket and claim it under ``session_id`` in one
    lock acquisition -- the re-entry re-bind primitive for same-topic routing
    (CLIENT-CHAT-19). ``session_id``/``session_uuid`` should be the ticket's
    OWN preserved ``claimed_session_id`` (reopen preserves it; see ``reopen``'s
    docstring) so the transition re-binds the ticket to the exact session
    that last worked it, not a fresh claim.

    Why one lock instead of ``reopen()`` then ``claim_by_ref()``: those two
    calls each take and release ``_FileLock`` independently, leaving the
    ticket sitting ``open`` -- and therefore visible to any live drain
    worker's normal claim loop -- in the gap between them. A second worker
    can steal it in that window. This function never leaves the ticket in
    an externally-claimable state: closed/blocked goes straight to
    in_progress under the given session, atomically.

    Raises ``ValueError`` for the same reasons ``reopen()`` does (already
    open, or blocked without ``force``). Returns ``None`` if the ticket
    doesn't exist. GitHub-backed projects have no equivalent atomic
    transition available server-side, so they fall back to the sequential
    reopen + claim (same residual race ``reopen`` already had there; this
    function only closes the window for the local file-backed store).

    With ``client_close``, only consume the matching local closure. Resolve the
    session in the lock and retain the reply for a fresh claim if it is absent
    or its transcript is past the resume budget.
    """
    from . import config
    if client_close is not None:
        from . import conditional_answers
        conditional_answers.require_local(ident)
    config.require_work_queue(_project_from_ident(ident))
    backend = _github_backend_for_project(_project_from_ident(ident))
    if backend is not None:
        if client_close is not None:
            raise ValueError("client reopening requires the local queue store")
        current = get(ident)
        if current is None:
            return None
        reopened = reopen(ident, reason=reason, session_id=session_id, force=force)
        if reopened is None:
            return None
        return claim_by_ref(reopened.get("ref", ident), session_id, session_uuid=session_uuid)

    real_sid = _coerce_session_uuid(session_uuid) or _coerce_session_uuid(session_id)
    dependencies = _dependency_snapshot(ident=ident)
    with _FileLock(_lock_path()) as reopen_lock:
        if client_close is not None and reopen_lock._fh is None:
            raise ValueError("source write lock unavailable")
        data = _load_ticket_unlocked(ident, strict=client_close is not None)
        for it in data["items"]:
            if not _matches(it, ident):
                continue
            if client_close is not None:
                client_id, revision = client_close
                if (not revision or it.get("client_id") != client_id or it.get("needs_input")
                        or client_close_revision(it) != revision):
                    return None
                if it.get("duplicate_of"):
                    raise ValueError("detach the duplicate before reopening")
                real_sid = _coerce_session_uuid(it.get("claimed_session_id"))
                session_id = str(it.get("claimed_by") or real_sid) if real_sid else ""
                claim_proc = _inheritable_proc(it, real_sid) if real_sid else None
            config.require_work_queue(it.get("project", ""))
            sup = it.get("supervision") or {}
            if supervision_owns(it) and sup.get("session", {}).get("session_id") not in (str(session_id), str(real_sid or "")):
                raise ValueError("ticket retains same-session takeover ownership")
            if it.get("status") == "open":
                raise ValueError(
                    f"{it.get('ref', ident)} is already open — nothing to reopen"
                )
            if not force and it.get("needs_input"):
                raise ValueError(
                    f"{it.get('ref', ident)} is blocked awaiting human input: "
                    f"{it.get('block_question') or '(no question recorded)'} "
                    f"-- reopening would erase that question and hand it to a "
                    f"fresh worker with no memory of it. Use `wt answer "
                    f"{it.get('ref', ident)} \"...\"` to resolve it, or pass "
                    f"--force if the block is stale."
                )
            # WT-33: the D9 child hook and the group claim check run before any
            # reset, so a refusal leaves the ticket untouched.
            state, bref = blocker_verdict(it, _refs_index(data["items"] + dependencies))
            if state != "ok":
                raise ValueError(f"{it.get('ref')} waits on {bref} ({state})")
            _group_child_change_unlocked(data["items"], it, "reopen", force)
            _group_claim_check_unlocked(data["items"] + dependencies, it)
            # A session past the resume budget gets no delivery. Hand the reply to a
            # fresh claim in this same write: a later release can be interrupted and
            # strand the client's reply on an idle claim (OPS-2298).
            fresh_claim = client_close is not None and (
                not real_sid or _past_resume_budget(real_sid))
            now = _now_iso()
            # Reopen half: same field resets as update_status's "open" branch
            # (parity with reopen()/GitHub's reopen), except status lands on
            # in_progress instead of open -- this ticket is never externally
            # claimable in between.
            it.pop("closed_by", None)
            it.pop("closed_machine", None)
            it.pop("resolution", None)
            it["needs_input"] = False
            it["block_question"] = ""
            it["block_kind"] = ""
            it["block_commit"] = ""
            it["blocked_at"] = None
            it["closed_at"] = None
            if client_close is not None:
                reply = _clip(sent_back_reason, 24000)
                reopen_actor = _by("human", sent_back_by)
            else:
                reply = ""
                reopen_actor = _by("worker" if session_id else "human",
                                   str(session_id or ""), str(real_sid or ""))
            _append_history(
                it, "reopen", by=reopen_actor, at=now, reason=_clip(reason, 4000), text=reply,
            )
            if fresh_claim:
                it.update(status="open", claimed_by=None, claimed_machine=None,
                          claimed_at=None, claimed_session_id=None, updated_at=now)
                _drop_claim_proc_unlocked(it)
                it.pop("resume", None)
                _clear_sent_back_unlocked(it)
                original = it.get("text") or it.get("note") or ""
                it["text"] = f"{original}\n\nClient follow-up after closure:\n{reply}"
                _save_unlocked(data)
                _log("REOPEN", f"{it['ref']} — client re-engaged; available for a fresh claim",
                     queue=it["project"])
                return it
            # Claim half: same fields claim_by_ref sets.
            it["status"] = "in_progress"
            it["claimed_by"] = str(session_id)
            it["claimed_machine"] = machine_tag()
            it.pop("resume", None)
            _clear_sent_back_unlocked(it)
            if real_sid:
                it["claimed_session_id"] = real_sid
            it["claimed_at"] = now
            it["updated_at"] = now
            it["claim_proc"] = (dict(claim_proc, bound="inherited") if claim_proc
                                else _claim_proc_for(session_id, real_sid or ""))
            gfields = _stamp_claim_unlocked(it, data["items"], "reopen", now)
            _append_history(
                it, "claim",
                by=_by("worker", str(session_id), str(real_sid or "")),
                at=now, **gfields,
            )
            if sent_back_reason:
                it["sent_back"] = {
                    "at": now, "by": str(sent_back_by or "human"),
                    "worker_id": str(session_id), "session_id": str(real_sid or ""),
                    "reason": _clip(sent_back_reason, 4000),
                    "hist_from": len(it["history"]),
                    "handed_back_at": None, "progress_at": None,
                }
                if client_close is not None:
                    it["sent_back"]["client_close_revision"] = revision
            _save_unlocked(data)
            _log(
                "CLAIM",
                f"{it.get('ref', '?')} by {str(session_id)[:16]} (reopen+claim) — "
                f"{it.get('title') or it.get('note', '')[:60]}",
                queue=it.get("project", ""),
            )
            if client_close is None:
                _notify_ticket_event(
                    it, "claimed",
                    actor=(it.get("claimed_by"), it.get("claimed_session_id")),
                )
            return it
    return None


RESOLUTION_LIST_FIELDS = ("caveats", "follow_ups", "unresolved")


def ack_resolution(
    ident: Any,
    targets: Any = None,
    all_items: bool = False,
    by: str = "human",
    session_id: str = "",
    undo: bool = False,
) -> Optional[Dict[str, Any]]:
    """Acknowledge (or un-acknowledge) individual resolution warnings.

    A closed ticket's ``caveats`` / ``follow_ups`` / ``unresolved`` entries
    render as coloured chips on the dashboard, and used to have exactly one
    removal path: ``wt close --force`` with a rebuilt resolution, which
    rewrites the close record and re-fires close notifications just to clear
    visual noise. An ack is the non-destructive alternative: the text stays
    exactly as the worker wrote it, and a parallel ``<field>_ack`` map records
    who acknowledged which entry and when, so the dashboard can dim it.

    ``targets`` is an iterable of ``(field, index)`` pairs with a 0-based
    index into that field's list; ``all_items=True`` acks every entry in every
    field. ``undo=True`` removes the acks instead. Idempotent: re-acking an
    already-acked entry refreshes nothing and re-unacking is a no-op.

    Returns the updated item, None when no item matches, and raises
    ``ValueError`` for a ticket with no resolution or an out-of-range index.

    Works the same on GitHub-backed queues, where the ack maps round-trip
    through the issue's metadata block instead of the local store."""
    backend = _github_backend_for_project(_project_from_ident(ident))
    if backend is not None:
        # GitHub-backed queues keep the same index-keyed ack maps in the
        # issue's metadata block (github_backend.ack_resolution).
        item = backend.ack_resolution(
            ident,
            targets=targets,
            all_items=all_items,
            by=by,
            session_id=session_id,
            undo=undo,
        )
        if item:
            _log(
                "UNACK" if undo else "ACK",
                f"{item.get('ref', ident)}",
                queue=item.get("project", ""),
            )
        return item
    actor_kind = by if by in ("worker", "human", "system") else "human"
    pairs = [] if targets is None else [(str(f), int(i)) for f, i in targets]
    for field, _idx in pairs:
        if field not in RESOLUTION_LIST_FIELDS:
            raise ValueError(
                f"unknown resolution field {field!r}; expected one of "
                f"{', '.join(RESOLUTION_LIST_FIELDS)}"
            )
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident)
        for it in data["items"]:
            if not _matches(it, ident):
                continue
            res = it.get("resolution")
            if not isinstance(res, dict) or not any(
                res.get(f) for f in RESOLUTION_LIST_FIELDS
            ):
                raise ValueError(
                    f"{it.get('ref', ident)} has no caveat/follow-up/unresolved "
                    "items to acknowledge"
                )
            wanted = list(pairs)
            if all_items:
                wanted = [
                    (f, i)
                    for f in RESOLUTION_LIST_FIELDS
                    for i in range(len(res.get(f) or []))
                ]
            if not wanted:
                raise ValueError(
                    "nothing selected: pass all_items=True or at least one "
                    "(field, index) target"
                )
            for field, idx in wanted:
                n = len(res.get(field) or [])
                if idx < 0 or idx >= n:
                    raise ValueError(
                        f"{it.get('ref', ident)} has {n} {field} "
                        f"item{'' if n == 1 else 's'}; no index {idx + 1}"
                    )
            now = _now_iso()
            changed = []
            for field, idx in wanted:
                key = f"{field}_ack"
                acks = res.get(key)
                if not isinstance(acks, dict):
                    acks = {}
                if undo:
                    if acks.pop(str(idx), None) is not None:
                        changed.append((field, idx))
                elif str(idx) not in acks:
                    acks[str(idx)] = {"at": now, "by": _clip(str(by or "human"), 128)}
                    changed.append((field, idx))
                if acks:
                    res[key] = acks
                else:
                    res.pop(key, None)
            if not changed:
                return it
            it["resolution"] = res
            it["updated_at"] = now
            detail = ", ".join(f"{f}#{i + 1}" for f, i in changed)
            _append_history(
                it,
                "ack" if not undo else "unack",
                by=_by(actor_kind, str(by or ""), str(session_id or "")),
                at=now,
                text=detail,
            )
            _save_unlocked(data)
            _log(
                "UNACK" if undo else "ACK",
                f"{it.get('ref', '?')} — {detail}",
                queue=it.get("project", ""),
            )
            return it
    return None


def is_acked(res: Dict[str, Any], field: str, index: int) -> bool:
    """True when entry ``index`` of ``res[field]`` has been acknowledged."""
    acks = (res or {}).get(f"{field}_ack")
    return isinstance(acks, dict) and str(index) in acks


# --- Parked blocks (WT-28) ---------------------------------------------------
# A worker `wt block` on the local store parks the ticket: it leaves the
# worker's claim (``awaiting_answer`` + ``parked`` = where the answer goes) so
# the worker can take the next ticket and a dead worker leaves no zombie claim.
# `wt answer` writes ``pending_answer`` (keyed by ``gen``); every routing step
# is a compare-and-swap on (gen, state, status) inside the store lock, so a
# stale router can never deliver or rebind a ticket whose state moved on.

def _iso_ts(value: Any) -> float:
    try:
        return datetime.fromisoformat(str(value or "").replace("Z", "+00:00")).timestamp()
    except Exception:  # noqa: BLE001
        return 0.0


# --- Agents inside one session (WT-219) ---------------------------------------
# Subagents run in their parent's process environment, so they all carry its
# session id and nothing tells them apart. `wt claim --agent NAME` gives each a
# worker id tied to that session. Such a claim keeps the session id, so its
# liveness is the parent session's, but the session match below never makes one
# agent the holder of another's ticket.
_AGENT_NAME_RE = _re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,39}")


def _session_tail(session_id: Any) -> str:
    # The tail, not the head: Codex ids (uuid v7) started close together share
    # their leading digits.
    return str(session_id or "").replace("-", "").lower()[-12:]


def agent_worker_id(name: str, session_id: str) -> str:
    """The worker id of agent ``name`` inside ``session_id``."""
    name = str(name or "").strip()
    if not _AGENT_NAME_RE.fullmatch(name):
        raise ValueError("--agent needs a short name: letters, digits, '.', '_' or '-' (max 40)")
    if not _coerce_session_uuid(session_id):
        raise ValueError("--agent names an agent inside a session, and no session id was "
                         "found in the environment; use --worker instead")
    return f"agent-{name.lower()}-{_session_tail(session_id)}"


def is_session_agent(worker_id: Any, session_id: Any) -> bool:
    """True when ``worker_id`` is an ``agent_worker_id`` of ``session_id``."""
    tail = _session_tail(session_id)
    return bool(tail) and str(worker_id or "").startswith("agent-") \
        and str(worker_id).endswith(f"-{tail}")


def _same_claimer(holder: Any, holder_session: Any, worker_id: str, session_id: str) -> bool:
    """Is the claim (``holder``, ``holder_session``) this caller's? Same worker
    id, or same session with neither side being a named agent of it."""
    if worker_id and str(holder or "") == worker_id:
        return True
    return bool(session_id and str(holder_session or "") == session_id
                and not is_session_agent(holder, session_id)
                and not is_session_agent(worker_id, session_id))


def _raise_claim_refused(held: List[Dict[str, Any]], session_id: str,
                         sent_back: Optional[Dict[str, Any]] = None) -> None:
    refs = ", ".join(str(it.get("ref") or "?") for it in held)
    ref0 = str(held[0].get("ref") or "<ref>")
    sb_tail = ""
    if sent_back is not None:
        sb_tail = (f"\nthen fix {sent_back.get('ref')} (sent back "
                   f"{_age_min((sent_back.get('sent_back') or {}).get('at'))}m ago) "
                   "before anything new")
    holder = str(held[0].get("claimed_by") or "")
    if holder and holder != session_id:   # refused on the session match alone
        sb_tail += (f"\n{ref0} is held by {holder} in this same session. If that is a "
                    "different agent from you, claim as yourself: "
                    "wt claim ... --agent <your-name> (one fixed name per agent)")
    raise ValueError(
        f"claim refused: you still hold {refs} in_progress on this queue. "
        "Committing a fix does not finish a ticket -- record its outcome "
        "first, then claim again:\n"
        f"  wt close {ref0} --worker {session_id} --summary \"...\" "
        "--commit <SHA>   (--no-code if nothing was committed)\n"
        f"  wt block {ref0} --worker {session_id} --question \"...\" "
        "--progress \"...\"   (needs a human decision)" + sb_tail
    )


def _held_unlocked(items: List[Dict[str, Any]], worker_id: str, session_id: str = "",
                   project: Optional[str] = None) -> List[Dict[str, Any]]:
    """Active (non-blocked) in_progress claims held by this worker id or
    session (named agents of one session are separate holders, WT-219),
    evaluated on the in-lock item list."""
    out = []
    for it in items:
        if it.get("status") != "in_progress" or it.get("needs_input"):
            continue
        if project and it.get("project") != project:
            continue
        if _same_claimer(it.get("claimed_by"), it.get("claimed_session_id"),
                         worker_id, session_id):
            out.append(it)
    return out


# --- Sent-back claims (WT-34) ------------------------------------------------
# A verifier/human rejection re-binds the ticket to the session that built it
# (reopen_and_claim). ``sent_back`` marks that claim so the claim gate hands it
# back before anything new, and so a silent holder loses it after N minutes.
# State table: WT-31 row work.sent_back (sent_back in none|held|progressing).
SENT_BACK_PROGRESS_EVENTS = ("comment", "progress", "block", "park", "in_review")
SENT_BACK_FAILED_RESUME_GRACE_S = 300.0


def _clear_sent_back_unlocked(it: Dict[str, Any]) -> None:
    it.pop("sent_back", None)


def _sent_back_held_unlocked(items: List[Dict[str, Any]], worker_id: str,
                             session_id: str = "",
                             project: Optional[str] = None) -> List[Dict[str, Any]]:
    """in_progress sent-back claims this worker id OR session holds, oldest
    first (in-lock item list)."""
    out = []
    for it in items:
        sb = it.get("sent_back")
        if not isinstance(sb, dict) or it.get("status") != "in_progress":
            continue
        if project and it.get("project") != project:
            continue
        if any(_same_claimer(it.get("claimed_by"), sid, worker_id, session_id)
               for sid in (it.get("claimed_session_id"), sb.get("session_id"))):
            out.append(it)
    out.sort(key=lambda it: _iso_ts((it.get("sent_back") or {}).get("at")))
    return out


def _sent_back_progress(it: Dict[str, Any]) -> str:
    """``at`` of the first claimer event after the send-back ('' = none yet)."""
    sb = it.get("sent_back") or {}
    ids = {str(x) for x in (sb.get("worker_id"), sb.get("session_id"),
                            it.get("claimed_by"), it.get("claimed_session_id")) if x}
    hist = it.get("history") or []
    start = int(sb.get("hist_from") or 0)
    if len(hist) < start:
        floor = _iso_ts(sb.get("at"))
        cand = [h for h in hist if _iso_ts(h.get("at")) >= floor]
    else:
        cand = hist[start:]
    for h in cand:
        if h.get("event") not in SENT_BACK_PROGRESS_EVENTS:
            continue
        by = h.get("by") or {}
        if str(by.get("worker") or "") in ids or str(by.get("session_id") or "") in ids:
            return str(h.get("at") or "")
    return ""


def _sent_back_deadline(it: Dict[str, Any], minutes: int) -> float:
    """Epoch deadline after which a silent sent-back claim is released (0 = never)."""
    if minutes <= 0:
        return 0.0
    sb = it.get("sent_back") or {}
    dl = _iso_ts(sb.get("handed_back_at") or sb.get("at")) + minutes * 60.0
    r = it.get("resume")
    if isinstance(r, dict) and r.get("state") == "failed":
        dl = min(dl, _iso_ts(r.get("at")) + SENT_BACK_FAILED_RESUME_GRACE_S)
    return dl


def _sent_back_minutes(it: Dict[str, Any]) -> int:
    try:
        from . import config as _config
        return _config.sent_back_release_min(str(it.get("project") or ""))
    except Exception:  # noqa: BLE001
        return 30


def _age_min(iso: Any, now: Optional[float] = None) -> int:
    return max(0, int(((now if now is not None else time.time()) - _iso_ts(iso)) // 60))


def _hhmmz(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, timezone.utc).strftime("%H:%MZ")


def _raise_sent_back_refused(sb_item: Dict[str, Any], session_id: str) -> None:
    sb = sb_item.get("sent_back") or {}
    ref = str(sb_item.get("ref") or "?")
    dl = _sent_back_deadline(sb_item, _sent_back_minutes(sb_item))
    tail = (f" It is released to the pool at {_hhmmz(dl)} if you show no progress "
            "(a `wt comment` counts)." if dl else "")
    raise ValueError(
        f"claim refused: {ref} was sent back to you {_age_min(sb.get('at'))}m ago by "
        f"{sb.get('by') or '?'} and still needs fixing first: "
        f"{_clip(sb.get('reason'), 300)}\n"
        f"  fix it, then `wt close {ref} --worker {session_id} --summary \"...\" "
        f"--commit <SHA>`.{tail}"
    )


def sent_back_claims(project: Optional[str] = None) -> List[Dict[str, Any]]:
    """Live sent-back claims still waiting on their holder (no progress yet).
    Stamps ``progress_at`` the first time progress is seen. File store only."""
    proj = _norm_project(project) if project else None
    out: List[Dict[str, Any]] = []
    if not any(_sent_back_waiting(it, proj) for it in _readonly_items()):
        return out
    with _FileLock(_lock_path()):
        data = _load_shared_unlocked()
        dirty = False
        for it in data["items"]:
            sb = it.get("sent_back")
            if (not isinstance(sb, dict) or it.get("status") != "in_progress"
                    or it.get("needs_input")):
                continue
            if proj and it.get("project") != proj:
                continue
            if sb.get("progress_at"):
                continue
            prog = _sent_back_progress(it)
            if prog:
                _own_unlocked(data, it)["sent_back"]["progress_at"] = prog
                dirty = True
                continue
            out.append(copy.deepcopy(it))
        if dirty:
            _save_unlocked(data)
    return out


def release_stalled_sent_back(now: Optional[float] = None) -> List[Dict[str, Any]]:
    """Release sent-back claims with no progress past their deadline to the pool,
    keeping the rejection text. One lock; CAS on status + unchanged marker."""
    now_ts = time.time() if now is None else float(now)
    released: List[Dict[str, Any]] = []
    if not any(_sent_back_waiting(it) for it in _readonly_items()):
        return released
    with _FileLock(_lock_path()):
        data = _load_shared_unlocked()
        dirty = False
        for it in data["items"]:
            sb = it.get("sent_back")
            if (not isinstance(sb, dict) or it.get("status") != "in_progress"
                    or it.get("needs_input")):
                continue
            if sb.get("progress_at"):
                continue
            prog = _sent_back_progress(it)
            if prog:
                _own_unlocked(data, it)["sent_back"]["progress_at"] = prog
                dirty = True
                continue
            dl = _sent_back_deadline(it, _sent_back_minutes(it))
            if not dl or now_ts < dl:
                continue
            it = _own_unlocked(data, it)
            sb = it["sent_back"]
            at = _now_iso()
            reason = (f"sent back {_age_min(sb.get('at'), now_ts)}m ago with no progress; "
                      f"released from {it.get('claimed_by') or sb.get('worker_id') or '?'}")
            it["sent_back_released"] = {
                "worker_id": str(sb.get("worker_id") or it.get("claimed_by") or ""),
                "session_id": str(sb.get("session_id") or it.get("claimed_session_id") or ""),
                "sent_back_at": sb.get("at"), "released_at": at,
                "by": sb.get("by"), "reason": sb.get("reason") or "",
            }
            it["status"] = "open"
            it["claimed_by"] = None
            it["claimed_machine"] = None
            it["claimed_at"] = None
            it.pop("claimed_session_id", None)  # identity lives in sent_back_released
            it["updated_at"] = at
            _drop_claim_proc_unlocked(it)
            it.pop("resume", None)
            it.pop("sent_back", None)
            _append_history(it, "sent_back_release", by=_by("system"), at=at, reason=reason)
            _append_history(it, "comment", by=_by("system"), at=at,
                            text=f"Released to the pool: {reason}. Rejection: "
                                 f"{_clip(it['sent_back_released']['reason'], 1500)}")
            _log("RELEASE", f"{it.get('ref', '?')} — {reason}", queue=it.get("project", ""))
            released.append(dict(it))
            dirty = True
        if dirty:
            _save_unlocked(data)
    return released


def _close_owner_guard_unlocked(it: Dict[str, Any], ident: Any, owner: str,
                                real_sid: str) -> None:
    """Close-ownership checks, run in the lock on every mutating outcome of a
    worker-attributed close (the writeback AND the failed-gate reopen)."""
    if not owner:
        return
    status = it.get("status")
    if status == "closed":
        ref_label = it.get("ref", ident)
        closer = str(it.get("closed_by") or it.get("claimed_by") or "?")
        when = it.get("closed_at") or "?"
        raise ValueError(
            f"{ref_label} is already closed (by {closer} at {when}). "
            f"You are {owner} — you were likely reaped mid-ticket "
            f"and it was re-drained by another worker. Your work may "
            f"duplicate theirs: do NOT re-commit; run `wt find {ref_label} "
            f"--json` to compare. Pass --force to close anyway."
        )
    # `wt find` marks a claim as yours by worker id OR session id; honour the
    # same session match here so a legacy claim made under another worker label
    # in the caller's own session is closable without --force (OPS-1329).
    # A named agent acts only for itself (WT-219).
    same_session = bool(real_sid and str(it.get("claimed_session_id") or "") == real_sid
                        and not is_session_agent(owner, real_sid))
    if (status == "in_progress" and it.get("claimed_by")
            and str(it.get("claimed_by")) != owner and not same_session):
        raise ValueError(
            f"{it.get('ref', ident)} is claimed by {it.get('claimed_by')}; "
            f"you are {owner}. Only the claiming worker may close "
            "an in-progress ticket. Pass --force to override deliberately."
        )
    if (status == PARKED_STATUS and (it.get("parked") or {}).get("worker_id")
            and str(it["parked"]["worker_id"]) != owner):
        raise ValueError(
            f"{it.get('ref', ident)} is parked by {it['parked']['worker_id']}; "
            f"you are {owner}. Only that worker may close it. "
            "Pass --force to override deliberately."
        )
    rel = it.get("sent_back_released")
    if (status == "open" and not it.get("claimed_by") and isinstance(rel, dict)
            and ((rel.get("worker_id") and str(rel["worker_id"]) == owner)
                 or (real_sid and str(rel.get("session_id") or "") == real_sid))):
        ref_label = it.get("ref", ident)
        raise ValueError(
            f"{ref_label} was released to the pool at {rel.get('released_at')} "
            f"after {owner} showed no progress on the sent-back work. Run "
            f"`wt claim {ref_label} --worker {owner}` to take it back; do not "
            "close it without claiming. Pass --force to override deliberately."
        )


# --- Claim process binding (WT-31) --------------------------------------------
# ``claim_proc`` records, in the claim's own lock, which process the claim is
# bound to, so liveness.claim_owner can prove the claimant dead from the
# stored pid / start token / exit file even after workers.json prunes the
# record. ``bound``: ``record`` (a WT worker record), ``ambient`` (no record:
# never judged dead), ``inherited`` (a re-bind carrying the prior process).

def _claim_proc_from_record(rec: Dict[str, Any], session_id: str, bound: str) -> Dict[str, Any]:
    return {"worker_id": str(rec.get("worker_id") or ""),
            "session_id": str(session_id or rec.get("session_id") or ""),
            "engine": str(rec.get("engine") or ""), "pid": int(rec.get("pid") or 0),
            "pid_started": str(rec.get("pid_started") or ""),
            "exit_file": str(rec.get("exit_file") or ""),
            "record_started_at": str(rec.get("started_at") or ""), "bound": bound}


def _claim_proc_for(claimer: Any, session_id: Any = "") -> Dict[str, Any]:
    """A fresh ``claim_proc`` for ``claimer`` (worker id, or a session uuid
    mapped through the origin ledger)."""
    claimer, sid = str(claimer or ""), str(session_id or "")
    try:
        from . import workers as _workers
        rows = [w for w in _workers._load().get("workers", []) if isinstance(w, dict)]
    except Exception:  # noqa: BLE001
        rows = []
    wid = claimer
    if claimer and not any(str(w.get("worker_id") or "") == claimer for w in rows):
        try:
            from . import origins as _origins
            wid = str((_origins.get(claimer) or {}).get("worker_id") or "") or claimer
        except Exception:  # noqa: BLE001
            pass
    rec = next((w for w in reversed(rows) if wid and str(w.get("worker_id") or "") == wid), None)
    if rec is None and _coerce_session_uuid(claimer):
        rec = next((w for w in reversed(rows) if str(w.get("session_id") or "") == claimer), None)
    if rec is None:
        return {"worker_id": wid, "session_id": sid, "engine": "", "pid": 0,
                "pid_started": "", "exit_file": "", "record_started_at": "",
                "bound": "ambient"}
    return _claim_proc_from_record(rec, sid, "record")


def _inheritable_proc(it: Dict[str, Any], session_id: str) -> Optional[Dict[str, Any]]:
    """The ticket's current (else last) claim process, when it belongs to
    ``session_id`` -- what a re-bind to that session inherits."""
    for key in ("claim_proc", "prior_claim_proc"):
        cp = it.get(key)
        if isinstance(cp, dict) and (not session_id or not cp.get("session_id")
                                     or str(cp["session_id"]) == str(session_id)):
            return dict(cp)
    return None


def _drop_claim_proc_unlocked(it: Dict[str, Any]) -> None:
    """The claim ended: keep its process as ``prior_claim_proc``."""
    cp = it.pop("claim_proc", None)
    if cp:
        it["prior_claim_proc"] = cp


# --- Backstop recovery (WT-31 D3) ---------------------------------------------
# ``liveness.sweep`` decides from a ``list_items`` snapshot; ``recover_claim``
# applies its decision in the store lock only when the ticket is exactly as
# decided (claim fields, ``claim_proc`` and the state fingerprint), and writes
# the ``backstop`` record + history in the same step (the loop guard reads it).
RECOVER_ACTIONS = ("reopen", "resume", "escalate", "mark")


def _recover_mismatch(it: Dict[str, Any], expect: Dict[str, Any],
                      items: List[Dict[str, Any]]) -> str:
    """Why ``it`` is no longer the snapshot the backstop decided on ('' = same)."""
    for key in ("status", "claimed_by", "claimed_session_id", "claim_proc", "supervision"):
        if key in expect and (it.get(key) or None) != (expect.get(key) or None):
            return f"{key} changed"
    if it.get("needs_input"):
        return "blocked for a human"
    if (it.get("pending_answer") or {}).get("state") in ANSWER_INFLIGHT:
        return "answer in flight"
    fp = expect.get("fingerprint")
    if fp:
        from . import liveness as _lv
        if _lv.fingerprint(it, _refs_index(items)) != fp:
            return "state fingerprint changed"
    return ""


def _recover_reopen_unlocked(it: Dict[str, Any], now: str, reason: str) -> None:
    """Back to the claim pool (``update_status(open)`` parity, answer handoff
    E14), keeping ``gate_feedback`` and the session handle."""
    edge_from = _pa_edge_start(it)
    supervision = it.get("supervision") or {}
    if supervision and supervision_owns(it):
        # A reopen ends this session's claim. Leaving non-terminal supervision
        # in place lets the next takeover tick claim the ticket straight back
        # (takeover._tick re-claims an open ticket), which is how an
        # undeliverable ambient claim stayed parked (OPS-1732).
        released_reason = "Terminal supervision has no live worker; ordinary claim lease expired"
        if supervision.get("state") not in ("cancelled", "completed"):
            intent = supervision.get("intent") if isinstance(supervision.get("intent"), dict) else None
            if intent is not None and intent.get("state") not in ("confirmed", "cancelled"):
                intent["state"] = "cancelled"
            supervision["state"] = "cancelled"
            supervision["reason"] = "Same-session supervision had no live worker; claim lease expired"
            released_reason = supervision["reason"]
        supervision["ownership_released_at"] = now
        _append_history(it, "supervision_lease_released", by=_by("system"), at=now,
                        reason=released_reason,
                        generation=supervision.get("generation"),
                        authorization_scope=supervision.get("authorization_scope"),
                        held_answer=supervision.get("held_answer") or "")
    displaced = {"orphan": True,
                 "displaced_session_id": str(it.get("claimed_session_id") or ""),
                 "displaced_claimed_by": str(it.get("claimed_by") or "")}
    it["status"] = "open"
    it.pop("resume", None)
    _clear_sent_back_unlocked(it)
    it["claimed_by"] = None
    it["claimed_machine"] = None
    it["claimed_at"] = None
    it["closed_at"] = None
    _drop_claim_proc_unlocked(it)
    it.pop("gate_pending", None)
    it["needs_input"] = False
    it["block_question"] = ""
    it["block_kind"] = ""
    it["block_commit"] = ""
    it["blocked_at"] = None
    it.pop("parked", None)
    _reopen_pending_unlocked(it, now, "handoff", reason)
    _append_history(it, "reopen", by=_by("system"), at=now, reason=_clip(reason, 4000),
                    **(displaced if displaced["displaced_claimed_by"]
                       or displaced["displaced_session_id"] else {}))
    _check_answer_edge_from(it, edge_from)


def _recover_escalate_unlocked(it: Dict[str, Any], now: str, question: str) -> None:
    """Flag for a human (legacy block: the claim stays; an open ticket moves to
    in_progress like ``block``); a settled answer is carried (E17)."""
    edge_from = _pa_edge_start(it)
    _supersede_pending_unlocked(it, now)
    it["needs_input"] = True
    it["block_question"] = _clip(question, 4000)
    it["block_kind"] = "input"
    it["blocked_at"] = now
    it.pop("resume", None)
    _clear_sent_back_unlocked(it)
    if it.get("status") == "open" and group_role(it) != "parent":   # WT-33: never in_progress
        it["status"] = "in_progress"
    _append_history(it, "block", by=_by("system"), at=now, question=_clip(question, 4000),
                    kind="input")
    _check_answer_edge_from(it, edge_from)


def recover_claim(ident: Any, *, expect: Dict[str, Any], action: str, reason: str,
                  evidence: str = "", state: str = "",
                  question: str = "") -> Optional[Dict[str, Any]]:
    """Apply one backstop decision (WT-31 D3) as a compare-and-swap.

    ``expect`` is the snapshot decided on (``status``, ``claimed_by``,
    ``claimed_session_id``, ``claim_proc``, ``fingerprint``); any difference,
    a ``needs_input`` block or an answer in flight makes this a no-op
    (``BACKSTOP_SKIP race``, returns None). ``action``: ``reopen`` (handoff
    reopen to the pool), ``resume`` (keep the claim; the caller resumes the
    claimed session), ``escalate`` (``needs_input`` with ``question``),
    ``mark`` (record only; the caller acts). Every applied action writes
    ``backstop = {state, action, count, at, fingerprint}`` (the post-write
    fingerprint the loop guard compares) and a ``backstop`` history event in
    the same step. GitHub supports only owning-host expired-lease reopen,
    revalidated under its cross-host body lock. Foreign/unknown claims still
    route to an explicit owning-host recovery request."""
    if action not in RECOVER_ACTIONS:
        raise ValueError(f"action must be one of {RECOVER_ACTIONS}")
    backend = _github_backend_for_project(_project_from_ident(ident))
    if backend is not None:
        recover = getattr(backend, "recover_expired_claim", None)
        return recover(ident, expect=expect, reason=reason) if action == "reopen" and callable(recover) else None
    # The sweep projects dependencies across backends. Fetch external rows
    # before locking, then combine them with the current local records.
    dependencies = _dependency_snapshot(ident=ident) if expect.get("fingerprint") else []
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident)
        for it in data["items"]:
            if not _matches(it, ident):
                continue
            items = data["items"] + dependencies
            why = _recover_mismatch(it, expect, items)
            if why:
                _log("BACKSTOP_SKIP", f"{it.get('ref', '?')} race: {why} (action={action})",
                     queue=str(it.get("project") or ""))
                return None
            now = _now_iso()
            prev = it.get("backstop") if isinstance(it.get("backstop"), dict) else {}
            count = int(prev.get("count") or 0) + 1 if prev.get("state") == state else 1
            if action == "reopen":
                _recover_reopen_unlocked(it, now, reason)
            elif action == "escalate":
                _recover_escalate_unlocked(it, now, question or reason)
            elif action == "resume" and isinstance(it.get("claim_proc"), dict):
                it["claim_proc"] = dict(it["claim_proc"], resumed_at=now)
            it["updated_at"] = now
            _append_history(it, "backstop", by=_by("system"), at=now, state=state,
                             action=action, reason=_clip(reason, 500),
                             evidence=_clip(evidence, 500))
            it["backstop"] = {"state": state, "action": action, "count": count, "at": now}
            from . import liveness as _lv
            it["backstop"]["fingerprint"] = _lv.fingerprint(it, _refs_index(items))
            _save_unlocked(data)
            return it
    return None


def escalate_stuck_blockers() -> bool:
    """``_escalate_stuck_blockers`` over the whole store, in its own lock
    (the backstop's system_op for ``dep.stuck``; claims run it too)."""
    dependencies = _dependency_snapshot()
    with _FileLock(_lock_path()):
        data = _load_shared_unlocked()
        if _escalate_stuck_blockers(data, dependencies):
            _save_unlocked(data)
            return True
    return False


def _affinity_reserved(it: Dict[str, Any], now: float) -> bool:
    pa = it.get("pending_answer")
    return bool(pa and pa.get("state") == "affinity"
                and _iso_ts(pa.get("affinity_until")) > now)


def _release_reserved(it: Dict[str, Any], now: float) -> bool:
    """E18 reserves until the deadline, independent of parked-worker liveness."""
    return (_affinity_reserved(it, now)
            and it["pending_answer"].get("route") == "release_reserve")


def _affinity_owner(it: Dict[str, Any], worker_id: str, real_sid: str) -> bool:
    pa = it.get("pending_answer") or {}
    # --reserve-for accepts either identity in one field, including on old rows.
    if real_sid and pa.get("route") == "release_reserve" and real_sid == pa.get("prior_worker_id"):
        return True
    return bool((worker_id and worker_id == str(pa.get("prior_worker_id") or ""))
                or (real_sid and real_sid == str(pa.get("prior_session_id") or "")))


def _affinity_gate_unlocked(it: Dict[str, Any], worker_id: str, real_sid: str,
                            now: float) -> str:
    """"" when this claimer may take ``it``; else why it is reserved."""
    if not _affinity_reserved(it, now) or _affinity_owner(it, worker_id, real_sid):
        return ""
    pa = it["pending_answer"]
    until = datetime.fromtimestamp(_iso_ts(pa.get("affinity_until")), timezone.utc).strftime("%H:%M")
    return (f"{it.get('ref', '?')} is reserved for {pa.get('prior_worker_id') or 'its parked worker'}'s "
            f"answer until {until}Z")


# --- Answer transitions (WT-31 D1b) ------------------------------------------
# Every change of ``pending_answer.state`` is one declared edge: (from states)
# -> to state, with the status moves it may make and the functions allowed to
# write it. ``none`` = no record. tests/test_liveness_table.py scans the code
# (every writer and wrapper call site) against this table, and ``_pa_cas``
# checks each CAS step at runtime. Adding an edge: docs/worker-lifecycle.md.
_ANY_PA = _PA_STORED


def _same(*statuses: str) -> Tuple[Tuple[str, str], ...]:
    return tuple((s, s) for s in statuses)


ANSWER_TRANSITIONS: Tuple[Dict[str, Any], ...] = (
    {"id": "E1", "from": ("none",), "to": "routing",
     "status": _same("awaiting_answer"),
     "writers": ("_write_pending_answer_unlocked",), "callers": ("answer",)},
    {"id": "E2", "from": ("routing",), "to": "routing",
     "status": _same("awaiting_answer"), "writers": ("route_answer",)},
    {"id": "E3", "from": ("routing",), "to": "delivering",
     "status": (("awaiting_answer", "in_progress"),),
     "writers": ("resume_claim",), "callers": ("route_answer",)},
    {"id": "E4", "from": ("routing",), "to": "affinity",
     "status": (("awaiting_answer", "open"),), "writers": ("route_answer",)},
    {"id": "E5", "from": ("routing",), "to": "handed_off",
     "status": (("awaiting_answer", "open"),),
     "writers": ("route_answer", "_fallback_reopen", "_floor_routing"),
     "callers": ("route_pending_answers", "sweep")},
    {"id": "E6", "from": ("delivering",), "to": "queued",
     "status": _same("in_progress"), "writers": ("_deliver_bound",),
     "callers": ("route_answer", "_retry", "_check_queued")},
    {"id": "E7", "from": ("queued",), "to": "delivering",
     "status": _same("in_progress"), "writers": ("_check_queued",),
     "callers": ("route_pending_answers",)},
    {"id": "E8", "from": ("delivering", "queued"), "to": "=",   # attempts self-loop
     "status": _same("in_progress"), "writers": ("_retry", "_check_queued"),
     "callers": ("route_pending_answers",)},
    {"id": "E9", "from": ("delivering", "queued"), "to": "delivered",
     "status": _same("in_progress"), "writers": ("_on_answer_confirmed",),
     "callers": ("sweep_deliveries",)},
    {"id": "E10", "from": ("delivering", "queued"), "to": "handed_off",
     "status": (("in_progress", "open"),), "writers": ("_fallback_reopen", "_floor_bound"),
     "callers": ("route_answer", "route_pending_answers", "_deliver_bound",
                 "_retry", "_check_queued", "sweep", "sweep_deliveries")},
    {"id": "E11", "from": ("affinity",), "to": "handed_off",
     "status": _same("open"), "writers": ("route_pending_answers", "_floor_affinity"),
     "callers": ("sweep",)},
    {"id": "E12", "from": ("affinity", "handed_off"), "to": "delivered",
     "status": (("open", "in_progress"),), "writers": ("_bind_pending_unlocked",),
     "callers": ("claim_next", "claim_by_ref")},
    {"id": "E13", "from": ("handed_off",), "to": "delivered",
     "status": _same("open", "in_progress"), "writers": ("_confirm_stage_answer",),
     "callers": ("sweep_deliveries",)},
    # Handoff reopen (update_status -> open): release, reopen, the orphan sweep,
    # a failed-gate close. ``routing`` (parked owner's failed-gate close) and
    # ``affinity`` (failed-gate close of an open ticket) reach it too.
    {"id": "E14", "from": ("routing", "delivering", "queued", "delivered", "affinity"),
     "to": "handed_off",
     "status": (("in_progress", "open"), ("awaiting_answer", "open"), ("open", "open")),
     "writers": ("_reopen_pending_unlocked",),
     "callers": ("update_status", "release", "reopen", "requeue_orphaned_tickets",
                 "_reopen_with_feedback", "close", "recover_claim", "sweep", "defer")},
    {"id": "E15", "from": _ANY_PA, "to": "none",
     "status": (("in_progress", "open"), ("awaiting_answer", "open")),
     "writers": ("_reopen_pending_unlocked",),
     "callers": ("update_status", "release", "reopen")},
    {"id": "E16", "from": _ANY_PA, "to": "none",
     "status": tuple((s, t) for s in ("open", "in_progress", "awaiting_answer")
                     for t in ("closed", "in_review")),
     "writers": ("_clear_parked_unlocked",), "callers": ("update_status", "close", "hold_review")},
    # Any block supersedes the record (carried to the next one); a worker block
    # parks unless the plan gate is active (then open -> in_progress, R6-1).
    {"id": "E17", "from": _ANY_PA, "to": "none",
     "status": (("open", "in_progress"), ("open", "awaiting_answer"), ("open", "open"),
                ("in_progress", "in_progress"), ("in_progress", "awaiting_answer"),
                ("awaiting_answer", "awaiting_answer")),
     "writers": ("_supersede_pending_unlocked",),
     "callers": ("block", "update", "recover_claim", "sweep")},
    # wt release --reserve-for (OPS-1332): no parked session, so the record is
    # built straight into affinity rather than routed there via E1 -> E4.
    {"id": "E18", "from": ("none",), "to": "affinity",
     "status": (("in_progress", "open"),),
     "writers": ("_write_pending_answer_unlocked",), "callers": ("release",)},
)


def answer_edges(edge_id: Optional[str] = None) -> set:
    """Expanded ``(old_state, new_state, old_status, new_status)`` tuples of one
    declared edge (or of all of them)."""
    out = set()
    for e in ANSWER_TRANSITIONS:
        if edge_id is not None and e["id"] != edge_id:
            continue
        for old in e["from"]:
            new = old if e["to"] == "=" else e["to"]
            for fs, ts in e["status"]:
                out.add((old, new, fs, ts))
    return out


_ANSWER_EDGE_SET = answer_edges()


class UndeclaredEdge(RuntimeError):
    """A ``pending_answer`` step that ANSWER_TRANSITIONS does not declare."""


def _check_answer_edge(it: Dict[str, Any], edge: Tuple[str, str, str, str]) -> None:
    """Runtime half of the transition check: strict (tests,
    ``WATCHTOWER_STRICT_EDGES=1``) raises before the write; production logs
    ANSWER_EDGE_UNDECLARED and lets the write stand."""
    if edge in _ANSWER_EDGE_SET:
        return
    detail = (f"{it.get('ref', '?')} {edge[0]}->{edge[1]} "
              f"status {edge[2]}->{edge[3]}")
    if os.environ.get("WATCHTOWER_STRICT_EDGES") == "1":
        raise UndeclaredEdge(f"undeclared answer transition: {detail}")
    _log("ANSWER_EDGE_UNDECLARED", detail, queue=str(it.get("project") or ""))


def _pa_edge_start(it: Dict[str, Any]) -> Optional[Tuple[str, str]]:
    """``(state, status)`` before an in-lock write that may move
    ``pending_answer``; None when the ticket carries none."""
    pa = it.get("pending_answer")
    return (str(pa.get("state")), str(it.get("status"))) if pa else None


def _check_answer_edge_from(it: Dict[str, Any], old: Optional[Tuple[str, str]]) -> None:
    if old is not None:
        _check_answer_edge(it, (old[0], str((it.get("pending_answer") or {}).get("state") or "none"),
                                old[1], str(it.get("status"))))


def _plan_active_unlocked(it: Dict[str, Any]) -> bool:
    """PLAN_ACTIVE (WT-31 D1a): plan-gated and the plan has not settled. The
    plan stage owns the ticket, so an answer goes to it, not to a parked
    session. Same predicate as ``plan_pending``."""
    return plan_pending(it)


def _pa_set_state(it: Dict[str, Any], pa: Dict[str, Any], state: str, now: str) -> None:
    if state not in _PA_STORED:
        raise ValueError(f"not a storable answer state: {state!r}")
    pa["state"] = state
    pa["state_at"] = now
    if state in ("delivered", "handed_off") and it.get("carried_answers"):
        pa["carried"] = list(it.pop("carried_answers"))


def _bind_pending_unlocked(it: Dict[str, Any], worker_id: str, real_sid: str, now: str) -> None:
    """A successful claim of a ticket carrying an answer: the answer is in the
    claim output itself, so the record is settled as delivered."""
    pa = it.get("pending_answer")
    if not pa or pa.get("state") == "delivered":
        return
    _pa_set_state(it, pa, "delivered", now)
    pa["route"] = "claim"
    pa["claimed_by"] = worker_id
    _append_history(it, "answer_route", by=_by("system"), at=now, gen=pa.get("gen"),
                    route="claim", reason=f"claimed by {worker_id}")


def _reopen_pending_unlocked(it: Dict[str, Any], now: str, fate: str, reason: str) -> None:
    pa = it.get("pending_answer")
    if not pa:
        return
    if fate == "discard":
        _append_history(it, "answer_discarded", by=_by("system"), at=now, gen=pa.get("gen"),
                        text=_clip(str(pa.get("answer") or ""), 4000))
        it.pop("pending_answer", None)
        it.pop("carried_answers", None)
    elif pa.get("state") != "handed_off":
        _pa_set_state(it, pa, "handed_off", now)
        pa["route"] = pa.get("route") or "reopen"
        pa["reason"] = _clip(reason or pa.get("reason") or "", 500)


def _clear_parked_unlocked(it: Dict[str, Any]) -> None:
    it.pop("parked", None)
    it.pop("pending_answer", None)   # E16
    it.pop("carried_answers", None)


def _supersede_outbox(ref: Any) -> None:
    """Cancel already-enqueued answer rows for ``ref`` (R4-4). Best effort and
    outside the store lock; the drain-time gen check is the real guard, and a
    transport already started cannot be recalled (at-least-once)."""
    if not ref:
        return
    try:
        from . import messages
        messages.outbox_cancel_ticket(str(ref), "ticket answer superseded/closed")
    except Exception:  # noqa: BLE001
        pass


def _supersede_pending_unlocked(it: Dict[str, Any], now: str) -> Optional[int]:
    """Any block on a ticket carrying ``pending_answer`` supersedes it in the
    same lock, so a router holding the old gen fails its CAS (R4-2)."""
    pa = it.get("pending_answer")
    if not pa:
        return None
    gen = pa.get("gen")
    carried = list(it.get("carried_answers") or [])
    carried += list(pa.get("carried") or [])
    carried.append({"gen": gen, "question": pa.get("question", ""),
                    "answer": pa.get("answer", "")})
    it["carried_answers"] = carried[-10:]
    it.pop("pending_answer", None)
    _append_history(it, "superseded", by=_by("system"), at=now, gen=gen,
                    state=pa.get("state"))
    return int(gen) if gen is not None else None


def answer_session(it: Dict[str, Any]) -> str:
    """The session an answer for ``it`` belongs to: the parked one when the
    ticket is parked/routing, the live claimant when in progress, else the
    answer's prior session."""
    parked = it.get("parked") or {}
    pa = it.get("pending_answer") or {}
    if not parked.get("session_id") and it.get("status") == "in_progress" \
            and it.get("claimed_session_id"):
        # a replacement claimant owns the ticket now, whatever the answer's
        # prior session was
        return str(it["claimed_session_id"])
    return str(parked.get("session_id") or pa.get("prior_session_id")
               or it.get("claimed_session_id") or "")


def _engine_and_transcript(worker_id: str, session_id: str) -> Tuple[str, str]:
    try:
        from . import answers
        return answers.engine_for(worker_id, session_id), answers.transcript_for(session_id)
    except Exception:  # noqa: BLE001
        return "", ""


def _park_unlocked(it: Dict[str, Any], worker_id: str, session_id: str, machine: str,
                   now: str, actor: Any, reason: str = "") -> None:
    engine, transcript = _engine_and_transcript(worker_id, session_id)
    # WT-31: the parked session's process travels with the park (resume_claim
    # inherits it when that worker is gone).
    proc = it.pop("claim_proc", None) or _claim_proc_for(worker_id, session_id)
    it["parked"] = {
        "worker_id": worker_id, "session_id": session_id, "machine": machine,
        "engine": engine, "repo_path": it.get("repo_path") or "",
        "transcript_path": transcript, "at": now, "proc": proc,
    }
    it["status"] = PARKED_STATUS
    it.pop("resume", None)
    _clear_sent_back_unlocked(it)
    it["claimed_by"] = None
    it["claimed_session_id"] = None
    it["claimed_machine"] = None
    it["claimed_at"] = None
    _append_history(it, "park", by=actor, at=now, worker=worker_id, session=session_id,
                    reason=reason)


def _write_pending_answer_unlocked(it: Dict[str, Any], text: str, now: str, *,
                                   reserve_for: str = "", reserve_session: str = "",
                                   affinity_until: str = "",
                                   by_kind: str = "human",
                                   clip: int = 24000) -> Dict[str, Any]:
    """Answer on a parked ticket: persist ``pending_answer`` (state routing).

    ``clip`` bounds the stored answer; the GitHub backend passes its comment
    limit, having already refused anything longer (WT-44), so a long answer
    reaches the parked worker whole.

    ``reserve_for`` (OPS-1332/E18): instead write a fresh reservation
    straight into state ``affinity`` -- a released ``in_progress`` ticket
    has no parked session to answer, so this is a separate record shape
    (no question/answer text) built by the same sole function the D2.6 scan
    allows to construct a ``pending_answer`` dict literal."""
    gen = int(it.get("last_answer_gen") or 0) + 1
    it["last_answer_gen"] = gen
    if reserve_for:
        it["pending_answer"] = {
            "gen": gen, "state": "affinity", "question": "", "answer": "",
            "prior_worker_id": reserve_for, "prior_session_id": reserve_session,
            "prior_engine": "", "transcript_path": "", "repo_path": it.get("repo_path") or "",
            "route": "release_reserve", "reason": "released with a reservation",
            "attempts": 0, "state_at": now, "affinity_until": affinity_until,
        }
        return it["pending_answer"]
    parked = it.get("parked") or {}
    it["pending_answer"] = {
        "gen": gen, "state": "routing", "question": it.get("block_question", ""),
        "answer": _clip(text, clip), "prior_worker_id": parked.get("worker_id", ""),
        "prior_session_id": parked.get("session_id", ""),
        "prior_engine": parked.get("engine", ""),
        "transcript_path": parked.get("transcript_path", ""),
        "repo_path": parked.get("repo_path", ""),
        "route": "", "reason": "", "attempts": 0, "state_at": now,
        "by_kind": by_kind,
    }
    return it["pending_answer"]


def _pa_cas(ident: Any, gen: int, expect_state: Any, expect_status: Any, mutate) -> Optional[Dict[str, Any]]:
    """Compare-and-swap on a ticket's ``pending_answer``: inside the store
    lock, apply ``mutate(item, pa)`` only when the record still has this
    ``gen``, one of ``expect_state`` and one of ``expect_status``. Returns the
    item on success, None when the CAS failed (the caller stops: no delivery,
    no write)."""
    states = (expect_state,) if isinstance(expect_state, str) else tuple(expect_state)
    statuses = (expect_status,) if isinstance(expect_status, str) else tuple(expect_status)
    if _github_backend_for_project(_project_from_ident(ident)) is not None:
        from . import github_pipeline   # WT-32b: GitHub tickets CAS in the sidecar
        return github_pipeline.pa_cas(ident, gen, states, statuses, mutate)
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident)
        for it in data["items"]:
            if not _matches(it, ident):
                continue
            pa = it.get("pending_answer")
            if (not pa or int(pa.get("gen") or -1) != int(gen)
                    or pa.get("state") not in states or it.get("status") not in statuses):
                return None
            old = (str(pa.get("state")), str(it.get("status")))
            mutate(it, pa)
            new_pa = it.get("pending_answer")
            _check_answer_edge(it, (old[0], str((new_pa or {}).get("state") or "none"),
                                    old[1], str(it.get("status"))))
            it["updated_at"] = _now_iso()
            _save_unlocked(data)
            return it
    return None


def _resume_proc(parked: Dict[str, Any]) -> Dict[str, Any]:
    """WT-31: a resume binds fresh when the parked worker's process is still
    alive, else inherits the process it parked with."""
    fresh = _claim_proc_for(parked.get("worker_id") or "", parked.get("session_id") or "")
    prior = parked.get("proc")
    if fresh.get("bound") == "record":
        try:
            from . import workers as _workers
            if _workers.record_liveness(fresh)[0] == "alive":
                return fresh
        except Exception:  # noqa: BLE001
            pass
    return dict(prior, bound="inherited") if prior else fresh


def resume_claim(ident: Any, gen: int) -> Optional[Dict[str, Any]]:
    """CAS ``awaiting_answer`` -> ``in_progress`` bound to the parked worker
    and session (state ``delivering``). Refuses, in the same lock, when that
    worker or session already holds an active claim (no double claim) or the
    plan gate is active (the answer goes to the plan stage instead)."""
    backend = _github_backend_for_project(_project_from_ident(ident))
    if backend is not None:
        from . import github_pipeline   # WT-32b: sidecar-owned GitHub ticket

        def _held(worker_id: str, session_id: str) -> bool:
            return bool(_held_unlocked(backend.list_items(fresh=True), worker_id, session_id,
                                       _project_from_ident(ident)))
        return github_pipeline.resume_claim(ident, gen, _held)
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident)
        for it in data["items"]:
            if not _matches(it, ident):
                continue
            pa = it.get("pending_answer")
            parked = it.get("parked") or {}
            if (not pa or int(pa.get("gen") or -1) != int(gen) or pa.get("state") != "routing"
                    or it.get("status") != PARKED_STATUS or not parked):
                return None
            if _plan_active_unlocked(it):   # WT-31 D1a: the plan stage owns it
                return None
            if _held_unlocked(data["items"], str(parked.get("worker_id") or ""),
                              str(parked.get("session_id") or ""), it.get("project")):
                return None
            now = _now_iso()
            it["status"] = "in_progress"
            it["claimed_by"] = parked.get("worker_id") or None
            it["claimed_session_id"] = parked.get("session_id") or None
            it["claimed_machine"] = parked.get("machine") or machine_tag()
            it["claimed_at"] = now
            it["updated_at"] = now
            it["claim_proc"] = _resume_proc(parked)
            it.pop("parked", None)
            _pa_set_state(it, pa, "delivering", now)
            pa["route"] = "resume"
            _append_history(it, "answer_route", by=_by("system"), at=now, gen=gen,
                            route="resume", reason="parked session resumed")
            _save_unlocked(data)
            return it
    return None


def _dependency_wait_check(it: Dict[str, Any]) -> None:
    if it.get("status") not in ("open", "in_progress", PARKED_STATUS):
        raise ValueError(f"{it.get('ref')} is {it.get('status')}; cannot wait on a dependency")
    if it.get("pipeline_foreign"):
        raise ValueError(f"{it.get('ref')}: dependency edit must run on the pipeline owner host")
    if group_role(it) == "parent" or _plan_active_unlocked(it) or supervision_owns(it):
        raise ValueError(f"{it.get('ref')}: active plan owns this ticket; cannot release it")
    wait = current_wait(it) or {}
    if it.get("needs_input") and wait.get("on") != "dependency":
        raise ValueError(f"{it.get('ref')}: resolve the existing human question before replacing it with a dependency")


def _dependency_wait_unlocked(it: Dict[str, Any], now: str, *, worker_done: bool = True) -> None:
    """Keep history/answers, release delivery ownership, and let blocked_by gate dispatch."""
    holder = str(it.get("claimed_by") or "")
    _release_claim_to_open_unlocked(it, now, "waiting on ticket dependencies")
    _reopen_pending_unlocked(it, now, "handoff", "waiting on ticket dependencies")
    it["claimed_session_id"] = None
    it.pop("resume", None)
    _clear_sent_back_unlocked(it)
    for key in ("claim_heartbeat", "wait", "block_origin", "deferred_until", "defer_reason", "reserved_for",
                "reserved_session_id", "reserved_until"):
        it.pop(key, None)
    if holder and worker_done:
        _note_worker_ticket_done(holder)


def _release_claim_to_open_unlocked(it: Dict[str, Any], now: str, reason: str) -> None:
    """Back to the claim pool as part of an answer handoff (keeps the
    session handle, drops the claim and the block)."""
    it["status"] = "open"
    it["claimed_by"] = None
    it["claimed_machine"] = None
    it["claimed_at"] = None
    _drop_claim_proc_unlocked(it)
    _clear_block(it)
    it.pop("parked", None)
    _append_history(it, "reopen", by=_by("system"), at=now, reason=_clip(reason, 500))


def pa_transition(ident: Any, gen: int, from_state: Any, to_state: str, *,
                  from_status: Any, reopen: bool = False, route: str = "",
                  reason: str = "", fields: Optional[Dict[str, Any]] = None,
                  ) -> Optional[Dict[str, Any]]:
    """One routing step as a CAS (see ``_pa_cas``): move the record to
    ``to_state``; ``reopen`` also returns the ticket to the claim pool. None
    when the CAS lost (the caller stops without delivering)."""
    def _mut(it, pa):
        now = _now_iso()
        if reopen:
            _release_claim_to_open_unlocked(it, now, reason or "answer handoff")
        _pa_set_state(it, pa, to_state, now)
        if route:
            pa["route"] = route
        if reason:
            pa["reason"] = _clip(reason, 500)
        pa.update(fields or {})
        _append_history(it, "answer_route", by=_by("system"), at=now, gen=gen,
                        route=route or pa.get("route", ""), reason=_clip(reason, 500),
                        state=to_state)
    return _pa_cas(ident, gen, from_state, from_status, _mut)


def mark_park_retention_expired(ident: Any) -> bool:
    """Stamp ``parked.retention_expired_at`` once (PARK-EXPIRED is logged only
    when this returns True)."""
    if not any(_matches(it, ident) and it.get("status") == PARKED_STATUS
               and isinstance(it.get("parked"), dict) and it["parked"]
               and not it["parked"].get("retention_expired_at")
               for it in _readonly_items()):
        return False
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident)
        for it in data["items"]:
            if _matches(it, ident):
                pk = it.get("parked")
                if it.get("status") != PARKED_STATUS or not pk or pk.get("retention_expired_at"):
                    return False
                pk["retention_expired_at"] = _now_iso()
                _save_unlocked(data)
                return True
    return False


def pa_bump_attempts(ident: Any, gen: int, state: str) -> Optional[Dict[str, Any]]:
    """Count one delivery attempt (CAS on ``state``)."""
    def _mut(it, pa):
        pa["attempts"] = int(pa.get("attempts") or 0) + 1
        pa["state_at"] = _now_iso()
    return _pa_cas(ident, gen, state, ("in_progress",), _mut)


def _legacy_block_candidate(it: Dict[str, Any], proj: Optional[str], github: set) -> bool:
    """A local ticket a worker blocked the old way (``in_progress`` +
    ``needs_input``) that no stage or plan owns. Read-only."""
    if it.get("status") != "in_progress" or not it.get("needs_input"):
        return False
    if proj and it.get("project") != proj:
        return False
    if _norm_project(it.get("project") or "") in github:
        return False
    if not it.get("claimed_by") or (it.get("stage_session") or {}).get("escalated"):
        return False
    if (it.get("plan") or {}).get("status") == "blocked" or _plan_active_unlocked(it):
        return False
    last = next((h for h in reversed(it.get("history") or [])
                 if h.get("event") == "block"), None)
    return bool(last) and (last.get("by") or {}).get("kind") == "worker"


def migrate_legacy_blocks(queue: Optional[str] = None, dry_run: bool = False) -> List[str]:
    """Park tickets blocked the old way (``in_progress`` + ``needs_input`` held
    by a worker). Local queues only; idempotent. Returns the refs selected."""
    proj = _norm_project(queue) if queue else None
    picked: List[str] = []
    # The prescan must apply every rule: a ticket that only looks legacy (a
    # stage escalation, a system block) stays that way for days, and each tick
    # would copy the whole store for it.
    waiting = [it for it in _readonly_items()
               if it.get("status") == "in_progress" and it.get("needs_input")]
    if not waiting:
        return picked
    github = set(_github_projects())
    if not any(_legacy_block_candidate(it, proj, github) for it in waiting):
        return picked
    with _FileLock(_lock_path()):
        data = _load_shared_unlocked()
        for it in list(data["items"]):
            if not _legacy_block_candidate(it, proj, github):
                continue
            claimant = str(it.get("claimed_by") or "")
            picked.append(str(it.get("ref")))
            if dry_run:
                continue
            it = _own_unlocked(data, it)
            _park_unlocked(it, claimant, str(it.get("claimed_session_id") or ""),
                           str(it.get("claimed_machine") or ""),
                           str(it.get("blocked_at") or _now_iso()), _by("system"),
                           reason="migrated_legacy_block")
        if picked and not dry_run:
            _save_unlocked(data)
    return picked


def _block_owner_guard_unlocked(it: Dict[str, Any], ident: Any, caller: str) -> None:
    """Reject a worker block of a live claim held by someone else (OPS-1482)."""
    holder = str(it.get("claimed_by") or "")
    if it.get("status") != "in_progress" or not holder or holder == caller:
        return
    real = _coerce_session_uuid(caller)
    if real and str(it.get("claimed_session_id") or "") == real:
        return
    raise ValueError(
        f"{it.get('ref', ident)} is claimed by {holder}; you are {caller}. "
        "Only the claiming worker may block an in-progress ticket. "
        "Pass --force to override deliberately."
    )


def _github_park(ident: Any, session_id: str, item: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """WT-40: park a sidecar-owned GitHub ticket after the worker's block was
    written to the issue. ``parked`` lives in the sidecar (the issue keeps its
    in_progress claim, which ``github_pipeline.resume_claim`` checks); any
    failure leaves the legacy hold-while-blocked state, which is safe."""
    from . import github_pipeline
    now = _now_iso()

    def _fn(it: Dict[str, Any]) -> Any:
        worker = str(it.get("claimed_by") or session_id or "")
        if (it.get("status") != "in_progress" or not worker or _plan_active_unlocked(it)
                or (it.get("stage_session") or {}).get("escalated")):
            return "skip"
        _supersede_pending_unlocked(it, now)
        sid = str(it.get("claimed_session_id") or _coerce_session_uuid(session_id) or "")
        actor = _by("worker", session_id, str(_coerce_session_uuid(session_id) or ""))
        _park_unlocked(it, worker, sid, str(it.get("claimed_machine") or machine_tag()),
                       now, actor)
        return None
    try:
        parked = github_pipeline.mutate(ident, _fn)
    except (ValueError, github_pipeline.SidecarCorrupt) as exc:
        _log("PIPELINE", f"{ident}: park refused, left blocked in place: {exc}",
             queue=_project_from_ident(ident))
        return None
    if parked:
        _supersede_outbox(parked.get("ref"))
    return parked


def dependency_only_question(question: str) -> List[str]:
    """Conservatively catch wait-only prose, retaining real decisions mentioning refs."""
    import re

    text = str(question or "").strip()
    refs = re.findall(r"\b[A-Z][A-Z0-9_-]*-\d+\b", text)
    if not refs:
        return []
    target = r"(?:canonical\s+|ticket\s+)?[A-Z][A-Z0-9_-]*-\d+\b"
    prefix = r"(?i:await(?:ing)?|wait(?:ing|s)?(?:\s+on|\s+for)?|blocked\s+(?:on|by)|depends\s+on)\s+"
    if re.match(prefix + target, text) or re.fullmatch(target + r"[.?!]?", text):
        return list(dict.fromkeys(refs))
    if re.match(r"^[A-Z][A-Z0-9_-]*-\d+\s+(?:must|needs? to)\b", text):
        return list(dict.fromkeys(refs))
    return []


def validate_person_block(on: str, actor: str = "", question: str = "", *,
                          require_question: bool = True) -> str:
    """New blocks are person decisions. Legacy wait records remain readable."""
    import re

    on = str(on or "owner").strip().lower()
    if on in ("worker", "dependency"):
        raise ValueError("worker/dependency parking is retired; do the work or use wt edit REF --after DEP")
    if on not in ("owner", "external"):
        raise ValueError("wait-on must be owner or external (a named human)")
    if on == "external" and (str(actor).strip().lower() in ("", "vendor", "client", "staff", "owner", "worker") or re.search(
            r"(?i)\b(worker|coordinator|maintainer|next natural|first real|when-convenient)\b", actor)):
        raise ValueError("external blocks need a named human --wait-actor, not a worker or future event")
    if require_question:
        text = str(question or "").strip()
        if not text or text in ("?", "..."):
            raise ValueError("a person block needs a concrete question")
        if re.search(r"(?i)parked off the owner|when convenient|owner.when.convenient", text):
            raise ValueError("convenience parking is retired; ask the concrete person action now or icebox an explicit owner pause")
        if re.search(r"(?i)\b(?:await(?:ing)?|wait(?:ing)? for) (?:a |the |next )*(?:natural|future)\b", text):
            raise ValueError("future evidence is not a person decision; close + --watch")
        if (on == "owner" and re.match(r"(?i)^(?:\[Q[^]]+\]\s*)?(?:await(?:ing)?|wait(?:ing)? (?:for|on))\b", text)) or dependency_only_question(text) or re.match(
                r"(?i)^(?:\[Q[^]]+\]\s*)?(?:await(?:ing)?|wait(?:ing)? (?:for|on))\s+"
                r"(?:the )?(?:coordinator|worker|implementation|source.owner|next |a natur|future |existing sprint)", text):
            raise ValueError("work/future evidence is not a person decision; do the work, use --after, or close + --watch")
    return on


def _clear_block(item: Dict[str, Any]) -> None:
    """Clear the live wait. The question and its disposition stay in history."""
    item.update(needs_input=False, block_question="", block_kind="", blocked_at=None)
    for field in ("wait", "block_origin", "block_commit"):
        item.pop(field, None)


def _assessment_escalation(item: Dict[str, Any], origin: Any) -> bool:
    """The one question that belongs on a closed ticket: its post-fix
    assessment (WT-21) runs after close and could not finish."""
    return origin == "stage" and (item.get("assessment") or {}).get("status") == "failed"


def _refuse_closed_block(item: Dict[str, Any], ident: Any, origin: str = "") -> None:
    if item.get("status") == "closed" and not _assessment_escalation(item, origin):
        raise ValueError(f"{item.get('ref', ident)} is closed; file a follow-up for the new question")


def block(
    ident: Any,
    session_id: str = "",
    question: str = "",
    progress: str = "",
    kind: str = "input",
    commit: str = "",
    origin: str = "system",
    wait_on: str = "",
    wait_actor: str = "",
    wait_ref: str = "",
    force: bool = False,
    expect: Optional[Dict[str, Any]] = None,
    wait_extra: Optional[Dict[str, Any]] = None,
) -> Optional[Dict[str, Any]]:
    """Park a ticket that needs a human decision.

    ``expect`` (GitHub only, WT-39): item fields the issue must still carry
    when re-read under the body lock, else nothing is written (``None``).

    A worker-origin block of an ``in_progress`` ticket claimed by a DIFFERENT
    worker (and a different session) raises ``ValueError`` unless ``force``
    (OPS-1482): a stale worker must not overwrite a live claim. ``wt find``'s
    worker-or-session match is honoured, as in the close-ownership guard.

    ``origin`` (WT-28): ``"worker"`` (``wt block``) on the local store PARKS
    the ticket -- status ``awaiting_answer``, claim released, ``parked``
    records the session the answer returns to -- so the worker can take the
    next ticket. Plan-gate / stage-escalation / verifier blocks, worker blocks
    while the plan gate is active (WT-31) and GitHub queues keep the legacy
    behaviour below.

    The legacy path: the ticket STAYS ``in_progress`` bound to its session (so ``claim_next``,
    which only picks ``open``, can never hand it to another worker) and is flagged
    ``needs_input`` with the worker's specific ``question``. The worker process
    may then exit to save tokens — continuity is not lost, because the Claude
    session is resumable by id (``claimed_session_id``).

    ``progress`` is an optional analysis-so-far note, stored append-only as a
    backstop so a fresh worker could resume from notes if the session is ever
    truly gone. Resume-first, notes-as-fallback.

    ``commit`` is an optional pre-verified commit SHA (verified by the caller,
    e.g. `wt block --commit` via the same `close_proof`/`git rev-parse` check
    `wt close --commit` uses) recording what this turn's work did, without
    requiring the ticket to close -- the point of `--kind awaiting-client`.
    """
    kind = kind if kind in ("input", "rationale", "awaiting-client") else "input"
    effective_on = validate_person_block(wait_on, wait_actor, question,
                                         require_question=True)
    if origin not in ("stage", "plan_gate"):
        wait_on = effective_on
    if wait_on:
        wait_record(wait_on, wait_actor, extra=wait_extra)   # validate before any write
    else:
        wait_owner_fields("", wait_extra)   # owner context without an owner wait: refuse
    backend = _github_backend_for_project(_project_from_ident(ident))
    if backend is not None:
        if origin == "worker" and session_id and not force:
            cur = backend.get(ident)   # WT-40: sidecar-owned tickets get the local owner guard
            if cur and cur.get("pipeline_local"):
                _block_owner_guard_unlocked(cur, ident, str(session_id))
        item = backend.block(
            ident, session_id=session_id, question=question, progress=progress,
            kind=kind, wait_on=wait_on, wait_actor=wait_actor, wait_ref=wait_ref,
            expect=expect, wait_extra=wait_extra, origin=origin,
        )
        if item and origin == "worker" and item.get("pipeline_local"):
            item = _github_park(ident, str(session_id), item) or item
        if item:
            if origin == "worker":
                _note_worker_ticket_done(session_id)
            _notify_ticket_event(
                item, "needs_input", detail=question, actor=session_id,
            )
        return item
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident)
        for it in data["items"]:
            if _matches(it, ident):
                _refuse_closed_block(it, ident, origin)
                if origin == "worker" and session_id and not force:
                    _block_owner_guard_unlocked(it, ident, str(session_id))
                # Block timestamps are episode identities as well as times.
                # Second precision aliases rapid re-blocks with identical text.
                now = _now_iso()
                block_at = now.removesuffix("Z") + datetime.now(timezone.utc).strftime(".%fZ")
                was_parked = it.get("status") == PARKED_STATUS
                edge_from = _pa_edge_start(it)
                _supersede_pending_unlocked(it, now)
                park_worker = str(it.get("claimed_by") or session_id or "")
                # WT-33 D7.5: a group parent's block never changes its status
                # nor binds a claimant (it is never parked or in_progress).
                from . import config
                is_tracker = config.is_tracker(it.get("project", ""))
                is_parent = group_role(it) == "parent"
                # WT-31 D1a: under an active plan gate the plan stage owns the
                # ticket, so a worker block stays legacy (needs_input).
                park = (origin == "worker" and not was_parked and not is_parent and not is_tracker
                        and it.get("status") in ("open", "in_progress") and bool(park_worker)
                        and not _plan_active_unlocked(it))
                park_sid = str(it.get("claimed_session_id")
                               or _coerce_session_uuid(session_id) or "")
                park_machine = str(it.get("claimed_machine") or machine_tag())
                it["needs_input"] = True
                it["block_question"] = _clip(_preserve_existing_qtag(question, str(it.get("block_question") or "")), 4000)
                it["block_kind"] = kind
                # Who raised this block: "worker" (`wt block`) or WatchTower itself
                # (stage, plan_gate, system). Read-only metadata for the
                # owner view; nothing routes, wakes or approves on it.
                it["block_origin"] = str(origin or "")
                it["blocked_at"] = block_at
                it["updated_at"] = now
                if wait_on:
                    it["wait"] = wait_record(wait_on, wait_actor, wait_ref,
                                             block_at=block_at, by=str(session_id or ""),
                                             extra=wait_extra)
                else:
                    it.pop("wait", None)
                if commit:
                    it["block_commit"] = commit
                it.pop("resume", None)
                _clear_sent_back_unlocked(it)
                if it.get("status") == "open" and not park and not is_parent and not is_tracker:
                    it["status"] = "in_progress"
                if session_id and not park and not was_parked and not is_parent and not is_tracker:
                    real = _coerce_session_uuid(session_id)
                    if not it.get("claimed_by"):
                        it["claimed_by"] = str(session_id)
                        it["claimed_machine"] = machine_tag()
                        it["claim_proc"] = _claim_proc_for(session_id, real or "")
                    if real and not it.get("claimed_session_id"):
                        it["claimed_session_id"] = real
                actor = _by("worker", str(session_id), str(_coerce_session_uuid(session_id) or ""))
                if progress:
                    _append_history(it, "progress", by=actor, at=now, text=_clip(progress, 24000))
                _append_history(
                    it, "block", by=actor, at=now,
                    question=_clip(question, 4000), kind=kind,
                    commit=commit,
                    **({"wait_on": wait_on, "wait_actor": wait_actor, "wait_ref": wait_ref}
                       if wait_on else {}),
                )
                if park:
                    _park_unlocked(it, park_worker, park_sid, park_machine, now, actor)
                _check_answer_edge_from(it, edge_from)   # E17
                _save_unlocked(data)
                _supersede_outbox(it.get("ref"))
                if progress:
                    _log(
                        "PROGRESS",
                        f"{it.get('ref', '?')} — {_clip(progress, 240)}",
                        queue=it.get("project", ""),
                    )
                _log(
                    "BLOCK",
                    f"{it.get('ref', '?')} — {_clip(question, 240)}",
                    queue=it.get("project", ""),
                )
                _notify_ticket_event(
                    it,
                    "awaits_decision" if kind == "rationale" else "needs_input",
                    detail=question, actor=session_id,
                )
                if origin == "worker":
                    _note_worker_ticket_done(session_id)
                return it
    return None


def set_wait(ident: Any, on: str, actor: str = "", ref: str = "", note: str = "",
             by: str = "", extra: Optional[Dict[str, Any]] = None) -> Optional[Dict[str, Any]]:
    """Say who the CURRENT block is waiting on, without re-blocking (CCC-244).

    Corrects a legacy or mis-labelled block in place: ``needs_input``, the
    question and the claim are untouched, a ``wait`` history event records the
    change (history is append-only), and the record is stamped with the
    current ``blocked_at`` so a later block generation supersedes it. Raises
    ValueError when the ticket is not blocked or ``on`` is invalid.
    """
    validate_person_block(on, actor, require_question=False)
    wait_record(on, actor, extra=extra)
    backend = _github_backend_for_project(_project_from_ident(ident))
    if backend is not None:
        item = backend.set_wait(ident, on, actor=actor, ref=ref, note=note, by=by, extra=extra)
        if item:
            _log("WAIT", f"{item.get('ref', ident)} — on {on} {actor or ref}".rstrip(),
                 queue=item.get("project", ""))
        return item
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident)
        for it in data["items"]:
            if _matches(it, ident):
                if not it.get("needs_input") or it.get("status") == "closed":
                    raise ValueError(f"{it.get('ref', ident)} is not blocked; nothing is waiting")
                validate_person_block(on, actor, it.get("block_question") or "")
                now = _now_iso()
                it["wait"] = wait_record(on, actor, ref, note,
                                         block_at=str(it.get("blocked_at") or ""), by=by,
                                         extra=extra)
                it["updated_at"] = now
                _append_history(
                    it, "wait", by=_by("worker" if by else "human", str(by or "")), at=now,
                    wait_on=it["wait"]["on"], wait_actor=it["wait"].get("actor", ""),
                    wait_ref=it["wait"].get("ref", ""), text=it["wait"].get("note", ""),
                )
                _save_unlocked(data)
                _log("WAIT", f"{it.get('ref', '?')} — on {on} {actor or ref}".rstrip(),
                     queue=it.get("project", ""))
                return it
    return None


def _wait_gen_matches(it: Dict[str, Any], block_at: str) -> bool:
    """CAS for a system answer (WT-37): ``it`` is still blocked on the SAME
    dependency-wait generation (``blocked_at``) the caller observed."""
    w = current_wait(it)
    return bool(w and w.get("on") == "dependency"
                and str(it.get("blocked_at") or "") == str(block_at or ""))


def _client_wait_matches(it: Dict[str, Any], client_id: str, blocked_at: str,
                         revision: str) -> bool:
    if (it.get("status") not in ("open", "in_progress", "in_review", PARKED_STATUS)
            or not it.get("needs_input") or it.get("client_id") != client_id
            or it.get("blocked_at") != blocked_at):
        return False
    wait = current_wait(it)
    if wait is None:
        return revision == "" and it.get("block_kind") == "awaiting-client"
    return bool(revision and wait["on"] == "external" and wait.get("revision") == revision)


def answer_client(ref: str, text: str, session_id: str, *, client_id: str,
                  blocked_at: str, wait_revision: str) -> Optional[Dict[str, Any]]:
    """Record and queue a client's answer only for the observed local wait."""
    if not all(value.strip() for value in (session_id, client_id, blocked_at)):
        raise ValueError("worker, client ID and block timestamp are required")
    return _answer_impl(ref, text, session_id, by_kind="human", delivery={},
                        expect_client_wait=(client_id, blocked_at, wait_revision))


def answer(ident: Any, text: str, session_id: str = "", **kwargs) -> Optional[Dict[str, Any]]:
    # Answer acceptance uses only the source transaction. Takeover intents are
    # replaced atomically there; never wait behind its transport dispatch lock.
    if kwargs.get("answer_contract") is not None:
        from . import conditional_answers
        conditional_answers.require_local(ident)
    return _answer_impl(ident, text, session_id, **kwargs)


def _answer_impl(ident: Any, text: str, session_id: str = "", *, by_kind: str = "human",
           expect_wait_block_at: Optional[str] = None,
           answer_contract: Optional[dict] = None,
           delivery: Optional[dict] = None,
           expect_client_wait: Optional[Tuple[str, str, str]] = None) -> Optional[Dict[str, Any]]:
    """Record a human answer on a blocked ticket and clear ``needs_input`` so the
    resumed session can continue. Answers are append-only, preserving a
    back-and-forth. A ticket with a resumable worker stays ``in_progress``;
    without one it reopens so the worker pool can claim it instead of leaving
    the answer stranded behind an unreclaimable claim.

    ``by_kind`` attributes the answer (``system`` for the reconciler's
    dependency-closed answer, WT-37). ``expect_wait_block_at`` makes it a
    compare-and-swap: answer only while the ticket is still blocked on that
    dependency-wait generation, else return None without writing. Client
    replies compare the observed client ID, block timestamp and wait revision."""
    local_only = answer_contract is not None or expect_client_wait is not None
    if local_only:
        from . import conditional_answers as conditional
        conditional.require_local(ident)
    if answer_contract is not None:
        answer_contract = conditional.payload(answer_contract)
        if (answer_contract["text"] != text or answer_contract["session_id"] != session_id
                or answer_contract["by_kind"] != by_kind or expect_wait_block_at is not None):
            raise ValueError("answer arguments differ from conditional payload")
    backend = _github_backend_for_project(_project_from_ident(ident))
    if backend is not None:
        if local_only:
            raise conditional.Unsupported("backend changed; conditional answer refused")
        if expect_wait_block_at is not None:
            cur = backend.get(ident)
            if not cur or not _wait_gen_matches(cur, expect_wait_block_at):
                return None
        item = backend.answer(ident, text, session_id=session_id, kind=by_kind,
                              **({"delivery": delivery} if delivery is not None else {}))
        if item and (item.get("stage_session") or {}).get("escalated"):
            # OPS-201: the stage retry lives in the pipeline sidecar.
            from . import github_pipeline
            now = _now_iso()
            item = github_pipeline.mutate(
                ident, lambda it: None if _stage_retry_reset(it, text, now) else "skip",
                skip_returns_item=True) or item
        if item:
            _log(
                "ANSWER",
                f"{item.get('ref', ident)} — {_clip(text, 240)}",
                queue=item.get("project", ""),
            )
        return item
    with _FileLock(_lock_path()) as answer_lock:
        if local_only and answer_lock._fh is None:
            raise conditional.Unsupported("source write lock unavailable")
        if answer_contract is not None:
            conditional.check_store_unlocked(_resolve_store_path(), answer_contract["expected_store_id"])
        data = _load_ticket_unlocked(ident, strict=local_only)
        for it in data["items"]:
            if _matches(it, ident):
                if answer_contract is not None:
                    if not conditional.prepare_unlocked(it, answer_contract):
                        return it
                if expect_wait_block_at is not None and not _wait_gen_matches(
                        it, expect_wait_block_at):
                    return None
                if expect_client_wait is not None and not _client_wait_matches(it, *expect_client_wait):
                    return None
                log_detail = str(it.get("ref", "?"))
                if expect_client_wait is None:
                    log_detail += f" — {_clip(text, 240)}"
                now = _now_iso()
                integ = group_integration(it) if group_role(it) == "parent" else {}
                if integ.get("state") == "capped" and not integ.get("blocked"):
                    # WT-33 D7.5: the answer is the guidance for one more fix
                    # (raises at GROUP_MAX_FIXES before anything is written).
                    _append_history(it, "answer", by=_by(by_kind, str(session_id or "")),
                                    at=now, text=_clip(text, 24000))
                    it["answered_at"] = now
                    _group_fix_unlocked(data, it, text)
                    _validate_group_unlocked(data["items"], it)
                    _save_unlocked(data)
                    _log("ANSWER", log_detail, queue=it.get("project", ""))
                    return it
                it["needs_input"] = False
                it["answered_at"] = now
                it["updated_at"] = now
                _append_history(
                    it,
                    "answer",
                    by=_by(by_kind, str(session_id or "")),
                    at=now,
                    text=_clip(text, 24000),
                )
                if integ.get("blocked"):
                    # WT-33 D7.1: one answer = one integration retry.
                    _append_history(it, "group_integration_retry", by=_by(by_kind), at=now,
                                    kind=integ.get("blocked"))
                    _integration(it)["blocked"] = ""
                    _clear_block(it)
                    _save_unlocked(data)
                    _log("ANSWER", log_detail, queue=it.get("project", ""))
                    _group_wake([str(it.get("ref"))], "integration")
                    return it
                if supervision_owns(it):
                    from . import takeover
                    takeover.answer_unlocked(it, text, now)
                    _save_unlocked(data)
                    return it
                from . import config
                if config.is_tracker(it.get("project", "")):
                    _supersede_pending_unlocked(it, now)
                    it.update(block_question="", block_kind="", blocked_at=None)
                    _save_unlocked(data)
                    return it
                stage_retry = _stage_retry_reset(it, text, now)
                if (it.get("status") == PARKED_STATUS and it.get("parked")
                        and not stage_retry):
                    _write_pending_answer_unlocked(it, text, now, by_kind=by_kind)
                elif it.get("status") == "in_progress" and not (
                        it.get("claimed_session_id") and it.get("claimed_by")):
                    # An orphan reopen keeps the dead session handle with no
                    # claimant (OPS-1714); nobody is left to resume.
                    it["status"] = "open"
                    it["claimed_by"] = None
                    it["claimed_machine"] = None
                    it["claimed_at"] = None
                    _drop_claim_proc_unlocked(it)
                    it["block_question"] = ""
                    it["block_kind"] = ""
                    it["block_commit"] = ""
                    it["blocked_at"] = None
                    _append_history(
                        it,
                        "reopen",
                        by=_by(by_kind, str(session_id or "")),
                        at=now,
                        reason="answered_without_resumable_session",
                    )
                if delivery is not None:
                    from . import answer_dispatch
                    answer_dispatch.record(it, text, session_id, by_kind, delivery)
                _save_unlocked(data)
                _log("ANSWER", log_detail, queue=it.get("project", ""))
                if stage_retry:
                    try:
                        from . import stages as _stages
                        _stages.request(str(it.get("ref") or ""), "answer")
                    except Exception:  # noqa: BLE001 - the tick recovers from state
                        pass
                return it
    return None


def auto_answer(ident: Any, text: str, *, expect_blocked_at: str, decision: Dict[str, Any],
                revision: str) -> Optional[Dict[str, Any]]:
    """Record an AUTO-DECISION on a parked ticket (CCC-370), compare-and-swap.
    ``text`` is the worker's recommendation; the resume prompt is built here.

    Writes only if, under the store lock, the ticket is still the same parked
    block episode (``blocked_at``), still needs input, has no human answer
    since, its content revision is unchanged and the kill switch is still off.
    Otherwise returns None and writes nothing, so a human answer given at the
    same moment, a changed ticket or a duplicate resume always wins. Local
    (file) backend only; anything else stays an owner card."""
    from . import autodecide
    backend = _github_backend_for_project(_project_from_ident(ident))
    if backend is not None:
        # GitHub-backed ticket (CCC-376): the answer is delivered through the backend. The
        # compare-and-swap is best effort (read, check, write) but backend.answer itself
        # still requires the ticket to be waiting for input.
        if autodecide.kill_switch_on():
            return None
        cur = get(ident)
        if (not cur or not cur.get("needs_input") or cur.get("blocked_at") != expect_blocked_at
                or autodecide.ticket_revision(cur) != revision):
            return None
        gen = sum(1 for h in (cur.get("history") or []) if h.get("event") == "answer") + 1
        prompt = autodecide.AUTO_PROMPT.format(ref=cur.get("ref"), gen=gen, rec=_clip(text, 600))
        item = backend.answer(ident, prompt, session_id="", kind="system")
        if not item:
            return None
        # The answer comment itself changes GitHub ticket text. Prove that
        # exact mutation, and nothing else, before recording usable authority.
        from .auto_decision_receipts import answer_content_proof
        try:
            fresh = backend.get(ident)
            blocks = [h for h in (fresh or {}).get("history", []) if h.get("event") == "block"]
            if not blocks or blocks[-1].get("at") != expect_blocked_at or fresh.get("needs_input"):
                raise ValueError("block generation changed during answer delivery")
            source_revision, proof = answer_content_proof(fresh, prompt)
            if source_revision != revision:
                raise ValueError("ticket source/discussion changed during answer delivery")
            saved = _gh_history(ident, "auto_decision", text=_clip(prompt, 4000),
                                decision_id=f"{cur.get('ref')}@{expect_blocked_at}",
                                blocked_at=expect_blocked_at, revision=revision, **proof, **decision)
            if not saved:
                raise ValueError("system auto_decision receipt was not persisted")
            from .auto_decision_receipts import verify_decision_content
            after = backend.get(ident)
            events = [h for h in (after or {}).get("history", []) if h.get("event") == "auto_decision"
                      and h.get("decision_id") == f"{cur.get('ref')}@{expect_blocked_at}"]
            if len(events) != 1 or verify_decision_content(after, events[0]) != revision:
                raise ValueError("receipt persistence or concurrent source edit failed verification")
        except Exception as exc:
            _log("AUTO_DECISION", f"{cur.get('ref')}: answer delivered WITHOUT usable approval receipt: {exc}",
                 queue=cur.get("project", ""))
            return None
        _log("AUTO_DECISION", f"{cur.get('ref', '?')} — {_clip(text, 200)}", queue=cur.get("project", ""))
        return item
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident)
        for it in data["items"]:
            if not _matches(it, ident):
                continue
            if autodecide.kill_switch_on():
                return None
            if (it.get("status") != PARKED_STATUS or not it.get("parked")
                    or not it.get("needs_input") or it.get("blocked_at") != expect_blocked_at
                    or autodecide.ticket_revision(it) != revision):
                return None
            now = _now_iso()
            gen = int(it.get("last_answer_gen") or 0) + 1
            text = autodecide.AUTO_PROMPT.format(ref=it.get("ref"), gen=gen, rec=_clip(text, 600))
            it["needs_input"] = False
            it["answered_at"] = now
            it["updated_at"] = now
            _append_history(it, "auto_decision", by=_by("system"), at=now,
                            text=_clip(text, 4000),
                            decision_id=f"{it.get('ref')}@{expect_blocked_at}",
                            blocked_at=expect_blocked_at, revision=revision, **decision)
            pa = _write_pending_answer_unlocked(it, text, now, by_kind="system")
            pa["auto_decision"] = f"{it.get('ref')}@{expect_blocked_at}"
            _save_unlocked(data)
            _log("AUTO_DECISION", f"{it.get('ref', '?')} — {_clip(text, 200)}",
                 queue=it.get("project", ""))
            return it
    return None


def note_auto_decline(ident: Any, reasons: str, *, expect_blocked_at: str, matched: List[str],
                      policy_hash: str, contradiction: bool = False) -> Optional[Dict[str, Any]]:
    """Show on the owner card why a proposal was not auto-approved (CCC-370),
    and flag a signed-"no" contradiction for the senior reviewer/digest."""
    if _github_backend_for_project(_project_from_ident(ident)) is not None:
        _gh_card_text(ident, f"[auto-approval declined: {reasons}]")
        _gh_history(ident, "auto_decision_declined", text=reasons, matched=matched, policy_hash=policy_hash)
        return get(ident)
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident)
        for it in data["items"]:
            if _matches(it, ident) and it.get("blocked_at") == expect_blocked_at and it.get("needs_input"):
                now = _now_iso()
                it["block_question"] = _clip(
                    f"{it.get('block_question', '')}\n[auto-approval declined: {reasons}]", 4000)
                _append_history(it, "auto_decision_declined", by=_by("system"), at=now, text=reasons,
                                matched=matched, policy_hash=policy_hash)
                if contradiction:
                    _append_history(it, "contradiction", by=_by("system"), at=now,
                                    text="worker attested no on a hard-stop item but its text matches: "
                                         + ", ".join(matched))
                _save_unlocked(data)
                return it
    return None


def _proposal_file() -> Path:
    from . import storage
    return storage.data_dir() / "auto-decision-proposals.json"


def _proposal_store(update: Optional[Dict[str, Any]] = None, ref: str = "") -> Dict[str, Any]:
    """Tiny local JSON store for GitHub-backed tickets, whose items live on the
    issue + pipeline sidecar and cannot carry the proposal (CCC-376)."""
    with _FileLock(_lock_path()):
        try:
            data = json.loads(_proposal_file().read_text())
        except (OSError, ValueError):
            data = {}
        if update is not None and ref:
            data[ref] = update
            _proposal_file().parent.mkdir(parents=True, exist_ok=True)
            tmp = _proposal_file().with_suffix(".tmp")
            tmp.write_text(json.dumps(data, indent=1))
            tmp.replace(_proposal_file())
        return data


def get_block_proposal(item: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """The recorded proposal for the ticket's CURRENT block, local or GitHub-backed."""
    p = item.get("block_proposal")
    if p:
        return p
    rec = _proposal_store().get(str(item.get("ref") or ""))
    if rec and rec.get("blocked_at") == item.get("blocked_at"):
        return rec.get("proposal")
    return None


def _gh_history(ident: Any, event: str, **fields: Any) -> bool:
    """Persist a real system audit, including ungated GitHub tickets.

    Decision IDs are idempotent; mismatched retries fail rather than replace a
    receipt. A failure is visible to auto_answer, which returns no approval.
    """
    from . import github_pipeline
    def _fn(it: Dict[str, Any]) -> Any:
        if event == "auto_decision":
            from .auto_decision_receipts import verify_decision_content
            if verify_decision_content(it, {"event": event, "by": _by("system"), **fields}) != fields.get("revision"):
                raise ValueError("ticket changed before receipt persistence")
        decision_id = fields.get("decision_id")
        matches = [h for h in it.get("history", []) if decision_id and
                   h.get("event") == event and h.get("decision_id") == decision_id]
        if matches:
            if len(matches) != 1 or any(matches[0].get(k) != v for k, v in fields.items()):
                raise ValueError("conflicting system decision receipt")
            return "skip"
        _append_history(it, event, by=_by("system"), at=_now_iso(), **fields)
        return None
    try:
        if github_pipeline.mutate(ident, _fn, skip_returns_item=True) is None:
            backend = _github_backend_for_project(_project_from_ident(ident))
            if backend is None or backend.update(ident, _system_history=(event, fields)) is None:
                raise RuntimeError("system history event was not persisted")
        return True
    except Exception as exc:  # receipt failure is never silently usable approval
        _log("AUTO_DECISION", f"{ident}: system history for {event} NOT persisted: {exc}",
             queue=_project_from_ident(ident))
        return False


def _gh_card_text(ident: Any, text: str) -> None:
    backend = _github_backend_for_project(_project_from_ident(ident))
    try:
        cur = backend.get(ident) or {}
        if text not in str(cur.get("block_question") or ""):
            backend.update(ident, block_question=_clip(f"{cur.get('block_question', '')}\n{text}", 4000))
    except Exception as exc:  # noqa: BLE001
        _log("AUTO_DECISION", f"{ident}: card note not written: {exc}", queue=_project_from_ident(ident))


def record_block_proposal(ident: Any, proposal: Dict[str, Any], *, expect_blocked_at: str) -> Optional[Dict[str, Any]]:
    """Keep the worker's structured auto-decision proposal on the parked ticket so
    ``wt gate-check`` can re-evaluate it read-only later (CCC-376)."""
    if _github_backend_for_project(_project_from_ident(ident)) is not None:
        cur = get(ident) or {}
        _proposal_store({"blocked_at": expect_blocked_at, "proposal": dict(proposal)}, str(cur.get("ref") or ident))
        return cur
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident)
        for it in data["items"]:
            if _matches(it, ident) and it.get("blocked_at") == expect_blocked_at:
                it["block_proposal"] = dict(proposal)
                _save_unlocked(data)
                return it
    return None


_ELIGIBLE_TAG = "[Eligible for auto-approval (test, not approved)]"


def note_auto_eligible(ident: Any, *, expect_blocked_at: str, checks: List[Dict[str, Any]],
                       policy_hash: str, reason: str, exempted: Optional[List[str]] = None) -> Optional[Dict[str, Any]]:
    """Eligibility-only (test) mode: the gate passed, but nothing is approved or
    answered. Mark the owner card so it reads as a test, not an approval (CCC-376)."""
    fields = dict(text=reason, checks=checks, policy_hash=policy_hash, exempted=exempted or [], approved=False)
    if _github_backend_for_project(_project_from_ident(ident)) is not None:
        _gh_card_text(ident, _ELIGIBLE_TAG)
        _gh_history(ident, "auto_decision_eligible", **fields)
        return get(ident)
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident)
        for it in data["items"]:
            if _matches(it, ident) and it.get("blocked_at") == expect_blocked_at and it.get("needs_input"):
                if _ELIGIBLE_TAG not in str(it.get("block_question") or ""):
                    it["block_question"] = _clip(f"{it.get('block_question', '')}\n{_ELIGIBLE_TAG}", 4000)
                it["auto_eligible_test"] = True
                _append_history(it, "auto_decision_eligible", by=_by("system"), at=_now_iso(), **fields)
                _save_unlocked(data)
                return it
    return None


def note_auto_reversed(ident: Any, decision_id: str, *, original: str, revert: str,
                       by: str = "") -> Optional[Dict[str, Any]]:
    """Record a verified revert on the owning backend, including GitHub."""
    from .decision_undo import record_outcome
    item = get(ident)
    if not item:
        return None
    return record_outcome(item["ref"], decision_id, "auto_decision_reversed",
                          original=original, revert=revert, worker=by)


_AUTO_ANSWER_MARK = "This is an AUTO-DECISION by WatchTower"


def _legacy_auto_decision_events(hist: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """auto_decision events for answers that were delivered but never recorded.

    A GitHub-backed ticket with no pipeline sidecar entry silently drops the
    ``auto_decision`` history write (github_pipeline.mutate returns None), so
    the saved answer is the only trace of the decision (CCC-409). Rebuild the
    event from that answer; ignore re-deliveries of the same ``[answer REF#N``
    tag and tickets that already carry a real event for it."""
    have = {h.get("decision_id") for h in hist if h.get("event") == "auto_decision"}
    out: List[Dict[str, Any]] = []
    seen_tags = set()
    blocked_at = ""
    for h in hist:
        ev = h.get("event")
        if ev == "block":
            blocked_at = str(h.get("at") or "")
        if ev != "answer" or _AUTO_ANSWER_MARK not in str(h.get("text") or ""):
            continue
        text = str(h.get("text") or "")
        tag = text.split(";", 1)[0]
        if tag in seen_tags:
            continue
        seen_tags.add(tag)
        decision_id = f"{tag.strip('[] ').split(' ', 1)[-1]}@{blocked_at}"
        if decision_id in have:
            continue
        out.append({**h, "event": "auto_decision", "decision_id": decision_id,
                    "blocked_at": blocked_at, "legacy": True})
    return out


def _auto_decision_rows(it: Dict[str, Any]) -> List[Dict[str, Any]]:
    from . import autodecide
    out: List[Dict[str, Any]] = []
    hist = it.get("history") or []
    events = [h for h in hist if h.get("event") == "auto_decision"]
    events += _legacy_auto_decision_events(hist)
    for h in events:
        rev = next((r for r in hist if r.get("event") == "auto_decision_reversed"
                    and r.get("decision_id") == h.get("decision_id")), None)
        outcomes = [r for r in hist if r.get("event") in
                    ("auto_decision_consumed", "auto_decision_cancelled")
                    and r.get("decision_id") == h.get("decision_id")]
        out.append({"ref": it.get("ref"), "event": h, "reversed": rev, "outcomes": outcomes,
                    "followthrough": autodecide.followthrough(hist, h)})
    return out


def auto_decisions(queue: str = "") -> List[Dict[str, Any]]:
    """Every auto_decision event (with its ticket ref and reversal, if any).

    GitHub-backed queues keep auto_decision in backend history (issue-body
    metadata + sidecar), not in the local store, so those items are listed
    through the backend (CCC-399)."""
    out: List[Dict[str, Any]] = []
    for it in _load_unlocked(readonly=True).get("items", []):
        if queue and it.get("project") != queue:
            continue
        out.extend(_auto_decision_rows(it))
    gh = [_norm_project(queue)] if queue and _github_backend_for_project(queue) is not None \
        else ([] if queue else _github_projects())
    for proj in gh:
        try:
            items = list_items(project=proj)
        except Exception as exc:  # noqa: BLE001 - one unreachable queue must not hide the rest
            _log("AUTO_DECISION", f"{proj}: GitHub history not listed: {exc}", queue=proj)
            continue
        for it in items:
            out.extend(_auto_decision_rows(it))
    return out


def defer(*args, **kwargs):
    """Retired API: never create a ticket timer, including from old callers."""
    from .release_wait import DEFER_GUIDANCE
    raise ValueError(DEFER_GUIDANCE)


def await_release(ident: Any, session_id: str, wait: Dict[str, Any],
                  progress: str = "", expected_defer: Optional[str] = None) -> Optional[Dict[str, Any]]:
    """Release a delivery claim into a persistent, untimed release wait.

    The caller validates branch/target before entering. Migration fences the
    original defer reason so a stale scan cannot park newly resumed work.
    """
    backend = _github_backend_for_project(_project_from_ident(ident))
    if backend is not None:
        item = backend.await_release(ident, session_id=session_id, wait=wait,
                                     progress=progress, expected_defer=expected_defer)
    else:
        item = None
        with _FileLock(_lock_path()):
            data = _load_ticket_unlocked(ident)
            for it in data["items"]:
                if not _matches(it, ident):
                    continue
                from . import releases
                releases.require_parkable(it, session_id, expected_defer)
                releases.validate_wait(it, wait)
                now = _now_iso()
                actor = _by("worker", session_id)
                if progress:
                    _append_history(it, "progress", by=actor, at=now, text=_clip(progress, 24000))
                if it.get("status") == "in_progress":
                    _release_claim_to_open_unlocked(it, now, "awaiting release")
                _reopen_pending_unlocked(it, now, "handoff", "awaiting release")
                for key in ("deferred_until", "defer_reason", "claimed_by", "claimed_at",
                            "claimed_machine", "claim_proc", "claim_heartbeat", "resume"):
                    it.pop(key, None)
                it.update(status="awaiting_release", release_wait=dict(wait), updated_at=now)
                _append_history(it, "await_release", by=actor, at=now, release_wait=dict(wait))
                _save_unlocked(data)
                item = it
                break
    if item:
        _note_worker_ticket_done(session_id)
        _log("AWAIT_RELEASE", f"{item['ref']} {wait['commit'][:12]} -> {wait['target']}",
             queue=item.get("project", ""))
        _group_wake([str(p.get("ref")) for p in _group_due_for(item)], "integration")
        # Run outside the store lock, on either backend. Dispatch uses the
        # normal eligibility gates, including any other incomplete parents.
        if _blocker_state(item) == "satisfied":
            from . import workers
            dispatched = set()
            for ref in _dependents_of(str(item["ref"])):
                try:
                    dependent = get(ref) or {}
                    project = dependent.get("project", "")
                    if dependent.get("status") == "open" and project not in dispatched:
                        workers.dispatch_after_enqueue(project, ref)
                        dispatched.add(project)
                except Exception:  # best effort; the daemon tick also recovers
                    pass
    return item


def mark_release_sweep(ident: Any, wait: Dict[str, Any], *, event: Dict[str, Any],
                       sweep: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Record a release event on a waiting ticket without opening it.

    The ticket stays ``awaiting_release`` (never claimable) with a pending
    ``release_sweep``; ``wt release-sweep`` runs its saved check later. A CAS
    on the exact wait generation, and on no sweep already recorded, makes a
    repeated release report a no-op.
    """
    backend = _github_backend_for_project(_project_from_ident(ident))
    if backend is not None:
        return backend.mark_release_sweep(ident, wait, event=event, sweep=sweep)
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident)
        for it in data["items"]:
            if not _matches(it, ident):
                continue
            if (it.get("status") != "awaiting_release" or it.get("release_wait") != wait
                    or it.get("release_sweep")):
                return None
            now = _now_iso()
            it.update(release_event=dict(event), release_sweep=dict(sweep), updated_at=now)
            _append_history(it, "release_sweep", by=_by("system", "watchtower-release-observer"),
                            at=now, state=sweep.get("state", ""),
                            build=str(event.get("build") or ""))
            _save_unlocked(data)
            return it
    return None


def _require_rationale_block(it: Dict[str, Any], ident: Any) -> None:
    if not it.get("needs_input") or it.get("block_kind") != "rationale":
        status = it.get("status")
        hint = (
            "it is closed — resolution-caveat acks moved to `wt unresolved-ack`"
            if status == "closed" else
            f"it is {status} with block_kind="
            f"{it.get('block_kind') or '(none)'} — the gate applies only to a "
            f"ticket a worker parked with `wt block --kind rationale`"
        )
        raise ValueError(
            f"{it.get('ref', ident)} is not awaiting a product decision: {hint}"
        )


def gate_ack(
    ident: Any, comment: str = "", by: str = "human", session_id: str = "",
) -> Optional[Dict[str, Any]]:
    """Approve a product-gate pitch: clear the block and record the decision.

    The decision survives reopen (``product_ack`` is never cleared by the
    reopen path), so a ticket approved once is never re-gated. Delivery of
    the go-signal to the parked worker is the CLI/CCC layer's job (same
    steer/resume path as ``wt answer``); this function only owns state."""
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident)
        for it in data["items"]:
            if not _matches(it, ident):
                continue
            _require_rationale_block(it, ident)
            now = _now_iso()
            it["needs_input"] = False
            it["answered_at"] = now
            it["updated_at"] = now
            it["product_ack"] = {
                "by": _clip(str(by or "human"), 128),
                "at": now,
                "comment": _clip(comment, 4000),
            }
            if it.get("status") == PARKED_STATUS and it.get("parked"):
                _write_pending_answer_unlocked(it, comment or "approved", now)
            _append_history(
                it, "gate_ack",
                by=_by("human", str(by or ""), str(session_id or "")),
                at=now, text=_clip(comment, 24000),
            )
            _save_unlocked(data)
            _log("GATE-ACK", f"{it.get('ref', '?')} — {_clip(comment, 240)}",
                 queue=it.get("project", ""))
            return it
    return None


def gate_nack(
    ident: Any, reason: str, by: str = "human", session_id: str = "",
    close: bool = False,
) -> Optional[Dict[str, Any]]:
    """Decline a product-gate pitch.

    Default is the icebox: the claim is released and the ticket parked
    unclaimable under ``readiness: needs-rationale`` — "not now"; the value
    name records what revives it (someone brings a new rationale, via
    ``wt edit --readiness ready``). ``close=True`` is "not ever": closed via
    the normal close path with a Declined resolution (reopen stays available).
    ``reason`` is mandatory either way — the why must survive."""
    if not str(reason or "").strip():
        raise ValueError("gate_nack requires a reason (-m): record WHY this "
                         "is not being built")
    if close:
        with _FileLock(_lock_path()):
            data = _load_ticket_unlocked(ident)
            for it in data["items"]:
                if _matches(it, ident):
                    _require_rationale_block(it, ident)
                    now = _now_iso()
                    it["product_nack"] = {
                        "by": _clip(str(by or "human"), 128), "at": now,
                        "comment": _clip(reason, 4000),
                    }
                    _append_history(
                        it, "gate_nack",
                        by=_by("human", str(by or ""), str(session_id or "")),
                        at=now, text=_clip(reason, 24000), closed=True,
                    )
                    _save_unlocked(data)
                    break
            else:
                return None
        return globals()["close"](
            ident, session_id=str(by or ""),
            resolution={"summary": f"Declined at product gate: {reason}"},
            force=True, declined=True,
        )
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident)
        for it in data["items"]:
            if not _matches(it, ident):
                continue
            _require_rationale_block(it, ident)
            now = _now_iso()
            it["needs_input"] = False
            it["block_question"] = ""
            it["block_kind"] = ""
            it["blocked_at"] = None
            it["status"] = "open"
            it["claimed_by"] = None
            it["claimed_machine"] = None
            it["claimed_at"] = None
            it.pop("parked", None)
            it["readiness"] = "needs-rationale"
            it["updated_at"] = now
            it["product_nack"] = {
                "by": _clip(str(by or "human"), 128), "at": now,
                "comment": _clip(reason, 4000),
            }
            _append_history(
                it, "gate_nack",
                by=_by("human", str(by or ""), str(session_id or "")),
                at=now, text=_clip(reason, 24000),
            )
            _save_unlocked(data)
            _log("GATE-NACK", f"{it.get('ref', '?')} — {_clip(reason, 240)}",
                 queue=it.get("project", ""))
            return it
    return None


def direct_human_terminal() -> bool:
    return sys.stdin.isatty() and not any(os.environ.get(key) for key in (
        "WT_ROLE", "WT_WORKER_ID", "WT_WORKER", "CODEX_THREAD_ID", "CODEX_CI",
        "CLAUDE_CODE_SESSION_ID", "CLAUDECODE",
    ))


def private_completion_question(ref: str, question: str) -> bool:
    ref = _re.escape(ref)
    return bool(_re.fullmatch(
            rf"(?:\[Q\d+:[a-z0-9-]+\] )?(?:Will you authorize|Authorize) private "
            rf"(?:closure|completion) of {ref}(?: for the cancelled visit| without sending a reply)?\?",
            question))


def private_wait_ready(item: dict, link: dict) -> bool:
    """Only a parked, local owner question. Linked builds depend on a prior answer."""
    wait = current_wait(item) or {}
    question = str(item.get("block_question") or "").strip().partition("\n")[0]
    if not private_completion_question(item["ref"], question):
        return False
    if (item.get("answer_dispatch") or {}).get("state") in ("pending", "dispatching"):
        return False
    return bool(item.get("status") == PARKED_STATUS and item.get("parked")
                and item.get("block_kind") == "input" and item.get("block_question")
                and wait.get("on") == "owner" and wait.get("revision")
                and not item.get("pending_answer") and "original" not in link
                and not supervision_owns(item) and not group_role(item)
                and not _plan_active_unlocked(item) and not item.get("pipeline_foreign"))


def authorize_private(ref: str, snapshot: dict, reason: str, *, link: Optional[dict] = None,
                      answer_wait: bool = False) -> None:
    """Record a local decision. Optionally answer that exact wait in the same write."""
    from . import eve_delivery
    if not direct_human_terminal():
        raise ValueError("Requires a direct human terminal outside an agent session.")
    with _FileLock(_lock_path()) as lock:
        if lock._fh is None:
            raise ValueError("Private review requires the store lock.")
        data = _load_ticket_unlocked(ref, strict=True)
        item = next((i for i in data["items"] if i.get("ref") == ref), None)
        policy = _db_path().with_suffix(".eve-delivery.json")
        if (not item or item.get("status") == "closed" or not reason.strip()
                or item.get("history") != snapshot.get("history")
                or eve_delivery.internal_scope(item) != eve_delivery.internal_scope(snapshot)
                or eve_delivery.internal_review(policy, item) != (link or {})):
            raise ValueError("Ticket changed or ineligible. Review it again.")
        now = _now_iso()
        if answer_wait:
            from . import answer_dispatch
            if (not private_wait_ready(item, link or {})
                    or any(item.get(k) != snapshot.get(k) for k in
                           ("needs_input", "wait", "blocked_at", "block_question", "parked"))):
                raise ValueError("Owner wait changed or ineligible. Review it again.")
            # Later answers invalidate private approval. Record the human's
            # explicit decision first, without routing the private evidence.
            text = ("Private review approved for this ticket only. Verify the current "
                    "close basis before closing. No changes or outreach authorized. "
                    "A comment, answer, block, edit or reopen invalidates this approval.")
            item.update(needs_input=False, answered_at=now)
            _append_history(item, "answer", by=_by("human"), at=now, text=text)
        _append_history(item, "authorize_private", by=_by("human"), at=now,
                        text=reason.strip(), scope=eve_delivery.internal_scope(item), link=link or {})
        if answer_wait:
            if eve_delivery.close_basis(_db_path(), item) != "internal-private":
                raise ValueError("Private evidence changed. Review it again.")
            _write_pending_answer_unlocked(item, text, now, by_kind="human")
            answer_dispatch.record(item, text, "", "human", {})
        item["updated_at"] = now
        _save_unlocked(data)


def comment(ident: Any, text: str, by: str = "human", session_id: str = "",
            fyi: bool = False) -> Optional[Dict[str, Any]]:
    """Append a plain ticket activity comment without changing ticket state.

    ``fyi`` marks it as needing nothing from the holder (see ``fyi.py``)."""
    return comment_many(ident, [text], by=by, session_id=session_id, fyi=fyi)


def comment_many(ident: Any, texts: List[str], by: str = "human",
                 session_id: str = "", fyi: bool = False) -> Optional[Dict[str, Any]]:
    """Append separate activity comments in one local store transaction."""
    if not texts:
        return None
    backend = _github_backend_for_project(_project_from_ident(ident))
    if backend is not None:
        for text in texts:
            item = backend.comment(ident, text, by=by, session_id=session_id,
                                   **({"fyi": True} if fyi else {}))
            if not item:
                return None
            _log(
                "COMMENT",
                f"{item.get('ref', ident)} — {_clip(text, 240)}",
                queue=item.get("project", ""),
            )
        return item
    actor_kind = by if by in ("worker", "human", "system") else "human"
    with _FileLock(_lock_path()):
        data = _load_ticket_unlocked(ident)
        for it in data["items"]:
            if _matches(it, ident):
                now = _now_iso()
                it["updated_at"] = now
                for text in texts:
                    _append_history(
                        it,
                        "comment",
                        by=_by(actor_kind, str(session_id or "")),
                        at=now,
                        text=_clip(text, 24000),
                        fyi=fyi or None,
                    )
                _save_unlocked(data)
                _log_many([
                    ("COMMENT", f"{it.get('ref', '?')} — {_clip(text, 240)}", it.get("project", ""))
                    for text in texts
                ])
                return it
    return None


def _is_blocked(it: Dict[str, Any]) -> bool:
    return bool(it.get("needs_input")
                or (it.get("status") == PARKED_STATUS
                    and (it.get("pending_answer") or {}).get("state") == "routing"))


def list_blocked(
    project: Optional[str] = None,
    items: Optional[List[Dict[str, Any]]] = None,
    *,
    strict: bool = False,
    include_closed: bool = False,
    snapshot_only: bool = False,
) -> List[Dict[str, Any]]:
    """Tickets parked for a human (``needs_input`` truthy), optionally scoped to
    one queue. The CLI's ``wt blocked`` and CCC both read this.

    Routed through ``list_items`` (not a direct ``_load_unlocked`` scan) so a
    github-backed queue is covered too. This used to read the file store
    only, which silently returned nothing for every github-backed queue --
    every worker holding a blocked ticket there read as fully productive to
    the reconciler's staffing math (see ``list_active_claims``), so a queue
    stuck entirely behind blocked tickets never got replacement workers."""
    from . import config
    src = (list_items(project=project, blocked_only=True, **({"raise_on_error": True} if strict else {}),
                      **({"snapshot_only": True} if snapshot_only else {}))
           if items is None else items)
    return [it for it in src
            if not config.ticket_is_archived(it)
            and (include_closed or it.get("status") != "closed"
                 or _assessment_escalation(it, it.get("block_origin")))
            and _is_blocked(it)]


def list_active_claims(
    project: Optional[str] = None,
    items: Optional[List[Dict[str, Any]]] = None,
) -> List[Dict[str, Any]]:
    """In-progress tickets a worker is actively holding -- ``in_progress`` but
    NOT parked on ``needs_input`` (a blocked ticket stays ``in_progress``, so
    it's excluded here; use ``list_blocked`` for those). Same scope as
    ``list_blocked`` (see its docstring for why this goes through
    ``list_items`` instead of the file store directly). Lets the reconciler
    tell "worker has nothing else to do" apart from "worker blocked one
    ticket but is actively working another"."""
    src = list_items(status="in_progress", project=project) if items is None else items
    return [
        it for it in src
        if it.get("status") == "in_progress" and not it.get("needs_input")
    ]


def worker_active_claims(
    session_id: str, project: Optional[str] = None
) -> List[Dict[str, Any]]:
    """The active (non-blocked) ``in_progress`` tickets ``session_id`` holds.

    A worker between tickets must have this empty -- that is the
    one-ticket-at-a-time invariant ``claim_next`` enforces. Blocked tickets
    are excluded (see ``list_active_claims``): parking a ticket on a human
    decision is a legitimate way to move on to the next one.
    """
    sid = str(session_id or "")
    if not sid:
        return []
    return [
        it for it in list_active_claims(project)
        if str(it.get("claimed_by") or "") == sid
    ]


def _reverify_held_claims(claims: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Re-read each allegedly-held ticket and keep only those still held.

    ``claim_next``'s one-ticket-at-a-time guard builds its ``held`` list from
    a list snapshot, which on a GitHub-backed queue can lag the worker's own
    close by up to minutes (persisted list cache re-seeded from the poller's
    stale in-process copy; OPS-854). A direct per-ticket ``get`` is a strict
    read (a single ``gh issue view``), so it always reflects the close the
    worker just made. A ticket whose fresh read fails (GitHub hiccup) is kept
    as held: refusing one claim is recoverable, double-staffing is not. For
    the file backend ``get`` reads the same store the snapshot came from, so
    this is a cheap no-op confirmation there.
    """
    verified: List[Dict[str, Any]] = []
    for it in claims:
        ref = it.get("ref")
        try:
            current = get(ref) if ref else None
        except Exception:
            current = None
        if current is None:
            verified.append(it)  # unreadable: trust the snapshot
            continue
        if current.get("status") == "in_progress" and not current.get("needs_input"):
            verified.append(current)
    return verified


def next_item(
    session_id: str,
    close_ident: Any = None,
    lane: Optional[str] = None,
    project: Optional[str] = None,
    session_uuid: str = "",
) -> Dict[str, Any]:
    """Self-feeding loop step: optionally close the finished item, then claim
    the next open one *for the same queue*. Returns
    ``{"closed": <item|None>, "next": <item|None>}``.
    """
    closed = None
    if close_ident is not None:
        closed = close(close_ident, session_id)
    if project is None and closed:
        project = closed.get("project")
    nxt = claim_next(session_id, lane=lane, project=project, session_uuid=session_uuid)
    return {"closed": closed, "next": nxt}


def last_progress_iso(project: Optional[str] = None) -> Optional[str]:
    """Most recent ``closed_at`` across items (optionally scoped to a queue).

    This is the ground-truth "did a worker make progress" signal that drives
    the stuck-queue health check — no dependency on any external liveness."""
    backend = _github_backend_for_project(project)
    if backend is not None:
        return backend.last_progress_iso()
    proj = _norm_project(project) if project else None
    latest: Optional[str] = None
    for it in list_items(project=project):
        if proj and it.get("project") != proj:
            continue
        ca = it.get("closed_at")
        if ca and (latest is None or ca > latest):
            latest = ca
    return latest
