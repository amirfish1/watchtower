#!/usr/bin/env python3
# Copyright (c) 2026 Amir Fish. All rights reserved.
# SPDX-License-Identifier: LicenseRef-WatchTower-Software-License

"""Cross-agent messaging: agents registry, delivery adapters, durable outbox, ask.

This module gives WatchTower its conversational primitives (see
``docs/messaging-design.md``):

  * ``send(target, text)``: push a message to a worker, a registered agent, or
    a raw claude session. Delivery falls through an ordered adapter chain:

      1. ``fifo``: the target is a live WT worker with a stream-json FIFO
         stdin; reuse ``workers.write_to_worker_fifo``. Cheapest path.
      2. ``tty`` (claude targets only, WT-55): the target session's TUI is
         LIVE in a terminal — a running ``claude --resume <sid>`` process on
         a real tty — so type the message into that tty via AppleScript
         (``watchtower.tty``, iTerm2/Terminal.app). Must sit BEFORE resume:
         a parallel headless resume against a live TUI would fork the
         conversation, and the resume busy-check would otherwise park these
         messages in the outbox (a live TUI keeps its transcript mtime hot).
      3. ``resume``: headless ``claude -p --resume <sid>`` with a fresh FIFO
         stdin, output logged to ``~/.watchtower/logs/msg-<sid8>-<ts>.log``.
         Guarded by a busy check: if the target session's transcript under
         ``~/.claude/projects/*/<sid>.jsonl`` was modified within the last
         ``$WATCHTOWER_BUSY_WINDOW_S`` seconds (default 120), the session is
         actively mid-turn, so we do NOT fork a parallel resume; the message
         is held in the outbox and delivered once the transcript goes quiet.
      4. Codex broker/private split (codex targets only): if a delegate is
         configured or auto-detected, WT treats CCC as the local managed Codex
         broker and delegates first. Only standalone WT starts its own private
         ``codex app-server`` JSON-RPC subprocess (see ``watchtower.codex_rpc``).
         This avoids two independent app-server owners resuming the same
         thread. The target's ``session_id`` is used as the codex thread id 1:1
         (see WT-54).
      5. ``delegate`` (optional, last): POST to a delegate HTTP endpoint
         (CCC's ``/api/inject-input``) for transports WT cannot do natively.
         ``$WATCHTOWER_DELEGATE_URL`` overrides; ``off`` disables even when
         ``~/.claude/command-center/port.txt`` exists. No delegate configured
         is a fully working standalone setup.

  * Outbox (``$WATCHTOWER_OUTBOX_FILE``, default ``~/.watchtower/outbox.json``):
    durable at-least-once store for messages that could not be delivered. The
    daemon drains it each tick with exponential backoff (30s base, 10 min
    cap); after 20 attempts or optional TTL expiry a message goes ``dead`` and
    is logged (DEADMSG).

  * ``ask(target, text)``: synchronous question. Correlation is byte-offset
    tailing: snapshot the log size before delivery, then read only the new
    bytes, accumulating assistant text until a ``{"type": "result"}`` event or
    a terminal ``stop_reason`` arrives.

  * Agents registry (``$WATCHTOWER_AGENTS_FILE``, default
    ``~/.watchtower/agents.json``): friendly names for session UUIDs, schema
    ``{name: {session_id, engine, cwd, registered_at, last_seen}}``.

  * Discovery: reachability and listing are two different questions. ANY
    session transcript on disk is reachable by UUID (the resume adapter can
    wake a dormant session), but ``list_agents`` shows the useful working
    set: the registry plus auto-discovered recent sessions, transcripts whose
    mtime falls within the last ``$WATCHTOWER_AGENTS_WINDOW_DAYS`` days
    (default 3). The window scan is stat-only (no transcript contents are
    read) and runs ONLY from ``list_agents(include_recent=True)`` and from
    UUID-prefix resolution, never from the daemon tick or delivery paths
    (``deliver`` / ``drain_outbox``), so thousands of older transcripts cost
    nothing.

All state-file paths are resolved at call time (never import-time constants)
so tests can override them via the environment. Writes are atomic
(tmp + ``os.replace``) and outbox/registry mutations are serialised with the
same ``fcntl`` file lock the queue store uses. Stdlib only.
"""

from __future__ import annotations

import glob as _glob
import json
import os
import re
import shlex
import signal
import ssl
import subprocess
import time
import urllib.request
import uuid as _uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote, urlparse

from . import sender_envelope as envelope
from . import queue as queue_mod
from . import resume_verify
from . import tty as tty_mod
from . import workers

# Retry policy for the durable outbox.
BACKOFF_BASE_S = 30
BACKOFF_CAP_S = 600
MAX_ATTEMPTS = 20
# How far out to schedule a message deferred by the resume busy check: the
# target is mid-turn now, so retry once it has had a chance to go idle.
BUSY_HOLD_S = 60

# A stream-json record with one of these stop reasons ends the turn.
_TERMINAL_STOP_REASONS = ("end_turn", "stop_sequence", "max_tokens")

_UUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
    r"[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)
# The shape workers.spawn_workers mints: "<queue>-<8 hex>" (e.g. ccc-40546374).
# Agent names must not collide with it, or resolve_target order gets ambiguous.
_WORKER_ID_SHAPE = re.compile(r"^[a-z0-9][a-z0-9_-]*-[0-9a-f]{8}$")
# A candidate session-id prefix: hex plus dashes, at least 8 chars.
_HEX_PREFIX_RE = re.compile(r"^[0-9a-fA-F][0-9a-fA-F-]{7,}$")
# CCC's id for a devin-cli session: the "devincli-" prefix plus devin's own
# word slug ("glorious-sturgeon"). Never hex, so it matches no branch above.
_DEVIN_CLI_SESSION_RE = re.compile(r"^devincli-[A-Za-z0-9][A-Za-z0-9._-]*$")
_AGENT_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")


def split_node_ref(target: Any) -> Tuple[str, str]:
    """Split CCC's federated session reference ``<node-uuid>:<session>``.

    Returns ``(node_id, native_id)``; ``node_id`` is "" for anything that is
    not node-qualified (a bare id, a worker id, an ``@agent`` name). The node
    half must be a full UUID -- the same rule as CCC's
    ``federation.parse_session_ref`` -- so no other target shape changes
    meaning."""
    t = str(target or "").strip()
    head, sep, tail = t.partition(":")
    if sep and tail and _UUID_RE.match(head):
        return head.lower(), tail
    return "", t


def local_node_ids() -> Tuple[str, ...]:
    """This host's CCC node id plus WT's older local alias, if any."""
    try:
        primary, aliases = envelope.node_identity()
    except Exception:  # noqa: BLE001 - unknown identity means "no local ids"
        return ()
    return tuple(str(n).lower() for n in (primary, *aliases) if n)


def node_qualified(node: Any, session_id: Any) -> str:
    """Address ``session_id`` on ``node``: ``<node>:<sid>`` when the session
    lives on another CCC node, the bare id when it is local, unknown, or the
    id is already node-qualified. A ticket on a backend shared by several
    hosts (GitHub) records only the bare session id of whoever filed it; a
    different host that transitions the ticket must say which node owns that
    session, or every local transport misses it and the notice dead-letters
    (WATCHTOWER-42)."""
    sid = str(session_id or "").strip()
    node = str(node or "").strip().lower()
    # Only a session UUID is federation-addressable. A worker id or @agent
    # name means nothing to another node's CCC; qualifying it would turn
    # today's "unresolvable, dropped" into a parked notice that dead-letters.
    if not _UUID_RE.match(sid) or not _UUID_RE.match(node):
        return sid
    if node in local_node_ids():
        return sid
    return f"{node}:{sid}"


# ------------------------------------------------------------------ path helpers
def _agents_file() -> Path:
    return Path(
        os.environ.get("WATCHTOWER_AGENTS_FILE")
        or (Path.home() / ".watchtower" / "agents.json")
    ).expanduser()


def _outbox_file() -> Path:
    return Path(
        os.environ.get("WATCHTOWER_OUTBOX_FILE")
        or (Path.home() / ".watchtower" / "outbox.json")
    ).expanduser()


def _ledger_file() -> Path:
    return Path(
        os.environ.get("WATCHTOWER_DELIVERY_LEDGER_FILE")
        or (_outbox_file().parent / "delivery-ledger.json")
    ).expanduser()


def _agents_lock() -> Path:
    return _agents_file().with_suffix(".lock")


def _outbox_lock() -> Path:
    return _outbox_file().with_suffix(".lock")


def _logs_dir() -> Path:
    """Resume-adapter logs live next to the outbox (~/.watchtower/logs by
    default), which keeps tests fully sandboxed via $WATCHTOWER_OUTBOX_FILE."""
    return _outbox_file().parent / "logs"


def _resume_ledger_file() -> Path:
    """Ledger of resume children wt itself spawned (WT-82). Lives next to the
    outbox so tests sandbox it via $WATCHTOWER_OUTBOX_FILE."""
    return _outbox_file().parent / "resume-children.json"


def _resume_ledger_lock() -> Path:
    return _resume_ledger_file().with_suffix(".lock")


def _claude_projects_root() -> Path:
    """Where claude session transcripts live; env-overridable for tests."""
    return Path(
        os.environ.get("WATCHTOWER_CLAUDE_PROJECTS_DIR")
        or (Path.home() / ".claude" / "projects")
    ).expanduser()


def _busy_window_s() -> float:
    raw = os.environ.get("WATCHTOWER_BUSY_WINDOW_S", "")
    try:
        return float(raw) if raw else 120.0
    except ValueError:
        return 120.0


def _delegate_base() -> str:
    """Resolve the delegate base URL, or '' when no delegate is configured.

    $WATCHTOWER_DELEGATE_URL wins; the literal value 'off' disables the
    delegate even if a CCC port file exists. With no env var, a readable
    ``~/.claude/command-center/port.txt`` containing either a port number or
    a loopback base URL auto-detects a local CCC. No delegate at all is a
    fully supported configuration."""
    env = (os.environ.get("WATCHTOWER_DELEGATE_URL") or "").strip()
    if env:
        return "" if env.lower() == "off" else env.rstrip("/")
    port_file = Path.home() / ".claude" / "command-center" / "port.txt"
    try:
        value = port_file.read_text().strip()
    except OSError:
        return ""
    try:
        return f"http://127.0.0.1:{int(value)}"
    except ValueError:
        parsed = urlparse(value)
        try:
            is_loopback_url = (
                parsed.scheme in ("http", "https")
                and parsed.hostname in ("127.0.0.1", "localhost", "::1")
                and parsed.port is not None
                and not parsed.path.rstrip("/")
                and not parsed.params
                and not parsed.query
                and not parsed.fragment
            )
        except ValueError:
            is_loopback_url = False
        return value.rstrip("/") if is_loopback_url else ""


def _codex_delegate_first_enabled() -> bool:
    raw = os.environ.get("WATCHTOWER_CODEX_DELEGATE_FIRST", "1").strip().lower()
    return raw not in ("0", "false", "no", "off")


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_iso(s: Any) -> float:
    try:
        return (
            datetime.strptime(str(s), "%Y-%m-%dT%H:%M:%SZ")
            .replace(tzinfo=timezone.utc)
            .timestamp()
        )
    except (ValueError, TypeError):
        return 0.0  # malformed timestamps become immediately due


# --------------------------------------------------------------- agents registry
def _load_agents() -> Dict[str, Dict[str, Any]]:
    try:
        with open(_agents_file(), "r") as f:
            data = json.load(f)
    except (OSError, json.JSONDecodeError):
        return {}
    return data if isinstance(data, dict) else {}


def _save_agents(data: Dict[str, Dict[str, Any]]) -> None:
    path = _agents_file()
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = str(path) + ".tmp"
    with open(tmp, "w") as f:
        json.dump(data, f, indent=2)
    os.replace(tmp, path)


def register_agent(
    name: str, session_id: str, engine: str = "claude", cwd: str = ""
) -> Dict[str, Any]:
    """Register (or re-register) a friendly name for a session UUID.

    Names must not look like a WT worker id (``<queue>-<8hex>``) or a UUID,
    since those shapes are claimed by earlier resolve_target steps. Names are
    restricted to a shell-safe charset: registered names end up interpolated
    into shell commands (e.g. the adhoc report footer's `wt send @name`), so
    a name with spaces or shell metacharacters is an injection foothold."""
    name = str(name or "").lstrip("@").strip()
    if not name:
        raise ValueError("agent name is required")
    if not _AGENT_NAME_RE.match(name):
        raise ValueError(
            f"agent name {name!r} has characters outside [A-Za-z0-9._-]; "
            "pick a shell-safe name"
        )
    if _WORKER_ID_SHAPE.match(name):
        raise ValueError(
            f"agent name {name!r} collides with the worker-id shape "
            "(<queue>-<8 hex chars>); pick a different name"
        )
    if _UUID_RE.match(name):
        raise ValueError(f"agent name {name!r} looks like a session UUID; pick a name")
    sid = str(session_id or "").strip()
    if str(engine or 'claude').lower() in ('claude', 'codex') and not _UUID_RE.match(sid):
        raise ValueError(f"session_id must be a full UUID, got {sid!r}")
    if not sid or any(ord(c) < 32 for c in sid):
        raise ValueError('session_id must be nonempty without control characters')
    rec = {
        "session_id": sid,
        "engine": str(engine or "claude"),
        "cwd": str(cwd or ""),
        "registered_at": _now_iso(),
        "last_seen": _now_iso(),
    }
    with queue_mod._FileLock(_agents_lock()):
        agents = _load_agents()
        prior = agents.get(name)
        if isinstance(prior, dict) and prior.get("registered_at"):
            rec["registered_at"] = prior["registered_at"]
        agents[name] = rec
        _save_agents(agents)
    if str(rec["engine"]).lower() == "codex":
        try:
            from . import codex_registry
            codex_registry.upsert(
                sid,
                source="wt-agents",
                visibility="registered-agent",
                cwd=rec.get("cwd") or "",
                name=name,
                title=name,
                wt={"agent_name": name, "registered_at": rec["registered_at"]},
            )
        except Exception:
            pass
    return {"name": name, **rec}


def remove_agent(name: str) -> bool:
    """Drop a name from the registry. Returns True if it existed."""
    name = str(name or "").lstrip("@").strip()
    with queue_mod._FileLock(_agents_lock()):
        agents = _load_agents()
        if name not in agents:
            return False
        del agents[name]
        _save_agents(agents)
    return True


def _recent_window_days() -> float:
    raw = os.environ.get("WATCHTOWER_AGENTS_WINDOW_DAYS", "")
    try:
        return float(raw) if raw else 3.0
    except ValueError:
        return 3.0


def recent_sessions(window_days: Optional[float] = None) -> List[Dict[str, Any]]:
    """Auto-discover recently active sessions: a stat-only pass over the
    transcript archive (``<projects dir>/*/<uuid>.jsonl``).

    Returns ``[{"session_id", "cwd_slug", "last_active_epoch"}]`` for every
    transcript whose mtime is within the last ``window_days`` days (default
    3, ``$WATCHTOWER_AGENTS_WINDOW_DAYS``), newest first. No file contents
    are ever read; this is directory listing + stat only. Callers on hot or
    daemon paths must NOT use this (see the module docstring boundary)."""
    if window_days is None:
        window_days = _recent_window_days()
    cutoff = time.time() - float(window_days) * 86400.0
    root = _claude_projects_root()
    out: List[Dict[str, Any]] = []
    try:
        project_dirs = [d for d in root.iterdir() if d.is_dir()]
    except OSError:
        return []
    for d in project_dirs:
        try:
            entries = list(d.iterdir())
        except OSError:
            continue
        for p in entries:
            if p.suffix != ".jsonl" or not _UUID_RE.match(p.stem):
                continue
            try:
                mtime = p.stat().st_mtime
            except OSError:
                continue
            if mtime >= cutoff:
                out.append({
                    "session_id": p.stem,
                    "cwd_slug": d.name,
                    "last_active_epoch": mtime,
                })
    out.sort(key=lambda r: -float(r["last_active_epoch"]))
    return out


def list_agents(include_recent: bool = True) -> List[Dict[str, Any]]:
    """The addressable working set: registry entries (kind ``agent``), plus,
    when ``include_recent`` is set, auto-discovered recent sessions (kind
    ``recent``) deduped against registry session_ids and live workers'
    session_ids. Callers merge live workers themselves (``wt agents``)."""
    agents = _load_agents()
    out: List[Dict[str, Any]] = []
    for name in sorted(agents):
        rec = agents[name]
        if isinstance(rec, dict):
            out.append({"name": name, "kind": "agent", **rec})
    if not include_recent:
        return out
    known = {str(r.get("session_id") or "") for r in out}
    for w in workers.list_workers(prune=False):
        if w.get("alive") and w.get("session_id"):
            known.add(str(w["session_id"]))
    for r in recent_sessions():
        if r["session_id"] in known:
            continue
        known.add(r["session_id"])
        out.append({"kind": "recent", **r})
    return out


# ------------------------------------------------------------- target resolution
def _worker_for_session(
    live: List[Dict[str, Any]], sid: Optional[str]
) -> Optional[Dict[str, Any]]:
    if not sid:
        return None
    for w in live:
        if str(w.get("session_id") or "") == sid:
            return w
    return None


def _known_sessions(
    live: List[Dict[str, Any]], agents: Dict[str, Dict[str, Any]]
) -> Dict[str, str]:
    """All session UUIDs we know about, mapped to their engine."""
    known: Dict[str, str] = {}
    for name, rec in agents.items():
        if isinstance(rec, dict) and rec.get("session_id"):
            known[str(rec["session_id"])] = str(rec.get("engine") or "claude")
    for w in live:  # workers win on engine when both know the sid
        if w.get("session_id"):
            known[str(w["session_id"])] = str(w.get("engine") or "claude")
    return known


def resolve_target(target: str, include_recent: bool = True) -> Dict[str, Any]:
    """Resolve a target string to a delivery descriptor.

    Returns ``{"kind": "worker"|"agent"|"session", "session_id": str|None,
    "worker": dict|None, "engine": str}``. Resolution order:

      1. exact live worker_id match,
      2. a devin-cli session id (``devincli-<slug>``): the prefix names the
         engine, so it is addressable without a lookup (delivery goes out
         through the delegate),
      3. agents registry name (a leading ``@`` is allowed),
      4. raw session UUID, or a unique hex prefix (>= 8 chars) of a known
         session; an unknown value is accepted only as a full 36-char UUID.

    Known sessions for prefix matching are live workers + the registry, plus
    (when ``include_recent``, the default) the recent-transcript window from
    ``recent_sessions``. Daemon paths pass ``include_recent=False`` so the
    tick never enumerates the transcript archive.

    Raises ``ValueError`` for empty, ambiguous, or unresolvable targets."""
    t = str(target or "").strip()
    if not t:
        raise ValueError("target is required")
    # A CCC federated reference ("<node-uuid>:<sid>", WATCHTOWER-42). Our own
    # node resolves as the bare id; another node's session is addressable
    # only through the delegate, whose federation layer proxies it to the
    # owning CCC. The engine is left to that owner to determine.
    node, native = split_node_ref(t)
    if node:
        if node not in local_node_ids():
            return {"kind": "session", "session_id": t, "worker": None,
                    "engine": "", "remote_node": node, "known": False}
        t = native
    live = [w for w in workers.list_workers(prune=False) if w.get("alive")]
    for w in live:
        if str(w.get("worker_id") or "") == t:
            return {
                "kind": "worker",
                "session_id": str(w.get("session_id") or "") or None,
                "worker": w,
                "engine": str(w.get("engine") or "claude"),
                "cwd": str(w.get("cwd") or ""),
            }
    # A live worker's own session id, whatever its shape. Devin ids are word
    # slugs ("patch-macadamia"), not UUIDs, so the hex-prefix branch below
    # can never match the claimed_session_id a devin ticket carries; a BARE
    # slug is only addressable here, while its devincli- prefixed form (what
    # CCC records for an embedded devin session) has its own branch below.
    for w in live:
        if str(w.get("session_id") or "") == t:
            return {
                "kind": "worker",
                "session_id": t,
                "worker": w,
                "engine": str(w.get("engine") or "claude"),
                "cwd": str(w.get("cwd") or ""),
            }
    # A devin-cli session id (CCC's "devincli-<word-slug>"). It is neither hex
    # nor a UUID, so every branch below rejects it and devin sessions were
    # unaddressable -- unsubscribable as a ticket's submitter, unreachable by
    # `wt send` (WATCHTOWER-33). The prefix names the engine outright, so no
    # lookup is needed to know the transport: no FIFO and no claude resume, so
    # the chain falls through to the delegate, and CCC's /api/inject-input
    # speaks devincli- ids natively (it strips the prefix and steers over ACP).
    # Placed after the two live-worker branches on purpose: a devin session
    # that IS a live WT worker has a record saying so, and that record (with
    # its fifo and cwd) beats anything this shape can tell us.
    if _DEVIN_CLI_SESSION_RE.match(t):
        return {
            "kind": "session",
            "session_id": t,
            "worker": None,
            "engine": "devin",
            "known": True,
        }
    agents = _load_agents()
    name = t.lstrip("@")
    rec = agents.get(name)
    if isinstance(rec, dict):
        sid = str(rec.get("session_id") or "") or None
        return {
            "kind": "agent",
            "session_id": sid,
            "worker": _worker_for_session(live, sid),
            "engine": str(rec.get("engine") or "claude"),
            "cwd": str(rec.get("cwd") or ""),
        }
    if (
        t.startswith("session_")
        and workers._is_worker_session_id(t)
        and t in workers._load_worker_session_ledger()
    ):
        return {
            "kind": "session",
            "session_id": t,
            "worker": None,
            "engine": "kimi",
            "known": True,
        }
    if _HEX_PREFIX_RE.match(t):
        known = _known_sessions(live, agents)
        if include_recent:
            for r in recent_sessions():
                known.setdefault(str(r["session_id"]), "claude")
        matches = sorted(
            {sid for sid in known if sid.lower().startswith(t.lower())}
        )
        if len(matches) > 1:
            short = ", ".join(m[:13] for m in matches)
            raise ValueError(f"ambiguous session prefix {t!r} (matches: {short})")
        if len(matches) == 1:
            sid = matches[0]
            return {
                "kind": "session",
                "session_id": sid,
                "worker": _worker_for_session(live, sid),
                "engine": known.get(sid, "claude"),
            }
        if _UUID_RE.match(t):
            try:
                from . import codex_registry
                codex = codex_registry.entry(t) or {}
            except Exception:
                codex = {}
            if codex.get("engine") == "codex":
                return {
                    "kind": "session",
                    "session_id": t,
                    "worker": None,
                    "engine": "codex",
                    "cwd": str(
                        codex.get("cwd") or codex.get("repo_path") or ""
                    ),
                    "known": True,
                }
            # Nothing known matches, but a full UUID is a valid address as-is.
            # "known": False marks that the engine is an assumption (claude),
            # not a fact -- callers holding a non-claude UUID should register
            # it with its real engine instead of trusting this default.
            return {"kind": "session", "session_id": t, "worker": None,
                    "engine": "claude", "known": False}
    raise ValueError(
        f"unknown target {t!r}: not a live worker id, registered agent name, "
        "or known/full session UUID"
    )


# ------------------------------------------------------------- delivery adapters
def _deliver_fifo(resolved: Dict[str, Any], text: str) -> Dict[str, Any]:
    """Adapter 1: push a stream-json user line to a live worker's FIFO."""
    w = resolved.get("worker") or {}
    fifo = str(w.get("fifo") or "")
    if not fifo:
        return {"ok": False, "error": "no live worker fifo for target"}
    if workers.write_to_worker_fifo(fifo, text):
        return {"ok": True, "transport": "fifo"}
    return {"ok": False, "error": "fifo write failed (worker not listening)"}


# root -> (root mtime_ns, project dirs, {sid: transcript found under them})
_PROJECT_DIRS_MEMO: Dict[str, tuple] = {}
_PROJECT_DIRS_SETTLE_S = 2.0


def _claude_project_dirs(root: Path) -> tuple:
    """``(project dirs, positive-hit cache)`` for ``root``; raises OSError.

    The daemon looked up transcripts ~100 times per tick, and each lookup
    listed and stat-ed all ~800 project dirs (~240k stats per tick, WT-113).
    The listing only changes when a dir is added or removed, which moves the
    root's mtime. A listing taken within the settle window of that mtime is
    not memoized, because a dir created in the same timestamp tick would not
    move it again.
    """
    st = root.stat()
    key = str(root)
    hit = _PROJECT_DIRS_MEMO.get(key)
    if hit is not None and hit[0] == st.st_mtime_ns:
        return hit[1], hit[2]
    dirs = [d for d in root.iterdir() if d.is_dir()]
    found: Dict[str, Path] = {}
    if time.time() - st.st_mtime_ns / 1e9 >= _PROJECT_DIRS_SETTLE_S:
        if len(_PROJECT_DIRS_MEMO) >= 16:
            _PROJECT_DIRS_MEMO.clear()
        _PROJECT_DIRS_MEMO[key] = (st.st_mtime_ns, dirs, found)
    return dirs, found


# sid -> monotonic time of a full scan that found no transcript. Only callers
# passing ``miss_ttl_s`` consult it (WT-122: the title backfill re-scanned all
# ~850 project dirs every tick for each Codex session id).
_TRANSCRIPT_MISSES: Dict[str, float] = {}


def _find_transcript(sid: str, miss_ttl_s: float = 0.0) -> Optional[Path]:
    """Locate a session's transcript under the claude projects dir, if any.

    ``miss_ttl_s`` > 0 lets a caller that tolerates a late answer skip the
    full scan for a sid that was not found within that many seconds."""
    root = _claude_projects_root()
    try:
        project_dirs, found = _claude_project_dirs(root)
    except OSError:
        return None
    cached = found.get(sid)
    if cached is not None:
        if cached.exists():
            return cached
        found.pop(sid, None)
    if miss_ttl_s > 0:
        missed = _TRANSCRIPT_MISSES.get(sid)
        if missed is not None and time.monotonic() - missed < miss_ttl_s:
            return None
    for d in project_dirs:
        p = d / f"{sid}.jsonl"
        if p.exists():
            if len(found) >= 8192:
                found.clear()
            found[sid] = p
            _TRANSCRIPT_MISSES.pop(sid, None)
            return p
    if len(_TRANSCRIPT_MISSES) >= 8192:
        _TRANSCRIPT_MISSES.clear()
    _TRANSCRIPT_MISSES[sid] = time.monotonic()
    return None


def _find_codex_rollout(sid: str) -> Optional[Path]:
    """Locate the newest durable Codex rollout for a thread, if any."""
    from . import config
    newest: Optional[Path] = None
    newest_mtime = -1.0
    for sessions in config.codex_session_roots():
        try:
            # glob.glob, not Path.glob: ~3x cheaper over the dated tree (WT-122).
            paths = [Path(p) for p in sorted(_glob.glob(os.path.join(
                _glob.escape(str(sessions)), "*", "*", "*", f"*{_glob.escape(sid)}.jsonl"),
                include_hidden=True))]
            for path in paths:
                try:
                    mtime = path.stat().st_mtime
                except OSError:
                    continue
                if mtime > newest_mtime:
                    newest = path
                    newest_mtime = mtime
        except OSError:
            continue
    return newest


_SESSION_UUID_RE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


def transcript_index() -> Dict[str, Dict[str, Path]]:
    """One listing of every transcript root: ``{"claude": {sid: path},
    "codex": {sid: newest rollout}}``.

    ``locate_transcript`` probes each of the ~800 project dirs per call;
    a usage pass resolving ~2k sessions did ~2M stats. A pass builds this
    once and answers lookups from it (``locate_indexed``)."""
    from . import config
    claude: Dict[str, Path] = {}
    root = _claude_projects_root()
    try:
        project_dirs, _found = _claude_project_dirs(root)
    except OSError:
        project_dirs = []
    for d in project_dirs:  # same order as _find_transcript: first dir wins
        try:
            with os.scandir(d) as entries:
                for e in entries:
                    if e.name.endswith(".jsonl"):
                        claude.setdefault(e.name[:-len(".jsonl")], d / e.name)
        except OSError:
            continue
    codex: Dict[str, Path] = {}
    mtimes: Dict[str, float] = {}
    for sessions in config.codex_session_roots():
        # glob.glob, not Path.glob: ~3x cheaper over the dated tree (WT-122).
        paths = [Path(p) for p in sorted(_glob.glob(os.path.join(
            _glob.escape(str(sessions)), "*", "*", "*", "*.jsonl"), include_hidden=True))]
        for path in paths:
            sid = path.name[:-len(".jsonl")][-36:]
            try:
                mtime = path.stat().st_mtime
            except OSError:
                continue
            if mtime > mtimes.get(sid, -1.0):
                codex[sid], mtimes[sid] = path, mtime
    return {"claude": claude, "codex": codex}


def locate_indexed(index: Dict[str, Dict[str, Path]], sid: str, engine_hint: str = "") -> str:
    """``locate_transcript`` answered from a ``transcript_index`` snapshot.
    Non-UUID ids keep the probing finders (codex matches by suffix)."""
    if not sid:
        return ""
    if not _SESSION_UUID_RE.fullmatch(sid):
        if len(sid) > 36 or "claude" not in index or "codex" not in index:
            return locate_transcript(sid, engine_hint)
        return _locate_indexed_suffix(index, sid, engine_hint)
    order = [engine_hint] + [e for e in ("claude", "codex") if e != engine_hint]
    for engine in order:
        path = index.get(engine, {}).get(sid)
        if path is not None:
            return str(path)
    return ""


_HEX_UUID_CHARS = frozenset("0123456789abcdef-")


def _locate_indexed_suffix(index: Dict[str, Any], sid: str, engine_hint: str) -> str:
    """``locate_transcript`` for a non-UUID id (Devin names like
    "scythe-statistic"), answered from the index. Probing cost ~23 ms per id
    and ~77 such ids were re-probed every usage pass (WT-122).

    Claude: the index holds every ``<stem>.jsonl``, first project dir wins,
    as in ``_find_transcript``. Codex: ``_find_codex_rollout`` matches
    ``*<sid>.jsonl`` and keeps the newest; the index keys each rollout by its
    name's last 36 characters, so for ``len(sid) <= 36`` a name ends with sid
    exactly when its key does. A sid with a non-hex character cannot be the
    suffix of a UUID-shaped key, so only the odd keys need scanning."""
    codex = index["codex"]
    order = [engine_hint] + [e for e in ("claude", "codex") if e != engine_hint]
    for engine in order:
        if engine == "claude":
            path = index["claude"].get(sid)
            if path is not None:
                return str(path)
        elif engine == "codex":
            if set(sid) <= _HEX_UUID_CHARS:
                keys = codex
            else:
                keys = index.get("_codex_odd_keys")
                if keys is None:
                    keys = [k for k in codex if not _SESSION_UUID_RE.fullmatch(k)]
                    index["_codex_odd_keys"] = keys  # type: ignore[assignment]
            newest: Optional[Path] = None
            newest_mtime = -1.0
            for key in keys:
                if key.endswith(sid):
                    try:
                        mtime = codex[key].stat().st_mtime
                    except OSError:
                        continue
                    if mtime > newest_mtime:
                        newest, newest_mtime = codex[key], mtime
            if newest is not None:
                return str(newest)
    return ""


def locate_transcript(sid: str, engine_hint: str = "") -> str:
    """Resolve a session id to its transcript path on this machine, if any.

    Tries the engine the caller already knows (``engine_hint``) first, then
    falls back to the other finder -- a worker's own env vars name its
    engine, but callers resolving *someone else's* session may not know it.
    Returns "" when the session has no transcript on this machine (e.g. an
    ephemeral queue-worker sandbox whose transcript never lands here; see
    S8b's harvest-before-wipe for that case)."""
    if not sid:
        return ""
    finders = {"claude": _find_transcript, "codex": _find_codex_rollout}
    order = [engine_hint] + [e for e in finders if e != engine_hint]
    for engine in order:
        finder = finders.get(engine)
        if finder is None:
            continue
        path = finder(sid)
        if path is not None:
            return str(path)
    return ""


# path -> ((ino, size, mtime_ns), title). The reconciler's title backfill asks
# for every recent worker session each tick; re-reading multi-MB transcripts
# for an unchanged answer was ~1% of a core (WT-122).
_TITLE_MEMO: Dict[str, tuple] = {}


def _latest_session_title(path: Path) -> str:
    """Return the last explicit Claude title/agent-name in a transcript."""
    try:
        st = os.stat(path)
        stamp = (st.st_ino, st.st_size, st.st_mtime_ns)
    except OSError:
        return ""
    hit = _TITLE_MEMO.get(str(path))
    if hit is not None and hit[0] == stamp:
        return hit[1]
    title = _scan_session_title(path)
    if len(_TITLE_MEMO) >= 4096:
        _TITLE_MEMO.clear()
    _TITLE_MEMO[str(path)] = (stamp, title)
    return title


def _scan_session_title(path: Path) -> str:
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return ""
    for line in reversed(lines):
        line = line.strip()
        if not line:
            continue
        try:
            ev = json.loads(line)
        except json.JSONDecodeError:
            continue
        if ev.get("type") == "custom-title":
            return str(ev.get("customTitle") or "")
        if ev.get("type") == "agent-name":
            return str(ev.get("agentName") or "")
    return ""


def set_session_title(sid: str, name: str, miss_ttl_s: float = 0.0) -> bool:
    """Rename a claude session by appending a ``custom-title`` event to its
    own transcript -- the exact event shape Claude writes for the in-session
    ``/rename`` command (verified against ``claude-command-center``'s
    ``rename_session``/``_append_custom_title``, which docstrings this as
    "the exact shape Claude writes when you run /rename" and confirms
    ``claude --resume``'s picker reads it back). No CCC dependency: this is a
    plain, atomic (``O_APPEND``) file write, safe even while the target
    session is live and writing its own turns to the same file.

    Returns False (no-op) when the session has no transcript on disk yet --
    e.g. a non-claude engine, or a session id that hasn't flushed its first
    turn -- so callers (``wt claim``/``wt close``) can treat this as
    best-effort and never fail the ticket operation over it. ``miss_ttl_s``
    is passed to ``_find_transcript``."""
    path = _find_transcript(sid, miss_ttl_s=miss_ttl_s)
    if path is None or not name:
        return False
    if _latest_session_title(path) == name:
        return False
    event = {"type": "custom-title", "customTitle": name, "sessionId": sid}
    try:
        with open(path, "a", encoding="utf-8") as f:
            f.write("\n" + json.dumps(event) + "\n")
    except OSError:
        return False
    return True


def _session_busy(sid: str) -> bool:
    """True when the session's transcript was written within the busy window,
    meaning the session is actively mid-turn: forking a parallel resume would
    race it, so the caller must hold the message for a later retry."""
    return session_state(sid) == "busy"


def _session_has_live_process(sid: str) -> bool:
    """True unless no process can be holding claude session ``sid``.

    Checks Claude's own session registry (``~/.claude/sessions/<pid>.json``,
    a row whose pid is not provably dead), wt's ledger of resume children,
    and finally any live process whose command line names the session.
    Conservative: a lookup that fails counts as live, so the caller keeps
    the old busy hold rather than racing a running turn."""
    try:
        from . import workers
        claude_home = Path(
            os.environ.get("CLAUDE_CONFIG_DIR") or (Path.home() / ".claude"))
        for f in (claude_home / "sessions").glob("*.json"):
            try:
                row = json.loads(f.read_text())
            except (OSError, ValueError):
                continue
            if (isinstance(row, dict) and row.get("sessionId") == sid
                    and workers.claude_session_row_liveness(row)[0] != "dead"):
                return True
        if live_resume_child(sid):
            return True
        proc = Path("/proc")
        if not proc.is_dir():
            return True  # no cheap process scan here (macOS): keep the hold
        for d in proc.iterdir():
            if not d.name.isdigit():
                continue
            try:
                cmd = (d / "cmdline").read_bytes()
            except OSError:
                continue
            argv = cmd.split(b"\0")
            # The claude binary itself (or node running it) with the sid as
            # an exact argument: a sender's shell that merely mentions the sid
            # next to a ~/.claude path must not count as the holder.
            if (sid.encode() in argv
                    and any(os.path.basename(a) == b"claude" for a in argv[:2])):
                return True
        return False
    except Exception:  # noqa: BLE001 - unknown means keep the busy hold
        return True


def session_state(sid: str, now: Optional[float] = None) -> str:
    """Return busy, idle, or unknown from one targeted transcript stat."""
    p = _find_transcript(sid)
    if p is None:
        return "unknown"
    try:
        mtime = p.stat().st_mtime
    except OSError:
        return "unknown"
    now = time.time() if now is None else float(now)
    return "busy" if (now - mtime) < _busy_window_s() else "idle"


def _archive_may_displace(it: Dict[str, Any], sid: str, status: str) -> bool:
    """WT-47: a degraded ticket whose tail has no displacement of ``sid``. The
    archive digest answers exactly while nothing overflowed; an invalid digest
    or an overflowed list guards, unless the tail shows ``sid`` re-bound. That
    is a liveness cost on purpose: a false guard stops a resume, a false clear
    re-commits redrained work."""
    from . import github_history_archive as gha
    from . import queue as _q
    if it.get("history_resolved") is not False:
        return False
    if any(e.get("event") in ("claim", "reopen")
           and str((e.get("by") or {}).get("session_id") or "") == sid
           for e in it.get("history") or []):
        return False
    digest = _q.history_digest(it)
    if digest is None:
        return True
    h = gha.sid_hash(sid)
    if h in {p[0] for p in digest.get("displaced") or []}:
        return True
    if digest.get("displaced_overflow"):
        return True
    return (int(digest.get("legacy_reopen", -1)) >= 0
            and str(it.get("claimed_session_id") or "") == sid
            and status in ("open", "closed")
            and h not in set(digest.get("legacy_rebound") or []))


def _displaced_claim_for_session(sid: str) -> Optional[Dict[str, str]]:
    """If ``sid`` had a claim taken from it by the orphan sweep (its worker was
    found dead mid-ticket), return ``{"ref", "reason"}``; else None. Used to
    guard a headless resume so a revived worker does not silently resume onto --
    and re-commit -- work another worker already redrained.

    Keys on the reopen event's displacement record (WT-30 R2: ``orphan`` +
    ``displaced_session_id``), not on the ticket's CURRENT ``claimed_session_id``
    -- a fresh worker's claim overwrites that. Legacy events with only the
    "worker gone" reason still match while the ticket records ``sid``. A later
    claim/reopen by ``sid`` itself (legitimate self-reclaim), or the ticket being
    in_progress under ``sid``, clears the displacement.

    Best-effort: any lookup failure returns None -- the guard must never break
    delivery."""
    if not sid:
        return None
    try:
        from . import queue as _q
        items = _q.list_items()
    except Exception:
        return None
    for it in items:
        status = str(it.get("status") or "")
        if status == "in_progress" and str(it.get("claimed_session_id") or "") == sid:
            continue  # legitimately theirs
        hist = it.get("history") or []
        hit = -1
        legacy = False
        for i, e in enumerate(hist):
            if e.get("event") != "reopen":
                continue
            if e.get("orphan") is True and str(e.get("displaced_session_id") or "") == sid:
                hit, legacy = i, False
            elif (not e.get("displaced_session_id")
                  and "worker gone" in str(e.get("reason") or "").lower()
                  and str(it.get("claimed_session_id") or "") == sid
                  and status in ("open", "closed")):
                hit, legacy = i, True
        if hit < 0:
            if not _archive_may_displace(it, sid, status):
                continue
        elif any(e.get("event") in ("claim", "reopen")
                 and str((e.get("by") or {}).get("session_id") or "") == sid
                 for e in hist[hit + 1:]):
            continue  # sid re-bound itself after the displacement
        if legacy:
            reason = ("reopened after you were reaped for idling" if status == "open"
                      else "reassigned and closed by another worker after you were reaped")
        else:
            reason = {
                "open": "reopened after your process was found dead",
                "closed": "reassigned and closed by another worker",
            }.get(status, "taken over by another worker")
        return {"ref": str(it.get("ref") or "?"), "reason": reason}
    return None


def _stale_claim_stop_prefix(sid: str) -> str:
    """A hard STOP directive to prepend to a resumed worker's message when its
    ticket was taken from it (see ``_displaced_claim_for_session``). Empty when
    the session holds no displaced claim."""
    d = _displaced_claim_for_session(sid)
    if not d:
        return ""
    ref = d["ref"]
    return (
        f"[WATCHTOWER] STOP before you continue. Your ticket {ref} is no longer "
        f"yours: {d['reason']}. Another worker has taken it over. Do NOT resume "
        f"that work, do NOT commit, and do NOT close {ref} (a duplicate close is "
        f"rejected). Discard any uncommitted changes for {ref}, then go back to "
        f"`wt claim` for fresh work.\n\n"
    )


def _deliver_resume(resolved: Dict[str, Any], text: str) -> Dict[str, Any]:
    """Adapter 2: wake an idle claude session headless and hand it the message.

    Spawns ``claude -p --resume <sid>`` in stream-json mode with a fresh FIFO
    stdin (same keep-alive trick as workers), logs its output to
    ``msg-<sid8>-<ts>.log``, writes the message as the first stream-json user
    line, and does not track the process further. Refuses (with ``busy``) when
    the target session looks actively mid-turn."""
    sid = str(resolved.get("session_id") or "")
    if resolved.get("engine") != "claude" or not sid:
        return {"ok": False, "error": "resume needs a claude session_id"}
    if _find_transcript(sid) is None:
        return {
            "ok": False,
            "error": f"resume target transcript not found for session {sid[:8]}",
        }
    # Reap-displacement guard: if this session was a worker reaped mid-ticket
    # and its claim was taken over, waking it back into that half-done work is
    # how the same ticket gets fixed and committed twice (the reaped session
    # resumes with warm context that predates the takeover). Prepend a hard STOP
    # so the revived worker drops the stale work and re-claims instead. We still
    # deliver -- the worker must wake to act on the STOP. Never blocks a normal
    # (non-displaced) resume, so human/chat/orchestrator messages pass through.
    message = text
    _stop_prefix = _stale_claim_stop_prefix(sid)
    if _stop_prefix:
        text = _stop_prefix + text
    # A hot transcript only means "mid-turn" while some process still holds
    # the session. With no holder (a dormant session, or one whose process was
    # killed mid-turn) nothing can race the resume, so deliver now instead of
    # parking the message for a quiet window that changes nothing.
    if _session_busy(sid) and _session_has_live_process(sid):
        return {
            "ok": False,
            "busy": True,
            "error": f"session {sid[:8]} is mid-turn (transcript active); "
                     "holding for delivery on idle",
        }
    log_dir = _logs_dir()
    try:
        log_dir.mkdir(parents=True, exist_ok=True)
    except OSError as e:
        return {"ok": False, "error": f"cannot create log dir: {e}"}
    ts = time.strftime("%Y%m%d-%H%M%S", time.gmtime())
    log_path = log_dir / f"msg-{sid[:8]}-{ts}.log"
    argv = [
        "claude", "-p", "--verbose",
        "--resume", sid,
        "--input-format", "stream-json",
        "--output-format", "stream-json",
    ]
    if not resolved.get("same_session"):
        argv.extend(["--permission-mode", "bypassPermissions"])
    # Spawn in the session's own project directory: claude scopes --resume
    # lookups to the cwd's project bucket, so any other cwd fails the resume.
    cwd = _session_cwd_from_transcript(sid) or str(resolved.get("cwd") or "")
    if cwd and not os.path.isdir(cwd):
        cwd = ""
    if cwd:
        # WT-76: resume also requires the transcript to live in the cwd's
        # project bucket — move it there if it's stranded elsewhere.
        _ensure_transcript_in_cwd_bucket(sid, cwd)
    try:
        logf = open(log_path, "ab")
        try:
            proc = subprocess.Popen(
                argv,
                stdin=subprocess.PIPE,
                stdout=logf,
                stderr=subprocess.STDOUT,
                start_new_session=True,
                env=workers.user_bin_env(workers.claude_login_env(envelope.child_env())),
                cwd=cwd or None,
            )
        finally:
            logf.close()
    except OSError as e:
        return {"ok": False, "error": f"claude resume spawn failed: {e}"}
    # WT-203: a caller inside a systemd oneshot takes its whole cgroup down
    # when it finishes; move the child out before it starts any helper.
    workers._protect_spawned_worker_cgroup(proc.pid, f"resume:{sid[:8]}", "")
    # One-shot delivery: write the message, then CLOSE stdin so the child
    # sees EOF and exits once its turn completes. This is deliberately NOT
    # the workers' keep-alive FIFO pattern: wt never reuses a resume child,
    # and a lingering idle child squats on the session as a foreign live
    # writer — observed 2026-07-02, when a resume child from hours earlier
    # sat holding its stdin open and every subsequent CCC/wt delivery to
    # that session was parked "until it finishes" (i.e. never), swallowing
    # user text.
    try:
        proc.stdin.write(workers._stream_json_user_line(text))
        proc.stdin.flush()
        proc.stdin.close()
    except (BrokenPipeError, OSError):
        return {"ok": False, "error": "resume stdin write failed"}
    # WT-82: record the child in the wt-owned ledger so the daemon's reap
    # pass can terminate it if it ever outlives its completed turn. The EOF
    # above is the primary exit mechanism; the ledger is defense-in-depth.
    _resume_ledger_add(proc.pid, sid, str(log_path), message)
    # Boot verification: a resume that can't load the session (wrong cwd,
    # missing transcript) exits within a second or two. Reporting ok on a
    # dead child silently drops the message — watch the verify window and
    # surface the death so send() parks the text for retry instead.
    died, rc = resume_verify.verify_resume_child(proc)
    if died:
        # The caller parks or hands off this message itself; the reaper must
        # not redeliver it as well.
        _resume_ledger_drop(proc.pid, str(log_path))
        return {
            "ok": False,
            "error": f"claude resume exited rc={rc} at boot "
                     f"(see {log_path})",
        }
    return {"ok": True, "transport": "resume", "log": str(log_path)}


def _session_cwd_from_transcript(sid: str) -> Optional[str]:
    """Read the session's working directory out of its own transcript.

    ``claude --resume`` only finds a session when run from that session's
    project directory; spawned from an unrelated cwd it dies instantly with
    "No conversation found with session ID". Transcript events carry the
    authoritative ``cwd`` field, so scan the first lines for one."""
    p = _find_transcript(sid)
    if p is None:
        return None
    try:
        with open(p, "r", encoding="utf-8", errors="replace") as f:
            for _ in range(50):
                line = f.readline()
                if not line:
                    break
                try:
                    ev = json.loads(line)
                except json.JSONDecodeError:
                    continue
                cwd = ev.get("cwd") if isinstance(ev, dict) else None
                if cwd and os.path.isdir(str(cwd)):
                    return str(cwd)
    except OSError:
        return None
    return None


def _encode_project_slug(path: str) -> str:
    """Encode an absolute path the way claude-code names its project buckets
    under ~/.claude/projects/ (every non-alphanumeric character becomes '-')."""
    return re.sub(r"[^A-Za-z0-9]", "-", str(path))


def _ensure_transcript_in_cwd_bucket(sid: str, cwd: str) -> None:
    """Move the session transcript into the project bucket `claude --resume`
    will search from ``cwd`` (port of CCC's _ensure_session_jsonl_for_cwd).

    A session accidentally launched from "/" (or whose repo moved) keeps its
    jsonl in a bucket that doesn't match its real working directory — resume
    then fails with "No conversation found" even when spawned in the right
    cwd. Best-effort: any failure leaves the transcript where it was."""
    try:
        slug = _encode_project_slug(str(Path(cwd).expanduser().resolve()))
    except (OSError, ValueError, RuntimeError):
        return
    dest = _claude_projects_root() / slug / f"{sid}.jsonl"
    try:
        if dest.is_file():
            return
    except OSError:
        return
    src = _find_transcript(sid)
    if src is None or src == dest:
        return
    try:
        dest.parent.mkdir(parents=True, exist_ok=True)
        os.rename(src, dest)
    except OSError:
        return


# ------------------------------------------------------ resume-child reaper
# WT-82: post-6ab1aaf resume children exit via stdin EOF once their turn
# completes, so under normal operation this whole section is a no-op — the
# liveness check just clears dead pids from the ledger. It exists because the
# pre-fix failure mode (a lingering idle child squatting on a session as a
# foreign live writer, silently swallowing every later delivery) is exactly
# the kind of regression that would otherwise soak unnoticed again.
#
# Hard rule: NEVER signal a pid outside the ledger. CCC legitimately keeps
# ITS resume children alive for reuse and they are indistinguishable from
# ours in ps — ledger membership is the only safe ownership proof.

def _reap_idle_s() -> float:
    """How long a finished child's log must sit untouched before SIGTERM."""
    try:
        return float(os.environ.get("WATCHTOWER_REAP_IDLE_S", "600"))
    except ValueError:
        return 600.0


def _load_resume_ledger() -> List[Dict[str, Any]]:
    try:
        with open(_resume_ledger_file(), "r") as f:
            data = json.load(f)
    except (OSError, json.JSONDecodeError):
        return []
    return data if isinstance(data, list) else []


def _save_resume_ledger(entries: List[Dict[str, Any]]) -> None:
    path = _resume_ledger_file()
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = str(path) + ".tmp"
    with open(tmp, "w") as f:
        json.dump(entries, f, indent=2)
    os.replace(tmp, path)


def _resume_ledger_add(pid: int, sid: str, log_path: str, text: str = "") -> None:
    """Best-effort: a ledger write failure must never fail the delivery."""
    try:
        with queue_mod._FileLock(_resume_ledger_lock()):
            entries = _load_resume_ledger()
            entries.append({
                "pid": int(pid),
                "sid": sid,
                "log": log_path,
                "spawned_at": _now_iso(),
                "text": text,
            })
            _save_resume_ledger(entries)
    except OSError:
        pass


def _resume_ledger_drop(pid: int, log_path: str) -> None:
    try:
        with queue_mod._FileLock(_resume_ledger_lock()):
            entries = _load_resume_ledger()
            kept = [e for e in entries if not (
                isinstance(e, dict) and e.get("pid") == int(pid) and e.get("log") == log_path)]
            if len(kept) != len(entries):
                _save_resume_ledger(kept)
    except OSError:
        pass


_RESUME_RETRY_MARK = "[WATCHTOWER] Second delivery:"
RESUME_RETRY_MAX_AGE_S = 6 * 3600.0


def _recover_dead_resume(entry: Dict[str, Any], now: float) -> str:
    """A resume child exited without finishing its turn (WT-203).

    The message is in the transcript, so its delivery reads as confirmed, but
    nobody acted on it. Send it once more from the daemon; when that is not
    possible, or the second child died too, mark the claim's resume failed so
    recovery treats the session as gone. Returns what was done."""
    sid = str(entry.get("sid") or "")
    text = str(entry.get("text") or "")
    if _displaced_claim_for_session(sid):
        return "session lost its claim; not redelivered"
    ref = next((str(it.get("ref") or "") for it in queue_mod.list_items()
                if it.get("status") == "in_progress"
                and str(it.get("claimed_session_id") or "") == sid), "")
    age = now - _parse_iso(entry.get("spawned_at"))
    if text and _RESUME_RETRY_MARK not in text and age <= RESUME_RETRY_MAX_AGE_S:
        # Appended, so the sender header stays on top.
        again = (f"{text}\n\n{_RESUME_RETRY_MARK} the process that first received the "
                 "message above died before finishing its turn. Check what is already "
                 "done, do only what is missing, and ignore this if nothing is.")
        bound = ref if ref and ref in text else ""
        row = outbox_add(sid, again, engine="claude", delay_s=0, now=now,
                         error="resumed process died before finishing",
                         ticket_ref=bound, ticket_session=sid if bound else "",
                         dedupe_key=f"resume-died:{entry.get('log')}:{entry.get('pid')}")
        if ref:
            queue_mod.set_resume_state(ref, sid, "queued", outbox_id=str(row.get("id") or ""))
        return "redelivering once"
    if ref:
        queue_mod.set_resume_state(ref, sid, "failed",
                                   error="resumed process died before finishing its turn")
    return "resume failed"


def _pid_command(pid: int) -> str:
    """argv of a live pid via ps, '' on any failure. Uses the import-time
    Popen binding (tty module) so tests faking subprocess.Popen module-wide
    don't intercept — and can fake this helper directly instead."""
    proc = None
    try:
        proc = tty_mod._REAL_POPEN(
            ["ps", "-o", "command=", "-p", str(pid)],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
        )
        out, _ = proc.communicate(timeout=2)
        return (out or "").strip()
    except subprocess.TimeoutExpired:
        try:
            proc.kill()
            proc.communicate(timeout=1)
        except Exception:  # noqa: BLE001 - best-effort reap
            pass
        return ""
    except (FileNotFoundError, OSError):
        return ""


def _log_shows_terminal(log_path: str) -> bool:
    """True when the child's stream-json log contains a completed turn: a
    ``result`` record or a terminal ``stop_reason``."""
    try:
        with open(log_path, "rb") as f:
            data = f.read()
    except OSError:
        return False
    for raw in data.splitlines():
        raw = raw.strip()
        if not raw:
            continue
        try:
            rec = json.loads(raw)
        except (json.JSONDecodeError, UnicodeDecodeError):
            continue
        if not isinstance(rec, dict):
            continue
        if rec.get("type") == "result":
            return True
        msg = rec.get("message") if isinstance(rec.get("message"), dict) else {}
        if msg.get("stop_reason") in _TERMINAL_STOP_REASONS:
            return True
    return False


def reap_resume_children(now: Optional[float] = None) -> Dict[str, Any]:
    """Daemon-tick backstop: SIGTERM ledgered resume children that outlived a
    completed turn (log shows a terminal record AND has been idle past the
    reap window). Every kill is triple-gated: ledger membership, pid still
    alive, and ps identity (argv still ``claude ... <sid>``) so a reused pid
    is cleared from the ledger, never signalled."""
    now = time.time() if now is None else float(now)
    idle_s = _reap_idle_s()
    reaped: List[Dict[str, Any]] = []
    gone: List[Dict[str, Any]] = []
    cleared = 0
    with queue_mod._FileLock(_resume_ledger_lock()):
        remaining: List[Dict[str, Any]] = []
        for e in _load_resume_ledger():
            if not isinstance(e, dict):
                cleared += 1
                continue
            try:
                pid = int(e.get("pid") or 0)
            except (TypeError, ValueError):
                pid = 0
            sid = str(e.get("sid") or "")
            log = str(e.get("log") or "")
            if pid <= 0 or not sid:
                cleared += 1
                continue
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                cleared += 1  # exited on its own — the normal EOF path
                gone.append(e)
                continue
            except PermissionError:
                cleared += 1  # pid reused by another user's process
                gone.append(e)
                continue
            except OSError:
                remaining.append(e)
                continue
            cmd = _pid_command(pid)
            if "claude" not in cmd or sid not in cmd:
                cleared += 1  # pid reused — clear the entry, never signal
                gone.append(e)
                continue
            if not _log_shows_terminal(log):
                remaining.append(e)  # mid-turn (or log unreadable): hands off
                continue
            try:
                log_idle = now - os.path.getmtime(log)
            except OSError:
                remaining.append(e)
                continue
            if log_idle < idle_s:
                remaining.append(e)
                continue
            try:
                os.kill(pid, signal.SIGTERM)
            except OSError:
                remaining.append(e)
                continue
            reaped.append({"pid": pid, "sid": sid[:8], "log": log})
        _save_resume_ledger(remaining)
    for r in reaped:
        queue_mod._log(
            "REAP", f"resume child pid={r['pid']} sid={r['sid']} "
                    "outlived its completed turn"
        )
    died: List[Dict[str, Any]] = []
    for e in gone:
        log = str(e.get("log") or "")
        # A missing log proves nothing either way.
        if not os.path.isfile(log) or _log_shows_terminal(log):
            continue
        try:
            outcome = _recover_dead_resume(e, now)
        except Exception as exc:  # noqa: BLE001 - one bad row must not stop the rest
            outcome = f"recovery failed: {exc}"
        died.append({"pid": e.get("pid"), "sid": str(e.get("sid"))[:8], "outcome": outcome})
        queue_mod._log("RESUME_DIED", f"pid={e.get('pid')} sid={str(e.get('sid'))[:8]} "
                                      f"ended with no result: {outcome} (log {log})")
    return {"reaped": reaped, "cleared": cleared, "kept_count": len(remaining), "died": died}


def _delegate_timeout_s(override: Optional[float] = None) -> float:
    """How long to wait for the delegate's inject reply.

    Generous on purpose. CCC answers /api/inject-input when the delivery
    completes, and a steer that aborts a Codex turn to insert a long comment
    routinely takes more than a few seconds. The old 5s ceiling turned those
    into false failures: the message HAD landed, but wt recorded the send as
    failed, parked it in the outbox and retried with backoff -- delivering the
    same text again on every retry. Observed 2026-09-01: one gate comment
    injected into a single Codex session five times over nine minutes, each
    copy burning a full 220k-token turn.

    Waiting costs latency on a blocking `wt send` (and on the notification
    `queue.close` fires per target); a wrong "failed" costs duplicate
    deliveries, which is the more expensive of the two. $WATCHTOWER_DELEGATE_
    TIMEOUT_S overrides for anyone who wants the old behaviour back.

    ``override`` is an explicit per-call ceiling and beats both the env var
    and the default. A caller passes one when it has a hard latency budget --
    the ``notify_workers`` nudge runs synchronously inside ``wt add``, so
    honouring a larger global there would block ticket creation on a delivery
    whose documented miss is "the next reconcile tick picks it up."
    """
    if override is not None:
        try:
            parsed = float(override)
        except (TypeError, ValueError):
            parsed = 0.0
        if parsed > 0:
            return parsed
    raw = (os.environ.get("WATCHTOWER_DELEGATE_TIMEOUT_S") or "").strip()
    if raw:
        try:
            parsed = float(raw)
        except ValueError:
            parsed = 0.0
        if parsed > 0:
            return parsed
    return 30.0


def _post_json(url: str, payload: Dict[str, Any], timeout_s: float) -> Dict[str, Any]:
    """POST JSON, return the parsed JSON response. Raises on transport/HTTP
    errors (urlopen raises HTTPError for any non-2xx status)."""
    headers = {"Content-Type": "application/json"}
    # WT-65: a remote delegate (federated WT) requires its bearer token.
    token = (os.environ.get("WATCHTOWER_DELEGATE_TOKEN") or "").strip()
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers=headers,
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout_s) as resp:
        body = resp.read().decode("utf-8", "replace")
    try:
        data = json.loads(body)
    except json.JSONDecodeError:
        data = {}
    return data if isinstance(data, dict) else {}


def _get_json(url: str, timeout_s: float) -> Optional[Dict[str, Any]]:
    """GET JSON, return the parsed object or None on any transport/parse
    failure -- read-only counterpart to ``_post_json``, deliberately
    swallowing errors itself since every caller treats a failed lookup as
    'nothing to report', not a delivery failure."""
    headers = {}
    token = (os.environ.get("WATCHTOWER_DELEGATE_TOKEN") or "").strip()
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(url, headers=headers, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            body = resp.read().decode("utf-8", "replace")
        data = json.loads(body)
    except Exception:
        return None
    return data if isinstance(data, dict) else None


def ccc_forward_target(sid: str, timeout_s: float = 1.5) -> Optional[str]:
    """Ask CCC -- the one source of truth for lineage forwards, see
    ``ccc_server/continuation.py`` -- whether ``sid`` currently forwards
    elsewhere: a manual ``ccc rebind-report-to`` or a spawned continuation.
    None when no delegate is configured, ``sid`` is falsy, the lookup fails,
    or there simply is no forward -- all of which mean "deliver to sid as
    given", the same as a standalone WT with no CCC at all. Used at the two
    places WT would otherwise keep addressing a session that has moved on:
    ``_notify_ticket_event``'s submitter/subscriber targets (queue.py) and
    ``cmd_find``'s ``filed_by`` display (cli.py)."""
    if not sid:
        return None
    base = _delegate_base()
    if not base:
        return None
    url = f"{base}/api/session/{quote(sid, safe='')}/forward-target"
    data = _get_json(url, timeout_s)
    if not data:
        return None
    forwarded = data.get("forwarded_to")
    return forwarded if forwarded and forwarded != sid else None


def stop_displaced_successor(ref: str, sid: str) -> Optional[Dict[str, Any]]:
    """Tell the CCC lineage successor of ``sid`` that ``ref`` was taken away.

    ``_stale_claim_stop_prefix`` only guards messages addressed to the
    displaced session itself. When CCC forwarded the answer-resume to a
    successor (WT-23: codex parker 01a1732e -> claude a5b71f4a on BECKY-2970),
    that successor never held the claim, so nothing told it to stop and it
    kept editing and committing after the ticket moved on. Sent as a steer and
    held (1 h TTL) when the successor cannot take it now; deliberately not
    bound to the ticket, since the outbox would cancel it on the very claim
    change it reports. None when ``sid`` has no forward. Best-effort."""
    try:
        fwd = ccc_forward_target(sid)
    except Exception:
        return None
    if not fwd:
        return None
    text = (
        f"[WATCHTOWER] STOP work on ticket {ref} now. CCC forwarded session "
        f"{sid[:8]}'s resume to you, but WatchTower has reopened {ref} and it "
        f"belongs to another worker. Do NOT edit, commit, push, reset, or close "
        f"anything for {ref}; leave the working tree as it is, report what you "
        f"had in progress, and end your turn. `wt find {ref} --json` shows the "
        f"current owner."
    )
    try:
        return deliver_message(fwd, text, verb="steer", on_busy="hold", expire=3600,
                               dedupe_key=f"stop-displaced:{ref}:{sid}:{fwd}")
    except Exception:
        return None


def _deliver_codex_app_server(resolved: Dict[str, Any], text: str) -> Dict[str, Any]:
    """Standalone codex fallback: native delivery via WT's private app-server.

    Only called for targets whose resolved ``engine`` is ``codex``. Import is
    lazy and guarded so a machine with no codex binary (or a stripped-down WT
    install) never pays an import cost or hard-fails; any failure here just
    falls through to the delegate adapter like every other adapter miss.

    Session-id-to-thread-id mapping: WT treats ``resolved["session_id"]`` as
    the codex thread id directly, 1:1. This holds for how codex targets get
    into the registry today (workers.spawn_workers records a codex worker's
    own thread id as its session_id; ``agents register --engine codex``
    expects the same). If a future addressing scheme needs codex targets
    keyed by something other than the thread id, this is the seam to update.
    """
    sid = str(resolved.get("session_id") or "")
    if not sid:
        return {"ok": False, "error": "codex app-server needs a thread/session id"}
    try:
        from . import codex_rpc
    except ImportError:
        return {"ok": False, "error": "codex_rpc module unavailable"}
    if not codex_rpc.is_available():
        return {"ok": False, "error": "codex binary not found"}
    result = codex_rpc.deliver(sid, text, **({"idle_only": True, "session_settings": resolved.get("session_settings") or {}} if resolved.get("same_session") else {}))
    if result.get("ok"):
        try:
            from . import codex_registry
            codex_registry.upsert(
                sid,
                source="wt-delivery",
                transport_owner="wt-private-app-server",
                transport="stdio",
                cwd=resolved.get("cwd") or "",
                wt={
                    "last_delivery_transport": "codex-app-server",
                    "last_delivery_via": result.get("via"),
                },
            )
        except Exception:
            pass
        return {
            "ok": True,
            "transport": "codex-app-server",
            "turn_id": result.get("turn_id"),
            "codex_via": result.get("via"),
            "codex_app_server_warm": result.get("app_server_warm"),
            "codex_resume_ms": result.get("resume_ms"),
            "codex_turn_ms": result.get("turn_ms"),
            "codex_total_ms": result.get("latency_ms"),
        }
    return {
        "ok": False,
        "error": result.get("error") or "codex app-server delivery failed",
    }


def compact_codex(resolved: Dict[str, Any]) -> Dict[str, Any]:
    """Compact through the configured CCC owner, or WT's standalone RPC.

    A managed thread must stay on its owner's app-server. Use CCC's native
    compact endpoint rather than sending slash-command text or opening a
    competing private app-server. Delegate failures never fall back locally.
    """
    sid = str(resolved.get("session_id") or "").strip()
    if not sid:
        return {"ok": False, "error": "codex compact needs a thread/session id"}
    base = _delegate_base() if _codex_delegate_first_enabled() else None
    if base:
        try:
            # CCC waits for compaction to finish, including the rollout flush.
            result = _post_json(
                base + "/api/session/compact", {"session_id": sid}, timeout_s=360,
            )
        except Exception as e:  # transport failure must not change ownership
            return {"ok": False, "error": f"delegate compact failed: {e}"}
        if result.get("ok") is not True:
            return {**result, "ok": False,
                    "error": result.get("error") or "delegate compact rejected"}
        return {**result, "transport": "delegate-compact"}
    try:
        from . import codex_rpc
    except ImportError:
        return {"ok": False, "error": "codex_rpc module unavailable"}
    if not codex_rpc.is_available():
        return {"ok": False, "error": "codex binary not found"}
    result = codex_rpc.compact(sid, cwd=str(resolved.get("cwd") or "") or None)
    if result.get("ok"):
        return {
            "ok": True,
            "transport": "codex-app-server-compact",
            "codex_app_server_warm": result.get("app_server_warm"),
            "codex_resume_ms": result.get("resume_ms"),
            "codex_compact_ms": result.get("compact_ms"),
            "codex_total_ms": result.get("latency_ms"),
        }
    return {
        "ok": False,
        "error": result.get("error") or "codex compact failed",
    }


def _gemini_bin() -> str:
    """Return the Gemini CLI binary path, or empty string if not found.

    Priority: ``WT_GEMINI_BIN`` env var (explicit path) → ``gemini`` on PATH.
    Empty string means the CLI is absent; callers must fall through."""
    import shutil
    env = os.environ.get("WT_GEMINI_BIN", "")
    if env:
        expanded = os.path.expanduser(env)
        if os.path.isfile(expanded) and os.access(expanded, os.X_OK):
            return expanded
    return shutil.which("gemini") or ""


def _deliver_gemini_resume(resolved: Dict[str, Any], text: str) -> Dict[str, Any]:
    """Adapter for Gemini sessions: ``gemini --resume <sid> -p <text>``.

    Mirrors the shape of ``_deliver_resume`` (Claude) but for Gemini CLI
    targets (engine == 'gemini').  No FIFO or stream-json stdin needed —
    Gemini resume takes the prompt via ``-p`` and runs one-shot, so this is
    simpler than the Claude path.  No busy-check either: Gemini has no local
    transcript file to probe for mid-turn state."""
    if resolved.get("engine") != "gemini":
        return {"ok": False, "error": "gemini-resume needs engine=gemini"}
    sid = str(resolved.get("session_id") or "")
    if not sid:
        return {"ok": False, "error": "gemini-resume needs a session_id"}
    bin_path = _gemini_bin()
    if not bin_path:
        return {"ok": False, "error": "Gemini CLI not found (install gemini or set WT_GEMINI_BIN)"}
    log_dir = _logs_dir()
    try:
        log_dir.mkdir(parents=True, exist_ok=True)
    except OSError as e:
        return {"ok": False, "error": f"cannot create log dir: {e}"}
    ts = time.strftime("%Y%m%d-%H%M%S", time.gmtime())
    log_path = log_dir / f"msg-gemini-{sid[:8]}-{ts}.log"
    argv = [bin_path, "--approval-mode", "yolo", "--resume", sid, "-p", text]
    try:
        with open(log_path, "ab") as logf:
            proc = subprocess.Popen(
                argv,
                stdin=subprocess.DEVNULL,
                stdout=logf,
                stderr=subprocess.STDOUT,
                start_new_session=True,
                env=workers.user_bin_env(envelope.child_env()),
            )
        workers._protect_spawned_worker_cgroup(proc.pid, f"resume:{sid[:8]}", "")
    except OSError as e:
        return {"ok": False, "error": f"gemini resume spawn failed: {e}"}
    return {"ok": True, "transport": "gemini-resume", "log": str(log_path)}


# ------------------------------------------------------- Antigravity LS delivery
_ANTIGRAVITY_SERVICE = "exa.language_server_pb.LanguageServerService"


def _antigravity_listening_port(pid: str) -> str:
    """Return the loopback TCP listen port owned by one LS pid, if any."""
    try:
        out = subprocess.check_output(
            ["lsof", "-a", "-nP", "-p", pid, "-iTCP", "-sTCP:LISTEN"],
            stderr=subprocess.DEVNULL, text=True,
        )
    except (OSError, subprocess.CalledProcessError):
        return ""
    for line in out.splitlines()[1:]:
        match = re.search(r"(?:127\.0\.0\.1|\[::1\]):(\d+)\s+\(LISTEN\)", line)
        if match:
            return match.group(1)
    return ""


def _antigravity_servers() -> List[Dict[str, str]]:
    """Discover local Antigravity LS processes and their CSRF credentials.

    Antigravity starts the LS with a random HTTPS port (``--https_server_port
    0``) and provides its CSRF token as a command-line flag.  Both are local
    process metadata, and the generated endpoint is always pinned to loopback.
    """
    try:
        out = subprocess.check_output(
            ["ps", "-axww", "-o", "pid=,command="],
            stderr=subprocess.DEVNULL, text=True,
        )
    except (OSError, subprocess.CalledProcessError):
        return []
    servers: List[Dict[str, str]] = []
    for line in out.splitlines():
        pid, _, command = line.strip().partition(" ")
        if not pid or "language_server" not in command:
            continue
        try:
            argv = shlex.split(command)
            token_idx = argv.index("--csrf_token")
            token = argv[token_idx + 1]
        except (ValueError, IndexError):
            continue
        port = _antigravity_listening_port(pid)
        if port:
            servers.append({
                "base_url": f"https://127.0.0.1:{port}",
                "csrf_token": token,
            })
    return servers


def _antigravity_post(
    server: Dict[str, str], method: str, payload: Dict[str, Any]
) -> Dict[str, Any]:
    """POST JSON to one local Antigravity Connect endpoint.

    The LS serves a self-signed certificate on localhost, so certificate
    verification is intentionally disabled only for this fixed 127.0.0.1 URL.
    """
    url = f"{server['base_url']}/{_ANTIGRAVITY_SERVICE}/{method}"
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "X-Codeium-Csrf-Token": server["csrf_token"],
        },
        method="POST",
    )
    context = ssl._create_unverified_context()
    with urllib.request.urlopen(req, timeout=5, context=context) as response:
        raw = response.read().decode("utf-8", "replace")
    data = json.loads(raw) if raw else {}
    return data if isinstance(data, dict) else {}


def _antigravity_requested_model(status: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Pick the LS's recommended advertised cascade model, if present."""
    configs = (
        status.get("userStatus", {}).get("cascadeModelConfigData", {})
        .get("clientModelConfigs", [])
    )
    if not isinstance(configs, list):
        return None
    for config in configs:
        if not isinstance(config, dict) or not config.get("isRecommended"):
            continue
        model = config.get("modelOrAlias")
        if isinstance(model, dict) and model:
            return model
    return None


def _deliver_antigravity_language_server(
    resolved: Dict[str, Any], text: str
) -> Dict[str, Any]:
    """Deliver to a live Antigravity cascade.

    AGY's CLI logs prove its conversation id is the language-server cascade id,
    so WatchTower uses the registered ``session_id`` directly.  It first asks
    each discovered LS for that cascade; this prevents routing a message to an
    unrelated Antigravity instance that happens to be running.
    """
    if resolved.get("engine") != "antigravity":
        return {"ok": False, "error": "antigravity adapter needs engine=antigravity"}
    sid = str(resolved.get("session_id") or "")
    if not sid:
        return {"ok": False, "error": "antigravity adapter needs a session_id"}
    servers = _antigravity_servers()
    if not servers:
        return {"ok": False, "error": "no live Antigravity language server"}
    last_error = "cascade not found on a live Antigravity language server"
    for server in servers:
        try:
            _antigravity_post(server, "GetCascadeTrajectory", {"cascadeId": sid})
            status = _antigravity_post(server, "GetUserStatus", {})
            requested_model = _antigravity_requested_model(status)
            if requested_model is None:
                return {"ok": False, "error": "Antigravity exposes no recommended cascade model"}
            config = {
                "plannerConfig": {"requestedModel": requested_model, "maxOutputTokens": 8192},
                "checkpointConfig": {"maxOutputTokens": 8192},
            }
            _antigravity_post(server, "SendUserCascadeMessage", {
                "cascadeId": sid,
                "items": [{"text": text}],
                "cascadeConfig": config,
            })
            return {"ok": True, "transport": "antigravity-language-server"}
        except (OSError, ValueError, json.JSONDecodeError) as exc:
            last_error = str(exc)
    return {"ok": False, "error": f"antigravity: {last_error}"}


def _delegate_payload(
    sid: str, text: str, mode: str, force_queue: bool, attr=None
) -> Dict[str, Any]:
    """Body for the delegate's /api/inject-input.

    ``mode`` is always a *legacy* value (send/steer/answer), never a CCC-1000
    verb: an older delegate rejects unknown modes outright, and WT must keep
    working against whichever CCC is deployed. The verb vocabulary stays on
    WT's side of the boundary -- see ``deliver_message``.
    """
    # origin=wt (WT-78): tells the delegate this request came from wt's own
    # adapter chain, so it must not call back into `wt send` -- the
    # protocol-level guard against the CCC -> wt -> CCC delegation loop.
    payload: Dict[str, Any] = {
        "session_id": sid, "text": text, "mode": mode, "origin": "wt",
    }
    attr = attr or envelope.from_text(text)
    if attr and envelope.enabled("wt"):
        payload.update(attr=attr, idempotency_key=attr["message_id"])
    if force_queue:
        payload["force_queue"] = True
    return payload


_TAKEOVER_CAPABILITIES: Dict[str, Tuple[float, bool]] = {}


def _takeover_delegate_capable(base: str) -> bool:
    cached = _TAKEOVER_CAPABILITIES.get(base)
    if cached and time.monotonic() - cached[0] < 30:
        return cached[1]
    try:
        info = _get_json(base + "/api/takeover/capabilities", timeout_s=2) or {}
        capable = (info.get("schema_version") == 1 and info.get("same_session") is True
                   and info.get("no_queue") is True)
    except Exception:
        capable = False
    _TAKEOVER_CAPABILITIES[base] = (time.monotonic(), capable)
    return capable


def _deliver_delegate(
    resolved: Dict[str, Any], text: str, mode: str, *,
    force_queue: bool = False, delegate_timeout_s: Optional[float] = None,
) -> Dict[str, Any]:
    """Adapter 3 (optional, last): hand delivery to a configured delegate."""
    base = _delegate_base()
    if not base:
        return {"ok": False, "error": "no delegate configured"}
    sid = str(resolved.get("session_id") or "")
    if not sid:
        return {"ok": False, "error": "delegate needs a session_id"}
    payload = _delegate_payload(sid, text, mode, force_queue, resolved.get("attr"))
    if resolved.get("engine"):
        payload["engine"] = resolved["engine"]
    if resolved.get("same_session"):
        # Opt in only after a compatible broker is deployed. An old broker
        # could silently ignore fencing fields and queue/forward the effect.
        if not _takeover_delegate_capable(base):
            return {"ok": False, "error": "same-session delegate protocol unavailable"}
        payload.update(same_session=True, no_queue=True, skip_wt=True, session_settings=resolved.get("session_settings") or {})
    try:
        data = _post_json(
            base + "/api/inject-input",
            payload,
            timeout_s=_delegate_timeout_s(delegate_timeout_s),
        )
    except Exception as e:  # noqa: BLE001 - any transport failure means fall through
        return {"ok": False, "error": f"delegate: {e}",
                "delivery_uncertain": bool(resolved.get("same_session")), "transport": "delegate"}
    if data.get("ok") is False:
        # Keep the delegate's own reason/code so operators (and the outbox
        # last_error) can see why it refused, not just that it did.
        detail = str(data.get("error") or data.get("reason") or "").strip()
        code = str(data.get("code") or "").strip()
        msg = "delegate rejected the message"
        if code or detail:
            msg += " (" + ": ".join(x for x in (code, detail) if x) + ")"
        return {"ok": False, "error": msg,
                "delivery_uncertain": bool(resolved.get('same_session') and (data.get('uncertain') or data.get('delivery_uncertain') or code == 'delivery_unknown')),
                "transport": "delegate"}
    if resolved.get("same_session") and (data.get("same_session") is not True or data.get("queued") or data.get("forwarded_to")
                                        or (data.get('session_id') and data['session_id'] != sid)):
        return {"ok": False, "error": "delegate did not confirm same-session immediate delivery",
                "delivery_uncertain": True, "transport": "delegate"}
    return {"ok": True, "transport": "delegate"}


def _continue_if_cold(resolved: Dict[str, Any], text: str) -> Optional[Dict[str, Any]]:
    """``--start-new-if-needed``: if resuming ``resolved``'s session would be a
    full prompt-cache miss on a large context (CCC's own large-AND-stale
    rule, ``/api/sessions/continuation-decision``), spawn a continuation
    session seeded with ``text`` instead (``/api/sessions/spawn-continue-from``)
    -- the same thing ``ccc send --new-if-large-and-stale`` does.

    None means "deliver normally": no delegate, no session id, the decision
    says the session is small or still warm, or any lookup/spawn failure --
    this is a cost optimisation and must never block delivery."""
    base = _delegate_base()
    sid = str(resolved.get("session_id") or "")
    if not base or not sid:
        return None
    decision = _get_json(
        f"{base}/api/sessions/continuation-decision/{quote(sid, safe='')}",
        _delegate_timeout_s(None),
    )
    if not decision or decision.get("path") != "new":
        return None
    try:
        data = _post_json(
            base + "/api/sessions/spawn-continue-from",
            {"continue_from": str(decision.get("resolved_session_id") or sid),
             "prompt": text, **({"attr": resolved.get("attr")} if envelope.enabled("wt") else {})},
            timeout_s=_delegate_timeout_s(None),
        )
    except Exception:  # noqa: BLE001 - fall back to the normal chain
        return None
    if not data.get("ok"):
        return None
    if resolved.get("attr") and data.get("new_session_id"):
        forwarded = envelope.relay(resolved["attr"], "continuation", delivered=data["new_session_id"])
        envelope.journal(forwarded, app="wt", event="continuation")
    return {"ok": True, "transport": "continuation",
            "new_session_id": data.get("new_session_id"),
            "reason": decision.get("reason", "")}


def deliver(
    resolved: Dict[str, Any], text: str, mode: str = "send",
    *, force_queue: bool = False, prefer_uds: bool = False,
    notify: bool = False,
    delegate_timeout_s: Optional[float] = None,
    live_only: bool = False,
) -> Dict[str, Any]:
    """Try each adapter in order.

    ``live_only=True`` uses ``_deliver_live_only``: UDS then FIFO, nothing that
    can open a turn in a process nobody supervises.

    ``notify=True`` swaps in the much shorter event-notice chain
    (``_deliver_notify``): live transports only, never a resume.

    For Codex targets, a configured delegate is treated as the CCC/managed
    app-server broker and is tried before WT's private app-server fallback.
    The private app-server is standalone-only, so WT does not create a second
    Codex app-server owner on a machine where CCC is already brokering Codex.

    Returns the first success (``{"ok": True, "transport": ...}``), else
    ``{"ok": False, "busy": bool, "error": "<joined adapter errors>"}``.

    Every success is recorded as a delivery receipt (WT-77) so "delivered"
    can later be verified against the target transcript — the result
    carries ``receipt_id``. A text carrying a WT-31 nonce on its last line
    gets its receipt recorded *before* the send (the pre-send offset is what
    makes only a later nonce count); a failed send drops it."""
    sid = str(resolved.get("session_id") or "")
    attr = resolved.get("attr") or envelope.from_text(text) or envelope.make(sid)
    attr = envelope.relay(attr, "wt-deliver", delivered=sid)
    resolved = dict(resolved, attr=attr)
    text = envelope.carry(text, attr, app="wt")
    envelope.journal(attr, app="wt", event="attempt")
    # A session on another node has no transcript here to verify a receipt
    # against, so recording one would only manufacture a "lost" delivery.
    local = bool(sid) and not resolved.get("remote_node")
    pre = _pre_send_receipt(resolved, text) if local else None
    if live_only:
        result = _deliver_live_only(resolved, text)
    else:
        result = _deliver_unreceipted(
            resolved, text, mode, force_queue=force_queue, prefer_uds=prefer_uds,
            notify=notify, delegate_timeout_s=delegate_timeout_s,
        )
    if pre is not None:
        from . import receipts
        if result.get("ok") or result.get("delivery_uncertain"):
            receipts.set_transport(pre["id"], str(result.get("transport") or "?"))
            result["receipt_id"] = pre["id"]
        else:
            receipts.discard(pre["id"])
        return result
    if result.get("ok") and local:
        try:
            from . import receipts
            transport = str(result.get("transport") or "?")
            rec = receipts.record(
                sid,
                text,
                transport,
                engine=str(resolved.get("engine") or "claude"),
                require_path=transport == "codex-app-server",
            )
            result["receipt_id"] = rec["id"]
        except Exception as exc:  # noqa: BLE001 - surface proof failures honestly
            if result.get("transport") == "codex-app-server":
                return {
                    "ok": False,
                    "error": "codex-app-server accepted message but Codex rollout "
                             f"is unavailable for receipt verification: {exc}",
                }
    return result


def _pre_send_receipt(resolved: Dict[str, Any], text: str) -> Optional[Dict[str, Any]]:
    """The WT-31 nonce receipt for ``text``, recorded before the send; None
    for a text without a nonce (the WT-77 after-send receipt applies)."""
    from . import receipts
    nonce = receipts.nonce_of(text)
    if not nonce:
        return None
    try:
        return receipts.record(
            str(resolved.get("session_id") or ""), text, "sending",
            engine=str(resolved.get("engine") or "claude"), nonce=nonce,
            delivery_id=nonce[len("\u27e8wt:"):-1])
    except Exception:  # noqa: BLE001 - no receipt: the ledger reads it lost
        return None


def _deliver_uds(resolved: Dict[str, Any], text: str) -> Dict[str, Any]:
    """Adapter 0 (steer only): the target's native Claude Code peer socket.

    Preferred for ``verb="steer"`` because UDS is steer by construction -- the
    frame goes at peer priority ``next``, which Claude injects into a running
    turn without aborting it. A FIFO write cannot make that promise: mid-turn
    it truncates the response, which is why the FIFO callers have to skip busy
    workers entirely.

    Delegates to ``workers.deliver_via_uds`` rather than reimplementing the
    protocol -- that one carries the receipt verification, bypass attestation
    and ambiguous-match guard this transport needs to be trusted.
    """
    if str(resolved.get("engine") or "claude") != "claude":
        return {"ok": False, "error": "uds is claude-only"}
    sid = str(resolved.get("session_id") or "").strip()
    if not sid:
        return {"ok": False, "error": "uds needs a session_id"}
    try:
        from . import workers
        result = workers.deliver_via_uds(sid, text, from_name="watchtower", **({"attr": resolved["attr"]} if envelope.enabled("wt") and resolved.get("attr") else {}))
    except Exception as exc:  # noqa: BLE001 - fall through to legacy transports
        return {"ok": False, "error": f"uds: {exc}"}
    if not result:
        return {"ok": False, "error": "uds declined (no row, held, or unconfirmed)"}
    return {"ok": True, "transport": "uds"}


def _deliver_live_only(resolved: Dict[str, Any], text: str) -> Dict[str, Any]:
    """Strictest chain (WT-29): hand the message to a target that is running
    right now -- native peer socket, else WT stdin FIFO -- and nothing else.
    Never the CCC delegate, a headless resume, a codex/gemini/antigravity turn
    or a tty write: each of those can start a turn WT cannot supervise and
    still report ``ok``."""
    errors: List[str] = []
    r = _deliver_uds(resolved, text)
    if r.get("ok"):
        return r
    errors.append(f"uds: {r.get('error', 'failed')}")
    r = _deliver_fifo(resolved, text)
    if r.get("ok"):
        return r
    errors.append(f"fifo: {r.get('error', 'failed')}")
    return {"ok": False, "busy": False, "live_only": True,
            "error": "; ".join(errors)}


def _deliver_notify(
    resolved: Dict[str, Any], text: str, mode: str, *,
    force_queue: bool = False, delegate_timeout_s: Optional[float] = None,
) -> Dict[str, Any]:
    """The adapter chain for *event notices* (WATCHTOWER-22).

    A notification is steer-class by nature: it is informational, and it must
    never be worth a whole model turn. The general chain is wrong for it --
    ``_deliver_resume`` spawns ``claude -p --resume <sid>``, which re-reads the
    target's full context in a process nobody is watching (three claim notices
    to one session measured ~$0.24 of pure notification overhead on
    2026-09-03), and ``_deliver_gemini_resume`` / ``_deliver_codex_app_server``
    open a fresh turn on their engines for the same non-news.

    So this chain is only the transports that hand the message to an *already
    live* target:

    1. ``uds`` -- the target's native Claude peer socket, injected at the next
       safe seam.
    2. ``fifo`` -- a live WT worker's own stdin; the worker is already running,
       so this costs no extra turn.
    3. ``delegate`` -- CCC's ``/api/inject-input``, explicitly in steer mode
       so active Codex turns receive the notice instead of queueing it.

    If none of them can take it the target is idle or unreachable, and the
    caller decides between parking it in the outbox and dropping it -- see
    ``send``'s ``queue_on_fail``. Never a resume.
    """
    errors: List[str] = []
    r = _deliver_uds(resolved, text)
    if r.get("ok"):
        return r
    errors.append(f"uds: {r.get('error', 'failed')}")
    r = _deliver_fifo(resolved, text)
    if r.get("ok"):
        return r
    errors.append(f"fifo: {r.get('error', 'failed')}")
    # Enforce the notification delivery class here, including old outbox rows
    # persisted with mode="send". Passing that mode through makes CCC queue
    # notices behind active Codex turns despite this chain being steer-class.
    r = _deliver_delegate(
        resolved, text, "steer", force_queue=False,
        delegate_timeout_s=delegate_timeout_s,
    )
    if r.get("ok"):
        return r
    errors.append(f"delegate: {r.get('error', 'failed')}")
    return {"ok": False, "busy": False, "notify": True,
            "error": "; ".join(errors)}


_COMMIT_COMPACT_OFFER_TIMEOUT_S = 10.0


def _offer_commit_compact(resolved: Dict[str, Any], text: str) -> Optional[Dict[str, Any]]:
    """Let CCC's commit-compaction trial take a Claude message first.

    CCC (preview flag ``commit_compact``, off by default) compacts a worker
    whose last turn committed with a large context before delivering the
    next message, and only accepts when it can own delivery safely. Returns
    a delivery result when CCC took the message, else None (deliver as
    usual). Any error also means None: the trial must never cost a message.
    """
    if resolved.get("engine") != "claude":
        return None
    base = _delegate_base()
    sid = str(resolved.get("session_id") or "")
    if not base or not sid:
        return None
    try:
        data = _post_json(
            base + "/api/commit-compact/offer",
            {"session_id": sid, "text": text},
            timeout_s=_COMMIT_COMPACT_OFFER_TIMEOUT_S,
        )
    except Exception:  # noqa: BLE001 - old CCC, CCC down, timeout: deliver as usual
        return None
    if isinstance(data, dict) and data.get("taken") is True:
        return {"ok": True, "transport": "commit_compact"}
    return None


def _deliver_unreceipted(
    resolved: Dict[str, Any], text: str, mode: str = "send",
    *, force_queue: bool = False, prefer_uds: bool = False,
    notify: bool = False,
    delegate_timeout_s: Optional[float] = None,
) -> Dict[str, Any]:
    errors: List[str] = []
    busy = False
    if resolved.get("remote_node"):
        # Another node's session: no local socket, FIFO, TTY or transcript can
        # reach it, so the delegate's federation proxy is the only transport.
        # A notice keeps its steer class (_deliver_notify) across the hop.
        return _deliver_delegate(
            resolved, text, "steer" if notify else mode,
            force_queue=force_queue and not notify,
            delegate_timeout_s=delegate_timeout_s,
        )
    if resolved.get("same_session") and resolved.get("engine") not in ("claude", "codex"):
        # The broker owns engine-specific settings and same-session delivery.
        # Legacy native fallbacks do not implement this takeover contract.
        return _deliver_delegate(resolved, text, mode, force_queue=False,
                                 delegate_timeout_s=delegate_timeout_s)
    if notify:
        return _deliver_notify(
            resolved, text, mode, force_queue=force_queue,
            delegate_timeout_s=delegate_timeout_s,
        )
    taken = _offer_commit_compact(resolved, text)
    if taken is not None:
        return taken
    if prefer_uds:
        r = _deliver_uds(resolved, text)
        if r.get("ok"):
            return r
        errors.append(f"uds: {r.get('error', 'failed')}")
    r = _deliver_fifo(resolved, text)
    if r.get("ok"):
        return r
    errors.append(f"fifo: {r.get('error', 'failed')}")
    if resolved.get("engine") == "claude":
        r = tty_mod.deliver_tty(resolved, text)
        if r.get("ok"):
            return r
        errors.append(f"tty: {r.get('error', 'failed')}")
    r = _deliver_resume(resolved, text)
    if r.get("ok"):
        return r
    if r.get("busy"):
        busy = True
    errors.append(f"resume: {r.get('error', 'failed')}")
    delegate_tried = False
    if (
        resolved.get("engine") == "codex"
        and _codex_delegate_first_enabled()
        and _delegate_base()
    ):
        delegate_tried = True
        r = _deliver_delegate(
            resolved, text, mode, force_queue=force_queue,
            delegate_timeout_s=delegate_timeout_s,
        )
        if r.get("ok") or r.get("delivery_uncertain"):
            return r
        errors.append(f"delegate: {r.get('error', 'failed')}")
        return {"ok": False, "busy": busy, "error": "; ".join(errors)}
    if resolved.get("engine") == "codex":
        r = _deliver_codex_app_server(resolved, text)
        if r.get("ok"):
            return r
        errors.append(f"codex: {r.get('error', 'failed')}")
    if resolved.get("engine") == "gemini":
        r = _deliver_gemini_resume(resolved, text)
        if r.get("ok"):
            return r
        errors.append(f"gemini: {r.get('error', 'failed')}")
    if resolved.get("engine") == "antigravity":
        r = _deliver_antigravity_language_server(resolved, text)
        if r.get("ok"):
            return r
        errors.append(f"antigravity: {r.get('error', 'failed')}")
    if not delegate_tried:
        r = _deliver_delegate(
            resolved, text, mode, force_queue=force_queue,
            delegate_timeout_s=delegate_timeout_s,
        )
        if r.get("ok") or r.get("delivery_uncertain"):
            return r
        errors.append(f"delegate: {r.get('error', 'failed')}")
    return {"ok": False, "busy": busy, "error": "; ".join(errors)}


# ----------------------------------------------------------------------- outbox
def _empty_outbox() -> Dict[str, Any]:
    return {"messages": []}


def _load_outbox() -> Dict[str, Any]:
    try:
        with open(_outbox_file(), "r") as f:
            data = json.load(f)
    except (OSError, json.JSONDecodeError):
        return _empty_outbox()
    if not isinstance(data, dict) or not isinstance(data.get("messages"), list):
        return _empty_outbox()
    return data


def _save_outbox(data: Dict[str, Any]) -> None:
    path = _outbox_file()
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = str(path) + ".tmp"
    with open(tmp, "w") as f:
        json.dump(data, f, indent=2)
    os.replace(tmp, path)


def _backoff_s(attempts: int) -> float:
    """Retry delay after ``attempts`` failed deliveries: 30 * 2^n, cap 600."""
    return float(min(BACKOFF_CAP_S, BACKOFF_BASE_S * (2 ** attempts)))


def outbox_add(
    to: str,
    text: str,
    mode: str = "send",
    error: str = "",
    delay_s: float = BACKOFF_BASE_S,
    ttl_s: Optional[float] = None,
    now: Optional[float] = None,
    engine: str = "",
    notify: bool = False,
    ticket_ref: str = "",
    ticket_session: str = "",
    dedupe_key: str = "",
    ticket_gen: Optional[int] = None,
    prefer_uds: bool = False,
    attr=None,
) -> Dict[str, Any]:
    """Append a pending message to the durable outbox. Locked + atomic.

    ``dedupe_key`` (WT-28): at most one live (non-dead, non-cancelled) row per
    key; a second call returns the existing row, and the delivery ledger is
    marked ``queued{msg_id}`` in the same lock. ``ticket_gen`` binds the row to
    the ticket's answer generation: the drain skips it once that gen is no
    longer current (R4-4).

    ``notify`` persists the event-notice delivery class so ``drain_outbox``
    retries it over the live-only chain instead of resuming the target.

    ``ticket_ref`` binds the message to a ticket (and ``ticket_session`` to
    the claim session it was addressed to): ``drain_outbox`` cancels it once
    that ticket closes or changes session instead of retrying it (WT-1)."""
    now = time.time() if now is None else float(now)
    msg = {
        "id": f"msg-{_uuid.uuid4().hex[:12]}",
        "to": str(to),
        "text": str(text),
        "mode": str(mode or "send"),
        "created_at": _iso(now),
        "attempts": 0,
        "next_attempt_at": _iso(now + delay_s),
        "last_error": str(error or ""),
        "status": "pending",
    }
    attr = attr or envelope.from_text(text) or envelope.make(to)
    msg.update(attr=attr, message_id=attr["message_id"])
    if ttl_s is not None:
        msg["expires_at"] = _iso(now + float(ttl_s))
    if engine:
        msg["engine"] = str(engine)
    if notify:
        msg["notify"] = True
    if prefer_uds:
        msg["prefer_uds"] = True
    if ticket_ref:
        msg["ticket"] = str(ticket_ref)
        msg["ticket_session"] = str(ticket_session or "")
    if ticket_gen is not None:
        msg["ticket_gen"] = int(ticket_gen)
    if dedupe_key:
        msg["dedupe_key"] = str(dedupe_key)
    with queue_mod._FileLock(_outbox_lock()):
        data = _load_outbox()
        if dedupe_key:
            for old in data["messages"]:
                if (old.get("dedupe_key") == dedupe_key
                        and old.get("status") not in ("dead", "cancelled")):
                    return old
        data["messages"].append(msg)
        _save_outbox(data)
        if dedupe_key:
            ledger = _load_ledger()
            ledger["entries"][str(dedupe_key)] = {
                "state": "queued", "msg_id": msg["id"], "at": _iso(now),
                "ref": str(ticket_ref or "")}
            _save_ledger(ledger)
    return msg


# --------------------------------------------------- delivery ledger (WT-28)
LEDGER_TTL_S = 7 * 24 * 3600
DEDUPE_LEASE_S = 120.0


def _load_ledger() -> Dict[str, Any]:
    try:
        with open(_ledger_file(), "r") as f:
            data = json.load(f)
    except (OSError, json.JSONDecodeError):
        return {"entries": {}}
    if not isinstance(data, dict) or not isinstance(data.get("entries"), dict):
        return {"entries": {}}
    return data


def _save_ledger(data: Dict[str, Any]) -> None:
    cutoff = time.time() - LEDGER_TTL_S
    data["entries"] = {k: v for k, v in data["entries"].items()
                       if _parse_iso(v.get("at")) >= cutoff}
    path = _ledger_file()
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = str(path) + ".tmp"
    with open(tmp, "w") as f:
        json.dump(data, f, indent=2)
    os.replace(tmp, path)


def ledger_reserve(key: str, ref: str = "", now: Optional[float] = None) -> Dict[str, Any]:
    """Durable dedupe (WT-28). ``{"action": ...}``: ``sent`` (already
    delivered), ``queued`` (a live outbox row holds it; ``msg_id``),
    ``in_flight`` (another caller holds a fresh reservation) or ``proceed``
    (reserved for this caller)."""
    now = time.time() if now is None else float(now)
    with queue_mod._FileLock(_outbox_lock()):
        ledger = _load_ledger()
        entry = ledger["entries"].get(key) or {}
        state = entry.get("state")
        if state == "sent":
            return {"action": "sent"}
        if state == "queued":
            row = next((m for m in _load_outbox()["messages"]
                        if str(m.get("id")) == str(entry.get("msg_id"))), None)
            if row is not None and row.get("status") not in ("dead", "cancelled"):
                return {"action": "queued", "msg_id": entry.get("msg_id")}
        if state == "reserved" and now - _parse_iso(entry.get("at")) < DEDUPE_LEASE_S:
            return {"action": "in_flight"}
        ledger["entries"][key] = {"state": "reserved", "at": _iso(now), "ref": ref}
        _save_ledger(ledger)
    return {"action": "proceed"}


def ledger_mark(key: str, state: str, msg_id: str = "") -> None:
    with queue_mod._FileLock(_outbox_lock()):
        ledger = _load_ledger()
        entry = dict(ledger["entries"].get(key) or {})
        entry.update(state=state, at=_iso(time.time()))
        if msg_id:
            entry["msg_id"] = msg_id
        ledger["entries"][key] = entry
        _save_ledger(ledger)


def ledger_release(key: str) -> None:
    """Drop a ``reserved`` entry after a failed attempt (never a sent/queued one)."""
    with queue_mod._FileLock(_outbox_lock()):
        ledger = _load_ledger()
        if (ledger["entries"].get(key) or {}).get("state") == "reserved":
            ledger["entries"].pop(key, None)
            _save_ledger(ledger)


def ledger_clear_ref(ref: str) -> None:
    with queue_mod._FileLock(_outbox_lock()):
        ledger = _load_ledger()
        kept = {k: v for k, v in ledger["entries"].items() if v.get("ref") != ref}
        if len(kept) != len(ledger["entries"]):
            ledger["entries"] = kept
            _save_ledger(ledger)


def outbox_row(msg_id: str) -> Optional[Dict[str, Any]]:
    """``{status, last_error}`` of one outbox row, or None when it is gone."""
    for m in _load_outbox()["messages"]:
        if str(m.get("id")) == str(msg_id):
            return {"status": m.get("status"), "last_error": m.get("last_error", "")}
    return None


def outbox_entry(msg_id: str) -> Optional[Dict[str, Any]]:
    """Resume-evidence view of one outbox row (WT-30): status, transport of the
    delivery, real delivery time and last error; None when the row is gone."""
    for m in _load_outbox()["messages"]:
        if str(m.get("id")) == str(msg_id):
            return {"status": m.get("status"), "last_error": m.get("last_error", ""),
                    "transport": str(m.get("transport") or ""),
                    "delivered_at": str(m.get("delivered_at") or "")}
    return None


def live_resume_child(sid: str) -> bool:
    """True when the resume ledger holds a still-running ``claude ... <sid>``
    child (pid alive and argv identity matches, as ``reap_resume_children``)."""
    if not sid:
        return False
    with queue_mod._FileLock(_resume_ledger_lock()):
        entries = _load_resume_ledger()
    for e in entries:
        if not isinstance(e, dict) or str(e.get("sid") or "") != sid:
            continue
        try:
            pid = int(e.get("pid") or 0)
        except (TypeError, ValueError):
            continue
        if pid <= 0:
            continue
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            continue
        except PermissionError:
            continue
        except OSError:
            return True
        cmd = _pid_command(pid)
        if "claude" in cmd and sid in cmd:
            return True
    return False


def outbox_cancel_ticket(ref: str, reason: str) -> List[str]:
    """Cancel pending generation-bound answer rows of ``ref`` (R4-4): the row
    is marked stale so the drain never retries it. A transport already started
    cannot be recalled (at-least-once)."""
    cancelled: List[str] = []
    with queue_mod._FileLock(_outbox_lock()):
        data = _load_outbox()
        for m in data["messages"]:
            if (m.get("ticket") == ref and m.get("ticket_gen") is not None
                    and m.get("status") == "pending"):
                m["status"] = "cancelled"
                m["last_error"] = reason
                cancelled.append(str(m.get("id")))
        if cancelled:
            _save_outbox(data)
    return cancelled


def outbox_list(status: Optional[str] = None) -> List[Dict[str, Any]]:
    msgs = _load_outbox()["messages"]
    if status:
        msgs = [m for m in msgs if m.get("status") == status]
    return msgs


def _reset_outbox_message(m: Dict[str, Any], now: float) -> Dict[str, Any]:
    m["attempts"] = 0
    m["status"] = "pending"
    m["next_attempt_at"] = _iso(now)
    m["last_error"] = ""
    m.pop("delivered_at", None)
    m.pop("expires_at", None)
    return m


def outbox_retry(message_id: str, now: Optional[float] = None) -> Dict[str, Any]:
    """Reset one outbox message so the next drain tick retries it now."""
    now = time.time() if now is None else float(now)
    target = str(message_id or "")
    with queue_mod._FileLock(_outbox_lock()):
        data = _load_outbox()
        for m in data["messages"]:
            if str(m.get("id")) == target:
                out = dict(_reset_outbox_message(m, now))
                _save_outbox(data)
                return out
    raise KeyError(target)


def outbox_retry_all_dead(now: Optional[float] = None) -> List[Dict[str, Any]]:
    """Reset every dead outbox message so drain retries them now."""
    now = time.time() if now is None else float(now)
    rows: List[Dict[str, Any]] = []
    with queue_mod._FileLock(_outbox_lock()):
        data = _load_outbox()
        for m in data["messages"]:
            if m.get("status") == "dead":
                rows.append(dict(_reset_outbox_message(m, now)))
        if rows:
            _save_outbox(data)
    return rows


def outbox_remove(message_id: str) -> bool:
    """Remove one outbox message by id."""
    target = str(message_id or "")
    with queue_mod._FileLock(_outbox_lock()):
        data = _load_outbox()
        kept = [m for m in data["messages"] if str(m.get("id")) != target]
        if len(kept) == len(data["messages"]):
            return False
        data["messages"] = kept
        _save_outbox(data)
    return True


def _ticket_stale_reason(m: Dict[str, Any]) -> str:
    """Why a ticket-bound outbox message must not be delivered, or "".

    Callers bind only messages sent while the ticket is ``in_progress``,
    addressed to the session that held it then. Once the ticket closes, or
    its claim is released or moves to another session, delivering it is at
    best noise and at worst tells a session to work a ticket it no longer
    owns -- and every retry re-injects it (WT-1; the 09-15 CCC inject
    circuit-breaker trips).
    A store read failure answers "": delivering as before beats dropping a
    human's answer on a transient error."""
    ref = str(m.get("ticket") or "")
    if not ref:
        return ""
    try:
        item = queue_mod.get(ref)
    except Exception:  # noqa: BLE001 - best-effort guard, never block delivery
        return ""
    if item is None:
        return ""
    status = str(item.get("status") or "")
    if status == "closed":
        return f"ticket {ref} closed"
    if status != "in_progress":
        # Released or reopened: the claim is gone even though reopen keeps
        # claimed_session_id as a `wt discuss` handle, so compare status too.
        return f"ticket {ref} released (now {status or 'unknown'})"
    bound = str(m.get("ticket_session") or "")
    current = str(item.get("claimed_session_id") or "")
    if bound and current != bound:
        return (f"ticket {ref} changed session "
                f"({bound[:8]} -> {current[:8] or 'unclaimed'})")
    if m.get("ticket_gen") is not None:
        # R4-4: an answer row is bound to the answer generation it carries; a
        # re-block or new answer moves the ticket on, even when the SAME
        # session is rebound (status and session above would still match).
        pa = item.get("pending_answer") or {}
        if int(pa.get("gen") or -1) != int(m["ticket_gen"]):
            return f"ticket {ref} answer gen {m['ticket_gen']} superseded"
    return ""


def _outbox_for_ref(m: Dict[str, Any], ref: str) -> bool:
    """Bound to ``ref``, or the wake sent to the worker its answer is held for."""
    return (str(m.get("ticket") or "") == ref
            or str(m.get("dedupe_key") or "").startswith(f"wake:{ref}:"))


def outbox_pending_for(ref: str) -> bool:
    return any(_outbox_for_ref(m, ref) for m in outbox_list(status="pending"))


def drain_outbox(now: Optional[float] = None, ref: str = "") -> Dict[str, List[str]]:
    """One daemon tick over the outbox: retry due pending messages.
    ``ref`` limits the pass to one ticket's messages.

    Delivery attempts run OUTSIDE the file lock (a delegate POST can take
    seconds), then results are folded back in under the lock. Backoff is
    30 * 2^attempts capped at 600s; after ``MAX_ATTEMPTS`` or TTL expiry a
    message goes ``dead`` and is logged as DEADMSG. A ticket-bound message
    whose ticket has closed or changed session goes ``cancelled`` without a
    delivery attempt (CANCELMSG). Returns id lists per outcome."""
    now = time.time() if now is None else float(now)
    with queue_mod._FileLock(_outbox_lock()):
        data = _load_outbox()
        pending = [m for m in data["messages"] if m.get("status") == "pending"
                   and (not ref or _outbox_for_ref(m, ref))]
        expired_ids = {
            str(m.get("id"))
            for m in pending
            if m.get("expires_at")
            and _parse_iso(m.get("expires_at")) <= now
        }
        due = [
            dict(m)
            for m in pending
            if str(m.get("id")) not in expired_ids
            and _parse_iso(m.get("next_attempt_at")) <= now
        ]
    result: Dict[str, List[str]] = {
        "delivered": [], "retried": [], "dead": [], "cancelled": [],
    }
    if not due and not expired_ids:
        return result
    outcomes: Dict[str, Dict[str, Any]] = {}
    stale: Dict[str, str] = {}
    writebacks: List[Tuple[str, str, str, str, str, str, str]] = []
    for m in due:
        reason = _ticket_stale_reason(m)
        if reason:
            stale[str(m.get("id"))] = reason
            continue
        try:
            # include_recent=False: the daemon tick must never enumerate the
            # transcript archive; outbox targets are already resolved sids
            # (or exact worker ids / names), so the window adds nothing here.
            resolved = resolve_target(str(m.get("to") or ""), include_recent=False)
            if m.get("engine"):
                resolved["engine"] = str(m["engine"])
            resolved["attr"] = envelope.relay(
                m.get("attr") or envelope.make(m.get("to", "")), "wt:outbox")
            # `notify` only when it is actually set: `deliver` is
            # monkeypatched by tests with the historical three-argument
            # signature, exactly as in `send`.
            extra = {"notify": True} if m.get("notify") else {}
            if m.get("prefer_uds"):
                extra["prefer_uds"] = True
            outcomes[str(m.get("id"))] = deliver(
                resolved, str(m.get("text") or ""), str(m.get("mode") or "send"),
                **extra,
            )
        except ValueError as e:
            outcomes[str(m.get("id"))] = {"ok": False, "error": str(e)}
    with queue_mod._FileLock(_outbox_lock()):
        data = _load_outbox()
        for m in data["messages"]:
            msg_id = str(m.get("id"))
            if msg_id in expired_ids and m.get("status") == "pending":
                m["status"] = "dead"
                m["last_error"] = "expired"
                result["dead"].append(msg_id)
                if m.get("ticket"):
                    writebacks.append((str(m["ticket"]), str(m.get("ticket_session") or ""),
                                       msg_id, "failed", "", "expired", ""))
                queue_mod._log(
                    "DEADMSG",
                    f"{m.get('id','?')} to {m.get('to','?')}: expired",
                )
                continue
            if msg_id in stale and m.get("status") == "pending":
                m["status"] = "cancelled"
                m["last_error"] = stale[msg_id]
                result["cancelled"].append(msg_id)
                queue_mod._log(
                    "CANCELMSG",
                    f"{m.get('id','?')} to {m.get('to','?')}: {stale[msg_id]}",
                )
                continue
            res = outcomes.get(str(m.get("id")))
            if res is None or m.get("status") != "pending":
                continue
            attempts = int(m.get("attempts", 0)) + 1
            m["attempts"] = attempts
            if res.get("ok"):
                m["status"] = "delivered"
                m["delivered_at"] = _iso(now)
                m["transport"] = str(res.get("transport") or "")
                m["last_error"] = ""
                result["delivered"].append(str(m["id"]))
                if m.get("ticket"):
                    writebacks.append((str(m["ticket"]), str(m.get("ticket_session") or ""),
                                       str(m["id"]), "running", m["transport"], "",
                                       m["delivered_at"]))
                if m.get("dedupe_key"):
                    ledger = _load_ledger()
                    ledger["entries"][str(m["dedupe_key"])] = {
                        "state": "sent", "at": _iso(now), "msg_id": str(m["id"]),
                        "ref": str(m.get("ticket") or "")}
                    _save_ledger(ledger)
                queue_mod._log(
                    "SEND",
                    f"{m.get('to','?')} via {res.get('transport','?')} "
                    f"(outbox, attempt {attempts}): {str(m.get('text',''))[:60]}",
                )
            else:
                m["last_error"] = str(res.get("error") or "delivery failed")
                if attempts >= MAX_ATTEMPTS:
                    m["status"] = "dead"
                    result["dead"].append(str(m["id"]))
                    if m.get("ticket"):
                        writebacks.append((str(m["ticket"]), str(m.get("ticket_session") or ""),
                                           str(m["id"]), "failed", "", m["last_error"], ""))
                    queue_mod._log(
                        "DEADMSG",
                        f"{m.get('id','?')} to {m.get('to','?')} after "
                        f"{attempts} attempts: {m['last_error'][:80]}",
                    )
                else:
                    m["next_attempt_at"] = _iso(now + _backoff_s(attempts))
                    result["retried"].append(str(m["id"]))
        _save_outbox(data)
    # Outside the outbox lock (no nested locks): push delivery / dead-letter
    # outcomes to the ticket's resume evidence (WT-30 R3). The sweep reads the
    # outbox row itself, so a lost write-back only leaves a stale state.
    for ref, sid, msg_id, state, transport, error, at in writebacks:
        try:
            queue_mod.set_resume_state(ref, sid, state, transport=transport, error=error,
                                       outbox_id=msg_id, at=at or None)
            queue_mod._log("RESUME", f"{ref} — " + (f"{transport or '?'} (outbox)" if state == "running"
                                                   else "failed (outbox dead)"))
        except Exception:  # noqa: BLE001
            pass
    return result


# ------------------------------------------------------------------------- send
def send(
    target: str,
    text: str,
    mode: str = "send",
    queue_on_fail: bool = True,
    ttl_s: Optional[float] = None,
    engine: str = "",
    force_queue: bool = False,
    prefer_uds: bool = False,
    notify: bool = False,
    delegate_timeout_s: Optional[float] = None,
    ticket_ref: str = "",
    ticket_session: str = "",
    live_only: bool = False,
    dedupe_key: str = "",
    ticket_gen: Optional[int] = None,
    start_new_if_needed: bool = False,
    same_session: bool = False,
    session_settings: Optional[Dict[str, Any]] = None,
    attr=None,
    _ledger_owned=False,
) -> Dict[str, Any]:
    """Resolve + deliver a message; on total delivery failure, park it in the
    outbox (unless ``queue_on_fail`` is False) for the daemon to retry.
    ``start_new_if_needed=True`` spawns a continuation session carrying the
    text instead of delivering when the target is large and cache-cold
    (``_continue_if_cold``), so a dormant 150K-token session is not woken
    just to read the message.
    ``live_only=True`` (WT-29) delivers only over UDS/FIFO to a running target
    and never parks, whatever ``queue_on_fail`` says.
    ``ticket_ref``/``ticket_session`` ride along onto the parked row so the
    daemon cancels it once the ticket closes or changes session.

    ``notify=True`` marks this as an event notice (``_deliver_notify``): live
    transports only, never a headless resume. The flag rides along into the
    outbox row so a parked notice keeps that guarantee when the daemon
    retries it later.

    Returns ``{"ok": True, "transport": ...}`` on delivery,
    ``{"ok": False, "queued": True, "id": ...}`` when parked, and
    ``{"ok": False, "error": ...}`` for unresolvable targets or when queueing
    is disabled."""
    attr = envelope.validate(attr) if attr is not None else envelope.make(target)
    text = envelope.carry(text, attr, app="wt")
    attribution_recorded = envelope.journal(attr, app="wt")
    try:
        resolved = resolve_target(target)
    except ValueError as e:
        if same_session and engine and target and not str(target).startswith('@'):
            # Canonical takeover identity was already observed; arbitrary
            # broker IDs need not look like a native UUID or worker name.
            resolved = dict(kind="session", session_id=str(target), engine=str(engine), worker=None)
        else:
            return {"ok": False, "error": str(e)}
    if same_session and engine and not str(target).startswith('@') and resolved.get('session_id') != str(target):
        # Opaque canonical IDs can collide with address-book names. Takeover
        # already resolved identity, so a second name lookup cannot redirect it.
        resolved = dict(kind="session", session_id=str(target), engine=str(engine), worker=None)
    if same_session and (start_new_if_needed or force_queue):
        return {"ok": False, "error": "same-session delivery cannot continue elsewhere or queue"}
    dedupe_key = dedupe_key or attr["message_id"]
    owns_ledger = envelope.enabled("wt") and not _ledger_owned
    if owns_ledger:
        reserved = ledger_reserve(dedupe_key, ref=ticket_ref)
        if reserved.get("action") == "sent":
            return {"ok": True, "deduped": True, "transport": "ledger", "message_id": attr["message_id"], "attribution_v": 1}
        if reserved.get("action") in ("queued", "in_flight"):
            return {"ok": False, "deduped": True, "queued": reserved["action"] == "queued", "in_flight": reserved["action"] == "in_flight", "id": reserved.get("msg_id"), "message_id": attr["message_id"], "attribution_v": 1}
    resolved["attr"] = attr
    if same_session:
        resolved["same_session"] = True
        resolved["session_settings"] = dict(session_settings or {})
    if engine:
        resolved["engine"] = str(engine)
    # Only pass force_queue when it is actually set: `deliver` is monkeypatched
    # by tests with the historical three-argument signature, and an unsolicited
    # keyword would break every one of them for no behavioural gain.
    extra = {"force_queue": True} if force_queue else {}
    if prefer_uds:
        extra["prefer_uds"] = True
    if notify:
        extra["notify"] = True
    if delegate_timeout_s is not None:
        extra["delegate_timeout_s"] = delegate_timeout_s
    if live_only:
        extra["live_only"] = True
        queue_on_fail = False
    result = (_continue_if_cold(resolved, text)
              if start_new_if_needed and not resolved.get("remote_node") else None)
    if result is None:
        result = deliver(resolved, text, mode, **extra)
    if same_session and result.get("delivery_uncertain"):
        if owns_ledger:
            ledger_mark(dedupe_key, "sent")
        return dict(result, queued=False)
    if result.get("ok"):
        out = {"ok": True, "transport": result.get("transport", "?"), "message_id": attr["message_id"], "attr": attr, "attribution_v": 1, "attribution_recorded": attribution_recorded}
        if result.get("new_session_id"):
            out["new_session_id"] = result["new_session_id"]
        if result.get("log"):
            out["log"] = result["log"]
        if result.get("turn_id"):
            out["turn_id"] = result["turn_id"]
        for key, value in result.items():
            if key.startswith("codex_") and value is not None:
                out[key] = value
        if result.get("receipt_id"):
            out["receipt_id"] = result["receipt_id"]
        queue_mod._log(
            "SEND", f"{target} via {out['transport']}: {str(text)[:60]}"
        )
        if owns_ledger:
            ledger_mark(dedupe_key, "sent")
        return out
    if not queue_on_fail:
        if owns_ledger:
            ledger_release(dedupe_key)
        return {"ok": False, "queued": False,
                "error": str(result.get("error") or "delivery failed")}
    delay = BUSY_HOLD_S if result.get("busy") else float(BACKOFF_BASE_S)
    to = str(resolved.get("session_id") or target)
    msg = outbox_add(
        to, text, mode=mode,
        error=str(result.get("error") or ""), delay_s=delay, ttl_s=ttl_s,
        engine=engine, notify=notify,
        ticket_ref=ticket_ref, ticket_session=ticket_session,
        attr=attr,
        **({"prefer_uds": True} if prefer_uds else {}),
        **({"dedupe_key": dedupe_key} if dedupe_key else {}),
        **({"ticket_gen": ticket_gen} if ticket_gen is not None else {}),
    )
    return {
        "ok": False,
        "queued": True,
        "id": msg["id"],
        "message_id": attr["message_id"], "attribution_v": 1,
        "busy": bool(result.get("busy")),
        "error": str(result.get("error") or "delivery failed"),
    }


# -------------------------------------------------------------------------- ask
def _feed_record(rec: Dict[str, Any], parts: List[str]) -> Tuple[bool, str]:
    """Fold one stream-json record into the accumulated answer.

    Returns ``(done, answer)``: done is True on a ``result`` event (prefer its
    non-empty ``result`` field, else the accumulated text) or on a terminal
    ``stop_reason``."""
    msg = rec.get("message") if isinstance(rec.get("message"), dict) else {}
    if rec.get("type") == "assistant":
        for block in (msg.get("content") or []):
            if isinstance(block, dict) and block.get("type") == "text":
                t = str(block.get("text") or "")
                if t:
                    parts.append(t)
    if rec.get("type") == "result":
        res = rec.get("result")
        if isinstance(res, str) and res.strip():
            return True, res
        return True, "\n".join(parts)
    if msg.get("stop_reason") in _TERMINAL_STOP_REASONS:
        return True, "\n".join(parts)
    return False, ""


def _await_reply(
    log_path: str, offset: int, deadline: float, source: str
) -> Dict[str, Any]:
    """Tail a stream-json log from ``offset``, polling every 0.2s, until a
    terminal record or the deadline. Only bytes appended after the snapshot
    are read, which is what correlates the reply to OUR message."""
    parts: List[str] = []
    buf = b""
    while True:
        try:
            size = os.path.getsize(log_path)
        except OSError:
            size = offset
        if size > offset:
            try:
                with open(log_path, "rb") as f:
                    f.seek(offset)
                    buf += f.read(size - offset)
                offset = size
            except OSError:
                pass
            while b"\n" in buf:
                line, buf = buf.split(b"\n", 1)
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except (json.JSONDecodeError, UnicodeDecodeError):
                    continue
                if not isinstance(rec, dict):
                    continue
                done, answer = _feed_record(rec, parts)
                if done:
                    return {"ok": True, "answer": answer, "source": source}
        if time.time() >= deadline:
            return {
                "ok": False,
                "error": "timeout",
                "partial": "\n".join(parts),
                "source": source,
            }
        time.sleep(0.2)


# --------------------------------------------------------------- CCC-1000
DELIVERY_VERBS = ("engine_default", "queue", "steer", "abort")
ON_BUSY_CHOICES = ("hold", "drop", "reject")

# Verb -> the legacy `mode` the adapters and the delegate already understand.
# `queue` rides on send + force_queue rather than a mode of its own, because
# `send_queue` is internal to CCC and is rejected on the wire.
_VERB_TO_MODE = {
    "engine_default": "send",
    "queue": "send",
    "steer": "steer",
}


def deliver_message(
    target: str,
    text: str,
    verb: str = "engine_default",
    *,
    on_busy: str = "hold",
    expire: Optional[float] = None,
    position: str = "back",
    await_reply: bool = False,
    abort_first: bool = False,
    timeout_ms: int = 30000,
    engine: str = "",
    delegate_timeout_s: Optional[float] = None,
    ticket_ref: str = "",
    ticket_session: str = "",
    dedupe_key: str = "",
    ticket_gen: Optional[int] = None,
    attr=None,
) -> Dict[str, Any]:
    """One delivery entry point for every WT caller (CCC-1000 Phase 3).

    WT grew four parallel delivery implementations -- ``send``, ``ask``,
    ``workers.notify_workers`` and ``workers._deliver_release_instruction`` --
    because ``mode`` could not express per-caller timing. Only ``send`` used
    the full adapter chain, so the other three silently lost every fallback.
    This function is the single path; callers declare intent as a verb and the
    orthogonal fields, and the transport is chosen for them.

    Named ``deliver_message`` rather than ``deliver`` because ``deliver`` is
    already the adapter chain over a *resolved* target and is monkeypatched by
    the snapshot tests; renaming it would be a gratuitous break.

    Verbs: ``engine_default`` (whatever the engine natively does -- the safe
    default), ``queue`` (after the turn ends), ``steer`` (at the next safe
    seam), ``abort`` (control: interrupt, deliver nothing).

    ``delegate_timeout_s`` caps how long the delegate adapter may block for
    this one call, overriding the (deliberately generous) global. Pass it when
    the call sits on a synchronous path and a slow delegate would be worse
    than no delivery at all.

    ``on_busy`` picks what happens when nothing can take the message now:
    ``hold`` parks it in the outbox for the daemon to retry (optionally with
    ``expire`` seconds of TTL), ``drop`` discards it, ``reject`` fails fast so
    the caller can react rather than waiting on a timeout it cannot see.

    ``ticket_ref`` (with the ``ticket_session`` it is addressed to) marks a
    held message as about that ticket, so the outbox cancels it rather than
    retrying once the ticket closes or changes session (WT-1).

    ``dedupe_key`` (WT-28) makes the call idempotent across retries and
    crashes through the durable delivery ledger: an already-sent key is not
    sent again, a key held by a live outbox row returns that row, and a fresh
    reservation elsewhere returns ``in_flight`` (try later). ``ticket_gen``
    binds a held row to the ticket's answer generation (R4-4).
    """
    attr = envelope.validate(attr) if attr is not None else envelope.make(target)
    dedupe_key = dedupe_key or attr["message_id"]
    verb = str(verb or "engine_default").strip().lower()
    if verb not in DELIVERY_VERBS:
        return {"ok": False, "error": f"unknown delivery verb: {verb!r}"}
    on_busy = str(on_busy or "hold").strip().lower()
    if on_busy not in ON_BUSY_CHOICES:
        return {"ok": False, "error": f"unknown on_busy: {on_busy!r}"}
    if verb == "abort":
        return _deliver_abort(target)
    if abort_first:
        _deliver_abort(target)
    if await_reply:
        # ask() owns the reply-correlation protocol; nothing else here does.
        return ask(target, text, timeout_ms=timeout_ms, attr=attr)
    send_kwargs: Dict[str, Any] = {"attr": attr, "_ledger_owned": True} if envelope.enabled("wt") else {}
    if delegate_timeout_s is not None:
        send_kwargs["delegate_timeout_s"] = delegate_timeout_s
    if ticket_ref:
        send_kwargs["ticket_ref"] = ticket_ref
        send_kwargs["ticket_session"] = ticket_session
    if ticket_gen is not None:
        send_kwargs["ticket_gen"] = ticket_gen
    if dedupe_key:
        reserved = ledger_reserve(dedupe_key, ref=ticket_ref)
        act = reserved.get("action")
        if act == "sent":
            return {"ok": True, "deduped": True, "transport": "ledger", "verb": verb}
        if act == "queued":
            return {"ok": False, "queued": True, "deduped": True,
                    "id": reserved.get("msg_id"), "verb": verb}
        if act == "in_flight":
            return {"ok": False, "deduped": True, "in_flight": True, "verb": verb,
                    "error": "delivery in flight elsewhere"}
        send_kwargs["dedupe_key"] = dedupe_key
    try:
        result = _deliver_message_send(target, text, verb, on_busy, expire, engine,
                                       position, send_kwargs)
    except Exception:
        if dedupe_key:
            ledger_release(dedupe_key)
        raise
    if dedupe_key:
        if result.get("ok"):
            ledger_mark(dedupe_key, "sent")
        elif not result.get("queued"):
            ledger_release(dedupe_key)
    if not result.get("ok") and on_busy == "drop":
        return {"ok": False, "dropped": True,
                "error": str(result.get("error") or "delivery failed")}
    result.setdefault("verb", verb)
    return result


def _deliver_message_send(target, text, verb, on_busy, expire, engine, position,
                          send_kwargs) -> Dict[str, Any]:
    result = send(
        target,
        text,
        mode=_VERB_TO_MODE[verb],
        queue_on_fail=(on_busy == "hold"),
        ttl_s=expire,
        engine=engine,
        force_queue=(verb == "queue" or position == "front"),
        prefer_uds=(verb == "steer"),
        **send_kwargs,
    )
    return result


def _deliver_abort(target: str) -> Dict[str, Any]:
    """Control verb: interrupt the target's turn, deliver nothing (D3).

    Routed through the delegate's ``/api/inject-esc``, which predates the
    CCC-1000 verb vocabulary, so this works against an un-upgraded CCC too.
    """
    base = _delegate_base()
    if not base:
        return {"ok": False, "error": "abort needs a delegate; none configured"}
    try:
        resolved = resolve_target(target)
    except ValueError as e:
        return {"ok": False, "error": str(e)}
    sid = str(resolved.get("session_id") or "")
    if not sid:
        return {"ok": False, "error": "abort needs a session_id"}
    try:
        data = _post_json(base + "/api/inject-esc", {"session_id": sid}, timeout_s=5)
    except Exception as e:  # noqa: BLE001 - transport failure is a failed abort
        return {"ok": False, "error": f"abort: {e}"}
    if data.get("ok") is False:
        return {"ok": False, "error": str(data.get("error") or "abort rejected")}
    return {"ok": True, "verb": "abort", "transport": "delegate-esc",
            "aborted": True, "effect": "aborted"}


def ask(target: str, text: str, timeout_ms: int = 30000, *, attr=None) -> Dict[str, Any]:
    """Send a question and wait for the answer.

    fifo path: snapshot the live worker's log size, deliver over the FIFO,
    tail only the new bytes. resume path: same, tailing the fresh msg-*.log.
    delegate path: pass through to the delegate's ``/api/ask``. On deadline:
    ``{"ok": False, "error": "timeout", "partial": <accumulated text>}``."""
    attr = envelope.validate(attr) if attr is not None else envelope.make(target)
    text = envelope.carry(text, attr, app="wt")
    envelope.journal(attr, app="wt", event="ask")
    try:
        resolved = resolve_target(target)
    except ValueError as e:
        return {"ok": False, "error": str(e), "source": "resolve"}
    deadline = time.time() + max(0.1, timeout_ms / 1000.0)

    w = resolved.get("worker") or {}
    log = str(w.get("log") or "")
    if w.get("fifo") and log and os.path.exists(log):
        offset = os.path.getsize(log)
        if workers.write_to_worker_fifo(str(w["fifo"]), text):
            queue_mod._log("ASK", f"{target} via fifo: {str(text)[:60]}")
            return _await_reply(log, offset, deadline, source="fifo")

    engine = str(resolved.get("engine") or "claude")
    resume_error = "resume unavailable"
    if engine != "codex":
        r = _deliver_resume(resolved, text)
        if r.get("ok"):
            queue_mod._log("ASK", f"{target} via resume: {str(text)[:60]}")
            return _await_reply(str(r.get("log") or ""), 0, deadline, source="resume")
        resume_error = str(r.get("error") or resume_error)

    base = _delegate_base()
    sid = str(resolved.get("session_id") or "")
    if base and sid:
        try:
            data = _post_json(
                base + "/api/ask",
                {"session_id": sid, "text": text, "timeout_ms": timeout_ms, **({"attr": attr, "idempotency_key": attr["message_id"]} if envelope.enabled("wt") else {})},
                timeout_s=timeout_ms / 1000.0 + 5,
            )
        except Exception as e:  # noqa: BLE001 - report, do not raise out of ask
            return {"ok": False, "error": f"delegate ask failed: {e}",
                    "source": "delegate"}
        out: Dict[str, Any] = dict(data)
        out.setdefault("ok", False)
        out["source"] = "delegate"
        if out.get("ok"):
            queue_mod._log("ASK", f"{target} via delegate: {str(text)[:60]}")
        return out

    if engine == "codex":
        return {
            "ok": False,
            "error": "ask is unsupported for standalone Codex targets; "
                     "configure a delegate/broker",
            "source": "unsupported",
            "engine": "codex",
        }

    return {"ok": False, "error": resume_error, "source": "none"}
