#!/usr/bin/env python3
# Copyright (c) 2026 Amir Fish. All rights reserved.
# SPDX-License-Identifier: LicenseRef-WatchTower-Software-License

"""Spawn and track WatchTower workers.

A *worker* is a subprocess running an agent CLI (``claude`` or ``codex``) with a
canonical drain goal: claim the oldest open ticket in a queue, do the work,
close it, repeat until the queue is empty. The worker claims under its own id so
the queue's progress signal (closes) reflects real draining.

We track the workers THIS WatchTower CLI started in ``~/.watchtower/workers.json``
so ``wt workers`` can report PID + queue. Liveness here is process-level
(``os.kill(pid, 0)``) — distinct from the queue's stuck signal, which is pure
queue ground-truth.
"""

from __future__ import annotations

import json
import glob as _glob
import hashlib
import os
import re
import select
import shlex
import shutil
import stat
import subprocess
import sys
import time
import uuid
from contextlib import ExitStack, contextmanager, nullcontext
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

from . import origins, antigravity_accounts

try:
    import fcntl
except ImportError:  # pragma: no cover - Windows fallback
    fcntl = None

WORKERS_FILE = Path(
    os.environ.get("WATCHTOWER_WORKERS_FILE")
    or (Path.home() / ".watchtower" / "workers.json")
)

STOP_SIGNALS_DIR = Path(
    os.environ.get("WATCHTOWER_STOP_SIGNALS_DIR")
    or (Path.home() / ".watchtower" / "stop-signals")
)

# Persistent, append-only ledger of every cloud session_id a WatchTower worker
# has ever used. workers.json PRUNES dead workers, so once a worker is reaped its
# session_id is lost from that store. CCC needs the historical set to hide *past*
# worker sessions from its Current-sessions list (a reaped worker leaves a dead
# session behind). This ledger survives pruning. Shape: {"session_ids": [...]}.
WORKER_SESSIONS_FILE = Path(
    os.environ.get("WATCHTOWER_WORKER_SESSIONS_FILE")
    or (Path.home() / ".watchtower" / "worker-sessions.json")
)

# Persistent, append-only ledger of every worker_id WatchTower has ever spawned.
# workers.json prunes a dead worker's record on the very next read (list_workers
# defaults to prune=True, and nearly every routine read -- `wt status`, the
# dashboard poll -- uses that default), often within seconds of it dying. That
# race meant requeue_orphaned_tickets, which only reopens a ticket when its
# claimant is a *known* spawned worker (to avoid double-working a still-live
# session per OPS-104), almost never saw the dead worker in time and left the
# ticket orphaned in_progress forever. This ledger survives pruning so that
# check still has the evidence it needs. Shape: {"worker_ids": [...]}.
WORKER_IDS_FILE = Path(
    os.environ.get("WATCHTOWER_WORKER_IDS_FILE")
    or (Path.home() / ".watchtower" / "worker-ids.json")
)

# Tracks short-lived worker launch failures (quota/auth/API/missing binary) so
# the reconciler does not create a new cloud session every tick while the engine
# is unavailable.
LAUNCH_FAILURES_FILE = Path(
    os.environ.get("WATCHTOWER_LAUNCH_FAILURES_FILE")
    or (Path.home() / ".watchtower" / "launch-failures.json")
)

# Cap to avoid unbounded growth; oldest entries are dropped first.
_WORKER_SESSIONS_CAP = 500
_WORKER_IDS_CAP = 500

_LAUNCH_FAILURE_GRACE_S = float(
    os.environ.get("WATCHTOWER_LAUNCH_FAILURE_GRACE_S", "6")
)
_LAUNCH_FAILURE_DEFAULT_COOLDOWN_S = float(
    os.environ.get("WATCHTOWER_LAUNCH_FAILURE_COOLDOWN_S", "300")
)
# Consecutive failures double the cooldown, up to this ceiling. Providers often
# refuse for far longer than the default 5 minutes without saying until when --
# kimi's billing-cycle 403 carries no reset timestamp at all, so _parse_usage_
# retry_at returns None and every queue still on that engine re-spawns into the
# same wall every 5 minutes for the rest of the cycle.
_LAUNCH_FAILURE_MAX_COOLDOWN_S = float(
    os.environ.get("WATCHTOWER_LAUNCH_FAILURE_MAX_COOLDOWN_S", "3600")
)
# How long a failure record keeps counting toward the streak after it expires.
# Also how long an expired record is kept before being dropped entirely.
_LAUNCH_FAILURE_STREAK_WINDOW_S = float(
    os.environ.get("WATCHTOWER_LAUNCH_FAILURE_STREAK_WINDOW_S", "21600")
)
# Bounds on the prune-time post-mortem (see _postmortem_launch_failure). A real
# launch failure dies young and writes a handful of lines; these two ceilings
# keep the classifier away from the logs of workers that actually ran, whose
# ticket text can easily contain phrases like "usage limit".
_LAUNCH_POSTMORTEM_MAX_AGE_S = float(
    os.environ.get("WATCHTOWER_LAUNCH_POSTMORTEM_MAX_AGE_S", "900")
)
_LAUNCH_POSTMORTEM_MAX_LOG_BYTES = int(
    os.environ.get("WATCHTOWER_LAUNCH_POSTMORTEM_MAX_LOG_BYTES", "65536")
)
# Consecutive immediate deaths before the spawn-then-die loop stops being a
# private matter between the reconciler and its log: at this streak WatchTower
# files a ticket about itself and, if the engine can be swapped, swaps it.
# Three is one escalated cooldown past the default -- long enough that a single
# transient 503 never trips it, short enough that the loop is caught in minutes
# rather than the five days it took on hermes INTAKE (WATCHTOWER-29).
_LAUNCH_FAILURE_ALERT_STREAK = int(
    os.environ.get("WATCHTOWER_LAUNCH_FAILURE_ALERT_STREAK", "3")
)
# Where the self-report lands. Unset means "an OPS queue if this fleet has one,
# otherwise the affected queue itself" -- filing into the broken queue is still
# worth doing, because the ticket is what makes the outage visible on the
# dashboard and in `wt status` instead of only in a log nobody tails.
_LAUNCH_FAILURE_ALERT_QUEUE = os.environ.get(
    "WATCHTOWER_LAUNCH_FAILURE_ALERT_QUEUE", ""
)

# Shared, queue-agnostic runbook (WT-101): DRAIN_GOAL_TEMPLATE keeps only a
# one-line trigger for the Resume Check / Idle Protocol steps; the how-to
# lives in docs/worker-runbook.md so the spawn prompt itself stays lean. Path
# is absolute and independent of {repo} -- the runbook ships with the wt
# package, not with whatever repo a given queue's tickets live in.
_WORKER_RUNBOOK_PATH = Path(__file__).resolve().parent.parent / "docs" / "worker-runbook.md"
# A pip install lays the package in site-packages WITHOUT docs/, so the path
# above only resolves in a repo checkout. Workers handed a dead path burn
# approval prompts probing for the file (observed: a default-policy Codex
# turn hung on `cat <dead path>`, then on a fallback fetch); point them at
# the canonical published copy instead.
_WORKER_RUNBOOK_URL = (
    "https://raw.githubusercontent.com/amirfish1/watchtower/main/docs/worker-runbook.md"
)


def _worker_runbook_ref() -> str:
    """Where a spawned worker should read the shared runbook: the local file
    when it exists, else the published URL (fetch it)."""
    try:
        if _WORKER_RUNBOOK_PATH.is_file():
            return str(_WORKER_RUNBOOK_PATH)
    except OSError:
        pass
    return _WORKER_RUNBOOK_URL


def _codex_spawn_home(engine: str, session_id: str = "") -> str:
    """CODEX_HOME for a Codex spawn: a resumed session stays in the home that
    holds it; a fresh one uses the account CCC picked for workers. "" means
    inherit the default."""
    if str(engine or "").lower() != "codex":
        return ""
    from . import config
    try:
        home = (config.codex_home_for_session(session_id) if session_id
                else config.codex_worker_home())
        if home is None or home.resolve() == config.codex_default_home().resolve():
            return ""
        return str(home)
    except OSError:
        return ""


def _claude_login_present() -> bool:
    """True when Claude Code on this machine is signed in to an account."""
    if os.environ.get("CLAUDE_CODE_OAUTH_TOKEN"):
        return True
    custom = os.environ.get("CLAUDE_CONFIG_DIR")
    home = Path(custom) if custom else Path.home() / ".claude"
    settings = home / ".claude.json" if custom else Path.home() / ".claude.json"
    for path, key in ((home / ".credentials.json", "claudeAiOauth"),
                      (settings, "oauthAccount")):
        try:
            if json.loads(path.read_text(encoding="utf-8")).get(key):
                return True
        except (OSError, ValueError, AttributeError):
            continue
    return False


def claude_login_env(env: Dict[str, str], engine: str = "claude") -> Dict[str, str]:
    """Drop a caller's ``ANTHROPIC_API_KEY`` from a Claude child's environment.

    Claude Code prefers that variable over the signed-in account, so a script
    that sourced an app's ``.env`` before running ``wt`` billed the session to
    the app's key (WT-203). Kept when nothing is signed in, or when
    ``ANTHROPIC_BASE_URL`` names a gateway: there the key is the setup."""
    if (engine == "claude" and env.get("ANTHROPIC_API_KEY")
            and not env.get("ANTHROPIC_BASE_URL") and _claude_login_present()):
        env = dict(env)
        env.pop("ANTHROPIC_API_KEY")
    return env


def user_bin_env(env: Dict[str, str]) -> Dict[str, str]:
    """Add ``~/.local/bin`` to the end of a session's PATH when it is missing.

    A session is spawned by whoever runs `wt`, not only the daemon. A service
    with a narrow PATH (the EVE gateway filing a ticket) passed that PATH to
    the worker it started, and to every worker that one started, so `ccc`,
    `desk` and `q-next` were not found. Last, so every command the caller
    could already find still resolves to the same file.
    ``WT_USER_BIN`` replaces the folder; the test sandbox uses it to
    keep the real CLIs out of reach."""
    user_bin = os.path.expanduser(env.get("WT_USER_BIN") or "~/.local/bin")
    parts = [p for p in env.get("PATH", "").split(os.pathsep) if p]
    if user_bin in parts or not os.path.isdir(user_bin):
        return env
    return dict(env, PATH=os.pathsep.join((parts or os.defpath.split(os.pathsep)) + [user_bin]))


def _spawn_env(worker_id: str = "", verify: bool = False, *, session_id: str = "",
               ref: str = "", queue: str = "", role: str = "",
               codex_home: str = "", engine: str = "",
               antigravity_account_id: str = "") -> Dict[str, str]:
    """Environment for a spawned worker subprocess.

    The child inherits the parent's environment so legitimate overrides
    (binary paths, etc.) are preserved, plus ``WT_WORKER_COMMIT=1`` (VM-NEXT-8):
    a marker a VM-side pre-commit hook can check to tell "a WatchTower worker
    committed as part of its job" apart from "a human ran git commit over
    SSH", since both run as the same OS user and same command. Every worker
    spawn path (spawn_workers, spawn_run_once_worker, spawn_adhoc) funnels
    through this one function, so the marker is set exactly once, everywhere
    a worker subprocess is created.

    When the parent is running under pytest, all ``WATCHTOWER_*`` environment
    variables are stripped so the worker does not inherit pytest sandbox
    variables that point at temporary test files and operate against test
    fixture state (OPS-544).

    WT-23: ``WT_WORKER_ID`` names the spawned session and ``WT_VERIFY=1`` marks
    a verifier, so a repo's scripts can refuse to run paid-API / customer-message
    side effects when loaded by a verifier. Stale values inherited from the
    spawner are always cleared first.
    """
    env = os.environ.copy()
    if "PYTEST_CURRENT_TEST" in os.environ:
        for key in list(env):
            if key.startswith("WATCHTOWER_"):
                env.pop(key, None)
    # These name the session that runs `wt`, i.e. the *spawner* -- never the
    # worker. Claude and Codex overwrite them with their own ids at startup,
    # but engines that set neither (devin) inherited the spawner's, so their
    # `wt claim` recorded the spawner's session as claimed_session_id and a
    # later `wt answer` was delivered to the wrong session (CCC-1153).
    for key in ("CLAUDE_CODE_SESSION_ID", "CODEX_THREAD_ID", "WT_GROK_SESSION_ID",
                "WT_MESSAGE_ENVELOPE"):
        env.pop(key, None)
    env["WT_WORKER_COMMIT"] = "1"
    # WT-61: a sandboxed codex worker gets an isolated store, never the real one.
    if engine == "codex" and queue:
        from . import config as _cfg
        if _cfg.codex_sandbox(queue) == "workspace-write":
            env.update(codex_sandbox_env(queue))
    # Which Codex account (subscription) the worker runs on: its CLI home.
    if codex_home:
        env["CODEX_HOME"] = codex_home
    env.pop("WT_VERIFY", None)
    env.pop("WT_WORKER_ID", None)
    if worker_id:
        env["WT_WORKER_ID"] = worker_id
    if verify:
        env["WT_VERIFY"] = "1"
    # WT-27: origin markers. A process started inside this session (a probe, a
    # test, a helper) reads them via origins.env_parent so its own session can
    # be badged in CCC with this worker/ticket/role. Stale values never leak.
    for key in (origins.ENV_SESSION, origins.ENV_REF, origins.ENV_QUEUE, origins.ENV_ROLE):
        env.pop(key, None)
    for key, val in ((origins.ENV_SESSION, session_id), (origins.ENV_REF, ref),
                     (origins.ENV_QUEUE, queue), (origins.ENV_ROLE, role)):
        if val:
            env[key] = val
    # Commit attribution: distinct from interactive Hermes on this VM
    # (`Amir Fish (hermes)` / Agent-Machine: hermes).
    env["GIT_AUTHOR_NAME"] = "Amir Fish (watchtower)"
    env["GIT_COMMITTER_NAME"] = "Amir Fish (watchtower)"
    env["AGENT_MACHINE"] = "watchtower"
    # Claude honors CLAUDE_CODE_AUTO_COMPACT_WINDOW; a daemon not started by
    # CCC would not carry it, so every spawn gets CCC's worker threshold
    # unless the operator already set one.
    from . import config as _config
    compact = _config.worker_auto_compact_tokens()
    if compact > 0:
        env.setdefault("CLAUDE_CODE_AUTO_COMPACT_WINDOW", str(compact))
    if engine == "antigravity":
        account = antigravity_account_id or (antigravity_accounts.session_account(session_id)
                                             if session_id else antigravity_accounts.worker_account())
        env = antigravity_accounts.launch_env(account, env)
    return user_bin_env(claude_login_env(env, engine))


# Codex approval/sandbox policy is per-turn, not per-thread: the spawn's
# --dangerously-bypass-approvals-and-sandbox does NOT carry over to turns
# other clients start on the same thread (desktop
# takeovers). Such a turn runs workspace-write with on-request approvals, and
# its first `wt` command -- which writes ~/.watchtower, outside any repo
# workspace -- hangs on an approval prompt no headless worker can answer
# (observed: a goal-continuation turn stalled 60 minutes on `wt claim`).
# Codex's user execpolicy is the scoped fix: an allow rule for `wt`
# auto-approves exactly those commands in every turn, full-auto or not.
_CODEX_EXECPOLICY_RULE = 'prefix_rule(pattern=["wt"], decision="allow")'


class CodexSandboxError(RuntimeError):
    """The queue's Codex sandbox policy cannot be applied; the spawn must fail
    closed rather than fall back to danger-full-access."""


def codex_sandbox_env(queue: str) -> Dict[str, str]:
    from . import config as _cfg
    store = _cfg.codex_sandbox_store(queue)
    return {
        "WATCHTOWER_STORE": str(store / "queue.db"),
        "WATCHTOWER_ACTIVITY_LOG": str(store / "activity.log"),
        "WATCHTOWER_OUTBOX_FILE": str(store / "outbox.json"),
        "WATCHTOWER_AGENTS_FILE": str(store / "agents.json"),
        "WATCHTOWER_DELIVERIES_FILE": str(store / "deliveries.json"),
    }


def codex_sandbox_args(queue: str, repo_path: str) -> List[str]:
    """Codex CLI args for the ``workspace-write`` policy: no tool network, and
    only ``repo_path`` and the isolated store writable (TMPDIR and /tmp are
    excluded). Raises CodexSandboxError when the policy cannot be satisfied."""
    from . import config as _cfg
    if not repo_path or not Path(repo_path).is_dir():
        raise CodexSandboxError(
            f"codex sandbox for {queue}: workspace {repo_path!r} is not a directory")
    store = _cfg.codex_sandbox_store(queue)
    try:
        store.mkdir(parents=True, exist_ok=True)
        probe = store / ".write-probe"
        probe.write_text("ok")
        probe.unlink()
    except OSError as e:
        raise CodexSandboxError(
            f"codex sandbox for {queue}: isolated store {store} is not writable: {e}")
    roots = json.dumps([str(Path(repo_path).resolve()), str(store.resolve())])
    return [
        "--sandbox", "workspace-write",
        "-c", "sandbox_workspace_write.network_access=false",
        "-c", f"sandbox_workspace_write.writable_roots={roots}",
        "-c", "sandbox_workspace_write.exclude_tmpdir_env_var=true",
        "-c", "sandbox_workspace_write.exclude_slash_tmp=true",
        "-c", 'approval_policy="never"',
    ]


def ensure_codex_wt_execpolicy(codex_home: Optional[Path] = None) -> bool:
    """Idempotently allow `wt` in Codex's user execpolicy (`$CODEX_HOME/rules`).

    Writes a WatchTower-owned ``watchtower.rules`` file next to Codex's own
    ``default.rules``. No-op when Codex isn't set up (no home dir), when the
    rule is already present, or on any OS error -- never raises. Returns True
    when the rule is in place."""
    codex_home = Path(codex_home) if codex_home else Path(
        os.environ.get("CODEX_HOME") or (Path.home() / ".codex"))
    try:
        if not codex_home.is_dir():
            return False
        rules_dir = codex_home / "rules"
        rules_path = rules_dir / "watchtower.rules"
        if rules_path.is_file() and _CODEX_EXECPOLICY_RULE in rules_path.read_text(
            encoding="utf-8"
        ):
            return True
        rules_dir.mkdir(mode=0o700, exist_ok=True)
        rules_path.write_text(
            "# Managed by WatchTower (workers.ensure_codex_wt_execpolicy).\n"
            "# Default-policy Codex turns (e.g. desktop takeovers,\n"
            "# which do not inherit a spawn's full-auto policy) would\n"
            "# otherwise hang on an approval prompt for WatchTower queue\n"
            "# commands.\n"
            + _CODEX_EXECPOLICY_RULE + "\n",
            encoding="utf-8",
        )
        return True
    except OSError:
        return False

# Drain goal adapted from CCC's docs/ux-fixes-worker-brief.md canonical /goal.
# Generalized: no CCC paths, no shared-clone assumptions. The worker drains one
# queue via the `wt` CLI it was spawned by. Claude waits warm on its FIFO when
# empty; Codex completes the drain goal and exits because it has no live input.
CLAUDE_IDLE_CONTRACT = (
    "An idle worker may later be released from queue staffing. "
    "Do NOT poll, do NOT sleep-loop, and do NOT exit the process on your own -- "
    "your stdin is a live input channel: when a new ticket is filed, a fresh "
    "instruction message arrives and you resume automatically with your full "
    "warm context. Ending your turn on an empty queue is correct -- the next "
    "message wakes you. "
)

CODEX_IDLE_CONTRACT = (
    "Do NOT poll or sleep-loop. After the idle audit, end your turn and exit "
    "immediately. This is a one-shot run; do not wait for a wake message. "
    "Do NOT create, update, complete, or clear a native Codex thread goal: "
    "a goal makes Codex auto-continue after you stop. "
)

CLAUDE_RESUME_CONTRACT = (
    "RESUME CHECK: whenever you wake and your warm context says you were "
    "mid-work on a ticket, follow the Resume Check protocol in {runbook} "
    "before you edit, commit, or close anything -- skipping this is how the "
    "same ticket gets fixed and committed twice. "
)

CODEX_RESUME_CONTRACT = (
    "RESUME CHECK: if this Codex run starts with context indicating you were "
    "mid-work on a ticket, follow the Resume Check protocol in {runbook} before "
    "you edit, commit, or close anything -- skipping this is how the same "
    "ticket gets fixed and committed twice. "
)

KIMI_IDLE_CONTRACT = (
    "Do NOT poll or sleep-loop. After the idle audit, end your turn and exit "
    "immediately. This is a one-shot run (kimi -p); do not wait for a wake "
    "message. "
)

DEVIN_IDLE_CONTRACT = (
    "Do NOT poll or sleep-loop. After the idle audit, end your turn and exit "
    "immediately. This is a one-shot run (devin -p); do not wait for a wake "
    "message. "
)

GROK_IDLE_CONTRACT = (
    "Do NOT poll or sleep-loop. After the idle audit, end your turn and exit "
    "immediately. This is a one-shot run (grok); do not wait for a wake message. "
)

KIMI_RESUME_CONTRACT = (
    "RESUME CHECK: if this run starts with context indicating you were "
    "mid-work on a ticket, follow the Resume Check protocol in {runbook} before "
    "you edit, commit, or close anything -- skipping this is how the same "
    "ticket gets fixed and committed twice. "
)

DEVIN_IDLE_CONTRACT = (
    "Do NOT poll or sleep-loop. After the idle audit, end your turn and exit "
    "immediately. This is a one-shot run (devin -p); do not wait for a wake "
    "message. "
)

DEVIN_RESUME_CONTRACT = (
    "RESUME CHECK: if this run starts with context indicating you were "
    "mid-work on a ticket, follow the Resume Check protocol in {runbook} before "
    "you edit, commit, or close anything -- skipping this is how the same "
    "ticket gets fixed and committed twice. "
)

# Injected into both goal templates (WATCHTOWER-28). A session transcript
# shows the raw `wt claim` JSON and then jumps straight into tool calls, so a
# human skimming it cannot tell what the worker is actually working on. Have
# the worker say it in its own words, in prose, right after the claim.
# No braces: safe for the templates' .format() calls.
ANNOUNCE_TICKET = (
    "ANNOUNCE THE TICKET: immediately after a successful claim, before you "
    "read code or run any other command, write one short plain-language "
    "paragraph (2-3 sentences) saying which ref you claimed and what it is "
    "asking for, in your own words. A human skimming your session transcript "
    "should learn what you are working on from that line alone -- do not make "
    "them read the claim JSON. "
)

# Style contract for the mandatory close --summary, injected into both goal
# templates. No braces: safe for the templates' .format() calls.
# Shared with handoff prompts. The question stays first for compact list rows.
OWNER_BRIEF_GUIDANCE = (
    "For an owner decision, write the decision brief yourself when you block. "
    "Check the original request, history, latest directions and current evidence first. "
    "Put the entire brief in --question, under 4000 characters, in plain language. "
    "Start with the one concrete question and any required question tag. "
    "Then use these exact labels, one per line, with a short answer after each:\n"
    "What happened: original request, material progress and evidence\n"
    "Last word: latest relevant owner and customer directions with dates and channel when known\n"
    "Why blocked: cite the source and scope of the restriction or the precise unresolved decision\n"
    "Recommendation: concrete next action and criteria\n"
    "Why not: strongest argument against it\n"
    "Confidence: 0 to 1 for the recommendation and why\n"
    "Time relevance: 0 to 1 based on current evidence and why, never age alone\n"
    "Impact and risk: rate scope and risk separately L/M/H with reasons\n"
    "Your call: exact reply options or information needed\n"
    "Say unknown when unsupported. Preserve holds, omit secrets, and keep any required "
    "pitch or approval details. Scores grant no authority. "
)

# Every `wt block` says who it waits on, so the owner's list holds only what
# needs the owner. Wording only: it grants nothing. No braces (see above).
WAIT_TARGET_CONTRACT = (
    "For a machine-filed private live check only, verify the records and later directions. "
    "If fully resolved with no reply, change or follow-up owed, including an exploratory suggestion, "
    "use wt close REF --worker WORKER --no-code --summary 'Private check complete REQ-xxxxxx. "
    "No reply owed. FINDINGS' with the real request ID and evidence. Do not ask for private closure. "
    "Never use this for customer delivery or an unresolved commitment. "
    "WAIT TARGET: every `wt block` names who it waits on with `--wait-on`: "
    "`owner` for a decision only the owner can make; `external --wait-actor "
    "NAME` for a named human client, staff member or vendor. Worker waits "
    "and text-only dependency blocks are forbidden. Do the work yourself; "
    "for another ticket, use `wt edit REF --after DEP` "
    "instead of blocking: it releases your claim and dispatch resumes when "
    "DEP closes, without a human question or filer notice. Choose the "
    "actual unfinished prerequisite and never add a dependency cycle. "
    "If explicit instructions reserve an action for a coordinator, preserve "
    "that boundary: use a real prerequisite ticket, or ask the owner to "
    "delegate the specific reserved action. A closed child or absent "
    "coordinator is not delegation; agents are not external humans. Pick the "
    "one that is true; do not default to `owner`. For an owner wait also "
    "pass `--decide-by` (ISO time with a UTC offset, or `none`) and "
    "`--if-unanswered` (what happens if nobody answers, or `none`). This "
    "does not change what needs the owner's approval. "
    + OWNER_BRIEF_GUIDANCE +
    "After a release is observed, perform one live acceptance check. Keep "
    "working on a reproducible failure; future natural evidence belongs to "
    "close + a registered --watch. Never repark an observed release. "
)
# A pushed commit is not a shipped fix. Wording only. No braces (see above).
INTEGRATION_CONTRACT = (
    "INTEGRATION: a commit pushed to a feature branch is not integrated. "
    "Unless the documented host-local deployment check applies, before you close "
    "a ticket as fixed or say a fix is waiting for a release, confirm the commit "
    "(or the same patch) is on the branch "
    "releases are cut from: `git fetch` then `git merge-base --is-ancestor "
    "SHA origin/BRANCH`. Never switch the branch of a shared checkout to get "
    "there; use your own worktree off the fresh release branch. To park a "
    "merged fix until it ships: `wt await-release REF --commit SHA "
    "--release-branch origin/BRANCH --target TARGET --reason REASON --live-check "
    "--summary \"what changed\" --verified \"how the problem was confirmed and the fix "
    "checked\"` (untimed; WatchTower verifies integration and observes deployment/adoption; "
    "it refuses an empty --summary or --verified -- write 'not reproduced, not "
    "browser-checked' if that is the truth). "
    "See worker-runbook.md for targets. If the fix is "
    "not on that branch, land it yourself in your own worktree and push per repo "
    "rules. If a parent must compose branches, close the source-complete child "
    "only after its own acceptance is met, then make the parent depend on it "
    "with `wt edit PARENT --after CHILD`. Real owner/customer/money/reviewer "
    "gates stay `wt block --wait-on owner|external --wait-actor WHO`. "
    "A hold on source that is deliberately not merged yet stays a plain "
    "ticket dependency or named-person `wt block` with its real reason. "
)
MINOR_BLOCK_CONTRACT = (
    "BEFORE BLOCKING: first check whether this is an implementation choice "
    "you are already authorized to make. If it is cheap to undo, does not "
    "reach customers or money, and fits the owner's instructions and past "
    "decisions, choose it yourself, record the reason and exact undo step "
    "in ticket progress, and continue without `wt block`. Where available, "
    "use `desk check` and `desk log` for that record. This applies before "
    "any commit exists and even when queue auto-approval is disabled; it "
    "does not grant new authority or bypass a required approval. "
    "Missing evidence: finish all authorized checks before escalating. "
    "Separate verifiable facts from decisions. For reconciliation, compare "
    "source usage with current records, preview the full affected set and "
    "isolate conflicts. Apply verified corrections within existing authority. "
    "Trace inherited approval requirements to the original instruction, "
    "policy or actual consequence. An agent's caution alone creates no "
    "owner veto. Reassess existing authority independently. Retire stale "
    "questions without answering for the owner or granting new permission. "
    "An explicit hold stays in force for the actions it covers. Record "
    "checks and gaps, then ask only for the remaining decision or access. "
    "For an owner block give --still-needs-owner with at least six words "
    "naming the specific choice and its effect or the missing access. A "
    "request for approval alone is insufficient. Include your recommendation "
    "and what happens without an answer. Use --owner-lane hands for sign-ins. "
    "Consequential preferences, customer sends, money, public "
    "posts, ad spend and irreversible actions still require the owner. "
    "MINOR BLOCKS (CCC-413): if the decision you are blocking on is a small, "
    "revertable code change you already committed in this ticket's own repo, "
    "do not make the owner read a card: add the auto-decision flags to the "
    "same `wt block`: `--commit <SHA> --class code-change-revertable --weight "
    "minor --confidence 0.9 --recommend \"the exact choice\" --undo \"git "
    "revert <SHA>\" --attest money=no,customer-sends=no,public-posts=no,"
    "ad-spend=no,irreversible=no` (details: worker-runbook 'Minor blocks'). "
    "WatchTower decides, and any miss is an ordinary owner card. Preference, "
    "policy, money, customer, production or irreversible decisions get no "
    "flags (or `--weight major --major-because <reason> --major-detail "
    "\"<concrete sentence>\"`). "
)
SUMMARY_STYLE = (
    "SUMMARY STYLE: the --summary is read by a busy human skimming the "
    "dashboard or a GitHub comment -- format it for a 5-second skim: one "
    "short first sentence stating the outcome, then a blank line and 2-5 "
    "short '- ' bullets for what changed and where (file paths). Use real "
    "newlines inside the quoted string; they are preserved and rendered as "
    "line breaks. Never submit one dense paragraph. "
)

# Completion contract injected into both goal templates (BECKY-1625: a worker
# fixed the code, wrote a backfill it could not run for lack of prod
# credentials, closed the ticket as done with "run the backfill" as a
# follow-up, and nothing ever tracked it). `wt close` also rejects any
# follow-up/unresolved item that cites no ticket ref.
# No braces: safe for the templates' .format() calls.
CLOSE_COMPLETENESS = (
    "DELIVERY CHECK: Before sending, closing or reporting success, reread the "
    "original human request and latest clarifications. Compare each requested "
    "outcome, recipient, format, link and constraint with the actual deliverable. "
    "Verify the recipient can use it for the requested task in their current "
    "state, stopping before any unauthorized action. A receipt proves transport "
    "only. A dashboard without the requested action, future eligibility or "
    "instructions for a different task do not satisfy the request. Record the "
    "check and evidence in the resolution. If a required outcome is missing, "
    "hold the send, keep working or record the real blocker. "
    "CLOSED MEANS DONE: done means the reason the ticket was filed has gone "
    "away -- the symptom it reports no longer reproduces -- not that you "
    "fixed one plausible cause of it. Close a ticket only when every part it "
    "asks for has actually happened. A data repair, backfill, migration or "
    "script you wrote but did not run is NOT done; a conclusion you did not "
    "verify against the real source is NOT done. If you could not finish a "
    "part, either keep the ticket open with `wt block`, or close it only after "
    "filing a NEW ticket for each unfinished part (`wt add -q <QUEUE> "
    "--title ... --note ...` with enough context to pick it up cold) and "
    "citing that ref in its --unresolved/--follow-up item -- `wt close` "
    "rejects any item that cites no ticket ref. A follow-up may carry "
    "genuinely separate work, NEVER the ticket's own goal: if the symptom "
    "the ticket exists for still reproduces, do not close it with the rest "
    "moved to a follow-up -- keep working or record a real person/dependency gate. "
    "Exception WT-87: when only future evidence remains, close with a caveat and "
    "a permanent registered --watch NAME; no runnable check means an honest "
    "unresolved item with its tracking ref. When you close with a part of the ask left "
    "unfinished, start the --summary with 'PARTIAL:' so it never reads as "
    "success. PROPORTIONAL VERIFICATION: use the smallest check that proves "
    "the reported fix and meaningful regression risks. Reuse passing evidence "
    "for unchanged code; repeat only for a relevant change, failure or gap. "
    "Do not automatically spawn a visual lane for every UI change or a second "
    "verifier for acceptance criteria already covered by a required gate. "
    "Use one restart owner and shared adoption evidence for related fixes. "
    "Do not hold a worker slot watching peers or waiting for future data: "
    "finish verifiable work and attach a permanent check for future evidence, "
    "then claim ready work. Preserve required gates and unresolved acceptance. "
    "Follow worker-runbook.md 'Proportional verification and waits'. "
    "CUSTOMER REPORT COVERAGE: a simple report needs a concise record of the "
    "symptom, remedy, relevant check and remaining gaps, not mandatory tables "
    "or a separate evidence file. For multi-step incidents with distinct "
    "claims, contradictions, record changes or consequential actions, follow "
    "worker-runbook.md 'Customer reports: sentence coverage and action "
    "coverage'. Cover substantive claims and later clarifications; distinguish "
    "logged facts, inference and unknowns. Do not add acceptance work for "
    "greetings or incidental wording. An unresolved original symptom or "
    "unexplained contradiction keeps the ticket open; proposed prevention "
    "is not delivered prevention. "
    "ENVIRONMENT BLOCKERS: when "
    "the blocker is infrastructure -- missing or failing credentials (e.g. "
    "no production DB access, empty env pull), a broken CLI/MCP/tool, or a "
    "sandbox limit -- ALSO file an OPS ticket: run "
    "`~/dev/ops/file-ops-ticket.sh \"one line\" --detail \"...\"` if that "
    "script exists on this host, otherwise `wt add -q OPS --title \"...\" "
    "--note \"host, what failed, exact error\"`, and cite the OPS ref too. "
    "Never just describe a blocker in prose and close. "
)

# Working-mode contract injected into both goal templates. Depth is set by
# the filer (owner / system filers), never guessed by the worker; a deep
# claim's JSON carries ``deep_brief`` (watchtower/deep.py). No braces: safe
# for the templates' .format() calls.
DEPTH_CONTRACT = (
    "TICKET DEPTH: every ticket requires thorough investigation, a complete "
    "solution and verification of the reported outcome. The default depth "
    "is stored as quick for compatibility; it is not an instruction to "
    "optimize for speed, skip design or rely on the owner to catch mistakes. "
    "Choose investigation, design and verification to cover the actual "
    "failure, its consequences and relevant regression risks. Continue "
    "authorized structural work when needed; discovering complexity alone "
    "does not require an owner decision or promotion to deep. DEEP: if the "
    "claim JSON has a deep_brief field, follow its additional guidance for "
    "sustained work across hours or days: evidence first, an options memo "
    "including product options, a measured goal, progress checkpoints and "
    "a stop rule for unproductive attempts. A checkpoint is not a total "
    "time limit or permission to close incomplete work. No ticket waits on a "
    "clock or future event: finish verified work, close with a caveat and "
    "a registered permanent --watch NAME (or unresolved if no runnable check); "
    "block only for a genuine decision, access or authorization gap. "
)

# Push contract injected into both goal templates. A documented service that
# executes directly from a host-local checkout uses local deployment evidence.
# No braces: safe for the templates' .format() calls.
PUSH_CONTRACT = (
    "After each commit, push it: `git push origin HEAD` (the branch you are "
    "on -- never switch branches, never force, never `--no-verify`). If the "
    "push is rejected as non-fast-forward, `git fetch && git merge "
    "origin/<branch>` and push again. Skip pushing only when the claimed "
    "ticket's worker instructions explicitly say not to push or the documented "
    "host-local deployment check applies. That check requires maintained repo "
    "or service documentation identifying this checkout as intentionally local-only, "
    "no configured Git remote, and proof that the installed service runs directly "
    "from that checkout. A missing or inaccessible remote alone is insufficient. "
    "For a qualifying service, verify commit ancestry and changed paths in the "
    "serving checkout, then verify live adoption before closing with the SHA. "
    "See worker-runbook.md 'Host-local deployment check'."
)

# Appended to a worker's goal when its queue has product_gate on (2026-09-01
# design). The gate is also enforced server-side: `wt close` refuses an
# implemented close on a gated queue when the ticket has no product_ack.
PRODUCT_GATE_CONTRACT = (
    " PRODUCT GATE — THIS QUEUE REQUIRES A HUMAN GO-DECISION BEFORE YOU "
    "IMPLEMENT ANYTHING. After claiming a ticket, first check its JSON: if it "
    "already has product_ack or pre_ack set, the decision is made — implement "
    "directly. Otherwise your first phase is DIAGNOSIS ONLY: understand the "
    "problem, NOT the solution. Do not design, do not write code, do not spend "
    "more than a few minutes. Then post a decision-grade pitch and stop: "
    "`wt block <ref> --worker {worker_id} --kind rationale --question "
    "\"<pitch>\"`. The pitch MUST contain: (1) the problem in 2-3 sentences, "
    "in product terms; (2) evidence links — the originating conversation, "
    "source ticket, or failing surface; (3) for inefficiency/tech-debt "
    "claims, magnitude numbers (tokens, seconds, $/day), each labeled "
    "measured vs estimated; (4) a rough size gut call (S/M/L) — explicitly "
    "not a design. After posting the pitch, treat the ticket like any "
    "blocked ticket and move on (or stop, on a one-off run). If the human "
    "Acks, you will be resumed with their go-signal — implement then. Never "
    "try to close an ungated ticket as implemented: `wt close` will refuse "
    "it on this queue. "
)

DRAIN_GOAL_TEMPLATE = (
    "Drain the {queue} WatchTower queue and keep it empty. "
    "Work in the git repo at {repo}. "
    "Your worker id is {worker_id}. "
    "IDENTITY: wt events recorded under worker id {worker_id} are YOUR OWN "
    "actions from this same session -- a ticket closed by {worker_id} was "
    "closed BY YOU, not by a duplicate or concurrent process. Run `wt find "
    "<ref> --json --worker {worker_id}` and trust its claimed_by_you/"
    "closed_by_you/\"you\" marks; never discard your own uncommitted work "
    "because a record of your own close reads like someone else's. "
    "If the launcher supplied an initial claim result below, use it as the "
    "result of the first claim. Otherwise follow the startup steps here. "
    "FIRST, read the queue's learnings file at "
    "~/.watchtower/learnings/{queue}.md if it exists -- it is accumulated wisdom "
    "from prior workers on THIS queue (infra quirks, recurring ticket patterns, "
    "env gotchas, where the runbook is). Treat it as your cold-start brief. "
    "STARTUP ORDER: after any required skill/security reading, read that "
    "learnings file and run the first claim in the SAME tool invocation, "
    "sequentially (for example, `cat ~/.watchtower/learnings/{queue}.md` "
    "followed by the claim command below). Before claiming, read only "
    "instructions required at startup; optional full-runbook reads, repo "
    "exploration and repeated brief reads belong after the claim. Read "
    "runbook sections when their protocol is triggered. This preserves "
    "mandatory skill, security and Resume Check requirements. "
    "Loop: claim the oldest open ticket with "
    "`wt claim -q {queue} --worker {worker_id}{claim_filter} --json` (it returns the ticket "
    "JSON, nothing when the queue is drained, or {{\"stop\": true}} when the "
    "reconciler is winding you down). "
    "STOP SIGNAL: if `wt claim` returns {{\"stop\": true}}, the reconciler is "
    "winding you down -- do not claim another ticket. But this is NOT a bare "
    "exit: a stop can carry {{\"reason\": \"context_budget\"}}, meaning you are "
    "being recycled and a fresh worker will replace you cold, so it is exactly "
    "when your session's wisdom must be handed off. BEFORE you exit, run the "
    "Idle Protocol in {runbook} to update the queue's learnings file, the same "
    "as on a drained queue -- a recycle that skips it throws away everything "
    "this session learned. THEN exit; do not claim another ticket. "
    + ANNOUNCE_TICKET +
    "Read the ticket's note/text and, if present, open its screenshot_path and "
    "resolve its selector. Make the change in the relevant repo and verify it. "
    "Commit only the paths you changed (never `git add -A`/`.`/`-a`). "
    "For code-changing work, close only with the verified commit SHA: `wt close "
    "<ref> --worker <your-id> --summary \"...\" --commit <SHA>`; for work that "
    "changed no code, use `--no-code`. If git commit is blocked (including by a "
    "shared merge), do not close it with a follow-up: keep it open and use `wt "
    "block <ref> --worker <your-id> --question \"...\" --progress \"...\"`. "
    "Never fold another session's merge into your worker commit. "
    "RESOLUTION IS MANDATORY: NEVER close a ticket without `--summary`. "
    "When you close a ticket: `wt close <ref> --worker {worker_id} --summary "
    "\"what you changed\" --commit <SHA>` (or `--no-code`). Add `--caveat \"...\"` for anything to watch out "
    "for, `--follow-up \"...\"` for notable next steps, and `--unresolved "
    "\"...\"` for anything you could not fix (each flag is repeatable). This "
    "resolution is the trust signal the dashboard surfaces; a close without "
    "--summary will be rejected with exit code 1. "
    + SUMMARY_STYLE + CLOSE_COMPLETENESS + DEPTH_CONTRACT +
    "If a ticket genuinely cannot be resolved without a human decision, do NOT "
    "close it and do NOT guess: run `wt block <ref> --worker {worker_id} "
    "--question \"the specific decision you need\" --progress \"what you've "
    "figured out so far\"`, then move on to the next ticket. "
    + MINOR_BLOCK_CONTRACT + WAIT_TARGET_CONTRACT + INTEGRATION_CONTRACT +
    "LEARNINGS: after each `wt close` or `wt block`, append at most one "
    "dated line to ~/.watchtower/learnings/{queue}.pending.md -- only if "
    "the turn produced a genuinely new hard-won fact (append-only, never "
    "rewrite it; the Idle Protocol folds it into {queue}.md on a boundary). "
    "IDLE: when `wt claim` reports the queue is drained, follow the Idle "
    "Protocol in {runbook} BEFORE ending your turn (it has you update the "
    "queue's learnings file). {idle_contract}{resume_contract} "
    + PUSH_CONTRACT
)

# Bounded, single-ticket variant of DRAIN_GOAL_TEMPLATE (CCC-437's per-row
# "drain once" button): claim exactly one ref, resolve it, then stop -- no
# re-poll loop, no idling on stdin for the next ticket.
RUN_ONCE_GOAL_TEMPLATE = (
    "Fix ticket {ref} on the {queue} WatchTower queue. This is a ONE-OFF run, "
    "not a drain loop -- handle exactly this one ticket and then stop. "
    "Work in the git repo at {repo}. Your worker id is {worker_id}. "
    "Claim it with `wt claim -q {queue} {ref} --worker {worker_id} --json` "
    "(if it returns nothing or an error, the ticket was already claimed or "
    "closed by someone else in the meantime -- just exit, that's fine). "
    "If you ever resume mid-work with warm context, re-verify you still own "
    "{ref} first (`wt find {ref} --json --worker {worker_id}`). Read the "
    "self-attribution marks: if it is closed with `closed_by_you`, YOU "
    "already closed it -- just exit, do not discard anything as a "
    "\"duplicate\". Only if a DIFFERENT worker id claimed or closed it were "
    "you reaped and it was taken over -- then discard uncommitted changes "
    "and exit, do not commit or close. "
    + ANNOUNCE_TICKET +
    "Read the ticket's note/text and, if present, open its screenshot_path and "
    "resolve its selector. Make the change in the relevant repo and verify it. "
    "Commit only the paths you changed (never `git add -A`/`.`/`-a`). "
    "For code-changing work, close only with the verified commit SHA: `wt close "
    "<ref> --worker <your-id> --summary \"...\" --commit <SHA>`; for work that "
    "changed no code, use `--no-code`. If git commit is blocked (including by a "
    "shared merge), do not close it with a follow-up: keep it open and use `wt "
    "block <ref> --worker <your-id> --question \"...\" --progress \"...\"`. "
    "Never fold another session's merge into your worker commit. "
    "RESOLUTION IS MANDATORY: NEVER close a ticket without `--summary`. "
    "When you close it: `wt close {ref} --worker {worker_id} --summary "
    "\"what you changed\" --commit <SHA>` (or `--no-code`). Add `--caveat \"...\"` for anything to watch out "
    "for, `--follow-up \"...\"` for notable next steps, and `--unresolved "
    "\"...\"` for anything you could not fix (each flag is repeatable). "
    + SUMMARY_STYLE + CLOSE_COMPLETENESS + DEPTH_CONTRACT +
    "If it genuinely cannot be resolved without a human decision, do NOT "
    "close it and do NOT guess: run `wt block {ref} --worker {worker_id} "
    "--question \"the specific decision you need\" --progress \"what you've "
    "figured out so far\"`. "
    + MINOR_BLOCK_CONTRACT + WAIT_TARGET_CONTRACT + INTEGRATION_CONTRACT +
    "Either way -- closed or blocked -- STOP once this one ticket is "
    "resolved. Do NOT claim another ticket, do NOT poll, do NOT wait for new "
    "work. End your turn. "
    + PUSH_CONTRACT
)

# Appended to the drain goal when the reconciler staffs a queue whose owner
# turned auto-drain OFF: the only reason this worker exists is the tickets
# somebody pressed the run button on.
_MANUAL_RUN_INSTRUCTIONS = (
    "The {queue} queue is NOT auto-draining. You were started only for the "
    "tickets a human explicitly requested a run for (`wt ls -q {queue} --json` "
    "-> `run_requested: true`). Work those, oldest first, and then stop -- do "
    "NOT claim any other ticket on this queue, however claimable it looks, and "
    "do NOT wait for new work."
)

_ENGINE_BIN = {
    "claude": "claude",
    "codex": "codex",
    "kimi": "kimi",
    "devin": "devin",
    "grok": "grok",
}

# Engines whose workers are one-shot processes (goal in argv, DEVNULL stdin,
# exit when done) rather than FIFO-fed live processes like claude.
_ONE_SHOT_ENGINES = ("codex", "kimi", "devin", "grok")


def _resolve_engine_bin(engine: str) -> str:
    """Return an executable path for an agent engine, or "" if unavailable.

    Queue workers may be spawned from a daemon/service environment whose PATH is
    narrower than an interactive shell. Resolve common user-local installs here
    so daemon-spawned Codex workers do not depend on shell startup files.
    """
    if engine == "antigravity":
        return _resolve_antigravity_bin()

    bin_name = _ENGINE_BIN.get(engine, engine)
    env_name = {
        "claude": "WATCHTOWER_CLAUDE_BIN",
        "codex": "WATCHTOWER_CODEX_BIN",
        "kimi": "WATCHTOWER_KIMI_BIN",
        "devin": "WATCHTOWER_DEVIN_BIN",
    }.get(engine)
    if env_name:
        env_bin = os.environ.get(env_name)
        if env_bin:
            expanded = os.path.expanduser(env_bin)
            found = shutil.which(expanded)
            if found:
                return found
            if os.path.isfile(expanded) and os.access(expanded, os.X_OK):
                return expanded
            return ""

    found = shutil.which(bin_name)
    if found:
        return found

    user_local = Path.home() / ".local" / "bin" / bin_name
    if user_local.is_file() and os.access(user_local, os.X_OK):
        return str(user_local)
    if engine == "kimi":
        # The kimi CLI self-installs here; daemon/service PATHs often miss it.
        kimi_local = Path.home() / ".kimi-code" / "bin" / bin_name
        if kimi_local.is_file() and os.access(kimi_local, os.X_OK):
            return str(kimi_local)
    return ""


def _resolve_antigravity_bin() -> str:
    """Locate the Antigravity AGY CLI. Env override first (nonstandard
    installs), then `agy`/`antigravity` on PATH. Empty string when absent."""
    env_bin = os.environ.get("WATCHTOWER_ANTIGRAVITY_BIN")
    if env_bin:
        expanded = os.path.expanduser(env_bin)
        if os.path.isfile(expanded) and os.access(expanded, os.X_OK):
            return expanded
        return ""
    for cmd in ("agy", "antigravity"):
        found = shutil.which(cmd)
        if found:
            return found
        user_local = Path.home() / ".local" / "bin" / cmd
        if user_local.is_file() and os.access(user_local, os.X_OK):
            return str(user_local)
    return ""


def engine_available(engine: str) -> bool:
    """True if the engine's CLI binary is resolvable on this machine."""
    return bool(_resolve_engine_bin(engine))

# Fable is a creative/story model — not suited for code work.  Spawning a
# worker with it produces poor results; guard against accidental selection.
_FABLE_PATTERN = re.compile(r"^(claude-)?fable(-\d+)?$", re.IGNORECASE)


def _is_fable_model(m: str) -> bool:
    return bool(_FABLE_PATTERN.match(m.strip()))


# ── stream-json FIFO input channel ──────────────────────────────────────────
# A claude worker is spawned as `claude -p --input-format stream-json` reading
# its stdin from a named pipe (FIFO). That makes the worker a *live, pushable*
# process: `wt add` writes a stream-json user message to the FIFO and the
# running worker picks it up at its next turn boundary -- no polling, no
# sleep-loop, warm context preserved. Mirrors CCC's proven spawn-fifo path.

def _make_stdin_fifo(log_path: Path):
    """Create a named pipe next to the worker log and open it O_RDWR.

    The O_RDWR open is the keep-alive trick: the child inherits this fd as its
    stdin, so the kernel always counts >=1 writer while the child lives -- no
    EOF, no premature exit -- even after every external writer (the spawning
    CLI) closes. Returns (fifo_path, rdwr_fd) or (None, None) on failure.
    """
    try:
        fifo_path = Path(str(log_path) + ".stdin")
        if fifo_path.exists():
            try:
                fifo_path.unlink()
            except OSError:
                pass
        os.mkfifo(str(fifo_path), 0o600)
        fd = os.open(str(fifo_path), os.O_RDWR | os.O_CLOEXEC)
        return str(fifo_path), fd
    except OSError:
        return None, None


def _open_fifo_writer(fifo_path: str):
    """Open a FIFO write-only, non-blocking. Returns fd, or None.

    Fails with None when no reader is attached (ENXIO) -- which is exactly how
    we detect a worker that is no longer listening (dead/exited)."""
    if not fifo_path:
        return None
    try:
        return os.open(fifo_path, os.O_WRONLY | os.O_NONBLOCK | os.O_CLOEXEC)
    except OSError:
        return None


def _close_fd_quiet(fd) -> None:
    if fd is None:
        return
    try:
        os.close(fd)
    except OSError:
        pass


def _unlink_path_quiet(path: Optional[str]) -> None:
    if not path:
        return
    try:
        Path(path).unlink()
    except OSError:
        pass


def _stream_json_user_line(text: str, engine: str = "claude") -> bytes:
    if engine == "antigravity":
        msg = {
            "event": "user",
            "message": {"content": text},
        }
    else:
        msg = {
            "type": "user",
            "message": {"role": "user", "content": [{"type": "text", "text": text}]},
        }
    return (json.dumps(msg) + "\n").encode("utf-8")


# ── mid-turn interrupt guard ────────────────────────────────────────────────
# A plain write to a headless Claude's stream-json FIFO is NOT guaranteed to be
# buffered until the next turn boundary -- landing mid-turn it can act as
# steering and truncate the response in flight (Anthropic issues #41230,
# #63190). CCC hit this and fixed it by reading the headless session's own
# stdout log: a completed turn ends with exactly one {"type":"result"} line, so
# any later assistant/user/stream event means the next turn is already open.
# A tool-child check is not enough -- the commonest case is a turn generating
# text with no tool running at all.
_TURN_OPEN_TAIL_BYTES = 65536
# Events that can legitimately trail a completed result without reopening the
# turn. Treating every trailing event as busy would strand nudges forever.
_TURN_OPEN_ACTIVE_SYSTEM_SUBTYPES = frozenset({"init", "status", "thinking_tokens"})


def worker_turn_open(w: Dict[str, Any]) -> bool:
    """True if this claude worker's stream-json log ends mid-turn.

    Only meaningful for ``engine=claude`` workers, which are the ones whose
    FIFO write can be interpreted as steering. Fails OPEN (returns False, i.e.
    "not busy") when the log is missing, empty or unreadable -- an unknown
    state must not permanently strand delivery.

    KEEP IN SYNC with ``_headless_log_turn_open()`` in claude-command-center's
    server.py, which is a character-identical copy apart from the engine guard
    above. The two are maintained in parallel with no shared import; if you
    change the turn-open predicate here, change it there too. Same rule as
    ``peer_uds.py`` / CCC's ``ccc_peer_uds.py``.
    """
    if not isinstance(w, dict):
        return False
    if str(w.get("engine") or "") != "claude":
        return False
    log = w.get("log")
    if not log:
        return False
    turn_open = False
    try:
        with open(log, "rb") as f:
            try:
                size = os.fstat(f.fileno()).st_size
            except OSError:
                size = 0
            if size > _TURN_OPEN_TAIL_BYTES:
                f.seek(size - _TURN_OPEN_TAIL_BYTES)
                f.readline()  # discard the partial first line
            for raw in f:
                raw = raw.strip()
                if not raw:
                    continue
                try:
                    ev = json.loads(raw)
                except (json.JSONDecodeError, ValueError):
                    continue
                if not isinstance(ev, dict):
                    continue
                event_type = ev.get("type")
                if event_type == "result":
                    turn_open = False
                elif ev.get("parent_tool_use_id"):
                    # A background subagent's own messages; they keep
                    # streaming after the main turn's result and must not
                    # re-open it (queued input would be held for hours).
                    continue
                elif event_type in ("assistant", "user", "stream_event"):
                    turn_open = True
                elif (
                    event_type == "system"
                    and ev.get("subtype") in _TURN_OPEN_ACTIVE_SYSTEM_SUBTYPES
                ):
                    turn_open = True
    except OSError:
        return False
    return turn_open


def _write_fifo_frame(fifo_path: str, line: bytes, timeout_s: float = 1.0) -> bool:
    """Write a complete frame, serializing writers and bounding backpressure."""
    if not fifo_path:
        return False
    fd = lock_fd = None
    deadline = time.monotonic() + timeout_s
    try:
        # macOS cannot flock a FIFO itself. A sibling file serializes complete
        # frames across processes, including frames larger than PIPE_BUF.
        lock_fd = os.open(f"{fifo_path}.write.lock", os.O_CREAT | os.O_WRONLY | os.O_CLOEXEC, 0o600)
        if fcntl is not None:
            while True:
                try:
                    fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        return False
                    time.sleep(0.01)
        fd = _open_fifo_writer(fifo_path)
        if fd is None:
            return False
        remaining = memoryview(line)
        while remaining:
            if time.monotonic() >= deadline:
                return False
            try:
                written = os.write(fd, remaining)
            except BlockingIOError:
                select.select([], [fd], [], max(0, deadline - time.monotonic()))
                continue
            if written <= 0:
                return False
            remaining = remaining[written:]
        return True
    except OSError:
        return False
    finally:
        _close_fd_quiet(fd)
        _close_fd_quiet(lock_fd)


def write_to_worker_fifo(
    fifo_path: str, text: str, engine: str = "claude", timeout_s: float = 1.0,
) -> bool:
    """Push a stream-json user message to a live worker's FIFO. Returns True on
    delivery, False if the worker isn't listening (no reader / closed)."""
    return _write_fifo_frame(
        fifo_path, _stream_json_user_line(text, engine=engine), timeout_s=timeout_s,
    )


def _goal_write_timeout_s() -> float:
    """Deadline for delivering the drain goal to a just-spawned worker.

    A macOS FIFO buffers 8 KiB, and claude does not read stdin until its
    SessionStart hooks finish (seconds). A goal over 8 KiB therefore blocks
    until the engine starts reading; the 1 s steering deadline expired first and
    the spawner SIGTERMed its own worker as goal-less -- every claude spawn
    died with exit 143 once the drain goal grew past 8 KiB (~9.1 KiB)."""
    try:
        return max(1.0, float(os.environ.get("WATCHTOWER_GOAL_WRITE_TIMEOUT_S", "30")))
    except ValueError:
        return 30.0


def _stream_json_interrupt_line() -> bytes:
    """Serialize a stream-json ``interrupt`` control request (one line).

    Byte-compatible with CCC's ``_write_stream_json_interrupt`` (verified
    against claude 2.1.x): the control plane accepts this frame MID-TURN --
    it aborts the in-flight tool call and ends the turn
    (``terminal_reason: aborted_tools``) while leaving the process alive.
    """
    msg = {
        "type": "control_request",
        "request_id": str(uuid.uuid4()),
        "request": {"subtype": "interrupt"},
        "uuid": str(uuid.uuid4()),
    }
    return (json.dumps(msg) + "\n").encode("utf-8")


def interrupt_worker_turn(worker_id: str) -> Dict[str, Any]:
    """Interrupt the current turn of a live claude worker, leaving it running.

    Writes a stream-json ``interrupt`` control request to the worker's stdin
    FIFO (CLIENT-CHAT-5: a client saying "stop" must halt the in-flight turn
    WITHOUT killing the process -- the session and its warm prompt cache
    survive for the next instruction).

    This deliberately bypasses the ``worker_turn_open()`` mid-turn guard that
    protects steering TEXT writes: the guard exists because a user-message
    frame landing mid-turn can truncate the in-flight response, but the
    interrupt control request is the one frame type DESIGNED to be written
    mid-turn -- aborting the current tool/turn is its entire purpose.

    A False result is not necessarily an error for callers: ``not_live``
    simply means there is nothing to interrupt (unknown worker, dead process,
    or no FIFO recorded)."""
    wid = str(worker_id or "").strip()
    rec: Optional[Dict[str, Any]] = None
    if wid:
        for w in _load().get("workers", []):
            if str(w.get("worker_id") or "") == wid:
                rec = w
                break
    fifo = str((rec or {}).get("fifo") or "")
    try:
        pid = int((rec or {}).get("pid") or 0)
    except (TypeError, ValueError):
        pid = 0
    if not rec or not fifo or not _pid_alive(pid):
        return {"ok": False, "code": "not_live", "worker_id": wid}
    engine = str(rec.get("engine") or "")
    if engine != "claude":
        # Codex already has its own interrupt path via CCC's app-server
        # control channel; this primitive is claude-only.
        return {
            "ok": False, "code": "unsupported_engine",
            "worker_id": wid, "engine": engine,
        }
    if _write_fifo_frame(fifo, _stream_json_interrupt_line()):
        try:
            from .queue import _log
            _log(
                "INTERRUPT",
                f"{wid} — turn interrupt written to FIFO",
                queue=str(rec.get("queue") or ""),
            )
        except Exception:
            pass  # audit logging must never fail the interrupt itself
        return {"ok": True, "worker_id": wid, "via": "fifo-interrupt"}
    return {"ok": False, "code": "fifo_unreachable", "worker_id": wid}


# Cache warmth is a routing/cost hint, not permission to terminate or release a
# worker. Claude's default prompt-cache TTL is five minutes; Codex can retain a
# cached prefix longer. Keep this threshold for warm FIFO nudges only.
WARM_TTL_S = 300

# A queue worker must be inactive for at least this long before WatchTower may
# release it from queue staffing. This intentionally applies to every engine:
# provider cache policy and worker lifecycle are separate concerns.
RELEASE_IDLE_S = 30 * 60
_AUDIT_BOOT_ID = uuid.uuid4().hex[:12]

# A released-but-alive worker (queue-detached, sentinel dropped, conversation
# left running so it stays chattable) is invisible to every staffing path --
# _worker_released() gates it out of live counts, nudges, and re-release
# scans alike. Without a bound it lives forever and leaks one engine process
# per release cycle (GH issue #1: 11 released-but-alive workers observed on
# one host, ~2.2GB RSS + 1.5GB swap, oldest silent for 2 days). This TTL
# caps that: reap_released_workers() SIGTERMs (then SIGKILLs, after
# _RELEASED_KILL_GRACE_S) any released worker whose released_at is older
# than this, on a path that does NOT consult _worker_released() as an
# exclusion -- the whole point is to collect exactly the workers that gate
# excludes everywhere else. 1h, not the "a few hours" GH issue #1 originally
# floated: it happens to match the measured prompt-cache TTL, so a released
# worker's cache is already cold well before this fires -- resuming it after
# that point buys nothing but the leak risk the TTL exists to bound.
RELEASED_TTL_S = int(os.environ.get("WATCHTOWER_RELEASED_TTL_S") or 1 * 3600)
# A live worker that holds no active claim and has shown no activity for this
# long is not draining the queue (wedged, errored out mid-session, or parked
# between turns), so the reconciler stops counting it as staffed capacity and
# lets a fresh worker cover the slot. It is not killed here; idle release
# still reaps it at RELEASED_TTL_S.
STALE_IDLE_S = int(os.environ.get("WATCHTOWER_STALE_IDLE_S") or 15 * 60)
_RELEASED_KILL_GRACE_S = 30
# release_reason of a worker released only because its claim went silent.
RELEASE_SILENT_CLAIM = "silent_claim"

# A live worker that has never claimed a ticket and whose queue is stuck can be
# released sooner than the normal idle floor. The classic failure mode is an
# engine that boots but immediately fails every turn (e.g. model_not_found):
# each stuck-queue nudge writes to the log, so the worker looks "active" by
# mtime while making zero queue progress. This threshold is the escape hatch.
ZOMBIE_THRESHOLD_S = int(os.environ.get("WATCHTOWER_ZOMBIE_THRESHOLD_S") or 10 * 60)
# How many trailing log lines to scan when classifying a zombie's failure.
ZOMBIE_LOG_SCAN_LINES = int(os.environ.get("WATCHTOWER_ZOMBIE_LOG_SCAN_LINES") or 80)


def _codex_rollout_mtime(w: Dict[str, Any]) -> float:
    """Newest rollout mtime for a Codex worker, or 0 when unavailable.

    Codex app-server turns update the durable rollout without writing to the
    original ``codex exec`` stdout log. The rollout is therefore the only
    standalone activity clock that prevents a live resumed conversation from
    looking cold to WatchTower's reaper.
    """
    if w.get("engine") != "codex":
        return 0.0
    session_id = str(w.get("session_id") or "").strip()
    if not session_id:
        return 0.0
    from . import config
    newest = 0.0
    for sessions in _worker_codex_roots(w, config):
        try:
            for path in _glob_paths(sessions, f"*/*/*/*{_glob.escape(session_id)}.jsonl"):
                try:
                    newest = max(newest, path.stat().st_mtime)
                except OSError:
                    continue
        except OSError:
            continue
    return newest


def _worker_codex_roots(w: Dict[str, Any], config) -> List[Path]:
    """Distinct Codex sessions dirs, the worker's recorded home first."""
    return config.codex_session_roots((w or {}).get("codex_home"))


def _claude_transcript_mtime(w: Dict[str, Any]) -> float:
    """Main transcript mtime for a Claude worker, or 0 when unavailable.

    A Claude conversation resumed outside the original WatchTower subprocess
    updates ``~/.claude/projects/*/<session-id>.jsonl`` without touching the
    spawn stdout log. Treating only that log as activity can therefore release
    a session that is actively doing unrelated work.
    """
    if w.get("engine") != "claude":
        return 0.0
    session_id = str(w.get("session_id") or "").strip()
    if not session_id:
        return 0.0
    claude_home = Path(
        os.environ.get("CLAUDE_CONFIG_DIR") or (Path.home() / ".claude")
    )
    newest = 0.0
    try:
        for path in _claude_transcript_paths(str(claude_home / "projects"), session_id):
            try:
                newest = max(newest, os.stat(path).st_mtime)
            except OSError:
                continue
    except OSError:
        return 0.0
    return newest


_CLAUDE_TRANSCRIPT_INDEX_TTL_S = 30.0
_claude_transcript_index: Dict[str, Any] = {"root": None, "at": 0.0, "paths": {}}


def _claude_transcript_paths(projects: str, session_id: str) -> List[str]:
    """Paths of ``<projects>/*/<session_id>.jsonl``.

    A per-session glob lstat()s one candidate in every project dir (850+ on
    hermes), and ``wt status`` asks for every worker row: 220k lstat calls,
    ~8 s of CPU, enough to time out the health watchdog on a loaded host
    (OPS-1153). One scandir pass indexes all transcripts by session instead.
    The index is reused for a short TTL; a session it has not seen falls
    back to the exact glob, so a new transcript is never missed.
    """
    idx = _claude_transcript_index
    now = time.monotonic()
    if idx["root"] != projects or now - idx["at"] > _CLAUDE_TRANSCRIPT_INDEX_TTL_S:
        paths: Dict[str, List[str]] = {}
        try:
            with os.scandir(projects) as dirs:
                for d in dirs:
                    if d.name.startswith("."):  # glob's "*" skips hidden dirs too
                        continue
                    try:
                        if not d.is_dir():
                            continue
                        with os.scandir(d.path) as files:
                            for f in files:
                                if f.name.endswith(".jsonl"):
                                    paths.setdefault(f.name[:-6], []).append(f.path)
                    except OSError:
                        continue
        except OSError:
            paths = {}
        idx.update(root=projects, at=now, paths=paths)
    found = idx["paths"].get(session_id)
    if found:
        return list(found)
    # glob.glob, not Path.glob: the latter lists every project dir's
    # thousands of transcripts (~15 ms per call vs <1 ms; WT-17).
    return _glob.glob(os.path.join(_glob.escape(projects), "*",
                                   f"{_glob.escape(session_id)}.jsonl"))


def _claude_transcript_bytes(session_id: str) -> int:
    """Size in bytes of a Claude session's main transcript, or 0 if unknown.

    Used as the context-budget proxy: the projects/*/<session>.jsonl file
    grows monotonically with conversation context (measured 2026-08-09:
    ~800K/1M tokens ≈ 6.2MB), so a byte threshold catches runaway context
    without needing token accounting the CLI does not expose.
    """
    session_id = str(session_id or "").strip()
    if not session_id:
        return 0
    claude_home = Path(
        os.environ.get("CLAUDE_CONFIG_DIR") or (Path.home() / ".claude")
    )
    biggest = 0
    try:
        for path in (claude_home / "projects").glob(f"*/{session_id}.jsonl"):
            try:
                biggest = max(biggest, path.stat().st_size)
            except OSError:
                continue
    except OSError:
        return 0
    return biggest


_CODEX_ROLLOUT_CACHE: Dict[tuple, str] = {}


def _codex_rollout_path(session_id: str) -> Optional[Path]:
    """Resolve (and cache) the rollout file for a Codex session id."""
    session_id = str(session_id or "").strip()
    if not session_id:
        return None
    from . import config
    roots = config.codex_session_roots()
    key = (tuple(str(r) for r in roots), session_id)
    cached = _CODEX_ROLLOUT_CACHE.get(key)
    if cached and os.path.exists(cached):
        return Path(cached)
    found: List[Path] = []
    for sessions in roots:
        try:
            found += sorted(
                sessions.glob(f"*/*/*/rollout-*-{session_id}.jsonl")
            )
        except OSError:
            continue
    if not found:
        return None
    _CODEX_ROLLOUT_CACHE[key] = str(found[-1])
    return found[-1]


def _codex_input_tokens(session_id: str) -> int:
    """Cumulative input tokens of a Codex session, or 0 if unknown.

    Reads the LAST ``event_msg`` / ``token_count`` line's
    ``info.total_token_usage.input_tokens`` from the tail of the rollout
    (256KB, widened x4 up to the whole file when none is found). Cumulative
    input counts cached tokens on purpose: it measures per-call resend volume.
    """
    path = _codex_rollout_path(session_id)
    if path is None:
        return 0
    try:
        size = path.stat().st_size
        window = 256 * 1024
        with open(path, "rb") as f:
            while True:
                start = max(0, size - window)
                f.seek(start)
                chunk = f.read(size - start)
                lines = chunk.split(b"\n")
                if start > 0:
                    lines = lines[1:]  # first line may be cut mid-record
                for raw in reversed(lines):
                    if b"token_count" not in raw:
                        continue
                    try:
                        obj = json.loads(raw)
                    except ValueError:
                        continue
                    pl = obj.get("payload") if isinstance(obj, dict) else None
                    if (
                        obj.get("type") != "event_msg"
                        or not isinstance(pl, dict)
                        or pl.get("type") != "token_count"
                    ):
                        continue
                    usage = ((pl.get("info") or {}).get("total_token_usage") or {})
                    try:
                        return int(usage.get("input_tokens") or 0)
                    except (TypeError, ValueError):
                        return 0
                if start == 0:
                    return 0
                window *= 4
    except OSError:
        return 0


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, str(default)) or 0)
    except (TypeError, ValueError):
        return default


def note_ticket_done(worker_id: str) -> None:
    """Count one closed/blocked ticket on a registered worker's record.

    Feeds the engine-independent WATCHTOWER_RECYCLE_TICKETS cap. Unregistered
    callers (humans) are ignored. Best-effort: never raises."""
    worker_id = str(worker_id or "").strip()
    if not worker_id:
        return
    try:
        with _WorkersFileLock():
            data = _load()
            for row in data["workers"]:
                if row.get("worker_id") == worker_id and not row.get("released_at"):
                    row["tickets_done"] = int(row.get("tickets_done") or 0) + 1
                    _save(data)
                    break
    except Exception:  # noqa: BLE001
        pass


def context_budget_exceeded(worker_id: str, session_uuid: str = "") -> tuple:
    """``(limit, value)`` when a DRAIN WORKER is over a recycle limit, else ``()``.

    ``limit`` is ``claude_bytes`` / ``codex_input_tokens`` / ``tickets``
    (truthy tuple, falsy when fine). Applies ONLY to workers registered in
    workers.json -- a human running ``wt claim`` by hand is never recycled.
    Env knobs, read per call (0 disables each):

    * ``WATCHTOWER_CONTEXT_RECYCLE_BYTES`` (default 0 = off): claude transcript.
    * ``WATCHTOWER_CODEX_RECYCLE_INPUT_TOKENS`` (default 0 = off): codex
      cumulative input tokens from the rollout's last token_count event.

    Both context limits are off by default (owner, 2026-12-18): auto-compaction
    keeps a worker's live context bounded, but the transcript file and the
    cumulative token count keep every pre-compaction turn and only grow, so
    they retired workers that still had a small live context (a 3.3 MB
    transcript at ~111k live tokens). Set either env var to opt back in.
    * ``WATCHTOWER_RECYCLE_TICKETS`` (default 10): any engine, tickets closed
      or blocked this run (``tickets_done`` on the worker record).
    """
    worker_id = str(worker_id or "").strip()
    if not worker_id:
        return ()
    record = next(
        (
            w
            for w in _load().get("workers", [])
            if str(w.get("worker_id") or "") == worker_id
        ),
        None,
    )
    if record is None:
        return ()
    engine = str(record.get("engine") or "")
    sid = str(record.get("session_id") or "").strip() or str(session_uuid or "")
    if engine == "claude":
        budget = _env_int("WATCHTOWER_CONTEXT_RECYCLE_BYTES", 0)
        if budget > 0:
            size = _claude_transcript_bytes(sid)
            if size >= budget:
                return ("claude_bytes", size)
    elif engine == "codex":
        budget = _env_int("WATCHTOWER_CODEX_RECYCLE_INPUT_TOKENS", 0)
        if budget > 0:
            used = _codex_input_tokens(sid)
            if used >= budget:
                return ("codex_input_tokens", used)
    cap = _env_int("WATCHTOWER_RECYCLE_TICKETS", 10)
    if cap > 0:
        done = int(record.get("tickets_done") or 0)
        if done >= cap:
            return ("tickets", done)
    return ()


def _kimi_wire_mtime(w: Dict[str, Any]) -> float:
    """Newest wire.jsonl mtime for a kimi worker, or 0 when unavailable.

    A kimi session driven from outside its original ``kimi -p`` worker process
    (e.g. a CCC ACP attach steering it) updates
    ``~/.kimi-code/sessions/*/<sid>/agents/*/wire.jsonl`` without touching the
    spawn stdout log -- same reaper-blindness class as the codex rollout.
    """
    if w.get("engine") != "kimi":
        return 0.0
    session_id = str(w.get("session_id") or "").strip()
    if not session_id:
        return 0.0
    kimi_home = Path(os.environ.get("KIMI_CODE_HOME") or (Path.home() / ".kimi-code"))
    newest = 0.0
    try:
        for path in (kimi_home / "sessions").glob(f"*/{session_id}/agents/*/wire.jsonl"):
            try:
                newest = max(newest, path.stat().st_mtime)
            except OSError:
                continue
    except OSError:
        return 0.0
    return newest


def session_active_age_s(w: Dict[str, Any], rows: List[Dict[str, Any]],
                         now: Optional[float] = None) -> Optional[float]:
    """Seconds since a dead-PID row's session transcript was last written, when
    that is recent enough to mean a resumed session is still working (WT-17).

    Display evidence only: ``alive`` stays PID-based because release, kill and
    staffing act on that process. None when the row is alive, has no session,
    the transcript is quiet, or a live row already owns the session."""
    sid = str(w.get("session_id") or "")
    if w.get("alive") or not sid:
        return None
    if any(r.get("alive") and str(r.get("session_id") or "") == sid for r in rows):
        return None
    now = time.time() if now is None else now
    from . import liveness
    mtime = max(_codex_rollout_mtime(w), _claude_transcript_mtime(w), _kimi_wire_mtime(w))
    age = now - mtime
    return age if mtime and age < liveness.RECENT_SESSION_S else None


def _worker_idle_s(w: Dict[str, Any]) -> float:
    """Seconds since this worker last did anything.

    The stream-json output log is written on every turn, so its mtime is the
    worker's last-activity clock. Falls back to ``started_at`` if the log is
    missing. Returns a large number when nothing is resolvable (treat as cold)."""
    latest_activity = max(
        _codex_rollout_mtime(w),
        _claude_transcript_mtime(w),
        _kimi_wire_mtime(w),
    )
    log = w.get("log")
    if log:
        try:
            latest_activity = max(latest_activity, os.path.getmtime(log))
        except OSError:
            pass
    if latest_activity:
        return max(0.0, time.time() - latest_activity)
    started = w.get("started_at")
    if started:
        try:
            dt = datetime.strptime(started, "%Y-%m-%dT%H:%M:%SZ").replace(
                tzinfo=timezone.utc
            )
            return max(0.0, (datetime.now(timezone.utc) - dt).total_seconds())
        except (ValueError, TypeError):
            pass
    return float("inf")


def _worker_released(w: Dict[str, Any]) -> bool:
    if w.get("released_at"):
        return True
    worker_id = str(w.get("worker_id") or "")
    return bool(worker_id and (STOP_SIGNALS_DIR / worker_id).exists())


def _worker_wakeable(w: Dict[str, Any]) -> bool:
    """True if a live, blocked-only worker can be pushed a message to retry
    `wt claim` instead of needing a fresh spawn for the same budget slot
    (CLIENT-CHAT-21).

    Two gates, mirroring why the worker would otherwise sit uncovered
    forever: a FIFO stdin that can actually reach it (a Codex worker that
    already exited between turns has none -- notify_workers may still try
    UDS/adapter fallbacks when actually delivering, but a channel that
    isn't guaranteed live isn't something the spawn decision should bank
    on), and the same RELEASED_TTL_S ceiling ``_idle_snapshot`` uses to
    decide a blocked-only worker is stale enough to reclaim rather than
    keep waiting on -- past that point it's about to be released anyway, so
    let a spawn cover the budget instead."""
    if _worker_idle_s(w) >= RELEASED_TTL_S:
        return False
    return bool(w.get("fifo"))


def _self_identities() -> Set[str]:
    """Every string that names the session running this process right now.

    Same signals ``cli._caller_identity`` reads, and the same ones the claim
    path records into ``claimed_by``/``claimed_session_id``, so a match here
    means "this worker IS me". Used to keep a push from echoing back at its
    own author (WATCHTOWER-25).
    """
    out: Set[str] = set()
    for var in ("WT_WORKER", "CODEX_THREAD_ID", "CLAUDE_CODE_SESSION_ID"):
        value = str(os.environ.get(var, "") or "").strip()
        if value:
            out.add(value)
    return out


def notify_workers(
    queue: str, text: str, max_idle_s: Optional[float] = None,
    exclude: Optional[Set[str]] = None,
    only: Optional[Set[str]] = None,
    limit: Optional[int] = None,
    fresh_wake_s: Optional[float] = None,
    now: Optional[float] = None,
    ticket_ref: str = "",
) -> int:
    """Push `text` to live workers on `queue` via their FIFO.

    Workers launched for one ref can only receive notices about that ticket.
    Filter before counting fresh wakes or allocating a delivery slot.

    ``max_idle_s`` defaults to the lifecycle release floor. A cache-cold worker
    is still the queue's valid worker and must be woken for new work; only a
    separately verified/released worker is skipped. Callers may pass a smaller
    bound when they specifically want warm-cache-only routing, or a larger one
    (e.g. RELEASED_TTL_S) when targeting workers that are idle by design, like
    one parked on a blocked ticket.

    ``exclude`` is a set of worker ids / session ids that must NOT be pushed
    to. Nothing here is news to the session that caused it: telling the
    session that just filed a ticket "a new ticket was filed, claim it"
    steers it mid-turn with an echo of its own command (WATCHTOWER-25, same
    class as WATCHTOWER-21's comment echo and the transition-notify actor
    drop).

    ``only``, if given, restricts delivery to workers whose worker_id is in
    the set -- e.g. waking specific blocked-only workers without nudging
    every other live worker on the queue too.

    A worker whose turn is still open is SKIPPED, not written to: the idle
    filter above preferentially selects warm workers, i.e. exactly the ones
    most likely to be mid-response, and a mid-turn FIFO write can truncate it.
    This path is a best-effort optimization whose miss is well-defined -- the
    worker picks the work up on the next reconcile tick.

    ``limit`` caps how many workers are woken, for "there is work to claim"
    notices (WT-129): only as many workers as there are claimable tickets
    can win a claim, and every other one spends a full model turn learning
    the claim returned nothing. Candidates are tried least-recently-woken
    first (``last_woken_at`` on the worker row, persisted because dispatch
    runs in the filing process, not the daemon), so successive notices
    rotate across idle workers instead of hammering one.

    ``fresh_wake_s`` (with ``limit``) treats a candidate woken within that
    many seconds as still holding an unanswered wake: it is not woken again
    and it counts against ``limit``. This is the fan-out timer -- a ticket
    another worker was told about seconds ago reaches a second worker only
    once that window passes without a claim.
    """
    if max_idle_s is None:
        max_idle_s = RELEASE_IDLE_S
    now = time.time() if now is None else now
    n = 0
    deferred = 0
    candidates: List[Dict[str, Any]] = []
    for w in list_workers():
        if not w.get("alive"):
            continue
        if w.get("queue") != queue:
            continue
        if w.get("ref") and w["ref"] != ticket_ref:
            continue
        if _worker_released(w):
            continue  # already released from queue staffing
        if only is not None and str(w.get("worker_id") or "") not in only:
            continue
        if _worker_idle_s(w) >= max_idle_s:
            continue
        if exclude and (
            str(w.get("worker_id") or "") in exclude
            or str(w.get("session_id") or "") in exclude
        ):
            continue  # never push a nudge back at whoever caused it
        candidates.append(w)
    if limit is not None:
        if fresh_wake_s is not None:
            told = {
                str(w.get("worker_id") or "") for w in candidates
                if now - _last_woken_s(w) < fresh_wake_s
            }
            limit -= len(told)
            candidates = [w for w in candidates
                          if str(w.get("worker_id") or "") not in told]
        # Stable sort: ties keep roster order, so behavior without stamps
        # (fresh workers) matches the old first-come order.
        candidates.sort(key=_last_woken_s)
    woken: List[str] = []
    for w in candidates:
        if limit is not None and n >= limit:
            break
        wid = str(w.get("worker_id") or "")
        if wid and wid in woken:
            continue  # duplicate roster row for a worker already reached
        got = _nudge_one(w, text)
        if got == "sent":
            n += 1
            if wid:
                woken.append(wid)
        elif got == "deferred":
            deferred += 1
    if limit is not None and woken:
        _stamp_woken(woken, now)
    if deferred:
        try:
            from .queue import _log
            _log(
                "NUDGE",
                f"{queue}: deferred {deferred} mid-turn worker(s); "
                "will retry on the next tick",
            )
        except Exception:
            pass
    return n


def _last_woken_s(w: Dict[str, Any]) -> float:
    """Epoch seconds of the worker's last limited wake, 0 if never."""
    try:
        return float(w.get("last_woken_at") or 0.0)
    except (TypeError, ValueError):
        return 0.0


def _stamp_woken(worker_ids: List[str], now: float) -> None:
    """Persist ``last_woken_at`` for wake rotation (WT-129). Best-effort: a
    lost stamp only weakens rotation for one notice."""
    ids = set(worker_ids)
    try:
        with _WorkersFileLock():
            data = _load()
            changed = False
            for row in data["workers"]:
                if str(row.get("worker_id") or "") in ids:
                    row["last_woken_at"] = float(now)
                    changed = True
            if changed:
                _save(data)
    except Exception:
        pass


def _nudge_one(w: Dict[str, Any], text: str, attempt: int = 1) -> str:
    """One worker's nudge, verified (WT-31 D4): ``sent`` / ``deferred`` /
    ``failed``. The ledger row (``nudge:<worker_id>``) is confirmed only when
    the nonce lands; a lost nudge is resent once, then the worker is marked
    ``undeliverable_since``.

    UDS first. It is steer by construction -- the frame goes at peer priority
    ``next``, which Claude injects into a running turn without aborting it --
    so unlike a FIFO write it is safe even mid-turn, and it arrives as a
    proper cross-session message rather than as text indistinguishable from
    the user's own typing. A mid-turn worker without UDS is deferred to the
    next tick rather than interrupted.

    WATCHTOWER-14: a worker with no fifo (or a failed write) used to get
    nothing at all. It goes through the shared adapter chain instead:
    verb=steer because a nudge is only useful before the turn it is nudging
    about ends, and expire=30 because a stale nudge is noise: the reconcile
    tick will produce a fresh one."""
    from . import liveness
    wid = str(w.get("worker_id") or "")
    sid = str(w.get("session_id") or "").strip()
    try:
        res = liveness.deliver(
            sid, text, purpose="nudge", dedupe_key=f"nudge:{wid}",
            queue=str(w.get("queue") or ""), worker_id=wid, session_id=sid,
            engine=str(w.get("engine") or "claude"),
            transports=("uds", "fifo", "message"), fifo=str(w.get("fifo") or ""),
            fifo_ready=lambda: not worker_turn_open(w), fifo_busy="defer",
            from_name="watchtower-reconciler",
            message={"verb": "steer", "expire": 30,
                     "delegate_timeout_s": _NUDGE_DELEGATE_TIMEOUT_S},
            attempt=attempt)
    except Exception:  # noqa: BLE001 - a nudge must never break reconcile
        return "failed"
    if res.get("state") == "deferred":
        return "deferred"
    return "sent" if res.get("ok") else "failed"


def nudge_silent_claim(item: Dict[str, Any], silent: Dict[str, Any],
                       text: str) -> Dict[str, Any]:
    """WT-153: steer a live claim owner whose session went silent. Verified
    delivery (nonce + ledger row, purpose ``nudge``, meta kind
    ``silent_claim``); a lost nudge is resent once by the nudge handler.
    The ledger row is the record ``liveness._silent_claim`` reads back."""
    from . import fyi, liveness
    ref = str(item.get("ref") or "")
    text += fyi.notice(item, trigger_recorded=False)
    sid = str(silent.get("session_id") or "")
    w = {"worker_id": str(silent.get("worker_id") or ""), "session_id": sid,
         "fifo": str(silent.get("fifo") or ""),
         "engine": str(silent.get("engine") or "claude")}
    try:
        return liveness.deliver(
            sid, text, purpose="nudge",
            dedupe_key=f"silent-claim:{ref}:{silent.get('claimed_at')}",
            ref=ref, queue=str(item.get("project") or ""), worker_id=w["worker_id"],
            session_id=sid, engine=w["engine"],
            transports=("uds", "fifo", "message"), fifo=w["fifo"],
            fifo_ready=(lambda: not worker_turn_open(w)) if w["fifo"] else None,
            fifo_busy="defer", from_name="watchtower-reconciler",
            message={"verb": "steer", "expire": 1800},
            meta={"kind": "silent_claim", "claimed_at": silent.get("claimed_at"),
                  "silent_s": int(float(silent.get("silent_s") or 0))})
    except Exception as exc:  # noqa: BLE001 - a nudge must never break the sweep
        return {"ok": False, "state": "failed", "error": f"{type(exc).__name__}: {exc}"}


def _set_undeliverable(worker_id: str, since: Optional[float]) -> bool:
    """Mark (or clear, ``since=None``) a worker whose nudges never land."""
    if not worker_id:
        return False
    try:
        with _WorkersFileLock():
            data = _load()
            for row in data["workers"]:
                if row.get("worker_id") != worker_id:
                    continue
                if since is None:
                    if "undeliverable_since" not in row:
                        return False
                    row.pop("undeliverable_since", None)
                else:
                    row.setdefault("undeliverable_since",
                                   time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(since)))
                _save(data)
                return True
    except Exception:
        return False
    return False


# Hard ceiling on how long the fifo-less fallback in notify_workers may wait
# for the delegate. The global delegate timeout is 30s on purpose (a false
# "failed" costs duplicate deliveries, which is worse than waiting), but this
# call site is different: notify_workers runs synchronously inside
# dispatch_after_enqueue, so every `wt add` and every dashboard ticket-create
# blocks on it, once per fifo-less worker on the queue. The nudge is a pure
# latency optimization whose miss is well-defined -- the reconcile tick picks
# the ticket up anyway -- so waiting 30s to maybe save 30s is a losing trade.
_NUDGE_DELEGATE_TIMEOUT_S = 5.0


# Cooldown between stuck-queue nudges to the same queue. A queue's `stuck`
# flag stays true every reconcile tick until progress resumes, so without a
# cooldown a persistently stuck queue would get re-nudged (and re-write to
# every live worker's FIFO) once per tick. Matches WARM_TTL_S: no point
# nudging more often than a worker's prompt cache stays warm anyway.
_STUCK_NUDGE_COOLDOWN_S = WARM_TTL_S
_last_stuck_nudge: Dict[str, float] = {}

# Grace period after a worker comes alive before it's eligible for a
# stuck-queue nudge. A ticket that sat unclaimed for a long time (no live
# worker to claim it) reads `stuck=True` the instant the queue gets staffed --
# before the fresh worker has had any chance to start up and run its first
# `wt claim`. Without this grace, a reconcile tick landing in that startup
# window nudges a worker that's had zero time to make progress (WT-101).
_NUDGE_STARTUP_GRACE_S = 45


def _all_workers_within_startup_grace(workers: List[Dict[str, Any]]) -> bool:
    """True if every live worker is too freshly started to plausibly have
    claimed a ticket yet -- a spawn/dispatch race, not real staleness."""
    return all(_worker_idle_s(w) < _NUDGE_STARTUP_GRACE_S for w in workers)


# Cooldown between blocked-worker wake nudges on the same queue, same rationale
# as _STUCK_NUDGE_COOLDOWN_S: claimable depth can persist across several
# reconcile ticks while the woken worker is still making its way through
# `wt claim`, and re-pushing every tick would just spam its FIFO.
_BLOCKED_WAKE_COOLDOWN_S = WARM_TTL_S
_last_blocked_wake: Dict[str, float] = {}


def _maybe_wake_blocked_workers(queue: str, wakeable: List[Dict[str, Any]]) -> int:
    """Wake blocked-only worker(s) that are being counted as staffed capacity
    for `queue` (CLIENT-CHAT-21), so they retry `wt claim` themselves instead
    of the reconciler spawning a second worker into the budget slot they're
    already covering.

    Uses RELEASED_TTL_S, not the default RELEASE_IDLE_S, as the idle bound --
    these workers are idle *by design* while parked on a blocked ticket, so
    the ordinary 30-minute release-candidate window would filter out exactly
    the workers this exists to reach. Rate-limited like the stuck-queue nudge.
    """
    from .queue import _log
    if not wakeable:
        return 0
    now = time.time()
    if now - _last_blocked_wake.get(queue, 0.0) < _BLOCKED_WAKE_COOLDOWN_S:
        return 0
    _last_blocked_wake[queue] = now
    nudge = (
        f"New work is claimable on {queue}. You're currently parked on a "
        "blocked ticket and covering this queue's worker budget, so no "
        "second worker will be spawned for it -- run `wt claim` again now; "
        "if it returns nothing, go back to waiting on the blocked ticket."
    )
    ids = {str(w.get("worker_id") or "") for w in wakeable if w.get("worker_id")}
    delivered = notify_workers(queue, nudge, max_idle_s=float(RELEASED_TTL_S), only=ids)
    _log(
        "NUDGE",
        f"blocked-only worker(s) covering spawn budget — woke {delivered}/{len(wakeable)}",
        queue=queue,
    )
    return delivered


def _release_stalled_sent_back() -> List[Dict[str, Any]]:
    """WT-34: release silent sent-back claims and tell the former holder."""
    from . import queue as _q
    released = _q.release_stalled_sent_back()
    for it in released:
        rel = it.get("sent_back_released") or {}
        wid = str(rel.get("worker_id") or "")
        if not wid:
            continue
        note = (f"{it.get('ref')} was sent back to you and showed no progress, so it "
                "was released to the pool for another worker. If it is still open "
                f"you may `wt claim {it.get('ref')} --worker {wid}` to take it back; "
                "do not close it without claiming.")
        try:
            notify_workers(str(it.get("project") or ""), note, only={wid}, ticket_ref=it["ref"])
        except Exception:
            pass
    return released


def _nudge_sent_back_holders(queue: str) -> set:
    """WT-34: targeted nudge naming each held sent-back ticket and its age.
    Returns the worker ids nudged, to exclude from the generic broadcast."""
    from . import queue as _q
    from .queue import _log
    out: set = set()
    for it in _q.sent_back_claims(queue):
        sb = it.get("sent_back") or {}
        wid = str(sb.get("worker_id") or it.get("claimed_by") or "")
        if not wid:
            continue
        mins = _q._sent_back_minutes(it)
        dl = _q._sent_back_deadline(it, mins)
        tail = (f" It is released to another worker at {_q._hhmmz(dl)} without progress."
                if dl else "")
        msg = (f"{it.get('ref')} was sent back to you {_q._age_min(sb.get('at'))}m ago "
               f"and is still unfixed. Work it before any other ticket, then `wt close`."
               f"{tail} A `wt comment {it.get('ref')}` counts as progress.")
        try:
            if notify_workers(queue, msg, only={wid}, ticket_ref=it["ref"]):
                out.add(wid)
        except Exception:
            pass
        _log("NUDGE", f"{it.get('ref')} sent-back holder {wid} nudged", queue=queue)
    return out


def _maybe_nudge_stuck_queue(queue: str, live_count: int, *,
                             claimed_claude: Set[str]) -> int:
    """Nudge live workers on a stuck-but-staffed queue to retry/continue.

    Rate-limited to once per ``_STUCK_NUDGE_COOLDOWN_S`` per queue. Returns
    the number of workers notified (0 if on cooldown or none warm)."""
    from . import config
    from .queue import _log
    now = time.time()
    if now - _last_stuck_nudge.get(queue, 0.0) < _STUCK_NUDGE_COOLDOWN_S:
        return 0
    _last_stuck_nudge[queue] = now
    claim_filter = "".join(f" --type {t}" for t in config.claim_types(queue))
    nudge = (
        f"No ticket has closed on {queue} in a while despite {live_count} live "
        "worker(s) here. This can happen when a turn errors out on a transient "
        "API/connectivity fault and gets stuck instead of continuing. If your "
        f"last turn errored, retry now: `wt claim -q {queue} --worker <your-id>"
        f"{claim_filter} "
        "--json` and keep draining."
    )
    try:
        held = _nudge_sent_back_holders(queue)  # WT-34: they get a targeted nudge
    except Exception:
        held = set()
    delivered = notify_workers(queue, nudge, exclude=(held | claimed_claude) or None)
    _log("NUDGE", f"stuck queue — nudged {delivered}/{live_count} live worker(s)",
         queue=queue)
    return delivered


def _find_claude_session_row(session_id: str) -> Optional[Dict[str, Any]]:
    """Find a live Claude Code session's peer-registry row by sessionId.

    Scans $CLAUDE_CONFIG_DIR/sessions (or ~/.claude/sessions). Returns None
    when nothing matches, or when MORE THAN ONE registry file matches the
    same sessionId -- two live rows can genuinely coexist (e.g. a --resume
    fork of the same session running as a second process), and dialing an
    arbitrary one of them risks reaching the wrong process. Callers must
    treat None as "not dialable over UDS right now", never as an error
    worth surfacing.
    """
    session_id = str(session_id or "").strip()
    if not session_id:
        return None
    claude_home = Path(
        os.environ.get("CLAUDE_CONFIG_DIR") or (Path.home() / ".claude")
    )
    try:
        files = list((claude_home / "sessions").glob("*.json"))
    except OSError:
        return None
    matches: List[Dict[str, Any]] = []
    for f in files:
        try:
            data = json.loads(f.read_text())
        except (OSError, ValueError):
            continue
        if isinstance(data, dict) and data.get("sessionId") == session_id:
            matches.append(data)
    if len(matches) != 1:
        return None
    return matches[0]


def _uds_delivery_receipt(
    session_id: str, msg_id: str, body: str, start_offset: int, timeout_s: float = 2.0
) -> str:
    """Delivery receipt for a peer-socket send: "delivered", "held", "queued", "unknown".

    Ported from claude-command-center's server.py:_transcript_peer_receipt.
    A successful socket write is NOT delivery -- Claude Code silently holds
    (and later expires) an unattested cross-session message sent to a
    bypass-mode receiver, so only an echo of our msg_id (or an explicit
    "Held peer message" row) in the transcript counts as proof. Scans only
    bytes appended at or after start_offset, so a stale row from an earlier
    message can never be mistaken for this send's receipt.
    """
    msg_id = str(msg_id or "")
    if not msg_id:
        return "unknown"
    claude_home = Path(
        os.environ.get("CLAUDE_CONFIG_DIR") or (Path.home() / ".claude")
    )
    try:
        paths = list((claude_home / "projects").glob(f"*/{session_id}.jsonl"))
    except OSError:
        paths = []
    if len(paths) != 1:
        return "unknown"
    path = paths[0]
    id_forms = (f'"msg_id": "{msg_id}"', f'"msg_id":"{msg_id}"')
    preview = ""
    for line in str(body or "").splitlines():
        line = line.strip()
        if line:
            preview = line[:40]
            break
    preview_json = json.dumps(preview, ensure_ascii=False)[1:-1] if preview else ""
    start_offset = max(0, int(start_offset or 0))
    deadline = time.time() + timeout_s
    queued = False
    while True:
        try:
            with open(path, "rb") as fh:
                fh.seek(0, 2)
                size = fh.tell()
                if size > start_offset:
                    fh.seek(start_offset)
                    tail = fh.read().decode("utf-8", "replace")
                else:
                    tail = ""
            if any(form in tail for form in id_forms):
                return "delivered"
            if preview_json and "Held peer message" in tail and preview_json in tail:
                return "held"
            if preview_json and not queued:
                for line in tail.splitlines():
                    if (
                        ('"type": "queue-operation"' in line or '"type":"queue-operation"' in line)
                        and ('"operation": "enqueue"' in line or '"operation":"enqueue"' in line)
                        and preview_json in line
                    ):
                        queued = True
                        break
        except OSError:
            pass
        if time.time() >= deadline:
            return "queued" if queued else "unknown"
        time.sleep(0.25)


# Mirrors CCC's _SLASH_COMMAND_TRIGGER_RE (server.py). Keep the two in sync.
_SLASH_COMMAND_RE = re.compile(
    r"^\s*/[A-Za-z][A-Za-z0-9_-]*(?::[A-Za-z0-9_-]+)*(?=\s|$)"
)


def deliver_via_uds(
    session_id: str, text: str, *, from_name: str = "watchtower", attr=None,
    priority: str = "next", before_send=None, wait_for_receipt: bool = True,
) -> Optional[Dict[str, Any]]:
    """Deliver `text` to a Claude session over its native peer socket.

    A caller with its own receipt ledger can use `wait_for_receipt=False` to
    receive socket acceptance as pending and confirm it out of band.

    Returns a result dict ONLY when a delivery receipt confirms the frame
    actually reached the target -- a successful socket write alone is not
    delivery, since a bypass-mode receiver silently holds (and later
    expires) an unattested cross-session message. Returns None on any
    failure, hold, ambiguity, or unconfirmed send so the caller falls
    through to the legacy transports unchanged.

    Keyed by session id rather than a worker record so every WT caller can
    reach it -- the release path and the reconciler nudge both need it.

    UDS is *steer by construction*: the frame is sent at peer priority
    ``next``, which Claude injects into a running turn without aborting it
    (measured 2026-08-30). That is why callers may use this even on a worker
    whose turn is open, where a raw FIFO write would truncate the response.
    """
    # CCC-1000 Phase 4: a slash command cannot execute over UDS in any framing
    # (measured 2026-08-30 -- five sends, wrapped and raw, priority now and
    # next, none executed). Claude's peer listener hands the frame's content to
    # the session as message *content* and never parses it as a command, so
    # sending one here would return a delivery receipt for text that just sits
    # inert. Fall through to the fifo path, which does execute slash commands.
    if _SLASH_COMMAND_RE.match(str(text or "")):
        return None
    session_id = str(session_id or "").strip()
    if not session_id:
        return None
    row = _find_claude_session_row(session_id)
    if row is None:
        return None
    from . import peer_uds
    target = peer_uds.resolve_target(row)
    if not target.get("ok"):
        return None
    claude_home = Path(
        os.environ.get("CLAUDE_CONFIG_DIR") or (Path.home() / ".claude")
    )
    token = peer_uds.load_peer_token(
        claude_home / "sessions", target["pid"], target["socket_path"]
    )
    from . import sender_envelope as envelope
    attr = attr or envelope.from_text(text) or envelope.service("wt:release" if "reconciler" in from_name else "wt:notify", session_id, from_name)
    attr = envelope.relay(attr, "wt-uds", attested_mode="bypass", delivered=session_id)
    msg_id = attr["message_id"]
    from_name = attr["author"].get("name_at_send") or "Unattributed sender"
    text = envelope.carry(text, attr, app="wt")
    envelope.journal(attr, app="wt", event="transport", transport_id=msg_id)
    reply_addr = str((attr.get("reply_to") or {}).get("addr") or "") if envelope.enabled("wt") else ""
    if not reply_addr.startswith("uds:"):
        reply_addr = ""
    try:
        lines = peer_uds.build_frame_lines(
            peer_uds.wrap(text, from_addr=reply_addr, from_name=from_name, from_mode="bypass"),
            token=token,
            from_addr=reply_addr,
            msg_id=msg_id,
            priority=priority,
        )
    except ValueError:
        return None
    start_offset = _claude_transcript_bytes(session_id) if wait_for_receipt else 0
    if before_send is not None and (not token or not before_send(target)):
        return None
    result = peer_uds.send_lines(target["socket_path"], lines)
    if not result.get("ok"):
        return None
    if not wait_for_receipt:
        return {"transport": "uds", "delivered": False, "pending": True, "error": ""}
    verdict = _uds_delivery_receipt(session_id, msg_id, text, start_offset)
    if verdict == "unknown":
        try:
            window = max(0, min(60, float(os.environ.get("WT_UDS_RECONCILE_S", "30"))))
        except ValueError:
            window = 30
        verdict = _uds_delivery_receipt(session_id, msg_id, text, start_offset, timeout_s=window)
    if verdict not in ("delivered", "queued"):
        envelope.journal(attr, app="wt", event="possible_duplicate", reason=verdict, transport_id=msg_id)
        print(
            f"[watchtower] uds send to {session_id} reported ok but "
            f"receipt verdict={verdict!r} -- falling back",
            file=sys.stderr,
        )
        return None
    return {"transport": "uds", "delivered": True, "error": ""}


_PROVIDER_RECOVERY_GRACE_S = 30
_PROVIDER_RECOVERY_COOLDOWN_S = 300
_PROVIDER_RECOVERY_MAX_ATTEMPTS = 3
_RECOVERY_CLAIM_FIELDS = (
    "status", "claimed_by", "claimed_machine", "claimed_session_id", "claimed_at",
    "answered_at",
)
_RECOVERY_WORKER_FIELDS = ("worker_id", "pid", "pid_started", "log", "session_id")


def _recoverable_claude_claim(item, worker):
    from . import queue as q
    return bool(
        item.get("status") == "in_progress"
        and not item.get("needs_input")
        and not item.get("pipeline_foreign")
        and not q.supervision_owns(item)
        and not item.get("parked")
        and (item.get("answer_dispatch") or {}).get("state") not in {"pending", "dispatching"}
        and (item.get("pending_answer") or {}).get("state", "none") in q.ANSWER_SETTLED
        and item.get("claimed_by") == worker.get("worker_id")
        and item.get("claimed_machine") == q.machine_tag()
        and item.get("claimed_session_id") == worker.get("session_id")
        and item.get("claimed_at")
    )


def _claude_recovery_attempts(worker, item, failure):
    key = [item["ref"], item["claimed_at"], worker["session_id"]]
    prior = worker.get("provider_recovery") or {}
    attempts = prior.get("attempts", []) if prior.get("claim") == key else []
    if (len(attempts) >= _PROVIDER_RECOVERY_MAX_ATTEMPTS
            or any(a["turn"] == failure.turn for a in attempts)
            or (attempts and time.time() - attempts[-1]["at"] < _PROVIDER_RECOVERY_COOLDOWN_S)):
        return None
    return {
        "claim": key,
        "attempts": [*attempts, {"turn": failure.turn, "at": time.time()}],
    }


def _claude_recovery_ready(failure):
    return time.time() >= max(
        failure.written_at + _PROVIDER_RECOVERY_GRACE_S, failure.reset_at or 0,
    )


def _claude_recovery_turn_unchanged(worker, failure):
    if failure.reset_at is not None:
        # A newer native turn can advance only the durable transcript.
        if not 0 < _claude_transcript_mtime(worker) <= failure.written_at:
            return False
    return failure.unchanged(worker["log"])


def _reserve_claude_recovery(worker, item, failure, target):
    """Fence the pending peer write at the last possible moment."""
    from . import queue as q
    wid, pid = worker["worker_id"], worker["pid"]
    current = q.get(item["ref"])
    expect = {key: item.get(key) for key in _RECOVERY_CLAIM_FIELDS}
    if (not _claude_recovery_ready(failure)
            or not current or not q.claim_expect_holds(current, expect)
            or not _recoverable_claude_claim(current, worker)):
        return False
    row = _find_claude_session_row(worker["session_id"])
    peer_pid = target["pid"]
    if (not row or row.get("pid") != peer_pid
            or row.get("messagingSocketPath") != target["socket_path"]):
        return False
    # The native process can sit underneath a WatchTower launcher.
    if (not _pid_alive(peer_pid)
            or (peer_pid != pid and not _pid_is_descendant(peer_pid, pid))):
        return False
    try:
        status_at = float(row.get("statusUpdatedAt") or 0) / 1000
    except (TypeError, ValueError):
        return False
    status = row.get("status")
    if status != "idle" and not (status == "busy" and 0 < status_at <= failure.written_at):
        return False
    if failure.reset_at is not None and status != "idle":
        return False

    with _WorkersFileLock():
        data = _load()
        rows = [rec for rec in data["workers"] if rec.get("worker_id") == wid]
        if len(rows) != 1:
            return False
        rec = rows[0]
        if (any(rec.get(key) != worker.get(key) for key in _RECOVERY_WORKER_FIELDS)
                or _worker_released(rec) or not _pid_alive(pid)
                or _worker_pid_identity(rec, pid) != "match"
                or not _claude_recovery_turn_unchanged(worker, failure)):
            return False
        # Reserve before writing. An interrupted or ambiguous socket send
        # cannot trigger a second message for the same failed turn.
        reservation = _claude_recovery_attempts(rec, item, failure)
        if reservation is None:
            return False
        rec["provider_recovery"] = reservation
        _save(data)
    return _claude_recovery_turn_unchanged(worker, failure)


def _send_claude_recovery(sid, body, guard):
    # Queue behind input that raced the final check. A FIFO or a different
    # session could interrupt work or replay an ambiguously delivered wake.
    return deliver_via_uds(sid, body, from_name="watchtower-recovery",
                           priority="later", before_send=guard, wait_for_receipt=False)


def _recover_claimed_claude_workers(workers, claims):
    """Recover the held ticket even when the queue is healthy or has no backlog."""
    from . import claude_recovery, liveness, queue as q
    by_worker: Dict[str, List[Dict[str, Any]]] = {}
    for claim in claims:
        if claim.get("claimed_by"):
            by_worker.setdefault(claim["claimed_by"], []).append(claim)
    for worker in workers:
        wid = worker.get("worker_id")
        owned = by_worker.get(wid, [])
        if (not worker.get("alive") or worker.get("engine") != "claude"
                or worker.get("kind") == "adhoc" or worker.get("stage")
                or not worker.get("session_id") or not worker.get("pid_started")
                or not worker.get("log") or len(owned) != 1):
            continue
        item = owned[0]
        if not _recoverable_claude_claim(item, worker):
            continue
        failure = claude_recovery.terminal_failure(worker["log"], worker["session_id"])
        claimed_at = q._iso_ts(item["claimed_at"])
        process_at = max(q._iso_ts(worker.get("started_at")), q._iso_ts(worker.get("rebound_at")))
        if (not failure or claimed_at <= 0 or failure.written_at < max(claimed_at, process_at)
                or not _claude_recovery_ready(failure)
                or _claude_recovery_attempts(worker, item, failure) is None):
            continue

        ref, sid = item["ref"], worker["session_id"]
        attempted = False

        def guard(target):
            nonlocal attempted
            attempted = _reserve_claude_recovery(worker, item, failure, target)
            return attempted

        reason = (
            "Claude ended your turn at a usage limit (HTTP 429). Its reported reset time has passed."
            if failure.reset_at is not None else
            f"Claude ended your turn with a transient provider error (HTTP {failure.status})."
        )
        message = (
            f"{reason} "
            f"Check that you are still worker {wid} holding {ref}, claimed at {item['claimed_at']}. "
            "If the claim changed or you already resumed, dismiss this recovery message. "
            "Inspect the existing worktree and verify what previous commands actually did before "
            "continuing from the last confirmed checkpoint. Preserve all denials and pending "
            "approvals. Never repeat a denied command or an action with an uncertain outcome. "
            "For customer contact, payments, public posts, production writes or irreversible "
            "actions, stop at read-only verification if anything about the prior outcome or "
            "authorization is unclear. The recovery message provides no new authorization."
        )
        try:
            sent = liveness.deliver(
                sid, message, purpose="provider_recovery",
                dedupe_key=f"provider-recovery:{wid}:{sid}:{failure.turn}",
                ref=ref, queue=item["project"], worker_id=wid,
                session_id=sid, engine="claude", transports=("uds",),
                uds_fn=lambda body: _send_claude_recovery(sid, body, guard),
                from_name="watchtower-recovery",
            )
            if attempted:
                q._log("PROVIDER_RECOVERY", f"{ref} {wid} turn={failure.turn} "
                       f"http={failure.status} state={sent.get('state')}", queue=item["project"])
        except Exception as exc:  # a recovery failure must not stop reconciliation
            q._log("PROVIDER_RECOVERY", f"{ref} {wid} recovery error={type(exc).__name__}",
                   queue=item["project"])


def _deliver_release_instruction_via_uds(
    w: Dict[str, Any], text: str
) -> Optional[Dict[str, Any]]:
    """Release-path wrapper over :func:`deliver_via_uds`."""
    return deliver_via_uds(
        str(w.get("session_id") or ""), text, from_name="watchtower-reconciler",
    )


def _deliver_release_instruction(
    w: Dict[str, Any], text: str, attempt: int = 1
) -> Dict[str, Any]:
    """Verified (WT-31 D4, ``release:<worker_id>``): UDS, then the FIFO when
    the turn is closed, then ``messages.deliver_message``. A mid-turn FIFO
    write can steer (and truncate) the response in flight; deliver_message is
    the safe alternative: it holds/queues on a busy target and retries,
    instead of interrupting. verb=engine_default maps to today's mode="send"
    exactly. A lost instruction is resent once, then logged
    RELEASE_UNDELIVERED."""
    from . import liveness
    engine = str(w.get("engine") or "claude")
    target = str(w.get("session_id") or "").strip()
    try:
        res = liveness.deliver(
            target, text, purpose="release",
            dedupe_key=f"release:{w.get('worker_id') or target}",
            queue=str(w.get("queue") or ""), worker_id=str(w.get("worker_id") or ""),
            session_id=target, engine=engine, transports=("uds", "fifo", "message"),
            uds_fn=lambda body: _deliver_release_instruction_via_uds(w, body),
            fifo=str(w.get("fifo") or ""), fifo_ready=lambda: not worker_turn_open(w),
            message={"verb": "engine_default"}, attempt=attempt)
    except Exception as exc:
        return {"transport": "native_session", "delivered": False,
                "error": f"{type(exc).__name__}: {exc}"}
    transport = str(res.get("transport") or "")
    if transport in ("uds", "fifo"):
        return {"transport": transport, "delivered": bool(res.get("ok")),
                "error": str(res.get("error") or "")}
    if not target:
        return {"transport": "unavailable", "delivered": False,
                "error": "missing session id"}
    delivered = bool(res.get("ok"))
    return {"transport": "native_session", "delivered": delivered,
            "error": "" if delivered else str(res.get("error") or "delivery failed")}


def _audit_value(value: Any) -> str:
    if value is True:
        return "true"
    if value is False:
        return "false"
    if value is None:
        return "missing"
    if isinstance(value, (int, float)):
        if isinstance(value, float) and value == float("inf"):
            return "infinite"
        return str(value)
    if isinstance(value, (list, dict)):
        return json.dumps(
            value, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        )
    text = str(value)
    if text and re.fullmatch(r"[A-Za-z0-9_./:@+\-=]+", text):
        return text
    return json.dumps(text, separators=(",", ":"), ensure_ascii=False)


def _audit_detail(**fields: Any) -> str:
    return " ".join(f"{key}={_audit_value(value)}" for key, value in fields.items())


_SPAWN_CAUSE_TEXT = {
    "initial_staffing": "initial staffing",
    "scale_up": "scale up",
    "dead_worker_recovery": "replacing a dead worker",
    "release_replacement": "replacing a released worker",
    "manual_or_run_once": "manual run",
}

_ZERO_SPAWN_TEXT = {
    "live_workers_cover_claimable_work": "live workers already cover the claimable work",
    "no_claimable_work": "nothing claimable",
    "auto_drain_off": "auto-drain is off",
    "depth_lookup_failed": "could not read the queue",
    "surplus_staffing_after_release": "already over-staffed",
    "staffing_sufficient_after_release": "already fully staffed",
}


def _spawn_plan_summary(plan: Dict[str, Any]) -> str:
    """One plain-English sentence for a SPAWN_PLAN line; the key=value audit
    fields still follow it for machines."""
    running = f"{plan['eligible_after']}/{plan['desired']} workers running"
    work = f"{plan['claimable_depth']} of {plan['total_open']} open tickets claimable"
    cause = _SPAWN_CAUSE_TEXT.get(plan["cause"], plan["cause"])
    if plan["requested"] > 0:
        noun = "worker" if plan["requested"] == 1 else "workers"
        return f"wants to spawn {plan['requested']} {noun} ({cause}); {running}, {work} |"
    why = _ZERO_SPAWN_TEXT.get(plan["zero_spawn_reason"], plan["zero_spawn_reason"])
    return f"no spawn wanted: {why}; {running}, {work} |"


def _whole_age(value: Any) -> Any:
    age = float(value)
    return int(age) if age != float("inf") else age


def _file_activity(path: Optional[Path], source: str) -> Dict[str, Any]:
    if path is None:
        return {
            "source": source,
            "path": "missing",
            "exists": False,
            "mtime": 0.0,
            "age_s": float("inf"),
            "error": "missing",
        }
    try:
        stat = path.stat()
    except OSError as exc:
        return {
            "source": source,
            "path": str(path),
            "exists": False,
            "mtime": 0.0,
            "age_s": float("inf"),
            "error": f"{type(exc).__name__}: {exc}",
        }
    return {
        "source": source,
        "path": str(path),
        "exists": True,
        "mtime": stat.st_mtime,
        "age_s": max(0.0, time.time() - stat.st_mtime),
        "error": "",
    }


def _glob_paths(root: Path, pattern: str) -> List[Path]:
    """``root.glob(pattern)`` via glob.glob: Path.glob over the dated Codex
    and per-project Claude trees cost ~1.5% of daemon CPU (WT-122). Hidden
    names still match, as with Path.glob; sorted for a stable order."""
    return [Path(p) for p in sorted(_glob.glob(
        os.path.join(_glob.escape(str(root)), pattern), include_hidden=True))]


def _newest_matching_path(paths: Any) -> tuple:
    newest_path: Optional[Path] = None
    newest_mtime = 0.0
    lookup_error = ""
    try:
        for path in paths:
            try:
                mtime = path.stat().st_mtime
            except OSError as exc:
                lookup_error = f"{type(exc).__name__}: {exc}"
                continue
            if mtime >= newest_mtime:
                newest_path = path
                newest_mtime = mtime
    except OSError as exc:
        lookup_error = f"{type(exc).__name__}: {exc}"
    return newest_path, lookup_error


def _matched_activity(paths: Any, source: str, search_path: str) -> Dict[str, Any]:
    path, lookup_error = _newest_matching_path(paths)
    activity = _file_activity(path, source)
    if lookup_error:
        activity["error"] = lookup_error
        if path is None:
            activity["path"] = search_path
    return activity


def _engine_activity(w: Dict[str, Any]) -> Dict[str, Any]:
    engine = str(w.get("engine") or "").lower()
    session_id = str(w.get("session_id") or "").strip()
    if not session_id:
        return _file_activity(None, f"{engine or 'engine'}_activity")
    if engine == "codex":
        from . import config
        roots = _worker_codex_roots(w, config) or [config.codex_default_home() / "sessions"]
        pattern = f"*/*/*/*{_glob.escape(session_id)}.jsonl"

        def _all_rollouts():
            for sessions in roots:
                try:
                    yield from _glob_paths(sessions, pattern)
                except OSError:
                    continue
        return _matched_activity(
            _all_rollouts(),
            "codex_rollout",
            str(roots[0] / pattern),
        )
    if engine == "claude":
        home = Path(
            os.environ.get("CLAUDE_CONFIG_DIR") or (Path.home() / ".claude")
        )
        pattern = f"*/{_glob.escape(session_id)}.jsonl"
        return _matched_activity(
            _glob_paths(home / "projects", pattern),
            "claude_transcript",
            str(home / "projects" / pattern),
        )
    if engine == "kimi":
        home = Path(
            os.environ.get("KIMI_CODE_HOME") or (Path.home() / ".kimi-code")
        )
        pattern = f"*/{_glob.escape(session_id)}/agents/*/wire.jsonl"
        return _matched_activity(
            _glob_paths(home / "sessions", pattern),
            "kimi_wire",
            str(home / "sessions" / pattern),
        )
    if engine == "antigravity":
        # The AGY CLI keeps each conversation in its own SQLite db. The db and
        # its WAL are written per step; the -shm index is excluded because any
        # reader (CCC, sqlite3) touches it without the worker doing anything.
        home = Path(
            os.environ.get("WATCHTOWER_ANTIGRAVITY_HOME")
            or (Path.home() / ".gemini" / "antigravity-cli")
        )
        conv = home / "conversations"
        return _matched_activity(
            (
                p for p in (conv / f"{session_id}.db", conv / f"{session_id}.db-wal")
                if p.exists()
            ),
            "antigravity_conversation",
            str(conv / f"{session_id}.db"),
        )
    return _file_activity(None, f"{engine or 'engine'}_activity")


def _started_activity(w: Dict[str, Any]) -> Dict[str, Any]:
    started = str(w.get("started_at") or "")
    try:
        dt = datetime.strptime(started, "%Y-%m-%dT%H:%M:%SZ").replace(
            tzinfo=timezone.utc
        )
        timestamp = dt.timestamp()
    except (TypeError, ValueError):
        timestamp = 0.0
    return {
        "source": "started_at",
        "path": "missing",
        "exists": bool(timestamp),
        "mtime": timestamp,
        "age_s": (
            max(0.0, time.time() - timestamp)
            if timestamp else float("inf")
        ),
    }


def _activity_evidence(w: Dict[str, Any]) -> Dict[str, Any]:
    log_path = Path(str(w.get("log"))) if w.get("log") else None
    wt_log = _file_activity(log_path, "watchtower_stdout")
    engine_activity = _engine_activity(w)
    started = _started_activity(w)
    file_evidence = [
        row for row in (wt_log, engine_activity) if row.get("exists")
    ]
    effective = (
        max(
            file_evidence,
            key=lambda row: float(row.get("mtime") or 0.0),
        )
        if file_evidence else started
    )
    return {
        "wt_log": wt_log,
        "engine_activity": engine_activity,
        "effective": effective,
    }


def _persist_worker_audit_state(worker_id: str, state: Dict[str, Any]) -> bool:
    try:
        with _WorkersFileLock():
            data = _load()
            for row in data["workers"]:
                if row.get("worker_id") == worker_id:
                    row["lifecycle_audit"] = state
                    _save(data)
                    return True
    except Exception:
        return False
    return False


def _patch_worker_audit_state(
    worker_id: str,
    *,
    updates: Optional[Dict[str, Any]] = None,
    remove: Optional[List[str]] = None,
) -> bool:
    try:
        with _WorkersFileLock():
            data = _load()
            for row in data["workers"]:
                if row.get("worker_id") != worker_id:
                    continue
                state = (
                    dict(row.get("lifecycle_audit"))
                    if isinstance(row.get("lifecycle_audit"), dict)
                    else {}
                )
                state.update(updates or {})
                for key in (remove or []):
                    state.pop(key, None)
                row["lifecycle_audit"] = state
                _save(data)
                return True
    except Exception:
        return False
    return False


def _audit_fingerprint(snapshot: Dict[str, Any]) -> str:
    stable = {
        "queue": snapshot["queue"],
        "worker_id": snapshot["worker_id"],
        "session_id": snapshot["session_id"],
        "pid": snapshot["pid"],
        "engine": snapshot["engine"],
        "model": snapshot["model"],
        "kind": snapshot["kind"],
        "floor_s": snapshot["floor_s"],
        "pid_alive": snapshot["pid_alive"],
        "pid_identity": snapshot["pid_identity"],
        "pid_started": snapshot["pid_started"],
        "pid_started_current": snapshot["pid_started_current"],
        "wt_log_path": snapshot["wt_log"]["path"],
        "wt_log_exists": snapshot["wt_log"]["exists"],
        "wt_log_mtime": snapshot["wt_log"]["mtime"],
        "wt_log_error": snapshot["wt_log"]["error"],
        "engine_path": snapshot["engine_activity"]["path"],
        "engine_exists": snapshot["engine_activity"]["exists"],
        "engine_mtime": snapshot["engine_activity"]["mtime"],
        "engine_error": snapshot["engine_activity"]["error"],
        "effective_source": snapshot["effective"]["source"],
        "effective_mtime": snapshot["effective"]["mtime"],
        "queue_read": snapshot["queue_read"],
        "queue_error": snapshot["queue_error"],
        "worker_refs": snapshot["worker_refs"],
        "session_refs": snapshot["session_refs"],
        "blocked_refs": snapshot["blocked_refs"],
        "released": snapshot["released"],
        "reasons": snapshot["reasons"],
    }
    raw = json.dumps(stable, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(raw).hexdigest()[:20]


def _idle_snapshot(
    w: Dict[str, Any],
    max_idle_s: float,
    *,
    items: Optional[List[Dict[str, Any]]] = None,
    queue_error: str = "",
) -> Dict[str, Any]:
    evidence = _activity_evidence(w)
    worker_id = str(w.get("worker_id") or "")
    session_id = str(w.get("session_id") or "")
    owned_by_worker = [
        str(item.get("ref") or "")
        for item in (items or [])
        if item.get("status") == "in_progress"
        and worker_id
        and str(item.get("claimed_by") or "") == worker_id
    ]
    owned_by_session = [
        str(item.get("ref") or "")
        for item in (items or [])
        if item.get("status") == "in_progress"
        and session_id
        and session_id in {
            str(item.get("claimed_by") or ""),
            str(item.get("claimed_session_id") or ""),
        }
    ]
    owned_refs = set(owned_by_worker + owned_by_session)
    # WT-28: a worker retaining a parked ticket (or an unexpired affinity
    # reservation) for an unanswered question is never idle-released.
    parked_refs = sorted(
        str(it.get("ref") or "")
        for it in (_parked_rows(items=items or []) + _affinity_rows(items=items or []))
        if worker_id and worker_id in {
            str((it.get("parked") or {}).get("worker_id") or ""),
            str((it.get("pending_answer") or {}).get("prior_worker_id") or "")
            if it.get("status") == "open" else "",
        }
    )
    blocked_refs = [
        str(item.get("ref") or "")
        for item in (items or [])
        if str(item.get("ref") or "") in owned_refs
        and bool(item.get("needs_input") or item.get("blocked_at"))
    ]
    # A worker holding ONLY blocked tickets used to be preserved forever --
    # correct while someone might answer any minute, wasteful once nobody
    # has in hours. `wt answer` never depends on this exact process staying
    # alive: messages.deliver tries the live FIFO first, but falls through
    # to a headless resume fork keyed on session_id when it's gone, so the
    # same session picks the answer up regardless. Past this ceiling it's
    # safe to let the normal idle-release path reclaim the worker like any
    # other idle one -- reusing RELEASED_TTL_S (not a separate constant)
    # means a worker stuck on a blocked-only claim gets released at that
    # point and reaped RELEASED_TTL_S after that, ~2x this constant total,
    # instead of adding a third independent timer to reason about.
    blocked_only_past_ceiling = (
        bool(owned_refs)
        and owned_refs == set(blocked_refs)
        and evidence["effective"]["age_s"] >= RELEASED_TTL_S
    )
    reasons: List[str] = []
    engine = str(w.get("engine") or "").lower()
    pid_alive = bool(w.get("alive"))
    recorded_pid_token = str(w.get("pid_started") or "")
    current_pid_token = (
        _pid_start_token(int(w.get("pid") or 0)) if pid_alive else ""
    )
    pid_identity = bool(
        recorded_pid_token
        and current_pid_token
        and recorded_pid_token == current_pid_token
    )
    if not pid_alive:
        reasons.append("pid_not_alive")
    if not pid_identity:
        reasons.append("pid_identity_unknown")
    if queue_error:
        reasons.append("queue_read_error")
    if not blocked_only_past_ceiling:
        if owned_by_worker:
            reasons.append("owned_by_worker")
        if owned_by_session:
            reasons.append("owned_by_session")
        if blocked_refs:
            reasons.append("blocked_ticket")
    if parked_refs:
        reasons.append("parked_retention")
    if not session_id:
        reasons.append("session_identity_missing")
    if not worker_id:
        reasons.append("worker_identity_missing")
    if not str(w.get("queue") or ""):
        reasons.append("queue_identity_missing")
    if engine not in {"claude", "codex", "kimi", "antigravity"}:
        reasons.append("authoritative_activity_unknown")
    elif session_id:
        if not evidence["engine_activity"]["exists"]:
            reasons.append("authoritative_activity_missing")
        if evidence["engine_activity"]["error"] not in ("", "missing"):
            reasons.append("authoritative_activity_unreadable")
    if not evidence["wt_log"]["exists"] and not evidence["engine_activity"]["exists"]:
        reasons.append("activity_evidence_missing")
    snapshot = {
        "queue": str(w.get("queue") or "missing"),
        "worker_id": worker_id,
        "session_id": session_id or "missing",
        "pid": int(w.get("pid") or 0),
        "engine": str(w.get("engine") or "missing"),
        "model": str(w.get("model") or "missing"),
        "kind": str(w.get("kind") or "drain"),
        "released": _worker_released(w),
        "pid_alive": pid_alive,
        "pid_identity": pid_identity,
        "pid_started": recorded_pid_token or "missing",
        "pid_started_current": current_pid_token or "missing",
        "wt_log": evidence["wt_log"],
        "engine_activity": evidence["engine_activity"],
        "effective": evidence["effective"],
        "idle_s": evidence["effective"]["age_s"],
        "floor_s": int(max_idle_s),
        "queue_read": "error" if queue_error else "success",
        "queue_error": queue_error,
        "worker_refs": sorted(owned_by_worker),
        "session_refs": sorted(owned_by_session),
        "blocked_refs": sorted(blocked_refs),
        "parked_refs": parked_refs,
        "reasons": sorted(set(reasons)),
    }
    snapshot["fingerprint"] = _audit_fingerprint(snapshot)
    return snapshot


def _idle_bundle(
    snapshot: Dict[str, Any],
    evaluation_id: str,
    decision: str,
    release_id: str = "",
) -> List[tuple]:
    queue_name = snapshot["queue"]
    effective = snapshot["effective"]
    candidate = _audit_detail(
        evaluation_id=evaluation_id,
        queue=queue_name,
        worker_id=snapshot["worker_id"],
        session_id=snapshot["session_id"],
        pid=snapshot["pid"],
        engine=snapshot["engine"],
        model=snapshot["model"],
        kind=snapshot["kind"],
        released=snapshot["released"],
        floor_s=snapshot["floor_s"],
        effective_source=effective["source"],
        effective_age_s=_whole_age(effective["age_s"]),
    )
    signals = [
        _audit_detail(
            evaluation_id=evaluation_id,
            signal="pid_alive",
            value=snapshot["pid_alive"],
            source="tracked_pid",
        ),
        _audit_detail(
            evaluation_id=evaluation_id,
            signal="pid_identity",
            value=snapshot["pid_identity"],
            recorded_start=snapshot["pid_started"],
            current_start=snapshot["pid_started_current"],
        ),
        _audit_detail(
            evaluation_id=evaluation_id,
            signal="watchtower_stdout",
            path=snapshot["wt_log"]["path"],
            exists=snapshot["wt_log"]["exists"],
            mtime=snapshot["wt_log"]["mtime"],
            age_s=_whole_age(snapshot["wt_log"]["age_s"]),
            error=snapshot["wt_log"]["error"] or "none",
        ),
        _audit_detail(
            evaluation_id=evaluation_id,
            signal=snapshot["engine_activity"]["source"],
            path=snapshot["engine_activity"]["path"],
            exists=snapshot["engine_activity"]["exists"],
            mtime=snapshot["engine_activity"]["mtime"],
            age_s=_whole_age(snapshot["engine_activity"]["age_s"]),
            error=snapshot["engine_activity"]["error"] or "none",
        ),
        _audit_detail(
            evaluation_id=evaluation_id,
            signal="effective_activity",
            source=effective["source"],
            mtime=effective["mtime"],
            age_s=_whole_age(effective["age_s"]),
        ),
        _audit_detail(
            evaluation_id=evaluation_id,
            signal="queue_read",
            value=snapshot["queue_read"],
            error=snapshot["queue_error"] or "none",
        ),
        _audit_detail(
            evaluation_id=evaluation_id,
            signal="owned_by_worker",
            value=len(snapshot["worker_refs"]),
            refs=snapshot["worker_refs"],
        ),
        _audit_detail(
            evaluation_id=evaluation_id,
            signal="owned_by_session",
            value=len(snapshot["session_refs"]),
            refs=snapshot["session_refs"],
        ),
        _audit_detail(
            evaluation_id=evaluation_id,
            signal="blocked_refs",
            value=len(snapshot["blocked_refs"]),
            refs=snapshot["blocked_refs"],
        ),
        _audit_detail(
            evaluation_id=evaluation_id,
            signal="pid_signal_planned",
            value=False,
            reason="queue-scoped release never terminates the conversation",
        ),
    ]
    decision_fields: Dict[str, Any] = {
        "evaluation_id": evaluation_id,
        "decision": decision,
        "reasons": snapshot["reasons"],
    }
    if release_id:
        decision_fields["release_id"] = release_id
    return (
        [("IDLE_CANDIDATE", candidate, queue_name)]
        + [("IDLE_SIGNAL", detail, queue_name) for detail in signals]
        + [("IDLE_DECISION", _audit_detail(**decision_fields), queue_name)]
    )


def _released_at(worker_id: str) -> str:
    for row in _load().get("workers", []):
        if row.get("worker_id") == worker_id:
            return str(row.get("released_at") or "")
    return ""


def _retry_pending_release_events(
    worker_rows: List[Dict[str, Any]],
    log_many: Any,
) -> None:
    """Replay final RELEASE rows whose first append failed after detachment."""
    for worker in worker_rows:
        state = (
            worker.get("lifecycle_audit")
            if isinstance(worker.get("lifecycle_audit"), dict)
            else {}
        )
        pending = (
            state.get("release_log_pending")
            if isinstance(state.get("release_log_pending"), dict)
            else {}
        )
        detail = str(pending.get("detail") or "")
        if not detail:
            continue
        queue_name = str(pending.get("queue") or worker.get("queue") or "")
        if not log_many([("RELEASE", detail, queue_name)]):
            continue
        _patch_worker_audit_state(
            str(worker.get("worker_id") or ""),
            remove=["release_log_pending"],
        )


def release_idle_workers(max_idle_s: float = RELEASE_IDLE_S,
                         queue: Optional[str] = None,
                         reconcile_id: str = "") -> List[Dict[str, Any]]:
    """Release verified-idle workers from queue staffing without killing them.

    Release is deliberately conservative: the process must still be tracked,
    both the engine transcript and spawn log must be stale past the floor, and
    the queue backend must affirm that the worker owns no in-progress ticket,
    including one blocked for human input. A durable stop sentinel prevents
    future claims; a live instruction explains that unrelated conversation work
    may continue. Unknown queue state fails closed. Returns newly released rows.
    """
    from . import queue as _q
    from .queue import _log_many
    worker_rows = list_workers(prune=False)
    _retry_pending_release_events(worker_rows, _log_many)
    candidates_by_queue: Dict[str, List[Dict[str, Any]]] = {}
    for w in worker_rows:
        if not w.get("alive") or w.get("kind") == "adhoc":
            continue
        if queue and w.get("queue") != queue:
            continue
        if _worker_released(w):
            continue
        evidence = _activity_evidence(w)
        previous = (
            w.get("lifecycle_audit")
            if isinstance(w.get("lifecycle_audit"), dict)
            else {}
        )
        if evidence["effective"]["age_s"] < max_idle_s:
            if previous.get("candidate"):
                evaluation_id = str(previous.get("evaluation_id") or "missing")
                detail = _audit_detail(
                    previous_evaluation_id=evaluation_id,
                    queue=str(w.get("queue") or ""),
                    worker_id=str(w.get("worker_id") or ""),
                    effective_source=evidence["effective"]["source"],
                    effective_age_s=_whole_age(evidence["effective"]["age_s"]),
                    staffing_attached=True,
                )
                if not _log_many(
                    [("ACTIVE_AGAIN", detail, str(w.get("queue") or ""))]
                ):
                    # Keep the previous candidate state so the transition is
                    # retried instead of silently suppressed.
                    continue
            if previous.get("candidate") or not previous:
                _persist_worker_audit_state(
                    str(w.get("worker_id") or ""),
                    {
                        "boot_id": _AUDIT_BOOT_ID,
                        "candidate": False,
                        "decision": "ACTIVE",
                        "evaluation_id": str(previous.get("evaluation_id") or ""),
                        "fingerprint": "",
                        "effective_mtime": evidence["effective"]["mtime"],
                        "logged_at": datetime.now(timezone.utc).strftime(
                            "%Y-%m-%dT%H:%M:%SZ"
                        ),
                    },
                )
            continue
        candidates_by_queue.setdefault(str(w.get("queue") or ""), []).append(w)

    released: List[Dict[str, Any]] = []
    for queue_name, candidates in sorted(candidates_by_queue.items()):
        items: List[Dict[str, Any]] = []
        queue_error = ""
        if not queue_name:
            queue_error = "missing queue identity"
        else:
            try:
                items = _q.list_items(
                    project=queue_name, fresh=True, strict=True
                )
            except Exception as exc:
                queue_error = f"{type(exc).__name__}: {exc}"
        for w in candidates:
            snapshot = _idle_snapshot(
                w, max_idle_s, items=items, queue_error=queue_error
            )
            previous = (
                w.get("lifecycle_audit")
                if isinstance(w.get("lifecycle_audit"), dict)
                else {}
            )
            decision = "PRESERVE" if snapshot["reasons"] else "RELEASE"
            identical = (
                previous.get("boot_id") == _AUDIT_BOOT_ID
                and previous.get("candidate") is True
                and previous.get("fingerprint") == snapshot["fingerprint"]
                and previous.get("decision") == decision
            )
            if identical:
                continue
            worker_id = str(w.get("worker_id") or "")
            evaluation_id = f"idle-{uuid.uuid4().hex[:12]}"
            release_id = (
                f"release-{uuid.uuid4().hex[:12]}"
                if decision == "RELEASE" else ""
            )
            if not _log_many(
                _idle_bundle(snapshot, evaluation_id, decision, release_id)
            ):
                # The audit evidence is the authorization record for release.
                # If it cannot be written, leave staffing attached.
                continue
            state = {
                "boot_id": _AUDIT_BOOT_ID,
                "candidate": True,
                "decision": decision,
                "evaluation_id": evaluation_id,
                "release_id": release_id,
                "fingerprint": snapshot["fingerprint"],
                "effective_mtime": snapshot["effective"]["mtime"],
                "logged_at": datetime.now(timezone.utc).strftime(
                    "%Y-%m-%dT%H:%M:%SZ"
                ),
            }
            if decision == "PRESERVE":
                if worker_id:
                    _persist_worker_audit_state(worker_id, state)
                continue
            try:
                stop_path = request_stop(worker_id)
            except Exception as exc:
                failed_state = dict(state)
                failed_state["decision"] = "RELEASE_FAILED"
                _persist_worker_audit_state(worker_id, failed_state)
                _log_many([
                    (
                        "RELEASE_FAIL",
                        _audit_detail(
                            reconcile_id=reconcile_id or "none",
                            evaluation_id=evaluation_id,
                            release_id=release_id,
                            queue=queue_name,
                            worker_id=worker_id,
                            error=f"{type(exc).__name__}: {exc}",
                            pid_signalled=False,
                        ),
                        queue_name,
                    )
                ])
                continue
            # Persist transition suppression only after durable detachment and
            # sentinel creation have both succeeded. A failed request_stop
            # therefore remains retryable on the next tick.
            _persist_worker_audit_state(worker_id, state)
            # No message to the worker (WATCHTOWER-31). It is verified idle,
            # so its prompt cache is cold, and any message would start a
            # full-price uncached turn just to say "stop". The sentinel is
            # enough: notify_workers skips released workers, so the worker
            # never wakes from us again, and its next wt claim returns stop.
            delivery = {"transport": "none", "delivered": False, "error": ""}
            released_at = _released_at(worker_id)
            idle_min = int(snapshot["idle_s"] / 60)
            floor_min = int(max_idle_s / 60)
            w["_release_reason"] = (
                f"idle {idle_min}m (verified idle, >{floor_min}m release floor)"
            )
            w["_release_delivered"] = delivery["delivered"]
            w["_release_transport"] = delivery["transport"]
            w["_release_error"] = delivery["error"]
            w["_release_id"] = release_id
            w["_evaluation_id"] = evaluation_id
            w["_reconcile_id"] = reconcile_id
            w["released_at"] = released_at
            w["_stop_sentinel"] = stop_path.exists()
            release_detail = _audit_detail(
                reconcile_id=reconcile_id or "none",
                evaluation_id=evaluation_id,
                release_id=release_id,
                queue=queue_name,
                worker_id=worker_id,
                session_id=str(w.get("session_id") or "missing"),
                released_at=released_at,
                transport=delivery["transport"],
                delivered=delivery["delivered"],
                delivery_error=delivery["error"] or "none",
                stop_sentinel=stop_path.exists(),
                reason=w["_release_reason"],
                pid_signalled=False,
            )
            release_logged = _log_many(
                [("RELEASE", release_detail, queue_name)]
            )
            w["_release_log_written"] = release_logged
            if not release_logged:
                _patch_worker_audit_state(
                    worker_id,
                    updates={
                        "release_log_pending": {
                            "queue": queue_name,
                            "detail": release_detail,
                        }
                    },
                )
                import sys
                print(
                    f"[watchtower] failed to log RELEASE for {worker_id}",
                    file=sys.stderr,
                )
            released.append(w)
    return released


_USAGE_LIMIT_REASON = "engine usage limit"
_GROK_BALANCE_REASON = "Grok Build usage balance exhausted (HTTP 402)"
_QUOTA_FAILURE_REASONS = frozenset({_USAGE_LIMIT_REASON, _GROK_BALANCE_REASON})


def _zombie_worker_has_progress(items, worker, failure_reason):
    identities = {worker.get("worker_id"), worker.get("session_id")} - {None, ""}
    started = worker.get("started_at")
    for item in items:
        status = item.get("status")
        if status == "in_progress" and identities.intersection(
            (item.get("claimed_by"), item.get("claimed_session_id"))
        ):
            return True
        # A real usage limit still retires the worker once its claim is clear.
        if (status == "closed" and started and failure_reason not in _QUOTA_FAILURE_REASONS
                and str(item.get("closed_at") or "") >= started
                and identities.intersection((item.get("closed_by"), item.get("closed_session_id")))):
            return True
    return False


def _log_zombie_release_failure(queue, reconcile_id, exc, worker_id="", session_id=""):
    from .queue import _log_many

    _log_many([(
        "ZOMBIE_RELEASE_FAIL",
        _audit_detail(
            reconcile_id=reconcile_id or "none", queue=queue,
            worker_id=worker_id or "none", session_id=session_id or "none",
            error=f"{type(exc).__name__}: {exc}",
        ),
        queue,
    )])


def release_zombie_workers(queue: Optional[str] = None,
                           reconcile_id: str = "") -> List[Dict[str, Any]]:
    """Release live workers that are alive but making no queue progress.

    The normal idle-release path relies on log/transcript mtime, but a worker
    whose engine fails every turn (wrong model, auth error, quota fault) still
    gets stuck-queue nudges every ~5 minutes. Each nudge writes to the log, so
    the worker looks active by mtime while never claiming a ticket. This
    function is the escape hatch: it releases workers that are alive, past the
    zombie threshold, hold no in-progress ticket, have not closed anything since
    they started, and whose queue is visibly stuck.

    When the worker's recent log shows a repeated fatal error, a launch failure
    is recorded so the reconciler backs off instead of immediately respawning
    into the same broken state.

    Returns the list of released workers.
    """
    from . import health, queue as _q
    from .queue import _log_many

    now = time.time()
    threshold = ZOMBIE_THRESHOLD_S
    worker_rows = list_workers(prune=False)

    try:
        stuck_queues = {
            row["queue"] for row in health.all_status()
            if row.get("stuck") and row.get("queue")
        }
    except Exception:
        stuck_queues = set()

    candidates_by_queue: Dict[str, List[Tuple[Dict[str, Any], Optional[str], float]]] = {}
    for w in worker_rows:
        if not w.get("alive") or w.get("kind") == "adhoc":
            continue
        q_name = str(w.get("queue") or "")
        if queue and q_name != queue:
            continue
        if _worker_released(w):
            continue
        failure_reason = _classify_zombie_log(str(w.get("log") or ""))
        quota_blocked = failure_reason in _QUOTA_FAILURE_REASONS
        if q_name not in stuck_queues and not quota_blocked:
            continue

        started = w.get("started_at")
        age_s = float("inf")
        if started:
            try:
                dt = datetime.strptime(started, "%Y-%m-%dT%H:%M:%SZ").replace(
                    tzinfo=timezone.utc
                )
                age_s = max(0.0, now - dt.timestamp())
            except (ValueError, TypeError):
                pass
        if age_s < threshold and not quota_blocked:
            continue

        if not w.get("worker_id") or not q_name:
            continue
        candidates_by_queue.setdefault(q_name, []).append((w, failure_reason, age_s))

    stopped = []
    for q_name, candidates in candidates_by_queue.items():
        try:
            # A snapshot can spare productive workers a live GitHub read. Its
            # silence is never permission to detach a worker.
            snapshot = _q.list_items(project=q_name, snapshot_only=True, readonly=True)
            with ExitStack() as claim_locks:
                locked = []
                for worker, failure_reason, age_s in candidates:
                    if _zombie_worker_has_progress(snapshot, worker, failure_reason):
                        continue
                    worker_id = worker["worker_id"]
                    # Don't wait for a claim in flight. Keep each acquired lock
                    # through the shared live read and its stop decision.
                    acquired = claim_locks.enter_context(claim_stop_lock(worker_id, blocking=False))
                    if acquired and not _released_at(worker_id):
                        locked.append((worker, failure_reason, age_s))
                if not locked:
                    continue
                quota_only = all(reason in _QUOTA_FAILURE_REASONS for _, reason, _ in locked)
                items = _q.list_items(
                    project=q_name, status="in_progress" if quota_only else None,
                    fresh=True, strict=True, readonly=True, require_complete_open=True,
                )
                for worker, failure_reason, age_s in locked:
                    if _zombie_worker_has_progress(items, worker, failure_reason):
                        continue
                    try:
                        request_stop(worker["worker_id"])
                    except Exception as exc:
                        _log_zombie_release_failure(q_name, reconcile_id, exc,
                                                    worker["worker_id"], worker.get("session_id"))
                    else:
                        stopped.append((worker, failure_reason, age_s))
        except Exception as exc:
            _log_zombie_release_failure(q_name, reconcile_id, exc)

    released: List[Dict[str, Any]] = []
    for w, failure_reason, age_s in stopped:
        q_name = w["queue"]
        worker_id = w["worker_id"]
        session_id = str(w.get("session_id") or "")
        if failure_reason:
            log_path = Path(str(w.get("log") or ""))
            _record_launch_failure(
                queue=q_name,
                engine=str(w.get("engine") or ""),
                worker_id=worker_id,
                pid=int(w.get("pid") or 0),
                log_path=log_path,
                reason=(failure_reason if failure_reason in _QUOTA_FAILURE_REASONS
                        else f"zombie worker: {failure_reason}"),
                model=str(w.get("model") or ""),
            )

        released_at = _released_at(worker_id)
        release_detail = _audit_detail(
            reconcile_id=reconcile_id or "none",
            queue=q_name,
            worker_id=worker_id,
            session_id=session_id,
            age_s=int(age_s),
            threshold_s=int(threshold),
            failure_reason=failure_reason or "none",
            released_at=released_at,
        )
        _log_many([("ZOMBIE_RELEASE", release_detail, q_name)])

        w["released_at"] = released_at
        w["_zombie_reason"] = failure_reason or "alive but unproductive"
        w["_zombie_age_s"] = int(age_s)
        released.append(w)

    return released


def reap_stale_workers(max_idle_s: float = RELEASE_IDLE_S,
                       queue: Optional[str] = None) -> List[Dict[str, Any]]:
    """Compatibility alias; stale workers are now released, never killed."""
    return release_idle_workers(max_idle_s=max_idle_s, queue=queue)


def _load() -> Dict[str, Any]:
    try:
        with open(WORKERS_FILE, "r") as f:
            data = json.load(f)
    except (OSError, json.JSONDecodeError):
        return {"workers": []}
    if not isinstance(data, dict) or not isinstance(data.get("workers"), list):
        return {"workers": []}
    return data


class _WorkersFileLock:
    """Cross-process lock for workers.json read-modify-write operations."""

    def __init__(self):
        self._file = None

    def __enter__(self):
        if fcntl is None:
            return self
        lock_path = WORKERS_FILE.with_suffix(".lock")
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        self._file = open(lock_path, "w")
        fcntl.flock(self._file.fileno(), fcntl.LOCK_EX)
        return self

    def __exit__(self, exc_type, exc, tb):
        if self._file is not None:
            try:
                fcntl.flock(self._file.fileno(), fcntl.LOCK_UN)
            finally:
                self._file.close()


def _save(data: Dict[str, Any]) -> None:
    WORKERS_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp = str(WORKERS_FILE) + ".tmp"
    with open(tmp, "w") as f:
        json.dump(data, f, indent=2)
    os.replace(tmp, WORKERS_FILE)


def _mark_worker_released(worker_id: str, reason: str = "") -> str:
    """Persist queue detachment after the one-shot stop sentinel is consumed."""
    with _WorkersFileLock():
        data = _load()
        changed = False
        released_at = ""
        for row in data["workers"]:
            if row.get("worker_id") != worker_id or row.get("released_at"):
                continue
            released_at = datetime.now(timezone.utc).strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            )
            row["released_at"] = released_at
            if reason:
                row["release_reason"] = reason
            changed = True
        if changed:
            _save(data)
            return released_at
        for row in data["workers"]:
            if row.get("worker_id") == worker_id:
                return str(row.get("released_at") or "")
    return ""


def _iso_age_s(ts: str, now: float) -> float:
    """Seconds since an activity-log-style UTC timestamp (``%Y-%m-%dT%H:%M:%SZ``).

    Returns 0.0 for an empty/unparseable timestamp rather than raising, so a
    malformed field never blocks the caller's TTL comparison."""
    if not ts:
        return 0.0
    try:
        dt = datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    except (ValueError, TypeError):
        return 0.0
    return max(0.0, now - dt.timestamp())


def _cleanup_stop_signal(worker_id: str) -> bool:
    """Drop a worker's stop sentinel once its process is confirmed dead.

    A live released worker still needs its sentinel -- it is only consumed
    (and deleted) the next time that worker itself calls ``wt claim``. Once
    the process is gone that will never happen, so the file would otherwise
    sit in ``stop-signals/`` forever."""
    if not worker_id:
        return False
    try:
        (STOP_SIGNALS_DIR / worker_id).unlink()
        return True
    except OSError:
        return False


def sweep_orphan_stop_signals() -> List[str]:
    """Remove stop-signal sentinels whose worker is not alive.

    ``request_stop()`` writes one sentinel per release; it is normally
    consumed (and deleted) by that worker's own next ``wt claim`` call. A
    worker that dies (or is reaped by ``reap_released_workers``) before ever
    claiming again leaves its sentinel orphaned -- GH issue #1 observed two
    of these on one host. Cheap and safe to run every reconcile tick: a
    sentinel for a still-alive worker is left untouched regardless of
    release state, since that worker may yet consume it."""
    try:
        sentinel_names = [p.name for p in STOP_SIGNALS_DIR.iterdir() if p.is_file()]
    except OSError:
        return []
    if not sentinel_names:
        return []
    alive_ids = {
        str(w.get("worker_id") or "")
        for w in list_workers(prune=False)
        if w.get("alive")
    }
    removed = []
    for name in sentinel_names:
        if name in alive_ids:
            continue
        if _cleanup_stop_signal(name):
            removed.append(name)
    return removed


def _pid_argv(pid: int) -> str:
    """argv of a live pid via ps, '' on any failure."""
    try:
        result = subprocess.run(
            ["ps", "-p", str(pid), "-o", "command="],
            capture_output=True,
            text=True,
            timeout=2,
        )
        return result.stdout.strip() if result.returncode == 0 else ""
    except Exception:
        return ""


def _worker_pid_identity(w: Dict[str, Any], pid: int) -> str:
    """Is ``pid`` still the process this worker record was written for?

    Returns ``"match"``, ``"mismatch"`` (the pid now belongs to some other
    process), or ``"unknown"`` (ps could not answer -- try again later).
    Records outlive their process (rebound rows are never pruned) and Linux
    hosts wrap pid_max within days, so a bare pid is not an identity. The
    recorded start token is authoritative; rows without one fall back to
    checking that argv still names the worker's engine. A record started
    before the last boot never matches: after a restart its pid may name
    another live session of the same engine."""
    if started_before_boot(w):
        return "mismatch"
    recorded = str(w.get("pid_started") or "")
    if recorded:
        current = _pid_start_token(pid)
        if not current:
            return "unknown"
        return "match" if current == recorded else "mismatch"
    argv = _pid_argv(pid)
    if not argv:
        return "unknown"
    engine_bin = _ENGINE_BIN.get(str(w.get("engine") or "").lower(), "")
    head = [Path(tok).name.lower() for tok in argv.split()[:2]]
    return "match" if engine_bin and engine_bin in head else "mismatch"


def cgroup_contains(proc_cgroup_text: str, unit_rel: str) -> bool:
    """True when a /proc/<pid>/cgroup body is already inside ``unit_rel``.

    ``unit_rel`` is the path systemd reports (``/user.slice/.../watchtower.service``).
    A child cgroup of that unit counts; a sibling service does not.
    """
    unit_rel = str(unit_rel or "").strip()
    if not unit_rel or unit_rel == "/":
        return False
    if not unit_rel.startswith("/"):
        unit_rel = "/" + unit_rel
    prefix = unit_rel + "/"
    for line in str(proc_cgroup_text or "").splitlines():
        path = line.strip().split(":", 2)[-1]
        if path == unit_rel or path.startswith(prefix):
            return True
    return False


def migrate_pid_to_cgroup(pid: int, current_text: str, dest_rel: str, write_pid) -> str:
    """Move ``pid`` into ``dest_rel`` unless it is already there.

    Returns ``already``, ``moved``, or ``skipped:<reason>``. ``write_pid``
    performs the write and may raise ``OSError``.
    """
    if int(pid or 0) <= 0:
        return "skipped:no-pid"
    if not str(dest_rel or "").strip():
        return "skipped:no-unit-cgroup"
    if cgroup_contains(current_text, dest_rel):
        return "already"
    try:
        write_pid(int(pid))
    except OSError as exc:
        return f"skipped:{type(exc).__name__}"
    return "moved"


_CACHED_WT_CGROUP_PROCS = ""


def _watchtower_cgroup_procs_path() -> str:
    """cgroup.procs of the running watchtower.service, or "" when unknown.

    That unit is KillMode=process. A worker spawned by ``wt add`` inside a
    Type=oneshot service stays in the oneshot's cgroup, and the default
    KillMode=control-group signals it the moment the filer exits — the same
    second SPAWN is logged, before the first claim (OPS-1759).
    """
    global _CACHED_WT_CGROUP_PROCS
    if _CACHED_WT_CGROUP_PROCS:
        return _CACHED_WT_CGROUP_PROCS
    try:
        result = subprocess.run(
            ["systemctl", "--user", "show", "watchtower.service",
             "-p", "ControlGroup", "--value"],
            capture_output=True, text=True, timeout=2,
        )
    except (OSError, subprocess.TimeoutExpired):
        return ""
    rel = (result.stdout or "").strip()
    if result.returncode != 0 or not rel or rel == "/":
        return ""
    if not rel.startswith("/"):
        rel = "/" + rel
    procs = "/sys/fs/cgroup" + rel + "/cgroup.procs"
    if os.path.exists(procs):
        _CACHED_WT_CGROUP_PROCS = procs
    return _CACHED_WT_CGROUP_PROCS if os.path.exists(procs) else ""


def protect_spawned_worker_cgroup(pid: int) -> str:
    """Move one just-spawned worker into watchtower.service. Never raises."""
    if "PYTEST_CURRENT_TEST" in os.environ:
        return "skipped:pytest"  # fake pids may name real, unrelated processes
    pid = int(pid or 0)
    if pid <= 0:
        return "skipped:no-pid"
    try:
        with open(f"/proc/{pid}/cgroup") as handle:
            current = handle.read()
    except OSError as exc:
        return f"skipped:{type(exc).__name__}"
    procs = _watchtower_cgroup_procs_path()
    if not procs:
        return "skipped:no-unit-cgroup"
    rel = procs[len("/sys/fs/cgroup"):] if procs.startswith("/sys/fs/cgroup") else ""
    if rel.endswith("/cgroup.procs"):
        rel = rel[: -len("/cgroup.procs")]

    def write_pid(value: int) -> None:
        with open(procs, "w") as handle:
            handle.write(str(value))

    return migrate_pid_to_cgroup(pid, current, rel, write_pid)


def _protect_spawned_worker_cgroup(pid: int, worker_id: str, queue: str) -> str:
    result = protect_spawned_worker_cgroup(pid)
    if result != "already":
        try:
            from .queue import _log
            _log("SPAWN_CGROUP", f"worker_id={worker_id} pid={pid} {result}", queue=queue)
        except Exception:
            pass
    return result


def _signal_worker(pid: int, sig: int) -> str:
    """Signal a worker and everything it started; returns the scope used.

    Spawned workers are session leaders (``start_new_session=True``), so their
    engine's MCP servers and tool subprocesses share the worker's process
    group. Signalling only the leader orphans those children -- exactly the
    pile-up GH issue #1 is about. A worker that is not its own group leader
    (a rebound continuation living in someone's terminal) gets a pid-only
    signal: that group belongs to someone else."""
    try:
        pgid = os.getpgid(pid)
    except OSError:
        pgid = 0
    if pgid == pid and pgid != os.getpgrp():
        try:
            os.killpg(pgid, sig)
            return "group"
        except OSError:
            pass
    try:
        os.kill(pid, sig)
    except OSError:
        pass
    return "pid"


def _fresh_park_owners(now: float) -> set:
    ids = {str((it.get("parked") or {}).get("worker_id"))
           for it in _parked_rows(now=now)
           if _iso_age_s(str((it.get("parked") or {}).get("at") or ""), now) < park_grace_s()}
    ids |= {str((it.get("pending_answer") or {}).get("prior_worker_id") or "")
            for it in _affinity_rows(now=now)} - {""}
    return ids


_IDLE_RENUDGE_S = 120.0
_idle_renudged_at: Dict[str, float] = {}


def _renudge_idle_workers(
    queue: str, live: List[Dict[str, Any]], not_idle_ids: Set[str],
    now: Optional[float] = None, depth: Optional[int] = None,
    depth_fn: Optional[Callable[[], int]] = None,
) -> int:
    """Wake idle workers when claimable work exists but nobody was told.

    Dispatch nudges once, when a ticket is filed. A ticket filed inside the
    queue's ``grace_s`` is not claimable then, so that nudge reaches nobody,
    and nothing nudged again once grace expired: the ticket sat open while
    live workers idled (BYM-FUTURE-2399). The reconcile tick has already
    established claimable depth > 0, so push idle workers to `wt claim`.
    Rate-limited per queue so a worker that cannot take the work is not
    nagged every tick.

    WT-129: wake at most ``depth`` workers, not every idle one -- only that
    many can win a claim, and each loser burns a model turn on an empty
    `wt claim`. An idle worker already woken within ``_IDLE_RENUDGE_S``
    (by dispatch at filing, or an earlier tick) still holds that wake and
    counts against depth; another worker is tried only once that window
    passes without a claim. ``depth_fn`` re-reads claimable depth right
    before delivery, since a long reconcile tick can outlive its snapshot."""
    now = time.time() if now is None else now
    if now - _idle_renudged_at.get(queue, 0.0) < _IDLE_RENUDGE_S:
        return 0
    idle = {
        str(w.get("worker_id") or "") for w in live
        if str(w.get("worker_id") or "") not in not_idle_ids
    } - {""}
    if not idle:
        return 0
    if depth_fn is not None:
        try:
            depth = int(depth_fn())
        except Exception:
            pass  # keep the tick's snapshot; a failed re-read is no veto
    if depth is not None and depth <= 0:
        return 0
    from . import config
    claim_filter = "".join(f" --type {t}" for t in config.claim_types(queue))
    nudge = (
        f"{queue} has claimable work. Claim it with `wt claim -q {queue} "
        f"--worker <your-id>{claim_filter} --json` and drain the queue."
    )
    _idle_renudged_at[queue] = now
    try:
        return notify_workers(queue, nudge, only=idle, limit=depth,
                              fresh_wake_s=_IDLE_RENUDGE_S, now=now)
    except Exception:
        return 0


def reap_released_workers(
    ttl_s: float = RELEASED_TTL_S,
    kill_grace_s: float = _RELEASED_KILL_GRACE_S,
    now: Optional[float] = None,
    only: str = "",
) -> List[Dict[str, Any]]:
    """Bound the lifetime of released-but-alive workers (GH issue #1).

    Release deliberately leaves the process running so the conversation stays
    chattable, and ``_worker_released()`` correctly excludes it from every
    staffing path (counts, nudges, re-release scans) for that reason. But
    nothing ever brought it back in, so a released worker was previously
    invisible forever -- an unbounded process/memory leak on any long-running
    host. This function is that missing bound, and deliberately does NOT
    consult ``_worker_released()`` as an exclusion: collecting exactly the
    workers that gate hides from everyone else is the whole point.

    A worker past ``ttl_s`` since ``released_at`` gets SIGTERM; if still
    alive ``kill_grace_s`` after that it gets SIGKILL. Either way its
    stop-signal sentinel is dropped once the process is confirmed dead, so
    ``stop-signals/`` does not accumulate orphans for it.

    A worker released only for a silent claim (``release_reason``) still holds
    its ticket, so its TTL also runs from its last session write: one that
    resumed work after the release is not killed mid-turn (WT-202).

    Older releases and an interrupted ``request_stop`` may have only a stop
    sentinel. Recover their missing ``released_at`` from the sentinel mtime
    and persist it, so consuming that one-shot file cannot reset the TTL.

    Never signals a pid that no longer belongs to the worker (see
    ``_worker_pid_identity``): such a row is marked ``gc_skipped`` and logged
    once as GC_SKIPPED. Signals go to the worker's whole process group when it
    leads one (see ``_signal_worker``).

    ``only`` limits the pass to one worker id (see ``end_unserviced_worker``).

    Returns one dict per action taken:
    ``{"worker_id", "queue", "pid", "action": "sigterm"|"sigkill",
    "scope": "group"|"pid", "released_age_s"}``.
    """
    # Stamp SIGTERM at signal time even if ownership discovery was slow.
    # An explicit now supplies a fixed clock for deterministic callers.
    clock = time.time if now is None else lambda: float(now)
    now = clock()
    actions: List[Dict[str, Any]] = []
    skipped: List[Dict[str, Any]] = []
    # Queue mutations take queue -> workers. Never scan queues while holding
    # workers.lock: a concurrent defer can otherwise deadlock both stores.
    # Avoid the all-queue scan when no release evidence exists. Atomic roster
    # replacement makes this unlocked snapshot safe; re-read before signalling.
    has_releases = False
    for row in _load()["workers"]:
        if row.get("gc_skipped") or (only and row.get("worker_id") != only):
            continue
        if row.get("released_at"):
            has_releases = True
            break
        if row.get("worker_id"):
            try:
                has_releases = (STOP_SIGNALS_DIR / row["worker_id"]).is_file()
            except OSError:
                continue
            if has_releases:
                break
    fresh_owners = _fresh_park_owners(now) if has_releases else None
    # (worker_id, pid) -> kill stamp. record_worker can leave two rows for one
    # worker; without this the pid is signalled and GC_RELEASED logged twice.
    reaped: Dict[tuple, str] = {}
    with _WorkersFileLock():
        data = _load()
        changed = False
        for row in data["workers"]:
            if row.get("gc_skipped") or (only and row.get("worker_id") != only):
                continue
            worker_id = str(row.get("worker_id") or "")
            released_at = str(row.get("released_at") or "")
            if not released_at:
                if not worker_id:
                    continue
                try:
                    sentinel = (STOP_SIGNALS_DIR / worker_id).stat()
                    if not stat.S_ISREG(sentinel.st_mode):
                        continue
                    released_at = datetime.fromtimestamp(
                        sentinel.st_mtime, timezone.utc,
                    ).strftime("%Y-%m-%dT%H:%M:%SZ")
                except (OSError, ValueError, OverflowError):
                    continue  # no readable release evidence; leave attached
                row["released_at"] = released_at
                changed = True
            age_s = _iso_age_s(released_at, now)
            if age_s < ttl_s:
                continue
            if fresh_owners is None:
                continue  # released after the snapshot; inspect on the next pass
            if worker_id in fresh_owners:
                continue  # WT-28: owns a park younger than the grace
            pid = int(row.get("pid", 0) or 0)
            key = (worker_id, pid)
            if key in reaped:
                if reaped[key] and row.get("gc_kill_sent_at") != reaped[key]:
                    row["gc_kill_sent_at"] = reaped[key]
                    changed = True
                continue  # sibling row for the same worker already handled
            if not _pid_alive(pid):
                continue  # sweep_orphan_stop_signals() cleans up its sentinel
            kill_sent_at = str(row.get("gc_kill_sent_at") or "")
            if kill_sent_at and _iso_age_s(kill_sent_at, now) < kill_grace_s:
                continue  # SIGTERM was just sent -- give it the grace window
            if (not kill_sent_at and row.get("release_reason") == RELEASE_SILENT_CLAIM
                    and _worker_idle_s(row) < ttl_s):
                continue  # WT-202: it works again; the TTL runs from its last write
            identity = _worker_pid_identity(row, pid)
            if identity == "unknown":
                continue  # ps could not answer; never signal blind -- next tick
            if identity == "mismatch":
                row["gc_skipped"] = "pid_reused"
                changed = True
                skipped.append({
                    "worker_id": worker_id,
                    "queue": str(row.get("queue") or ""),
                    "pid": pid,
                })
                continue
            action = "sigkill" if kill_sent_at else "sigterm"
            scope = _signal_worker(pid, 9 if kill_sent_at else 15)
            if kill_sent_at:
                _cleanup_stop_signal(worker_id)
            else:
                row["gc_kill_sent_at"] = datetime.fromtimestamp(clock(), timezone.utc).strftime(
                    "%Y-%m-%dT%H:%M:%SZ"
                )
                changed = True
            reaped[key] = str(row.get("gc_kill_sent_at") or "")
            actions.append({
                "worker_id": worker_id,
                "queue": str(row.get("queue") or ""),
                "pid": pid,
                "action": action,
                "scope": scope,
                "released_age_s": int(age_s),
            })
        if changed:
            _save(data)
    events = [
        (
            "GC_RELEASED",
            f"worker {a['worker_id']} pid {a['pid']} {a['action']} "
            f"{a['scope']} (released {a['released_age_s']}s ago, "
            f"TTL {int(ttl_s)}s)",
            a["queue"],
        )
        for a in actions
    ] + [
        (
            "GC_SKIPPED",
            f"worker {s['worker_id']} pid {s['pid']} not signalled: the pid "
            "now belongs to another process (worker already gone)",
            s["queue"],
        )
        for s in skipped
    ]
    if events:
        try:
            from .queue import _log_many
            _log_many(events)
        except Exception:
            pass
    return actions


# A one-off run (RUN_ONCE_GOAL_TEMPLATE) is told to stop after its ticket, but
# its engine keeps reading the stdin FIFO, so the process outlived the work by
# RELEASE_IDLE_S + RELEASED_TTL_S (~90 min). Once its ticket has left its hands
# it can never claim anything else, so end it after a short quiet period that
# lets the final summary flush.
FINISHED_RUN_ONCE_QUIET_S = 60
_RUN_ONCE_FINISHED_STATUSES = ("closed", "in_review", "awaiting_release")
# Pids this process signalled. The `wt start` daemon is their parent, and its
# registry row is pruned once the pid is dead, so collect the exit status here
# or each ended run stays a zombie under the daemon.
_ENDED_RUN_ONCE_PIDS: Set[int] = set()


def _children_at_import() -> Dict[int, str]:
    """Children this process already had when this module loaded (Linux).

    The daemon re-execs itself on deploy, keeping its pid; workers it spawned
    before that are still its children but no Popen in this image owns them,
    so collecting their exit status here cannot steal one from a caller.
    Keyed by pid with the /proc start time, so a reused pid is never taken."""
    out: Dict[int, str] = {}
    me = os.getpid()
    try:
        entries = os.listdir("/proc")
    except OSError:
        return out
    for name in entries:
        if not name.isdigit():
            continue
        try:
            with open(f"/proc/{name}/stat") as fh:
                fields = fh.read().rsplit(")", 1)[1].split()
        except (OSError, IndexError):
            continue
        if len(fields) > 19 and fields[1] == str(me):
            out[int(name)] = fields[19]
    return out


_INHERITED_CHILDREN: Dict[int, str] = _children_at_import()


def _proc_zombie_start(pid: int) -> str:
    try:
        with open(f"/proc/{pid}/stat") as fh:
            fields = fh.read().rsplit(")", 1)[1].split()
    except (OSError, IndexError):
        return ""
    if len(fields) > 19 and fields[0] == "Z" and fields[1] == str(os.getpid()):
        return fields[19]
    return ""


def _collect_ended_run_once_children() -> None:
    for pid in list(_ENDED_RUN_ONCE_PIDS):
        try:
            done, _status = os.waitpid(pid, os.WNOHANG)
        except ChildProcessError:
            done = pid  # not our child, or already collected
        except OSError:
            continue
        if done:
            _ENDED_RUN_ONCE_PIDS.discard(pid)
    for pid, started in list(_INHERITED_CHILDREN.items()):
        state_start = _proc_zombie_start(pid)
        if not os.path.exists(f"/proc/{pid}"):
            _INHERITED_CHILDREN.pop(pid, None)
            continue
        if state_start != started:
            continue  # still running, or the pid now belongs to someone else
        try:
            os.waitpid(pid, os.WNOHANG)
        except OSError:
            pass
        _INHERITED_CHILDREN.pop(pid, None)


def _run_once_finished(worker_id: str, item: Optional[Dict[str, Any]]) -> str:
    """Why a ref-bound run is finished with its ticket, or "" if it is not.

    A missing ticket fails closed. An open, unclaimed ticket is not finished:
    the worker may not have claimed it yet, or it was sent back."""
    if not item:
        return ""
    status = str(item.get("status") or "")
    if status in _RUN_ONCE_FINISHED_STATUSES:
        return status
    holder = str(item.get("claimed_by") or "")
    if holder and holder != worker_id and status != "open":
        return "taken_over"
    return ""


def end_finished_run_once_workers(
    quiet_s: float = FINISHED_RUN_ONCE_QUIET_S,
    kill_grace_s: float = _RELEASED_KILL_GRACE_S,
    now: Optional[float] = None,
) -> List[Dict[str, Any]]:
    """End one-off ticket workers whose ticket is no longer theirs to work.

    Applies to queue workers launched for one ``ref`` (not ``kind == "adhoc"``
    stage sessions such as verifiers). The ticket must be closed, in review,
    awaiting release, or claimed by a different worker; the worker must be
    quiet for ``quiet_s`` and own no fresh park. Sends SIGTERM, then SIGKILL
    ``kill_grace_s`` later, and drops the stop sentinel once it is dead.
    Unknown queue state or pid identity fails closed.
    """
    from . import queue as _q
    _collect_ended_run_once_children()
    clock = time.time if now is None else (lambda: float(now))
    now = clock()
    candidates: Dict[str, List[Dict[str, Any]]] = {}
    for w in list_workers(prune=False):
        if (not w.get("alive") or not w.get("ref")
                or w.get("kind") == "adhoc" or w.get("gc_skipped")):
            continue
        candidates.setdefault(str(w.get("queue") or ""), []).append(w)
    if not candidates:
        return []
    # Read queues before taking workers.lock (queue -> workers lock order).
    finished: Dict[str, Dict[str, Any]] = {}
    for queue_name, rows in candidates.items():
        if not queue_name:
            continue
        try:
            items = _q.list_items(project=queue_name, fresh=True, strict=True)
        except Exception:
            continue
        by_ref = {str(it.get("ref") or ""): it for it in items}
        for w in rows:
            wid = str(w.get("worker_id") or "")
            reason = _run_once_finished(wid, by_ref.get(str(w.get("ref"))))
            if not reason:
                continue
            if _activity_evidence(w)["effective"]["age_s"] < quiet_s:
                continue  # let the closing turn finish writing
            finished[wid] = {"reason": reason, "ref": str(w.get("ref"))}
    if not finished:
        return []
    park_owners = _fresh_park_owners(now)
    actions: List[Dict[str, Any]] = []
    stamp = lambda: datetime.fromtimestamp(clock(), timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ")
    with _WorkersFileLock():
        data = _load()
        changed = False
        handled: Set[tuple] = set()
        for row in data["workers"]:
            wid = str(row.get("worker_id") or "")
            info = finished.get(wid)
            if not info or row.get("gc_skipped") or wid in park_owners:
                continue
            pid = int(row.get("pid", 0) or 0)
            if (wid, pid) in handled or not _pid_alive(pid):
                continue
            kill_sent_at = str(row.get("gc_kill_sent_at") or "")
            if kill_sent_at and _iso_age_s(kill_sent_at, now) < kill_grace_s:
                continue
            identity = _worker_pid_identity(row, pid)
            if identity == "unknown":
                continue
            if identity == "mismatch":
                row["gc_skipped"] = "pid_reused"
                changed = True
                continue
            handled.add((wid, pid))
            action = "sigkill" if kill_sent_at else "sigterm"
            scope = _signal_worker(pid, 9 if kill_sent_at else 15)
            _ENDED_RUN_ONCE_PIDS.add(pid)
            if kill_sent_at:
                _cleanup_stop_signal(wid)
            else:
                row["gc_kill_sent_at"] = stamp()
                row.setdefault("released_at", row["gc_kill_sent_at"])
                changed = True
            actions.append({
                "worker_id": wid, "queue": str(row.get("queue") or ""),
                "pid": pid, "ref": info["ref"], "reason": info["reason"],
                "action": action, "scope": scope,
            })
        if changed:
            _save(data)
    if actions:
        try:
            from .queue import _log_many
            _log_many([
                ("RUN_ONCE_ENDED",
                 f"worker {a['worker_id']} pid {a['pid']} {a['action']} "
                 f"{a['scope']}: one-off run for {a['ref']} is done "
                 f"({a['reason']})", a["queue"])
                for a in actions
            ])
        except Exception:
            pass
    return actions


# Only the service's reconcile pass collects idle and released workers. With no
# service, a worker started by a lone `wt run` held ~200 MB until a later run
# (WT-197). So a launch without a service leaves a small detached helper that
# ends that one process when its run is over. It is tied to the launch, not to
# the claim that answers "stop": an agent may finish without claiming again.
_UNSERVICED_POLL_S = 5.0
_UNSERVICED_HELD_POLL_S = 60.0  # a look at the queue can cost a GitHub read


def _launched_row(worker_id: str) -> Optional[Dict[str, Any]]:
    """The live record of a FIFO worker that still runs as WatchTower's launch.

    A continued session, possibly in someone's own terminal, runs under a pid
    WatchTower did not launch. rebound_at cannot tell: a first claim that beats
    the launcher's record sets it too."""
    for row in _load()["workers"]:
        if (
            row.get("worker_id") == worker_id
            and row.get("launched_pid") and row["launched_pid"] == row.get("pid")
            and not row.get("gc_skipped") and _pid_alive(int(row["pid"]))
        ):
            return row
    return None


def _run_is_over(row: Dict[str, Any]) -> bool:
    """It finished a ticket, holds none (a question counts as holding), and
    its queue is not auto-draining. An unreadable queue reads as no."""
    from . import config, queue as _q
    queue, wid = str(row.get("queue") or ""), row.get("worker_id")
    if not row.get("released_at"):
        # Without a finished ticket it may still be starting up.
        if not row.get("tickets_done") or config.auto_drain(queue):
            return False
    try:
        items = _q.list_items(project=queue, strict=True, readonly=True)
    except Exception:
        return False
    return not any(
        (it.get("status") == "in_progress" and it.get("claimed_by") == wid)
        or (it.get("status") == _q.PARKED_STATUS
            and (it.get("parked") or {}).get("worker_id") == wid)
        for it in items
    ) and not any(
        (it.get("pending_answer") or {}).get("prior_worker_id") == wid
        for it in _affinity_rows(queue, items)
    )


def watch_unserviced_worker(worker_id: str) -> bool:
    """Leave a helper behind that ends this worker if no service is running."""
    from . import stages
    if os.environ.get("WATCHTOWER_UNSERVICED_EXIT", "").strip().lower() == "off":
        return False
    try:
        if stages.daemon_running():
            return False
        subprocess.Popen(
            [sys.executable, "-I", "-c",
             "import sys; sys.path.insert(0, sys.argv.pop(1)); "
             "from watchtower.workers import end_unserviced_worker; "
             "end_unserviced_worker(sys.argv[1])",
             str(Path(__file__).resolve().parent.parent), worker_id],
            start_new_session=True,  # outlive the `wt run` that launched it
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
    except Exception:
        return False
    return True


def end_unserviced_worker(
    worker_id: str,
    quiet_s: float = FINISHED_RUN_ONCE_QUIET_S,
    poll_s: float = _UNSERVICED_POLL_S,
    held_poll_s: float = _UNSERVICED_HELD_POLL_S,
) -> str:
    """Wait for one worker's manual run to be over, then end its process.

    Returns ``"gone"`` when nothing is left to end, or ``"service"`` when a
    service started meanwhile and now owns the worker's retirement.

    A run is over when the worker's turn has ended, it has been quiet for
    ``quiet_s`` and ``_run_is_over``. Otherwise (an unanswered question, a turn
    that never closes) it is ended after RELEASED_TTL_S of silence, unless its
    queue auto-drains; a later answer resumes the session by id. The worker is
    detached first and signalled only if it is still finished on the next look,
    so a run requested in between goes to a fresh worker or is seen as activity.
    ``reap_released_workers`` signals, with its pid identity check and SIGKILL
    follow-up."""
    from . import config, stages
    while True:
        row = _launched_row(worker_id)
        if row is None:
            return "gone"
        if stages.daemon_running():
            return "service"
        released, wait_s = bool(row.get("released_at")), poll_s
        idle_s = _worker_idle_s(row)
        end = bool(row.get("gc_kill_sent_at"))
        if not end and idle_s >= quiet_s:
            end = idle_s >= RELEASED_TTL_S and (
                released or not config.auto_drain(str(row.get("queue") or "")))
            if not end and not worker_turn_open(row):
                end = _run_is_over(row)
                wait_s = poll_s if end else held_poll_s
        if end and released:
            reap_released_workers(ttl_s=0, only=worker_id)
        elif end:
            _mark_worker_released(worker_id)
            from .queue import _log
            _log("STOP", f"{worker_id} — manual run done, no service running; "
                 "ending its process", queue=str(row.get("queue") or ""))
        time.sleep(wait_s)


def _load_worker_session_ledger() -> List[str]:
    """Return the de-duped, ordered list of worker session_ids from the ledger.

    Empty list on a missing/unreadable/malformed file. No exceptions escape."""
    try:
        with open(WORKER_SESSIONS_FILE, "r") as f:
            data = json.load(f)
    except (OSError, json.JSONDecodeError):
        return []
    if not isinstance(data, dict):
        return []
    ids = data.get("session_ids")
    if not isinstance(ids, list):
        return []
    return [str(s) for s in ids if isinstance(s, str)]


def _is_worker_session_id(sid: str) -> bool:
    """Accept the session-id shapes CCC can index a worker session by.

    Claude/Codex use a bare cloud UUID. Kimi sessions are indexed under their
    ``session_<uuid>`` prefixed form (that is the id CCC's kimi session scan
    and the ACP harness both use), so the prefixed shape is valid too --
    rejecting it silently dropped every kimi worker from the ledger, which is
    why kimi worker sessions never showed up as workers in CCC."""
    s = str(sid or "")
    if _SESSION_ID_RE.fullmatch(s):
        return True
    return s.startswith("session_") and bool(
        _SESSION_ID_RE.fullmatch(s[len("session_"):])
    )


def _add_worker_session_id(sid: str) -> None:
    """Append a worker session_id to the persistent ledger if not already present.

    Cheap: only writes when a genuinely new id is added. Caps the list to the
    most recent ``_WORKER_SESSIONS_CAP`` ids (drops oldest). Atomic tmp+replace,
    mirroring ``_save``. Silently no-ops on a falsy/invalid id or write error."""
    if not sid or not _is_worker_session_id(str(sid)):
        return
    sid = str(sid)
    ids = _load_worker_session_ledger()
    if sid in ids:
        return
    ids.append(sid)
    if len(ids) > _WORKER_SESSIONS_CAP:
        ids = ids[-_WORKER_SESSIONS_CAP:]
    try:
        WORKER_SESSIONS_FILE.parent.mkdir(parents=True, exist_ok=True)
        tmp = str(WORKER_SESSIONS_FILE) + ".tmp"
        with open(tmp, "w") as f:
            json.dump({"session_ids": ids}, f, indent=2)
        os.replace(tmp, WORKER_SESSIONS_FILE)
    except OSError:
        pass


def _load_worker_id_ledger() -> List[str]:
    """Return the de-duped, ordered list of worker_ids from the ledger.

    Empty list on a missing/unreadable/malformed file. No exceptions escape."""
    try:
        with open(WORKER_IDS_FILE, "r") as f:
            data = json.load(f)
    except (OSError, json.JSONDecodeError):
        return []
    if not isinstance(data, dict):
        return []
    ids = data.get("worker_ids")
    if not isinstance(ids, list):
        return []
    return [str(w) for w in ids if isinstance(w, str)]


def _add_worker_id(worker_id: str) -> None:
    """Append a worker_id to the persistent ledger if not already present.

    Cheap: only writes when a genuinely new id is added. Caps the list to the
    most recent ``_WORKER_IDS_CAP`` ids (drops oldest). Atomic tmp+replace,
    mirroring ``_save``. Silently no-ops on a falsy id or write error."""
    if not worker_id:
        return
    worker_id = str(worker_id)
    ids = _load_worker_id_ledger()
    if worker_id in ids:
        return
    ids.append(worker_id)
    if len(ids) > _WORKER_IDS_CAP:
        ids = ids[-_WORKER_IDS_CAP:]
    try:
        WORKER_IDS_FILE.parent.mkdir(parents=True, exist_ok=True)
        tmp = str(WORKER_IDS_FILE) + ".tmp"
        with open(tmp, "w") as f:
            json.dump({"worker_ids": ids}, f, indent=2)
        os.replace(tmp, WORKER_IDS_FILE)
    except OSError:
        pass


def _legacy_claude_continuity(worker_id: str, session_id: str) -> Dict[str, Any]:
    """Recover a pre-ledger Claude worker identity from its owned log.

    This one-time compatibility path is deliberately narrow: the deterministic
    per-worker log must name the same Claude session, and the configured queue
    name must exactly prefix the worker id. Once rebound, the worker record is
    retained so its one-continuation latch survives later process death.
    """
    log_path = WORKERS_FILE.parent / "logs" / f"{worker_id}.log"
    if resolve_session_id_from_log(str(log_path)) != session_id:
        return {}
    # Known queue names come from both config (explicitly registered) and
    # actual tickets (OPS-563: a queue with tickets but no run/drain yet has
    # no config entry anymore, since enqueue() no longer registers it).
    known_names: set = set()
    try:
        from . import config
        known_names |= set(config.all_queues(include_archived=True))
    except Exception:
        pass
    # Spawned ids are "<queue>-<8 hex>", and a fresh worker's first claim lands
    # here before its launcher registers it. No other name can match more of
    # the id, so skip queues(): it parses every ticket (WT-180).
    spawned = re.fullmatch(r"(.+)-[0-9a-f]{8}", worker_id)
    exact = [name for name in known_names
             if spawned and str(name).lower() == spawned[1]]
    if exact:
        known_names = set(exact)
    else:
        try:
            from . import queue as _queue
            known_names |= set(_queue.queues())
        except Exception:
            pass
    queues = [
        str(name) for name in known_names
        if worker_id.startswith(f"{str(name).lower()}-")
    ]
    if not queues:
        return {}
    queue_name = max(queues, key=len)
    return {
        "worker_id": worker_id,
        "queue": queue_name,
        "engine": "claude",
        "repo_path": "",
        "log": str(log_path),
        "started_at": "",
        "session_id": session_id,
        "model": "",
        "rebound_at": "",
    }


_SESSION_ID_RE = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)
_CODEX_SESSION_ID_LINE_RE = re.compile(
    r"^\s*session id:\s*("
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
    r")\s*$",
    re.IGNORECASE,
)

# Tail window resolve_session_id_from_log scans when the 80-line head pass
# finds nothing (kimi's closing session.resume_hint line).
_RESOLVE_LOG_TAIL_BYTES = 16384

_USAGE_RETRY_DATE_RE = re.compile(
    r"try again at\s+([A-Za-z]+ \d{1,2}(?:st|nd|rd|th)?, \d{4} "
    r"\d{1,2}:\d{2}\s*(?:AM|PM))",
    re.IGNORECASE,
)
_USAGE_RETRY_TIME_RE = re.compile(
    r"try again at\s+(\d{1,2}:\d{2}\s*(?:AM|PM))",
    re.IGNORECASE,
)
_CLAUDE_WEEKLY_LIMIT_RE = re.compile(r"you['’]ve hit your weekly limit\b", re.IGNORECASE)
_CLAUDE_WEEKLY_RESET_RE = re.compile(
    _CLAUDE_WEEKLY_LIMIT_RE.pattern + r"\s*·\s*resets\s+(\d{1,2})(?::(\d{2}))?\s*(AM|PM)\s*\(UTC\)",
    re.IGNORECASE,
)
_DEVIN_FREE_LIMIT_RE = re.compile(
    r"^Error: Agent error: Reached free model rate limit\b", re.IGNORECASE,
)
_DEVIN_FREE_RESET_RE = re.compile(
    _DEVIN_FREE_LIMIT_RE.pattern + r"[^\n]*\(at (\d{2}:\d{2}) UTC\)",
    re.IGNORECASE | re.MULTILINE,
)


def _load_launch_failures() -> Dict[str, Any]:
    try:
        with open(LAUNCH_FAILURES_FILE, "r") as f:
            data = json.load(f)
    except (OSError, json.JSONDecodeError):
        return {}
    return data if isinstance(data, dict) else {}


def _save_launch_failures(data: Dict[str, Any]) -> None:
    # An overwrite or prune can erase the only copy of a pre-upgrade alert.
    _preserve_legacy_grok_alerts()
    try:
        LAUNCH_FAILURES_FILE.parent.mkdir(parents=True, exist_ok=True)
        tmp = str(LAUNCH_FAILURES_FILE) + ".tmp"
        with open(tmp, "w") as f:
            json.dump(data, f, indent=2)
        os.replace(tmp, LAUNCH_FAILURES_FILE)
    except OSError:
        pass


def _launch_failure_key(queue: str, engine: str) -> str:
    return f"{queue}:{engine or 'claude'}"


def _engine_account(engine: str) -> str:
    """The provider login a fresh worker on ``engine`` spends, or "" if unknown.

    A usage limit belongs to that login, not to the queue that hit it
    (WT-117): one exhausted Codex account cost nine queues a doomed launch
    each. Only engines whose login is host-wide are named; per-launch accounts
    (antigravity) and unknown engines return "" and share nothing."""
    engine = str(engine or "claude").lower()
    try:
        if engine == "codex":
            from . import config
            home = config.codex_worker_home() or config.codex_default_home()
            return "codex:" + str(Path(home).expanduser().resolve())
        if engine == "claude":
            home = Path(os.environ.get("CLAUDE_CONFIG_DIR")
                        or (Path.home() / ".claude")).expanduser()
            return "claude:" + str(home.resolve())
        if engine == "grok":
            home = Path(os.environ.get("GROK_HOME")
                        or (Path.home() / ".grok")).expanduser()
            return "grok:" + str(home.resolve())
    except (OSError, RuntimeError):
        return ""
    return ""


def _grok_outages_path() -> Path:
    return LAUNCH_FAILURES_FILE.with_suffix(".grok-outages.json")


def _grok_outages_lock(path: Path):
    from .storage import file_lock

    return file_lock(path.with_suffix(".lock"))


def _save_grok_outages(path: Path, outages: Dict[str, Any]) -> None:
    from .storage import atomic_destination

    with atomic_destination(path) as temporary:
        temporary.write_text(json.dumps(outages, indent=2) + "\n")


def _load_grok_outages(path: Path) -> Dict[str, Any]:
    """Load under the outage lock, carrying forward the latest legacy alert per login."""
    try:
        outages = json.loads(path.read_text())
        if not isinstance(outages, dict):
            raise ValueError(f"expected a Grok outage map in {path}")
        return outages
    except FileNotFoundError:
        outages: Dict[str, Any] = {}
        for rec in _load_launch_failures().values():
            if (not isinstance(rec, dict) or rec.get("reason") != _GROK_BALANCE_REASON
                    or not rec.get("alerted_ref") or not rec.get("account")):
                continue
            account = rec["account"]
            failed_at = rec.get("failed_at") or 0
            if account not in outages or failed_at > outages[account]["failed_at"]:
                outages[account] = {"failed_at": failed_at, "alerted_ref": rec["alerted_ref"]}
        if outages:
            _save_grok_outages(path, outages)
        return outages


def _preserve_legacy_grok_alerts() -> None:
    path = _grok_outages_path()
    if path.exists() or not any(
        isinstance(rec, dict) and rec.get("reason") == _GROK_BALANCE_REASON
        and rec.get("alerted_ref") and rec.get("account")
        for rec in _load_launch_failures().values()
    ):
        return
    try:
        with _grok_outages_lock(path):
            _load_grok_outages(path)
    except (OSError, ValueError):
        pass  # Keep ordinary cooldown bookkeeping available.


def _record_grok_balance_outage(rec: Dict[str, Any]) -> str:
    from . import queue as _q

    path = _grok_outages_path()
    account = rec["account"]
    with _grok_outages_lock(path):
        outages = _load_grok_outages(path)
        outage = outages.get(account)
        if outage is None:
            outage = {
                "incident": uuid.uuid4().hex,
                "project": _alert_launch_failure_queue(rec["queue"]),
            }
            outages[account] = outage
        outage["failed_at"] = max(rec["failed_at"], outage.get("failed_at", 0))
        _save_grok_outages(path, outages)
        ref = outage.get("alerted_ref")
        if ref:
            return ref
        project = outage["project"]
        # Local enqueue is idempotent even if we die after filing and before
        # writing back the ref. GitHub-backed queues lack enqueue dedupe keys.
        dedupe = (f"grok-balance-outage:{outage['incident']}"
                  if _q._github_backend_for_project(project) is None else "")
        ref = _alert_launch_failure(rec, project=project, dedupe_key=dedupe)
        if ref:
            outage["alerted_ref"] = ref
            _save_grok_outages(path, outages)
        return ref


def _grok_log_has_model_output(log_path: str) -> bool:
    """Grok can register a session and claim work before its first model call."""
    try:
        with open(log_path, encoding="utf-8", errors="replace") as log:
            for line in log:
                if not line.startswith("{") or '"usage"' not in line:
                    continue
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if event.get("type") == "usage" and isinstance(event.get("usage"), dict):
                    output = event["usage"].get("output_tokens")
                    if type(output) is int and output > 0:
                        return True
    except OSError:
        pass
    return False


def _observe_grok_balance_recovery(workers: List[Dict[str, Any]]) -> None:
    from .queue import _iso_ts

    logs = [(w["log"], _iso_ts(w.get("started_at"))) for w in workers
            if w.get("engine") == "grok" and w.get("log")]
    if not logs:
        return
    path = _grok_outages_path()
    account = _engine_account("grok")
    with _grok_outages_lock(path):
        outages = _load_grok_outages(path)
        outage = outages.get(account)
        if outage and any(started > outage["failed_at"] and _grok_log_has_model_output(log)
                          for log, started in logs):
            del outages[account]
            _save_grok_outages(path, outages)


def _iso_from_epoch(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_usage_retry_at(text: str, now: Optional[float] = None) -> Optional[float]:
    """Parse the reset time reported by the engine."""
    now = time.time() if now is None else now

    def _strip_ordinals(s: str) -> str:
        return re.sub(r"(\d{1,2})(st|nd|rd|th)", r"\1", s, flags=re.IGNORECASE)

    m = _USAGE_RETRY_DATE_RE.search(text)
    if m:
        raw = _strip_ordinals(m.group(1))
        for fmt in ("%b %d, %Y %I:%M %p", "%B %d, %Y %I:%M %p"):
            try:
                dt = datetime.strptime(raw, fmt)
                return dt.replace(tzinfo=timezone.utc).timestamp()
            except ValueError:
                continue

    devin_reset = _DEVIN_FREE_RESET_RE.search(text)
    claude_reset = _CLAUDE_WEEKLY_RESET_RE.search(text)
    time_format = "%I:%M %p"
    if devin_reset:
        reset_time = devin_reset.group(1)
        time_format = "%H:%M"
    elif claude_reset:
        hour, minute, period = claude_reset.groups()
        reset_time = f"{hour}:{minute or '00'} {period}"
    else:
        m = _USAGE_RETRY_TIME_RE.search(text)
        if not m:
            return None
        reset_time = m.group(1)
    try:
        parsed = datetime.strptime(reset_time.upper(), time_format)
    except ValueError:
        return None
    base = datetime.fromtimestamp(now, tz=timezone.utc)
    candidate = base.replace(
        hour=parsed.hour, minute=parsed.minute, second=0, microsecond=0
    )
    if candidate.timestamp() <= now:
        candidate = candidate + timedelta(days=1)
    return candidate.timestamp()


# The engine's own auth-error phrasing, as one phrase. Matching the two words
# anywhere in the log flagged a worker that finished fine: its answer was a
# card-payment plan mentioning "Delayed authentication" and "a failed mark".
_AUTH_FAILED_RE = re.compile(
    r"authentication[ _-]?(?:failed|error)|failed to authenticate"
)
_ZOMBIE_AUTH_RE = re.compile(
    rf"{_AUTH_FAILED_RE.pattern}|authentication[ _-]?required|not logged in|please run /login",
    re.IGNORECASE,
)
_PLAIN_ENGINE_ERROR_RE = re.compile(
    r"^\s*(?:\d{4}-\d\d-\d\dT\S+\s+)?(?:API )?(?:error|fatal)[:\s]",
    re.IGNORECASE,
)


def _zombie_engine_auth_failed(text: str) -> bool:
    """Recognize auth errors from the engine, excluding MCP events and prose."""
    for line in text.splitlines():
        if not _ZOMBIE_AUTH_RE.search(line):
            continue
        try:
            event = json.loads(line)
        except ValueError:
            if _PLAIN_ENGINE_ERROR_RE.match(line):
                return True
            continue
        if not isinstance(event, dict):
            continue
        if (event.get("method") == "error"
                or event.get("type") in ("error", "turn.failed")
                or event.get("is_error") is True
                or event.get("is_api_error_message") is True
                or ("error" in event and not (event.get("method") or event.get("type")))):
            return True
    return False


def _quota_exhausted(text: str, *, structured_only: bool = False) -> bool:
    return _quota_failure_reason(text, structured_only=structured_only) is not None


def _quota_failure_reason(text: str, *, structured_only: bool = False) -> Optional[str]:
    """Return the reason shown by a provider exhaustion diagnostic.

    Structured output must be an actual error, not a tool result quoting an
    error string. Plain CLI diagnostics remain supported unless
    ``structured_only`` asks for the engine's own error events alone.
    """
    phrases = ("usage limit", "monthly spend limit", "weekly limit reached",
               "insufficient_quota", "quota exceeded", "quota exhausted",
               "credit balance is too low", "resource_exhausted")
    for line in text.splitlines():
        try:
            event = json.loads(line)
        except (ValueError, TypeError):
            if structured_only:
                continue
            if (_CLAUDE_WEEKLY_LIMIT_RE.match(line.strip())
                    or _DEVIN_FREE_LIMIT_RE.match(line)
                    or any(phrase in line.lower() for phrase in phrases)):
                return _USAGE_LIMIT_REASON
            continue
        if not isinstance(event, dict):
            continue
        is_error = (event.get("is_error") is True
                    or event.get("is_api_error_message") is True
                    or event.get("type") in {"error", "turn.failed"}
                    # Codex app-server JSON-RPC: {"method":"error",
                    # "params":{"error":{"message":"...usage limit..."}}}
                    or (event.get("method") == "error"
                        and isinstance(event.get("params"), dict)
                        and isinstance(event["params"].get("error"), dict)))
        if not is_error:
            continue
        if (event.get("type") == "error"
                and "grok build usage balance exhausted" in str(event.get("message") or "").lower()):
            return _GROK_BALANCE_REASON
        lower = json.dumps(event).lower()
        if _CLAUDE_WEEKLY_LIMIT_RE.search(lower) or any(phrase in lower for phrase in phrases):
            return _USAGE_LIMIT_REASON
        if event.get("error") == "rate_limit" or event.get("api_error_status") == 429:
            return _USAGE_LIMIT_REASON
    return None


def _app_server_socket_timeout(text: str) -> bool:
    """Match the wrapper's terminal error, not warnings or quoted ticket text."""
    for line in text.splitlines():
        try:
            event = json.loads(line)
        except (ValueError, TypeError):
            continue
        if (isinstance(event, dict) and event.get("type") == "error"
                and re.fullmatch(r"app-server did not open .+ within \d+(?:\.\d+)?s",
                                 str(event.get("error") or ""))):
            return True
    return False


_BROKEN_ENGINE_BINARY_RE = re.compile(
    r"cannot find module|modulenotfounderror|command not found|exec format error|"
    r"no such file or directory",
    re.IGNORECASE,
)


def _classify_launch_environment_failure(text: str) -> str:
    """Read launcher diagnostics without treating tool output as engine errors."""
    approval_denied = False
    stop_reason = None
    binary_broken = False
    for line in text.splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            if (line.startswith("permission required: ")
                    and line.endswith(" was not run, as a headless run cannot ask for approval")):
                approval_denied = True
            elif _BROKEN_ENGINE_BINARY_RE.search(line):
                binary_broken = True
            continue
        if not isinstance(event, dict):
            continue
        if event.get("type") == "end":
            stop_reason = event.get("stopReason")
        if event.get("type") == "error" or event.get("method") == "error":
            binary_broken = binary_broken or bool(_BROKEN_ENGINE_BINARY_RE.search(line))
    if approval_denied and stop_reason == "cancelled":
        return "engine headless tool approval denied"
    if binary_broken:
        return "engine binary broken"
    return ""


def _classify_launch_failure_log(
    log_path: Path, now: Optional[float] = None
) -> Optional[Dict[str, Any]]:
    try:
        text = log_path.read_text(errors="replace")
    except OSError:
        return None
    lower = text.lower()
    reason = _quota_failure_reason(text)
    retry_at = None
    if reason:
        retry_at = _parse_usage_retry_at(text, now=now)
    elif "http 503" in lower or "upstream connect error" in lower:
        reason = "engine api unavailable"
    elif "model is not supported" in lower or "model_not_found" in lower:
        # Codex on a ChatGPT login rejects API-only models ("The 'gpt-5.6'
        # model is not supported when using Codex with a ChatGPT account").
        # The fix is the queue's model, not the engine, so say so.
        reason = "engine rejected the queue's model"
    elif "subscription does not have access" in lower or "upgrade your plan" in lower:
        # Kimi's lapsed plan: "provider.auth_error: 403 Your current
        # subscription does not have access". Logged in fine; needs billing.
        reason = "engine subscription has no access"
    elif "not inside a trusted directory" in lower:
        reason = "engine refused the working directory (not trusted)"
    elif "not logged in" in lower or "please run /login" in lower:
        reason = "engine authentication required"
    elif _AUTH_FAILED_RE.search(lower):
        reason = "engine authentication failed"
    else:
        reason = _classify_launch_environment_failure(text)
    if not reason and _app_server_socket_timeout(text):
        reason = "engine app-server socket timeout"
    if not reason:
        return None
    return {"reason": reason, "retry_at": retry_at}


def _classify_zombie_log(log_path: str, lines: int = ZOMBIE_LOG_SCAN_LINES) -> Optional[str]:
    """Classify a live-but-unproductive worker from its recent log tail.

    Returns a short reason string when the log shows repeated fatal errors
    (e.g. model_not_found), or None when no clear failure pattern is visible.
    This is intentionally conservative: only obvious, repeated failure modes
    that would explain why a worker never claimed a ticket are classified.
    """
    try:
        path = Path(log_path)
        if not path.exists():
            return None
        with open(path, "r", errors="replace") as f:
            all_lines = f.readlines()
        tail = "".join(all_lines[-lines:])
        recent = tail.lower()
        if not recent.strip():
            return None
        # Repeated model rejection (Claude API returns model_not_found).
        if (recent.count("model_not_found") >= 2
                or recent.count("not exist or you may not have access") >= 2):
            return "repeated model_not_found"
        # Usage / auth / connectivity failures that would also stall a worker.
        quota_reason = _quota_failure_reason(tail)
        if quota_reason:
            return quota_reason
        if _zombie_engine_auth_failed(tail):
            return "engine authentication failure"
        if "http 503" in recent or "upstream connect error" in recent:
            return "engine API unavailable"
        return None
    except Exception:
        return None


def _recent_failure_streak(rec: Optional[Dict[str, Any]], now: float) -> int:
    """How many consecutive failures the prior record still counts for.

    Zero once the record falls outside ``_LAUNCH_FAILURE_STREAK_WINDOW_S``, so a
    queue that failed hard yesterday starts today's first failure back at the
    default cooldown instead of inheriting a stale hour-long one."""
    if not isinstance(rec, dict):
        return 0
    try:
        failed_at = float(rec.get("failed_at") or 0)
    except (TypeError, ValueError):
        return 0
    if not failed_at or (now - failed_at) > _LAUNCH_FAILURE_STREAK_WINDOW_S:
        return 0
    try:
        return max(0, int(rec.get("consecutive") or 0))
    except (TypeError, ValueError):
        return 0


def _clear_launch_failure(queue: str, engine: str) -> None:
    """Drop the failure record for queue/engine after a proven-good launch.

    Called once a worker establishes an engine session -- the only evidence that
    actually distinguishes "this engine works now" from "the process has not
    fallen over yet". Ends the streak so the next unrelated failure starts at
    the default cooldown rather than an escalated one."""
    key = _launch_failure_key(queue, engine)
    data = _load_launch_failures()
    if key in data:
        data.pop(key, None)
        _save_launch_failures(data)


def prune_stale_launch_failures(now: Optional[float] = None) -> List[str]:
    """Drop every launch-failure record that no longer means anything.

    ``active_launch_failure_cooldown`` prunes a record only when something
    asks about that exact queue/engine. A queue that moved off the failing
    engine (the fleet switched Codex -> Claude after Codex rejected
    ``gpt-6.2-sol``, WATCHTOWER-8) never asks again, so its record stayed in
    launch-failures.json indefinitely -- and CCC's Queue panel treats a
    present record as an open launch alert, so a two-day-old, resolved
    incident kept being filed for investigation. Applies the same rule as the
    on-demand prune: the cooldown has ended AND the failure is outside the
    streak window. Returns the dropped keys."""
    _preserve_legacy_grok_alerts()
    now = time.time() if now is None else now
    data = _load_launch_failures()
    dropped: List[str] = []
    for key, rec in list(data.items()):
        if not isinstance(rec, dict):
            continue
        try:
            until = float(rec.get("cooldown_until") or 0)
        except (TypeError, ValueError):
            until = 0.0
        if until > now or _recent_failure_streak(rec, now):
            continue
        data.pop(key, None)
        dropped.append(key)
    if dropped:
        _save_launch_failures(data)
    return dropped


def _record_launch_failure(
    *,
    queue: str,
    engine: str,
    worker_id: str,
    pid: int,
    log_path: Path,
    reason: str,
    retry_at: Optional[float] = None,
    model: str = "",
    exit_code: Optional[int] = None,
) -> Dict[str, Any]:
    now = time.time()
    data = _load_launch_failures()
    key = _launch_failure_key(queue, engine)
    consecutive = 1 + _recent_failure_streak(data.get(key), now)
    if retry_at and retry_at > now:
        # The provider told us when it will serve again -- trust that over any
        # guess of ours, however many times in a row it has refused.
        cooldown_until = retry_at
    else:
        backoff = _LAUNCH_FAILURE_DEFAULT_COOLDOWN_S * (2 ** (consecutive - 1))
        cooldown_until = now + min(backoff, _LAUNCH_FAILURE_MAX_COOLDOWN_S)
    session_id = resolve_session_id_from_log(str(log_path))
    _add_worker_session_id(session_id)
    rec: Dict[str, Any] = {
        "queue": queue,
        "engine": engine,
        "worker_id": worker_id,
        "pid": pid,
        "log": str(log_path),
        "reason": reason,
        "cooldown_until": cooldown_until,
        "cooldown_until_human": _iso_from_epoch(cooldown_until),
        "recorded_at": _iso_from_epoch(now),
        "failed_at": now,
        "consecutive": consecutive,
    }
    if model:
        rec["model"] = model
    if exit_code is not None:
        rec["exit_code"] = exit_code
    if session_id:
        rec["session_id"] = session_id
    if reason in _QUOTA_FAILURE_REASONS:
        account = _engine_account(engine)
        if account:
            rec["account"] = account
    balance_outage = reason == _GROK_BALANCE_REASON and bool(rec.get("account"))
    prior = data.get(key)
    if (not balance_outage and isinstance(prior, dict) and prior.get("alerted_ref")
            and (reason == _GROK_BALANCE_REASON or prior.get("reason") != _GROK_BALANCE_REASON)):
        # Other launch failures still deduplicate within the queue's streak.
        rec["alerted_ref"] = prior["alerted_ref"]
        rec["alerted_consecutive"] = prior.get("alerted_consecutive")

    data[key] = rec
    _save_launch_failures(data)
    streak = f" (x{consecutive})" if consecutive > 1 else ""
    try:
        from watchtower.queue import _log
        _log(
            "LAUNCH_FAIL",
            f"{worker_id} (pid {pid}) [{engine}] — {reason}{streak}; cooldown "
            f"until {rec['cooldown_until_human']}",
            queue=queue,
        )
    except Exception:
        pass
    ref = ""
    if balance_outage:
        try:
            ref = _record_grok_balance_outage(rec)
        except (OSError, ValueError) as exc:
            from .queue import _log
            _log("WARN", f"Could not record Grok balance outage: {exc}", queue=queue)
    elif not rec.get("alerted_ref") and (
        reason == _GROK_BALANCE_REASON or consecutive >= _LAUNCH_FAILURE_ALERT_STREAK
    ):
        ref = _alert_launch_failure(rec)
    if ref:
        rec.update(alerted_ref=ref, alerted_consecutive=consecutive)
        data = _load_launch_failures()
        stored = data.get(key)
        if isinstance(stored, dict) and stored.get("failed_at") == now:
            data[key] = rec
            _save_launch_failures(data)
    return rec


def _launch_effort(queue: str, engine: str, model: str, effort: str) -> str:
    """Per-launch effort: drop a catalog-rejected pin for this launch only (the
    stored pin stays), with a log line (WT-19)."""
    if not effort:
        return effort
    from . import config
    if config._effort_rejected(engine, model or config.model(queue), effort):
        msg = (f"effort {effort!r} not listed for {model or config.model(queue)!r} "
               f"in the {engine} catalog; launching without it")
        print(f"[watchtower] {queue}: {msg}", flush=True)
        try:
            from .queue import _log
            _log("WARN", msg, queue=queue)
        except Exception:
            pass
        return ""
    return effort


def _alert_launch_failure_queue(queue: str) -> str:
    """Which queue a spawn-then-die self-report is filed into.

    An explicit ``$WATCHTOWER_LAUNCH_FAILURE_ALERT_QUEUE`` wins; otherwise an
    OPS queue if this fleet has one configured, else the affected queue. The
    affected queue is a deliberate last resort rather than a no-op: its workers
    cannot claim the ticket (that is the failure being reported), but the whole
    point is that the outage becomes *visible* — an open ticket shows up in
    ``wt status`` and on the dashboard, which is exactly the surface nobody had
    when hermes INTAKE ground for five days."""
    explicit = str(_LAUNCH_FAILURE_ALERT_QUEUE or "").strip()
    if explicit:
        return explicit
    try:
        from . import config
        for name in config.all_queues():
            if str(name).strip().upper() == "OPS":
                return str(name)
    except Exception:
        pass
    return queue


def _alert_launch_failure(
    rec: Dict[str, Any], *, project: str = "", dedupe_key: str = "",
) -> str:
    """File an operator ticket for a launch streak or a Grok balance outage."""
    queue = str(rec.get("queue") or "")
    if not queue:
        return ""
    engine = str(rec.get("engine") or "")
    consecutive = int(rec.get("consecutive") or 0)
    reason = str(rec.get("reason") or "worker launch failed")
    if reason == _GROK_BALANCE_REASON:
        title = f"{queue}: {reason}"
        text = (
            f"{queue}'s Grok worker reported {reason}. WatchTower placed Grok "
            "in cooldown and will use the default worker if fallback is enabled and available.\n\n"
            f"  worker log: {rec.get('log') or '(none)'}\n"
            f"  cooldown until: {rec.get('cooldown_until_human') or '(none)'}"
        )
    else:
        title = f"{queue} workers keep dying on launch ({engine or 'claude'})"
        text = (
            f"WatchTower recorded {consecutive} consecutive launch failures for "
            f"{queue} on {engine or 'claude'}. Classified reason: {reason}.\n\n"
            f"  last worker log: {rec.get('log') or '(none)'}\n"
            f"  cooldown until: {rec.get('cooldown_until_human') or '(none)'}\n\n"
            "Check the engine binary, login, plan, quota, and queue model. "
            "The streak clears when WatchTower records a successful session on the engine."
        )
    try:
        from . import queue as _q
        item = _q.enqueue(
            note=f"{queue} [{engine or 'claude'}] — {reason}",
            title=title,
            text=text,
            project=project or _alert_launch_failure_queue(queue),
            dedupe_key=dedupe_key,
            source="wt",
            item_type="bug",
            priority="p1",
        )
    except Exception:
        return ""
    ref = str(item.get("ref") or "")
    if not ref:
        return ""
    try:
        from watchtower.queue import _log
        _log(
            "LAUNCH_FAIL_ALERT",
            f"{consecutive} consecutive launch failures [{engine or 'claude'}] "
            f"— filed {ref}",
            queue=queue,
        )
    except Exception:
        pass
    return ref


def _postmortem_launch_failure(
    worker: Dict[str, Any], *, required_reason: str = "",
) -> Optional[Dict[str, Any]]:
    """Classify a dead worker's log as its record is pruned.

    ``_wait_for_immediate_launch_failure`` only watches the first
    ``_LAUNCH_FAILURE_GRACE_S`` seconds after spawn, but an engine can burn far
    longer than that before surfacing the real error: kimi retries an
    ``APIConnectionError`` up to 10 times with exponential backoff (~2 minutes)
    and only then prints the 403 that was the actual cause. Those deaths went
    unrecorded, so no cooldown was set, so the next tick saw "0 live < 1
    desired" and spawned straight back into the same wall -- a quota-exhausted
    engine produced a spawn every ~45s until one attempt happened to fail
    inside the grace window. Catching it at prune time makes the grace wait an
    optimization rather than the only detector.

    Deliberately conservative -- a match requires all of:
      * no ``session_id`` (the engine never established a session, so the
        worker never got off the ground),
      * death within ``_LAUNCH_POSTMORTEM_MAX_AGE_S`` of spawn,
      * a log small enough to be pure startup output, and
      * no cooldown already active for this queue/engine (so a batch of
        simultaneously-pruned casualties logs one LAUNCH_FAIL, not five).

    A stage can request evidence of its own quota failure to decide whether
    to refund the attempt. Classify that log even if pruning set the cooldown
    first, and reuse a matching cooldown without recording another failure.
    Claude stage IDs are assigned before launch, so an ID alone does not
    establish that a Claude stage started successfully.
    """
    log_path = str(worker.get("log") or "")
    queue = str(worker.get("ticket_queue") or worker.get("queue") or "")
    engine = str(worker.get("engine") or "")
    preassigned_stage_id = required_reason and worker.get("stage") and engine == "claude"
    # WT-117: Codex opens its thread (the session id) before the first model
    # call meets the account's usage limit, so a session alone does not prove
    # the launch worked. Such a worker is still post-mortemed, but only the
    # engine's own structured quota error counts -- never ticket text.
    ran = bool(worker.get("session_id")) and not preassigned_stage_id
    if not log_path or not queue:
        return None
    started_at = worker.get("started_at")
    if started_at:
        try:
            started = datetime.fromisoformat(
                str(started_at).replace("Z", "+00:00")
            ).timestamp()
        except ValueError:
            started = None
        if started is not None and (time.time() - started) > _LAUNCH_POSTMORTEM_MAX_AGE_S:
            return None
    try:
        if os.path.getsize(log_path) > _LAUNCH_POSTMORTEM_MAX_LOG_BYTES:
            return None
    except OSError:
        return None
    cooldown = active_launch_failure_cooldown(queue, engine)
    if cooldown and not required_reason:
        return None
    classified = _classify_launch_failure_log(Path(log_path))
    if not classified:
        return None
    reason = str(classified["reason"])
    if ran:
        try:
            text = Path(log_path).read_text(errors="replace")
        except OSError:
            return None
        if (reason not in _QUOTA_FAILURE_REASONS
                or _quota_failure_reason(text, structured_only=True) != reason):
            return None
    if required_reason and reason != required_reason and not (
        required_reason == _USAGE_LIMIT_REASON and reason in _QUOTA_FAILURE_REASONS
    ):
        return None
    if cooldown and cooldown.get("reason") == reason:
        return cooldown
    return _record_launch_failure(
        queue=queue,
        engine=engine,
        worker_id=str(worker.get("worker_id") or ""),
        pid=int(worker.get("pid") or 0),
        log_path=Path(log_path),
        reason=reason,
        retry_at=classified.get("retry_at"),
        model=str(worker.get("model") or ""),
    )


_SWAP_ON_SIGHT_REASONS = frozenset({
    *_QUOTA_FAILURE_REASONS,
    "engine subscription has no access",
    "engine rejected the queue's model",
})


def _warrants_engine_swap(rec: Optional[Dict[str, Any]]) -> bool:
    """Whether this launch failure is worth moving the queue off its engine.

    A usage limit (or a lapsed plan, or a model this login cannot use) is
    swapped away from on sight: the provider has already said it will not serve
    us and named no alternative, so waiting costs the queue the whole cooldown.
    Every other failure has to prove it is not transient by repeating -- a
    single 503 or a flaky first start must not move a queue's workers off its
    configured engine."""
    if not isinstance(rec, dict):
        return False
    if rec.get("reason") in _SWAP_ON_SIGHT_REASONS:
        return True
    try:
        consecutive = int(rec.get("consecutive") or 0)
    except (TypeError, ValueError):
        return False
    return consecutive >= _LAUNCH_FAILURE_ALERT_STREAK


def _no_fallback_hint() -> str:
    """SPAWN_SKIP wording when an opted-in queue finds no fallback engine,
    naming a degraded CCC fallback policy so a retired model's effect on the
    whole chain is visible rather than silent (WT-123)."""
    from . import config
    try:
        issues = config.worker_fallback_policy_issues()
    except Exception:  # noqa: BLE001 - wording only
        issues = []
    hint = "no fallback engine is available"
    if issues:
        hint += " (" + "; ".join(issues) + ")"
    return hint


def _launch_substitute(queue: str, engine: str, *, attempted=()) -> str:
    """Engine to launch this queue's workers on instead of its failing
    ``engine``, or "" to not substitute. Only a queue that opted in to
    "Revert to CCC default worker" gets one (WATCHTOWER-30), and never an
    engine that is itself cooling down on this queue."""
    from . import config
    if not config.fallback_to_default_worker(queue):
        return ""
    excluded = set(attempted)
    # Preserve the configured/default order, skipping every exhausted engine.
    # Each candidate can be visited only once, even if a provider keeps failing.
    while True:
        substitute = config.fallback_engine(engine, excluded=excluded)
        if not substitute or substitute in excluded:
            return ""
        if not active_launch_failure_cooldown(queue, substitute):
            return substitute
        excluded.add(substitute)


def headroom_launch_choice(queue: str) -> Optional[Dict[str, str]]:
    """Headroom-aware dispatch (31K B25): the engine this queue's next
    workers should launch on given CCC's quota headroom, or None to keep the
    queue engine. Only for queues with ``headroom_dispatch`` on. Candidates
    are the queue engine then its fallback chain, skipping engines that are
    unavailable or cooling down on this queue. Like the cooldown substitute
    this is launch-time only -- the stored engine/model are never changed.

    Returns ``{"engine", "model", "effort", "reason"}`` when a different
    engine should be used. Never raises (headroom is advisory)."""
    from . import config, headroom
    from . import models as _models
    try:
        if not config.headroom_dispatch(queue):
            return None
        engine = config.engine(queue)
        candidates = [engine]
        # A fresh CCC writes ``worker_fallback: {"enabled": false, "models":
        # []}``, which leaves no routes; headroom dispatch is its own opt-in,
        # so fall back to the built-in order rather than silently doing nothing.
        chain = config.fallback_chain() or [
            config._ccc_worker_engine_default(), "codex", "claude", "kimi"]
        for cand in chain:
            cand = str(cand or "").strip().lower()
            if (not cand or cand in candidates or cand not in _models.ENGINES
                    or not engine_available(cand)
                    or active_launch_failure_cooldown(queue, cand)):
                continue
            candidates.append(cand)
        if len(candidates) < 2:
            return None
        chosen, reason = headroom.pick_engine(candidates, headroom.read_rows())
        if not chosen or chosen == engine:
            return None
        return {
            "engine": chosen,
            "model": config.fallback_model(chosen),
            "effort": config.fallback_effort(queue, chosen),
            "reason": reason,
        }
    except Exception:  # noqa: BLE001 - never let advisory data block a spawn
        return None


def _maybe_auto_unpark(queue: str) -> str:
    """Resume a queue the reconciler parked for launch failures, once the cause
    is gone. Returns the reason it was unparked, or "".

    Parking used to be one-way: BECKY sat with auto-drain off for six days
    after its engine was switched away from the one that kept failing,
    because nothing but a human ``wt drain on`` resumed it. The park marker
    (written only by the auto-park) lets the reconciler resume the queue when
    its effective engine changes or every engine it tried has finished cooling
    down. If the engine is still broken, the surviving failure streak re-parks
    it on the next failed launch, so this cannot become a spawn-die loop."""
    from . import config
    try:
        marker = config.auto_parked(queue)
        if not marker:
            return ""
        if config.auto_drain(queue):
            # Someone resumed it by a path that did not clear the marker
            # (e.g. a direct file edit); a stale marker must never later flip
            # a deliberate ``drain off`` back on.
            config.clear_auto_parked(queue)
            return ""
        parked_engine = str(marker.get("engine") or "")
        current = config.engine(queue)
        if parked_engine and current != parked_engine:
            reason = f"engine changed {parked_engine} \u2192 {current}"
        else:
            engines = [str(e) for e in (marker.get("engines") or [])
                       if e] or [parked_engine or current]
            if any(active_launch_failure_cooldown(queue, e) for e in engines):
                return ""
            reason = f"launch-failure cooldown expired ({', '.join(engines)})"
        config.set_auto_drain(queue, True, source=f"auto-unpark ({reason})")
        try:
            from watchtower.queue import _log
            _log("QUEUE_UNPARKED",
                 f"unparked: {reason}; parked {marker.get('at') or '?'} for "
                 f"{marker.get('reason') or 'repeated launch failures'}",
                 queue=queue)
        except Exception:
            pass
        return reason
    except Exception:  # noqa: BLE001 - never let unpark bookkeeping break a tick
        return ""


def active_launch_failure_cooldown(
    queue: str, engine: str
) -> Optional[Dict[str, Any]]:
    """Return active launch-failure cooldown for queue/engine, pruning expired.

    An expired record is kept until it falls outside the streak window, not
    dropped on sight: dropping it reset ``consecutive`` to zero every time the
    cooldown lapsed, which made the escalating backoff below permanently flat at
    the default interval."""
    key = _launch_failure_key(queue, engine)
    data = _load_launch_failures()
    rec = data.get(key)
    if not isinstance(rec, dict):
        return _shared_quota_cooldown(queue, engine, data)
    now = time.time()
    try:
        until = float(rec.get("cooldown_until") or 0)
    except (TypeError, ValueError):
        until = 0
    if until > now:
        if not _quota_cooldown_lifted(rec, until):
            return rec
        data.pop(key, None)
        _save_launch_failures(data)
        return None
    if not _recent_failure_streak(rec, now):
        data.pop(key, None)
        _save_launch_failures(data)
    return _shared_quota_cooldown(queue, engine, data)


def _shared_quota_cooldown(
    queue: str, engine: str, data: Dict[str, Any]
) -> Optional[Dict[str, Any]]:
    """Another queue's active usage-limit cooldown on the same engine login.

    WT-117: each queue used to rediscover an account-wide usage limit by
    launching into it, and a Codex worker can take ~18s to surface the error
    -- past the launch grace -- so a fresh ticket waited minutes for the
    fallback engine. The returned copy is read-only evidence (``shared_from``
    names the queue that hit the wall); nothing is written for this queue, so
    the owning queue's expiry or headroom lift ends it everywhere at once."""
    own = _launch_failure_key(queue, engine)
    engine = str(engine or "claude")
    now = time.time()
    account = None
    best: Optional[Dict[str, Any]] = None
    best_until = 0.0
    for key, rec in data.items():
        if (key == own or not isinstance(rec, dict)
                or rec.get("reason") not in _QUOTA_FAILURE_REASONS
                or str(rec.get("engine") or "claude") != engine
                or not rec.get("account")):
            continue
        try:
            until = float(rec.get("cooldown_until") or 0)
        except (TypeError, ValueError):
            continue
        if until <= now or until <= best_until:
            continue
        if account is None:
            account = _engine_account(engine)
        if not account or rec.get("account") != account:
            continue
        if _quota_cooldown_lifted(rec, until):
            continue
        best, best_until = rec, until
    if best is None:
        return None
    return dict(best, shared_from=str(best.get("queue") or ""))


# A usage-limit cooldown is lifted early only when CCC reports this much quota
# left in a window whose reset differs from the one the cooldown was pinned to.
_QUOTA_LIFT_MIN_PERCENT_LEFT = 5.0
_QUOTA_LIFT_RESET_DRIFT_S = 3600.0


def _quota_cooldown_lifted(rec: Dict[str, Any], until: float) -> bool:
    """Whether CCC headroom proves a usage-limit cooldown's quota is back.

    A usage-limit cooldown is pinned to the provider's named reset time, which
    can be days out. An account swap or early reset makes it stale, and nothing
    else clears it: ``_clear_launch_failure`` needs a session on this
    queue+engine, which the cooldown itself prevents (OPS-247: WT/CCC codex
    verifiers parked until Nov 4 after quota came back on Oct 29). The quota is
    per account, not per queue, so the account's live headroom is the evidence.
    The different-reset check keeps a stale pre-limit reading of the SAME
    window from lifting the cooldown into a respawn loop."""
    if rec.get("reason") not in _QUOTA_FAILURE_REASONS:
        return False
    from . import headroom
    engine = str(rec.get("engine") or "claude")
    for row in headroom.read_rows() or []:
        if (row.get("engine") != engine or row.get("available") is False
                or row.get("stale") or row.get("unlimited")):
            continue
        left = headroom._num(row.get("percent_left"))
        resets_at = headroom._num(row.get("resets_at"))
        if (left is not None and left >= _QUOTA_LIFT_MIN_PERCENT_LEFT
                and resets_at is not None
                and abs(resets_at - until) > _QUOTA_LIFT_RESET_DRIFT_S):
            return True
    return False


def _wait_for_immediate_launch_failure(
    proc: subprocess.Popen,
    *,
    queue: str,
    engine: str,
    worker_id: str,
    log_path: Path,
    model: str = "",
    classified_only: bool = False,
) -> Optional[Dict[str, Any]]:
    """Watch the first seconds after spawn for a launch failure.

    ``classified_only`` (WT-24, stage sessions): an UNclassified non-zero exit
    does not set the shared cooldown; the caller gets
    ``{"classified": False, "reason", "exit_code"}`` and decides (a stage death
    consumes an attempt). A classifier hit is recorded as always and returned
    with ``"classified": True``. The default path is unchanged for builders."""
    grace = _stage_launch_grace_s() if classified_only else _LAUNCH_FAILURE_GRACE_S
    if grace <= 0:
        return None
    try:
        exit_code = proc.wait(timeout=grace)
    except subprocess.TimeoutExpired:
        return None
    classified = _classify_launch_failure_log(log_path)
    if not classified:
        if not exit_code:
            return None
        # Unrecognised, but not ambiguous: the engine was handed a drain goal
        # and was dead within seconds, non-zero. Recording it under a generic
        # reason is what turns an unknown breakage into a cooldown instead of a
        # silent respawn every tick -- the classifier can only ever name the
        # failures we have already seen, and this is the one that hurt
        # (WATCHTOWER-29: 242 dead workers over 5 days, none of them recorded).
        reason = f"engine exited immediately (exit {exit_code})"
        tail = _last_log_line(log_path)
        if tail:
            reason += f": {tail}"
        if classified_only:
            return {"classified": False, "reason": reason, "exit_code": exit_code}
        classified = {"reason": reason}
    rec = _record_launch_failure(
        queue=queue,
        engine=engine,
        worker_id=worker_id,
        pid=proc.pid,
        log_path=log_path,
        reason=str(classified.get("reason") or "worker launch failed"),
        retry_at=classified.get("retry_at"),
        model=model,
        exit_code=exit_code,
    )
    if classified_only and isinstance(rec, dict):
        rec = dict(rec, classified=True)
    return rec


def _stage_launch_grace_s() -> float:
    """Immediate-failure window for stage sessions; per call so tests tune it."""
    try:
        return float(os.environ.get("WATCHTOWER_STAGE_LAUNCH_GRACE_S",
                                    str(_LAUNCH_FAILURE_GRACE_S)))
    except ValueError:
        return _LAUNCH_FAILURE_GRACE_S


def _spawn_stagger_s(engine: str) -> float:
    raw = os.environ.get("WATCHTOWER_SPAWN_STAGGER_S")
    if raw not in (None, ""):
        try:
            return max(0.0, float(raw))
        except ValueError:
            pass
    return 3.0 if str(engine).lower() == "claude" else 1.0


_SPAWN_GATE_MAX_WAIT_S = 30.0


def _spawn_gate(engine: str) -> float:
    """Host-wide stagger between engine starts (WT-24). A cross-process file
    lock plus a last-spawn epoch per engine: concurrent ``claude -p`` starts
    (the 2026-09-30 silent-death suspect) can no longer land in the same
    second, whichever process spawns them. Waits at most 30 s, then logs
    SPAWN_GATE timeout and proceeds. Returns the seconds waited."""
    stagger = _spawn_stagger_s(engine)
    if stagger <= 0:
        return 0.0
    import fcntl
    base = WORKERS_FILE.parent
    try:
        base.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(base / "spawn-gate.lock"), os.O_RDWR | os.O_CREAT, 0o600)
    except OSError:
        return 0.0
    started = time.time()
    try:
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except OSError:
                if time.time() - started > _SPAWN_GATE_MAX_WAIT_S:
                    _log_spawn_gate_timeout(engine)
                    return time.time() - started
                time.sleep(0.05)
        state_path = base / "spawn-gate.json"
        try:
            state = json.loads(state_path.read_text())
        except (OSError, ValueError):
            state = {}
        last = float(state.get(engine) or 0)
        wait = last + stagger - time.time()
        if wait > 0:
            wait = min(wait, max(0.0, _SPAWN_GATE_MAX_WAIT_S - (time.time() - started)))
            time.sleep(wait)
        state[engine] = time.time()
        try:
            state_path.write_text(json.dumps(state))
        except OSError:
            pass
        return time.time() - started
    finally:
        try:
            os.close(fd)  # releases the flock
        except OSError:
            pass


def _log_spawn_gate_timeout(engine: str) -> None:
    try:
        from .queue import _log
        _log("SPAWN_GATE", f"timeout waiting for the {engine} spawn gate; proceeding")
    except Exception:
        pass


def _last_log_line(log_path: Path, limit: int = 160) -> str:
    """Last non-blank line of a startup log, trimmed -- the engine's own words
    for why it died (e.g. ``unexpected argument '--input-format'``)."""
    try:
        lines = [
            line.strip()
            for line in log_path.read_text(errors="replace").splitlines()
            if line.strip()
        ]
    except OSError:
        return ""
    if not lines:
        return ""
    # Prefer the newest error-looking line over the literal last one: clap-style
    # CLIs (devin) close with "For more information, try '--help'." after the
    # actual complaint.
    tail = lines[-12:]
    line = next(
        (ln for ln in reversed(tail)
         if re.search(r"error|unexpected|invalid|unknown|failed", ln, re.I)),
        tail[-1],
    )
    return line if len(line) <= limit else line[: limit - 1] + "…"


def resolve_session_id_from_log(log_path: str) -> str:
    """Extract the engine-assigned session id from a worker's stream-json log.

    A ``claude -p --output-format stream-json`` worker emits an init/system event
    carrying ``session_id`` (the UUID Claude/cloud assigns -- WatchTower does NOT
    mint it). ``codex exec`` prints the same UUID as a plain ``session id:``
    startup line. ``kimi -p --output-format stream-json`` closes with a
    ``{"role":"meta","type":"session.resume_hint","session_id":"session_<uuid>"}``
    line; the prefixed id is returned as-is (CCC indexes kimi sessions that way).
    ``antigravity``/``agy`` opens with ``{"event":"init","conversation_id":"<uuid>"}``
    -- its own key name, at top level, for the same UUID CCC needs.
    We scan the first lines of the captured output log for any of these shapes.
    Returns "" until the event has been written (the worker must have started
    its first turn)."""
    if not log_path:
        return ""
    try:
        with open(log_path, "r") as f:
            for i, line in enumerate(f):
                if i >= 80:
                    break
                line = line.strip()
                if not line:
                    continue
                try:
                    ev = json.loads(line)
                    if not isinstance(ev, dict):
                        # A worker can echo a bare JSON scalar (e.g. a quoted
                        # sentence) into its log; json.loads succeeds but the
                        # result has no .get. Treat it as a non-event line.
                        raise ValueError("not a JSON object")
                except (json.JSONDecodeError, ValueError):
                    m = _CODEX_SESSION_ID_LINE_RE.match(line)
                    if m:
                        return m.group(1)
                    continue
                sid = ev.get("session_id") or ev.get("sessionId") or ev.get("conversation_id")
                if sid:
                    sid = str(sid)
                    if _SESSION_ID_RE.fullmatch(sid):
                        return sid
                    # kimi emits {"role":"meta","type":"session.resume_hint",
                    # "session_id":"session_<uuid>"} -- keep the prefixed form,
                    # which is the id CCC knows this session by.
                    if sid.startswith("session_") and _SESSION_ID_RE.fullmatch(
                        sid[len("session_"):]
                    ):
                        return sid
    except (OSError, UnicodeDecodeError):
        pass
    # Kimi one-shot logs (`kimi -p --output-format stream-json`) carry the
    # session id ONLY in the closing session.resume_hint meta line. For any
    # real run that line sits far past the 80-line head window above, so kimi
    # workers used to resolve "" forever. Fall back to a small tail scan,
    # restricted to the exact resume_hint shape so a log that merely *quotes*
    # another session's id in its content can't be misattributed.
    try:
        size = os.path.getsize(log_path)
        with open(log_path, "rb") as f:
            if size > _RESOLVE_LOG_TAIL_BYTES:
                f.seek(-_RESOLVE_LOG_TAIL_BYTES, os.SEEK_END)
            tail = f.read().decode("utf-8", errors="replace")
        for line in tail.splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                ev = json.loads(line)
            except json.JSONDecodeError:
                continue
            if not isinstance(ev, dict):
                continue
            if ev.get("role") != "meta" or ev.get("type") != "session.resume_hint":
                continue
            sid = str(ev.get("session_id") or "")
            if sid.startswith("session_") and _SESSION_ID_RE.fullmatch(
                sid[len("session_"):]
            ):
                return sid
    except (OSError, UnicodeDecodeError):
        pass
    return ""


def resolve_antigravity_session_id(log_path: str) -> str:
    """Recover native IDs from stream output or AGY's own ad-hoc log."""
    sid = resolve_session_id_from_log(log_path)
    if sid:
        return sid
    pattern = re.compile(
        r"(?:Created conversation|conversation=|Streaming conversation|to conversation)\s*"
        r"([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})", re.I)
    for candidate in (Path(log_path).with_suffix(".agy.log"), Path(str(log_path) + ".agy.log")):
        try:
            with candidate.open("rb") as fh:
                head = fh.read(65536)
                fh.seek(max(0, candidate.stat().st_size - 65536))
                text = (head + fh.read(65536)).decode("utf-8", errors="replace")
        except OSError:
            continue
        matches = pattern.findall(text)
        if matches:
            return matches[-1]
    return ""


def _upsert_codex_worker_registry(
    worker: Dict[str, Any],
    *,
    ref: str = "",
    title: str = "",
) -> None:
    if str((worker or {}).get("engine") or "").lower() != "codex":
        return
    sid = str((worker or {}).get("session_id") or "").strip()
    if not _SESSION_ID_RE.fullmatch(sid):
        return
    try:
        from . import codex_registry
        wt_meta = {
            "worker_id": worker.get("worker_id") or "",
            "queue": worker.get("queue") or "",
            "ref": ref,
            "log": worker.get("log") or "",
            "started_at": worker.get("started_at") or "",
            "rebound_at": worker.get("rebound_at") or "",
        }
        codex_registry.upsert(
            sid,
            source="wt-workers",
            visibility="worker",
            transport_owner="wt-codex-exec",
            transport="codex-exec",
            cwd=worker.get("repo_path") or "",
            repo_path=worker.get("repo_path") or "",
            model=worker.get("model") or "",
            worker_id=worker.get("worker_id") or "",
            queue=worker.get("queue") or "",
            ref=ref,
            title=title,
            wt=wt_meta,
        )
    except Exception:
        pass


def _pid_start_token(pid: int, utc: bool = False) -> str:
    """Return the OS-reported process start time used to detect PID reuse.

    ``utc=True`` renders it in UTC, the form Claude Code records as a session
    registry row's ``procStart``."""
    if not pid:
        return ""
    # WT-113: a status render asked ``ps`` ~33 times (~1 s). On Linux the
    # kernel's starttime ticks identify one process for its whole life, so
    # the token ``ps`` printed for (pid, starttime) is reused; a reused pid
    # has a different starttime and misses the cache.
    ident = _proc_starttime(pid)
    key = (pid, ident, bool(utc))
    if ident and key in _PID_START_CACHE:
        return _PID_START_CACHE[key]
    try:
        env = dict(os.environ, TZ="UTC") if utc else None
        result = subprocess.run(
            ["ps", "-p", str(pid), "-o", "lstart="],
            capture_output=True,
            text=True,
            timeout=2,
            env=env,
        )
        token = result.stdout.strip() if result.returncode == 0 else ""
    except Exception:
        return ""
    if ident and token and _proc_starttime(pid) == ident:
        if len(_PID_START_CACHE) > 4096:
            _PID_START_CACHE.clear()
        _PID_START_CACHE[key] = token
    return token


_PID_START_CACHE: Dict[Tuple[int, str, bool], str] = {}


def _proc_starttime(pid: int) -> str:
    """Kernel starttime ticks for ``pid`` from /proc (Linux), else ``""``."""
    if not sys.platform.startswith("linux"):
        return ""
    try:
        # Field 22; comm (field 2) may itself contain spaces or parens.
        return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[19]
    except (OSError, IndexError):
        return ""


def claude_session_row_liveness(row: Dict[str, Any]) -> Tuple[str, str]:
    """``('alive'|'dead'|'unproven', why)`` for one Claude session registry
    row (WT-31 D1): alive only when its pid is live AND the start token the
    row recorded (``procStart``, UTC ``lstart``; or a WT-style
    ``pid_started``) equals that pid's current start. A token mismatch is a
    reused pid (dead: it must never veto orphan/backstop recovery); a live
    pid without a recorded token proves nothing (unproven)."""
    pid = int((row or {}).get("pid") or 0)
    if not pid or not _pid_alive(pid):
        return "dead", "registry pid gone"
    if started_before_boot(row):
        return "dead", "registry row predates current boot"
    proc_start = " ".join(str(row.get("procStart") or "").split())
    if proc_start.isdigit() and sys.platform.startswith("linux"):
        try:
            # /proc starttime is field 22; comm may itself contain spaces.
            cur = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[19]
        except (OSError, IndexError):
            cur = ""
    elif proc_start:
        cur = " ".join(_pid_start_token(pid, utc=True).split())
    else:
        proc_start = " ".join(str(row.get("pid_started") or "").split())
        cur = " ".join(_pid_start_token(pid).split()) if proc_start else ""
    if not proc_start:
        return "unproven", f"registry pid {pid} live but its row has no start token"
    if not cur:
        return "unproven", f"registry pid {pid}: start token unreadable"
    if cur != proc_start:
        return "dead", f"registry pid {pid} reused (start token mismatch)"
    return "alive", ""


_BOOT_TIME: Optional[float] = None
BOOT_SLACK_S = 60.0  # the kernel's boot time drifts a little with clock corrections


def boot_time() -> float:
    """When this machine last booted (epoch seconds; 0.0 when unknown).
    Read once per process: it cannot change while the process runs."""
    global _BOOT_TIME
    if _BOOT_TIME is None:
        _BOOT_TIME = 0.0
        try:
            with open("/proc/stat") as fh:
                for line in fh:
                    if line.startswith("btime "):
                        _BOOT_TIME = float(line.split()[1])
                        break
        except OSError:
            try:
                out = subprocess.run(["sysctl", "-n", "kern.boottime"], capture_output=True,
                                     text=True, timeout=2).stdout
                m = re.search(r"sec = (\d+)", out)
                _BOOT_TIME = float(m.group(1)) if m else 0.0
            except Exception:  # noqa: BLE001
                _BOOT_TIME = 0.0
    return _BOOT_TIME


def started_before_boot(rec: Dict[str, Any]) -> bool:
    """True when ``rec`` (a worker record or ``claim_proc``) was started
    before the last boot: its process cannot still be running, whatever now
    holds its pid. A restart (an update, a crash, a preempted cloud VM)
    leaves records with pids the new boot hands out again."""
    boot = boot_time()
    if not boot:
        return False
    started = 0.0
    token = " ".join(str(rec.get("pid_started") or "").split())
    if token:
        # The process's own start (``ps -o lstart``, local time) beats the
        # record's write time when we have it.
        try:
            return time.mktime(time.strptime(token, "%a %b %d %H:%M:%S %Y")) < boot - BOOT_SLACK_S
        except (ValueError, OverflowError):
            pass
    for key in ("started_at", "record_started_at"):
        try:
            raw = str(rec.get(key) or "").replace("Z", "+00:00")
            started = max(started, datetime.fromisoformat(raw).timestamp() if raw else 0.0)
        except ValueError:
            continue
    return bool(started) and started < boot - BOOT_SLACK_S


# Daemon-only (cli sets it): reuse a pid's answer for this long. One tick
# lists the workers registry several times (reconcile, staffing, retention,
# status), probing ~1.3k pids each time (~1% of daemon CPU; WT-122).
PID_ALIVE_TTL_S = 0.0
_PID_ALIVE_MEMO: Dict[int, tuple] = {}


def _pid_alive(pid: int) -> bool:
    """Check if a process is truly alive (not a zombie).

    os.kill(pid, 0) succeeds on zombies, so we check /proc (or ps on macOS)
    to distinguish live from zombie processes.
    """
    if not pid:
        return False
    if PID_ALIVE_TTL_S > 0:
        now = time.monotonic()
        hit = _PID_ALIVE_MEMO.get(pid)
        if hit is not None and now - hit[0] < PID_ALIVE_TTL_S:
            return hit[1]
        alive = _pid_alive_probe(pid)
        if len(_PID_ALIVE_MEMO) >= 16384:
            _PID_ALIVE_MEMO.clear()
        _PID_ALIVE_MEMO[pid] = (now, alive)
        return alive
    return _pid_alive_probe(pid)


def _pid_alive_probe(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True  # exists, owned by someone else
    except OSError:
        return False

    # Process exists, but check if it's a zombie (defunct).
    # On Linux read /proc (no fork: the reconciler probes ~1.3k pids a tick,
    # WT-12); elsewhere (macOS) ask ps.
    try:
        with open(f"/proc/{int(pid)}/stat", "rb") as f:
            # "pid (comm) S ..."; comm may itself contain ") ".
            return f.read().rsplit(b")", 1)[1].split()[0] != b"Z"
    except FileNotFoundError:
        if os.path.isdir("/proc/self"):
            return False  # exited between the kill probe and the read
    except (OSError, IndexError):
        pass
    try:
        import subprocess
        result = subprocess.run(
            ["ps", "-p", str(pid), "-o", "stat="],
            capture_output=True,
            text=True,
            timeout=2,
        )
        stat = result.stdout.strip()
        # Z or Z+ indicates zombie; anything else is truly alive.
        return not stat.startswith("Z")
    except Exception:
        # If ps fails, assume the process is alive (safer than killing live processes).
        return True


def read_exit_file(path: str) -> Dict[str, Any]:
    """The wrapper's exit record (``ended_at``, ``rc``, ``signal``), or {}."""
    try:
        with open(path) as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def record_liveness(rec: Dict[str, Any], exit_file: str = "") -> Tuple[str, str, Dict[str, Any]]:
    """``('alive'|'dead', reason, extra)`` for one worker record or a ticket's
    ``claim_proc`` (WT-31): dead on the exit file's ``ended_at``, a gone pid,
    or a reused pid (start-token mismatch). A listed record's ``alive`` flag
    is trusted; a bare ``claim_proc`` is probed. ``extra`` carries rc/signal
    and ``ended_at`` when the exit file has them."""
    exit_info = read_exit_file(str(rec.get("exit_file") or exit_file or ""))
    if exit_info.get("ended_at"):
        rc, sig = exit_info.get("rc"), int(exit_info.get("signal") or 0)
        why = (f"killed by signal {sig}" if sig else
               "exited without submitting" if not rc else f"exited rc {rc}")
        return "dead", why, {"rc": rc, "signal": sig, "ended_at": exit_info["ended_at"]}
    if started_before_boot(rec):
        ended = datetime.fromtimestamp(boot_time(), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        return "dead", "machine restarted since it started", {"ended_at": ended}
    alive = rec["alive"] if "alive" in rec else _pid_alive(int(rec.get("pid") or 0))
    if not alive:
        return "dead", "process gone" + (" (wrapper missing ended_at: killed along with it)"
                                         if exit_info else ""), {}
    token = str(rec.get("pid_started") or "")
    if token:
        cur = _pid_start_token(int(rec.get("pid") or 0))
        if cur and cur != token:
            return "dead", "pid reused (start token mismatch)", {}
    return "alive", "", {}


def _find_engine_ancestor_pid(engine: str, max_depth: int = 8) -> int:
    """Return the nearest live agent CLI ancestor of the current process."""
    expected = str(engine or "").strip().lower()
    if expected not in _ENGINE_BIN:
        return 0
    pid = os.getppid()
    for _ in range(max_depth):
        if pid <= 1:
            break
        try:
            result = subprocess.run(
                ["ps", "-p", str(pid), "-o", "ppid=", "-o", "command="],
                capture_output=True,
                text=True,
                timeout=2,
            )
            fields = result.stdout.strip().split(maxsplit=1)
            if len(fields) != 2:
                return 0
            parent_pid = int(fields[0])
            command = fields[1]
            executable_path = (
                command.lstrip().split(maxsplit=1)[0] if command.strip() else ""
            )
            executable = Path(executable_path).name.lower()
            command_tokens = shlex.split(command) if command.strip() else []
            is_codex_app_server = expected == "codex" and "app-server" in command_tokens
            if (
                executable == _ENGINE_BIN[expected]
                and not is_codex_app_server
                and _pid_alive(pid)
            ):
                return pid
            pid = parent_pid
        except (OSError, ValueError, subprocess.SubprocessError):
            return 0
    return 0


def _pid_is_descendant(pid: int, ancestor: int, max_depth: int = 8) -> bool:
    """True when ``ancestor`` appears in ``pid``'s parent chain.

    The Codex npm launcher is a node wrapper that spawns the native codex
    binary, so a worker recorded under the wrapper pid and an ancestor lookup
    that lands on the child are the same live session, not a concurrent rebind.
    """
    cur = int(pid or 0)
    for _ in range(max_depth):
        if cur <= 1:
            return False
        try:
            out = subprocess.run(
                ["ps", "-p", str(cur), "-o", "ppid="],
                capture_output=True, text=True, timeout=2,
            ).stdout.strip()
            cur = int(out)
        except (OSError, ValueError, subprocess.SubprocessError):
            return False
        if cur == int(ancestor):
            return True
    return False


def rebind_continued_worker(
    worker_id: str, session_id: str, pid: int, *, engine: str = "codex"
) -> bool:
    """Move a worker record to one resumed process with the same session.

    Codex and Claude can resume an existing cloud session after the original
    spawned process exits. Rebinding requires both that stable session id and a
    live matching-engine ancestor discovered by the caller; a different session
    cannot revive a dead worker alias.

    FEAT-NEXT-102 — bounded to ONE rebind per worker_id. Without this, a
    worker_id can be silently handed off across an unbounded chain of
    non-concurrent sessions (process A dies, process B rebinds, B dies,
    process C rebinds, ...), each inheriting the self-attribution trust
    ("closed by <worker_id>") the earlier processes earned but the later
    ones didn't. The concurrent-rebind guard below (live pid still running)
    catches the OVERLAPPING case; this catches the SEQUENTIAL-reuse case —
    the second continuation must mint a fresh worker_id via ``record_worker``
    instead of asking to inherit this one.
    """
    engine = str(engine or "").lower()
    if engine not in {"claude", "codex"}:
        return False
    if not worker_id or not _SESSION_ID_RE.fullmatch(str(session_id or "")):
        return False
    if not _pid_alive(int(pid or 0)):
        return False

    # Resolve this before taking the lock: it can read the whole ticket store,
    # and every worker registration on the host waits on the lock (WT-180).
    legacy: Dict[str, Any] = {}
    if engine == "claude" and not any(
        row.get("worker_id") == worker_id for row in _load()["workers"]
    ):
        legacy = _legacy_claude_continuity(worker_id, session_id)

    with _WorkersFileLock():
        data = _load()
        worker = next(
            (row for row in data["workers"] if row.get("worker_id") == worker_id),
            None,
        )
        if worker is None:
            identity: Dict[str, Any] = {}
            if engine == "codex":
                try:
                    from . import codex_registry
                    registry_row = codex_registry.entry(session_id) or {}
                except Exception:
                    registry_row = {}
                if registry_row.get("worker_id") != worker_id:
                    return False
                wt_meta = (
                    registry_row.get("wt")
                    if isinstance(registry_row.get("wt"), dict)
                    else {}
                )
                identity = {
                    "worker_id": worker_id,
                    "queue": registry_row.get("queue") or wt_meta.get("queue") or "",
                    "engine": engine,
                    "repo_path": registry_row.get("repo_path") or registry_row.get("cwd") or "",
                    "log": wt_meta.get("log") or "",
                    "started_at": wt_meta.get("started_at") or registry_row.get("created_at") or "",
                    "session_id": session_id,
                    "model": registry_row.get("model") or "",
                    "rebound_at": wt_meta.get("rebound_at") or "",
                }
            else:
                identity = legacy
            if (
                identity.get("engine") != engine
                or identity.get("session_id") != session_id
            ):
                return False
            if identity.get("rebound_at"):
                raise ValueError(
                    f"worker {worker_id!r} was already continued once "
                    f"(rebound at {identity['rebound_at']}); a second "
                    "continuation must claim with a fresh --worker id "
                    "instead of reusing this one"
                )
            worker = dict(identity)
            worker.update({
                "pid": int(pid),
                "pid_started": _pid_start_token(int(pid)),
                "fifo": "",
            })
            data["workers"].append(worker)
        else:
            recorded_sid = str(worker.get("session_id") or "")
            if not recorded_sid and worker.get("log"):
                recorded_sid = resolve_session_id_from_log(str(worker["log"]))
            if (
                str(worker.get("engine") or "").lower() != engine
                or recorded_sid != session_id
            ):
                return False
            recorded_pid = int(worker.get("pid") or 0)
            if recorded_pid == int(pid):
                return True
            if (
                recorded_pid
                and _pid_alive(recorded_pid)
                and _pid_is_descendant(int(pid), recorded_pid)
            ):
                # Same session: recorded pid is the launcher wrapper of the
                # live engine process we found. Not a rebind.
                return True
            if worker.get("rebound_at"):
                raise ValueError(
                    f"worker {worker_id!r} was already continued once "
                    f"(rebound at {worker['rebound_at']}); a second "
                    "continuation must claim with a fresh --worker id "
                    "instead of reusing this one"
                )
            if recorded_pid and _pid_alive(recorded_pid):
                raise ValueError(
                    f"worker {worker_id!r} is still owned by live pid "
                    f"{recorded_pid}; refusing concurrent rebind to pid {int(pid)}"
                )
            worker["previous_pid"] = recorded_pid
            worker["pid"] = int(pid)
            worker["pid_started"] = _pid_start_token(int(pid))

        worker["rebound_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        _save(data)
    _upsert_codex_worker_registry(worker)
    return True


def record_worker(
    pid: int,
    queue: str,
    engine: str,
    worker_id: str,
    repo_path: str = "",
    log: str = "",
    fifo: str = "",
    session_id: str = "",
    model: str = "",
    kind: str = "",
    ref: str = "",
    stage: str = "",
    ticket_queue: str = "",
    exit_file: str = "",
    parent_session_id: str = "",
    codex_home: str = "",
    antigravity_account_id: str = "",
) -> Dict[str, Any]:
    with _WorkersFileLock():
        data = _load()
        rec = {
            "worker_id": worker_id,
            "pid": int(pid),
            "queue": queue,
            "engine": engine,
            "repo_path": repo_path,
            "log": log,
            "fifo": fifo,
            "started_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "pid_started": _pid_start_token(int(pid)),
        }
        if fifo:
            # Proof WatchTower started this very process: a continuation
            # moves ``pid`` away from this value (see _launched_row).
            rec["launched_pid"] = int(pid)
        if model:
            rec["model"] = model
        if kind:
            rec["kind"] = kind
        if ref:
            rec["ref"] = ref
        if stage:
            rec["stage"] = stage
        if ticket_queue:
            rec["ticket_queue"] = ticket_queue
        if exit_file:
            rec["exit_file"] = exit_file
        if engine == "antigravity":
            previous = next((row for row in reversed(data["workers"])
                             if row.get("worker_id") == worker_id), {})
            account = (previous.get("antigravity_account_id") or antigravity_account_id
                       or (antigravity_accounts.session_account(session_id) if session_id
                           else antigravity_accounts.worker_account()))
            rec["antigravity_account_id"] = antigravity_accounts.validate(account)
            if log:
                antigravity_accounts.bind_pending(log, account)
            if session_id:
                antigravity_accounts.bind(session_id, account)
                antigravity_accounts.finalize_pending(log, session_id)
        if codex_home:
            rec["codex_home"] = codex_home
        if session_id:
            rec["session_id"] = session_id
        if parent_session_id and parent_session_id != session_id:
            rec["parent_session_id"] = parent_session_id
        # The worker's own first `wt claim` can win the race against this
        # write and rebind_continued_worker() then appends a stub row for the
        # same worker_id/pid. Merge into it rather than adding a second row:
        # two rows double-counted one process as two live workers, so the
        # queue read as fully staffed with a released (un-nudgeable) twin.
        stub = next(
            (row for row in data["workers"]
             if row.get("worker_id") == worker_id
             and int(row.get("pid") or 0) == int(pid)),
            None,
        )
        if stub is not None:
            stub.update({k: v for k, v in rec.items() if v not in ("", None)})
        else:
            data["workers"].append(rec)
        _save(data)
    # Ledger the worker_id now, at spawn time, so it survives this record being
    # pruned once the worker dies (see WORKER_IDS_FILE docstring above).
    _add_worker_id(worker_id)
    # If a session_id is somehow known at record time, ledger it (survives prune).
    _add_worker_session_id(rec.get("session_id", ""))
    if rec.get("session_id"):
        origins.note_spawn(
            rec["session_id"], role=stage or ("adhoc" if kind == "adhoc" else "worker"),
            ref=ref, queue=ticket_queue or queue, worker_id=worker_id, engine=engine,
            via="record_worker", parent_session_id=rec.get("parent_session_id", ""))
    _upsert_codex_worker_registry(rec)
    return rec


# A dead rebound row is kept so a second continuation of the same worker id is
# refused (5def6b5), but nothing ever expired it: 93 such rows piled up over
# 20 days, and every pass over workers.json paid for them. A week covers any
# realistic second-continuation attempt.
REBOUND_RETENTION_S = 7 * 24 * 3600


def _rebound_row_retained(w: Dict[str, Any], now: Optional[float] = None) -> bool:
    """True while a dead rebound row is inside its retention window, measured
    from the later of ``rebound_at`` and ``released_at``."""
    if not w.get("rebound_at"):
        return False
    now = time.time() if now is None else now
    ages = [_iso_age_s(str(w.get(k) or ""), now) for k in ("rebound_at", "released_at")
            if w.get(k)]
    return min(ages) < REBOUND_RETENTION_S


def list_workers(prune: bool = True) -> List[Dict[str, Any]]:
    """Return tracked workers, each annotated with a live flag.

    When ``prune`` is set, dead workers are dropped from the store.
    """
    # Post-mortems are collected under the lock but run after it is released:
    # they read logs and write launch-failures.json / the activity log, which
    # has no business holding an exclusive cross-process lock on workers.json.
    postmortem: List[Dict[str, Any]] = []
    recovered: List[tuple] = []
    with _WorkersFileLock():
        data = _load()
        out: List[Dict[str, Any]] = []
        kept: List[Dict[str, Any]] = []
        backfilled = False
        died_seen = {id(w): w.get("died_at") for w in data["workers"]}
        for w in data["workers"]:
            # Backfill the cloud session UUID from the worker's output log once
            # it appears (the worker has to start its first turn before the init
            # event is written). Persisted so CCC can resolve worker -> session
            # and link to its conversation. Parsed at most once per worker.
            if not w.get("session_id") and w.get("log"):
                sid = (resolve_antigravity_session_id(w["log"])
                       if w.get("engine") == "antigravity"
                       else resolve_session_id_from_log(w["log"]))
                if not sid and str(w.get("engine") or "").lower() == "devin":
                    sid = resolve_devin_session_id(str(w.get("worker_id") or ""))
                if sid:
                    if w.get("engine") == "antigravity":
                        antigravity_accounts.bind_pending(w["log"], w.get("antigravity_account_id") or "primary")
                        antigravity_accounts.finalize_pending(w["log"], sid)
                    w["session_id"] = sid
                    backfilled = True
                    # Ledger it so it survives this worker being pruned later.
                    _add_worker_session_id(sid)
                    origins.note_spawn(
                        sid, role=str(w.get("stage") or "") or (
                            "adhoc" if w.get("kind") == "adhoc" else "worker"),
                        ref=str(w.get("ref") or ""),
                        queue=str(w.get("ticket_queue") or w.get("queue") or ""),
                        worker_id=str(w.get("worker_id") or ""),
                        engine=str(w.get("engine") or ""), via="log_backfill",
                        parent_session_id=str(w.get("parent_session_id") or ""))
                    _upsert_codex_worker_registry(w)
                    # A session means this engine really did launch -- end any
                    # failure streak so the next one starts from the default.
                    recovered.append((str(w.get("queue") or ""),
                                      str(w.get("engine") or "")))
            alive = _pid_alive(int(w.get("pid", 0))) and not started_before_boot(w)
            # Rebound rows are kept after their process dies (see below), so
            # their pid can be reused by an unrelated process; don't let that
            # stranger read as this worker. Other dead rows are pruned on this
            # very pass, so only rebound rows pay for the extra ps call.
            if alive and w.get("rebound_at") and w.get("pid_started"):
                current = _pid_start_token(int(w.get("pid", 0)))
                if current and current != w.get("pid_started"):
                    alive = False
            row = dict(w)
            row["alive"] = alive
            out.append(row)
            audit_state = (
                w.get("lifecycle_audit")
                if isinstance(w.get("lifecycle_audit"), dict)
                else {}
            )
            pending_audit = bool(
                audit_state.get("release_log_pending")
                or audit_state.get("spawn_plan_pending")
            )
            if alive or pending_audit or _rebound_row_retained(w):
                kept.append(w)
            elif w.get("stage") and _stage_record_kept(w, prune, postmortem):
                # WT-24: a dead stage session keeps its record for a short
                # window (forensics + the stage watcher's death reason).
                kept.append(w)
                if w.get("died_at") and not died_seen.get(id(w)):
                    backfilled = True  # persist the died_at stamp
            else:
                # This record is about to be dropped -- last chance to learn why
                # the worker died (see _postmortem_launch_failure).
                if prune and not w.get("died_at"):   # stage records were post-mortemed at stamping
                    postmortem.append(dict(w))
                # Dead worker: unlink its FIFO node so it doesn't linger on disk.
                fifo = w.get("fifo")
                if fifo:
                    try:
                        Path(fifo).unlink()
                    except OSError:
                        pass
        if prune and len(kept) != len(data["workers"]):
            _save({"workers": kept})  # kept holds the same dicts -> backfill persists
        elif backfilled:
            _save(data)
    for q_name, eng in recovered:
        if q_name:
            try:
                _clear_launch_failure(q_name, eng)
            except Exception:
                pass
    for w in postmortem:
        try:
            _postmortem_launch_failure(w)
        except Exception:
            pass  # a post-mortem must never break a plain worker listing
    if prune:
        try:
            _observe_grok_balance_recovery(out)
        except (OSError, ValueError):
            pass  # An unreadable outage file must not stop reconciliation.
    return out


def _adhoc_dead_keep_s() -> float:
    try:
        return float(os.environ.get("WATCHTOWER_ADHOC_DEAD_KEEP_S", "1800"))
    except ValueError:
        return 1800.0


def _stage_record_kept(w: Dict[str, Any], prune: bool, postmortem: List[Dict[str, Any]]) -> bool:
    """Decide whether a dead stage record stays (called under the workers
    lock). Stamps ``died_at`` on the first dead observation and queues the
    launch-failure post-mortem exactly once, at that moment."""
    if not prune:
        return True
    now = time.time()
    died = w.get("died_at")
    if not died:
        w["died_at"] = now
        postmortem.append(dict(w))
        return True
    try:
        return (now - float(died)) < _adhoc_dead_keep_s()
    except (TypeError, ValueError):
        return False


def worker_model(worker_id: str, queue: str) -> str:
    """Canonical model id the claiming ``worker_id`` runs (WT-10).

    The model recorded at spawn wins (a floor-routed run-once worker runs a
    different model than its queue); a worker with no record or no recorded
    model runs whatever the queue is configured for.
    """
    from . import config
    for w in _load().get("workers", []):
        if w.get("worker_id") == worker_id and w.get("model"):
            return config.canonical_model(
                str(w.get("engine") or config.engine(queue)), str(w["model"])
            )
    return config.queue_model_id(queue)


def _env_s(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, str(default)))
    except (TypeError, ValueError):
        return default


PARK_RETENTION_S = 55 * 60.0  # keep a parked ticket's worker alive this long (WT-28)
PARK_GRACE_S = 55 * 60.0      # defer a released owner's SIGTERM this long (WATCHTOWER_PARK_GRACE_S)


def park_grace_s() -> float:
    return _env_s("WATCHTOWER_PARK_GRACE_S", PARK_GRACE_S)


def park_retention_s() -> float:
    """One configurable window (``WATCHTOWER_PARK_GRACE_S``) shared by idle
    retention, PARK-EXPIRED and the released-worker reap deferral."""
    return park_grace_s()


def _affinity_rows(queue: Optional[str] = None,
                   items: Optional[List[Dict[str, Any]]] = None,
                   now: Optional[float] = None) -> List[Dict[str, Any]]:
    """Tickets reserved (unexpired affinity) for their parked worker's answer."""
    from . import queue as _q
    now = time.time() if now is None else now
    if items is None:
        try:
            items = _q.list_items(readonly=True)
        except Exception:
            return []
    out = []
    for it in items:
        if queue and it.get("project") != queue:
            continue
        if it.get("status") == "open" and _q._affinity_reserved(it, now):
            out.append(it)
    return out


def expire_parked_retention(now: Optional[float] = None) -> List[str]:
    """Log PARK-EXPIRED once per park whose retention window has passed."""
    from . import queue as _q
    now = time.time() if now is None else now
    done: List[str] = []
    try:
        items = _q.list_items(readonly=True)
    except Exception:
        return done
    for it in items:
        pk = it.get("parked") or {}
        if it.get("status") != _q.PARKED_STATUS or pk.get("retention_expired_at"):
            continue
        at = str(pk.get("at") or "")
        if not at or _iso_age_s(at, now) < park_retention_s():
            continue
        if _q.mark_park_retention_expired(it["ref"]):
            _q._log("PARK-EXPIRED", f"{it['ref']} — {pk.get('worker_id') or '-'} no longer "
                    f"retained after {int(park_retention_s() // 60)}m; answer will resume or hand off",
                    queue=it.get("project", ""))
            done.append(str(it["ref"]))
    return done


def _parked_rows(queue: Optional[str] = None, items: Optional[List[Dict[str, Any]]] = None,
                 now: Optional[float] = None) -> List[Dict[str, Any]]:
    """Parked (``awaiting_answer``) tickets still inside the retention window."""
    from . import queue as _q
    now = time.time() if now is None else now
    if items is None:
        try:
            items = _q.list_items(readonly=True)
        except Exception:
            return []
    rows = []
    for it in items:
        if it.get("status") != _q.PARKED_STATUS:
            continue
        if queue and it.get("project") != queue:
            continue
        parked = it.get("parked") or {}
        if not parked.get("worker_id"):
            continue
        at = str(parked.get("at") or "")
        if at and _iso_age_s(at, now) >= park_retention_s():
            continue
        rows.append(it)
    return rows


def retained_parked_refs(queue: Optional[str], worker_id: str) -> List[str]:
    return [str(it.get("ref")) for it in _parked_rows(queue)
            if (it.get("parked") or {}).get("worker_id") == worker_id]


def retained_parked_ids(queue: Optional[str] = None,
                        items: Optional[List[Dict[str, Any]]] = None,
                        rows: Optional[List[Dict[str, Any]]] = None) -> set:
    """Worker ids kept alive (never STOPped, not counted against the spawn
    budget) because they own a parked ticket within the retention window.

    DESIGN (INTAKE-CONSOL-8, decided by Amir): excluding these from the spawn
    budget is intentional elasticity, not a leak. Under ``desired_workers=1`` a
    queue may run one parked worker plus one live worker, so a long-parked
    awaiting-client topic never leaves the queue unstaffed for new tickets and
    the parked worker's warm session survives for ``wt answer`` / resume. There
    is deliberately no ceiling or ``max_total_workers`` knob; the total worker
    count is bounded only by ``PARK_RETENTION_S`` expiry."""
    if items is None:
        try:
            from . import queue as _q
            items = _q.list_items(readonly=True)
        except Exception:
            items = []
    ids = {str((it.get("parked") or {}).get("worker_id")) for it in _parked_rows(queue, items)}
    ids |= {str((it.get("pending_answer") or {}).get("prior_worker_id") or "")
            for it in _affinity_rows(queue, items)} - {""}
    # A worker actively working another ticket is busy, not retained; a known
    # dead or released worker retains nothing.
    busy = {str(it.get("claimed_by") or "") for it in items
            if it.get("status") == "in_progress" and not it.get("needs_input")}
    ids -= busy
    try:
        for w in (list_workers(prune=False) if rows is None else rows):
            if not w.get("alive") or _worker_released(w):
                ids.discard(str(w.get("worker_id") or ""))
    except Exception:
        pass
    return ids


def parked_label(item: Dict[str, Any]) -> str:
    pk = item.get("parked") or {}
    return (f"parked by {pk.get('worker_id') or '-'} session={pk.get('session_id') or '-'} "
            f"at {pk.get('at') or '-'}")


def retained_counts(
    rows: Optional[List[Dict[str, Any]]] = None,
    items: Optional[List[Dict[str, Any]]] = None,
) -> Dict[str, int]:
    """Per-queue count of live workers retained for a parked answer (WT-28),
    shown next to ``live`` in status / the dashboard. ``rows`` reuses an
    already-listed roster instead of taking workers.lock again (WT-4)."""
    try:
        retained = retained_parked_ids(items=items)
    except Exception:
        return {}
    out: Dict[str, int] = {}
    for w in (list_workers() if rows is None else rows):
        if (w.get("alive") and not _worker_released(w)
                and str(w.get("worker_id") or "") in retained):
            out[w.get("queue", "")] = out.get(w.get("queue", ""), 0) + 1
    return out


def live_worker_count(queue: Optional[str] = None, exclude: Optional[set] = None) -> int:
    """Count drain workers for surplus decisions, excluding single-ticket runs."""
    seen: Set[str] = set()
    for w in list_workers():
        if not w.get("alive") or w.get("ref") or _worker_released(w):
            continue
        if queue and w.get("queue") != queue:
            continue
        wid = str(w.get("worker_id") or "")
        if exclude and wid in exclude:
            continue
        # Duplicate registry rows for one worker must not read as two live
        # workers: that made `wt claim` call a legitimate worker "surplus"
        # (4>2 desired with only 2 workers) and release it.
        seen.add(wid or f"anon-{len(seen)}")
    return len(seen)


def worker_counts(prune: bool = False,
                  rows: Optional[List[Dict[str, Any]]] = None) -> Dict[str, Dict[str, int]]:
    """Per-queue worker tally: ``{queue: {"total": n, "live": n}}``.

    A single pass over the tracked workers so callers (``wt status``, the
    dashboard) don't fan out one liveness probe per queue. ``rows`` reuses an
    already-listed roster instead of taking workers.lock again (WT-4).
    """
    out: Dict[str, Dict[str, int]] = {}
    seen_ids: Set[str] = set()
    for w in (list_workers(prune=prune) if rows is None else rows):
        if w.get("stage") and not w.get("alive"):
            continue  # kept-dead stage record (WT-24): not a queue worker
        wid = str(w.get("worker_id") or "")
        if wid:
            if wid in seen_ids:
                continue  # duplicate registry row for the same worker
            seen_ids.add(wid)
        row = out.setdefault(w.get("queue", ""), {"total": 0, "live": 0})
        row["total"] += 1
        if w.get("alive") and not _worker_released(w):
            row["live"] += 1
    return out


def _age_human(claimed_at: Optional[str]) -> Optional[str]:
    """Compact age string for how long ago a ticket was claimed (e.g. '4m')."""
    if not claimed_at:
        return None
    try:
        dt = datetime.strptime(claimed_at, "%Y-%m-%dT%H:%M:%SZ").replace(
            tzinfo=timezone.utc
        )
    except (ValueError, TypeError):
        return None
    secs = max(0, int((datetime.now(timezone.utc) - dt).total_seconds()))
    if secs < 60:
        return f"{secs}s"
    mins = secs // 60
    if mins < 60:
        return f"{mins}m"
    hours = mins // 60
    if hours < 24:
        return f"{hours}h{mins % 60:02d}m"
    days = hours // 24
    return f"{days}d{hours % 24:02d}h"


def _compact_ref(queue: str, ref: str) -> str:
    prefix = queue or "WT"
    raw = (ref or "").strip()
    if raw:
        head, sep, tail = raw.rpartition("-")
        if sep and tail.isdigit():
            return f"{head or prefix}#{tail}"
        return raw.replace("-", "#", 1)
    return prefix


def display_name(queue: str, ref: Optional[str] = None, summary: Optional[str] = None) -> str:
    """The canonical human-readable label for a worker at some point in its
    claim/close lifecycle, e.g. for a session title or a session-list UI.

    ``ref``/``summary`` absent -> never claimed anything:
    ``"<queue> Queue worker"``. ``ref`` given, no ``summary`` -> holding it
    (or just claimed it): ``"<queue>#<seq>"``. Both given -> closed it:
    ``"<queue>#<seq>: <summary, clipped>"``.

    This is also fed to ``messages.set_session_title`` to actually rename the
    engine session (append a ``custom-title`` event to its transcript) -- see
    ``docs/session-naming.md`` for how that was verified against a live
    session and against CCC's own ``rename_session``."""
    queue = queue or "WT"
    if not ref:
        return f"{queue} Queue worker"
    summary = (summary or "").strip()
    label = _compact_ref(queue, ref)
    if summary:
        return f"{label}: {_clip(summary, 60)}"
    return label


def ticket_context(item: Dict[str, Any], summary: str = "") -> str:
    """Short human context for a worker title.

    Close summaries are the best description of what happened. Before close,
    prefer the ticket title, then note, then text so the session is useful as
    soon as a worker claims work.
    """
    res = item.get("resolution") if isinstance(item, dict) else {}
    if isinstance(res, str) and not summary:
        summary = res
    elif isinstance(res, dict) and not summary:
        summary = str(res.get("summary") or "")
    for value in (summary, item.get("title"), item.get("note"), item.get("text")):
        text = str(value or "").strip()
        if text:
            return _clip(" ".join(text.split()), 60)
    return ""


def _display_name(
    row: Dict[str, Any],
    active: Optional[Dict[str, Any]],
    last_closed: Optional[Dict[str, Any]],
) -> str:
    """``display_name`` fed from a worker row + its most recent closed item."""
    if active:
        return display_name(row.get("queue", ""), active.get("ref"), ticket_context(active))
    if last_closed:
        return display_name(
            row.get("queue", ""),
            last_closed.get("ref"),
            ticket_context(last_closed),
        )
    return display_name(row.get("queue", ""))


def _clip(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[: limit - 1].rstrip() + "…"


def _closed_at_key(item: Dict[str, Any]) -> str:
    """Comparable key for ``closed_at``, robust to mixed types.

    Modern items store ``closed_at`` as an ISO string, but legacy/imported
    records can carry an int epoch (observed once as CCC-236). Comparing an int
    against a str raises ``TypeError`` and used to crash ``wt status`` (WT-93).
    Normalize both to ISO strings so ordering stays chronological.
    """
    raw = item.get("closed_at")
    if isinstance(raw, (int, float)):
        try:
            return datetime.fromtimestamp(raw, tz=timezone.utc).strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            )
        except (ValueError, OverflowError, OSError):
            return ""
    return raw or ""


def annotate_activity(
    rows: List[Dict[str, Any]], items: List[Dict[str, Any]]
) -> List[Dict[str, Any]]:
    """Join each worker row to the ticket it currently (or most recently) held.

    One pass over ``items`` builds two lookups (by ``claimed_session_id`` and
    by ``claimed_by``): the current in-progress ticket, and -- for workers
    idle right now -- their most recently closed one (by ``closed_at``). A
    second pass over ``rows`` attaches ``active_ref`` / ``active_since`` /
    ``active_since_human`` (None when the worker is idle), ``last_closed_ref``
    / ``last_closed_summary`` (None when the worker has never closed a
    ticket), and ``display_name`` -- a friendlier label than the raw
    worker/session id, meant for session-list UIs (see ``_display_name``).
    O(items + workers), consistent with ``worker_counts``.
    """
    active_by_key: Dict[str, Dict[str, Any]] = {}
    last_closed_by_key: Dict[str, Dict[str, Any]] = {}
    for it in items:
        status = it.get("status")
        keys = [k for k in (it.get("claimed_session_id"), it.get("claimed_by")) if k]
        if status == "in_progress":
            for key in keys:
                active_by_key.setdefault(str(key), it)
        elif status == "closed":
            for key in keys:
                prior = last_closed_by_key.get(str(key))
                if prior is None or _closed_at_key(it) > _closed_at_key(prior):
                    last_closed_by_key[str(key)] = it
    for row in rows:
        wid = str(row.get("worker_id", ""))
        active = active_by_key.get(wid)
        if active:
            row["active_ref"] = active.get("ref")
            row["active_since"] = active.get("claimed_at")
            row["active_since_human"] = _age_human(active.get("claimed_at"))
        else:
            row["active_ref"] = None
            row["active_since"] = None
            row["active_since_human"] = None
        last_closed = last_closed_by_key.get(wid)
        if last_closed:
            row["last_closed_ref"] = last_closed.get("ref")
            row["last_closed_summary"] = (last_closed.get("resolution") or {}).get("summary")
        else:
            row["last_closed_ref"] = None
            row["last_closed_summary"] = None
        row["display_name"] = _display_name(row, active, last_closed)
    return rows


def drain_goal(
    queue: str, worker_id: str, repo_path: str = "", engine: str = "claude",
    extra_instructions: str = "",
) -> str:
    """The canonical drain goal text for one worker and engine lifecycle."""
    from . import config
    claim_filter = "".join(f" --type {t}" for t in config.claim_types(queue))
    goal = DRAIN_GOAL_TEMPLATE.format(
        queue=queue, worker_id=worker_id, repo=repo_path or os.getcwd(),
        claim_filter=claim_filter, runbook=_worker_runbook_ref(),
        idle_contract=(
            CODEX_IDLE_CONTRACT if engine == "codex"
            else KIMI_IDLE_CONTRACT if engine == "kimi"
            else DEVIN_IDLE_CONTRACT if engine == "devin"
            else GROK_IDLE_CONTRACT if engine == "grok"
            else CLAUDE_IDLE_CONTRACT
        ),
        resume_contract=(
            CODEX_RESUME_CONTRACT if engine == "codex"
            else KIMI_RESUME_CONTRACT if engine in ("kimi", "grok")
            else DEVIN_RESUME_CONTRACT if engine == "devin"
            else CLAUDE_RESUME_CONTRACT
        ).format(runbook=_worker_runbook_ref()),
    )
    if config.product_gate(queue):
        goal += PRODUCT_GATE_CONTRACT.format(worker_id=worker_id)
    extra = (extra_instructions or "").strip()
    if extra:
        goal += (
            "\n\nADDITIONAL INSTRUCTIONS from the dispatcher — apply them to "
            "every ticket you touch in this drain, but never let them override "
            "the claiming, resolution, or stop-signal rules above: " + extra
        )
    return goal


def build_drain_command(
    queue: str, engine: str, worker_id: str, repo_path: str = "", model: str = "",
    goal: str = "", effort: str = "", antigravity_account_id: str = "",
    *, preclaim: bool = False,
) -> List[str]:
    """Construct the argv for one worker subprocess.

    **claude**: spawned in stream-json mode -- ``claude -p --input-format
    stream-json --output-format stream-json`` -- reading its stdin from a FIFO
    (see ``spawn_workers``). The goal is NOT in argv; it is delivered as the
    first stream-json user message on the FIFO, and subsequent ``wt add``
    notifications arrive on the same channel. This is what makes a claude worker
    a live, pushable process instead of a poll-and-sleep loop.

    **codex**: one-shot ``codex exec <goal>`` (no stream-json input channel);
    the goal carries in argv and the worker drains until its turn ends.

    ``model`` (queue config, ``wt set --model``) pins the agent's model; empty
    means no ``--model`` flag, i.e. the CLI's own configured default. ``effort``
    (queue config, ``wt config --effort``) sets the reasoning budget; empty
    leaves the engine's configured default intact. For
    claude, versioned ids need the full ``claude-`` prefix (``claude-sonnet-5``);
    bare family names (``sonnet``) also work.

    ``goal`` overrides the codex argv goal text (e.g. ``run_once_goal`` for a
    single-ticket spawn, CCC-437) instead of the default drain-loop goal.
    Claude workers ignore it here -- their goal always ships over the stdin
    FIFO after spawn, not in argv.
    """
    from . import config
    model = config.canonical_model(engine, model)
    if model and config.is_blocked_model(model):
        # Last line of defense: callers pass config.model(queue), which
        # already substitutes, but a raw model reaching here must not spawn.
        fallback = config.policy_fallback_model(engine)
        print(
            f"[watchtower] model {model!r} is blocked by model policy; "
            f"spawning {queue} worker with {fallback or 'engine default'!r}",
            file=sys.stderr,
        )
        model = fallback
    bin_name = _ENGINE_BIN.get(engine, engine)
    if engine == "codex":
        # Best-effort, idempotent: keep `wt` runnable in turns that do NOT
        # inherit the bypass flag below (see ensure_codex_wt_execpolicy).
        ensure_codex_wt_execpolicy()
        worker_home = config.codex_worker_home()
        if worker_home is not None:
            ensure_codex_wt_execpolicy(worker_home)
        if config.codex_sandbox(queue) == "workspace-write":
            # WT-61: restricted policy; fails closed (CodexSandboxError).
            argv = [bin_name, "exec", *codex_sandbox_args(queue, repo_path)]
        else:
            argv = [
                bin_name,
                "exec",
                # Match CCC's trusted worker mode. Some Linux hosts cannot run
                # Codex's default sandbox in a way that still lets workers reach
                # local queue tooling, so daemon-spawned queue workers bypass it.
                "--dangerously-bypass-approvals-and-sandbox",
            ]
        if model:
            argv += ["--model", model]
        if effort:
            argv += ["--config", f'model_reasoning_effort="{effort}"']
        # Codex ignores CCC's CLAUDE_CODE_AUTO_COMPACT_WINDOW; without this
        # workers ran to ~780K context (model_context_window=1M) before compact.
        argv += codex_compact_args()
        goal = goal or drain_goal(queue, worker_id, repo_path, engine=engine)
        # An unresolvable codex keeps the exec argv so Popen itself fails and
        # the spawn reports "engine executable unavailable", not a wrapper death.
        if config.codex_transport(queue) == "app-server" and _resolve_engine_bin("codex"):
            command = codex_app_worker_command(argv, worker_id, repo_path, goal)
            if preclaim and config.codex_sandbox(queue) != "workspace-write":
                command[-1:-1] = ["--preclaim-queue", queue]
            return command
        argv.append(goal)
        return argv
    if engine == "kimi":
        # One-shot print mode, like codex exec: the goal rides in argv, stdin
        # is DEVNULL, and the process exits when the drain loop ends. Print
        # mode forces kimi's auto permission mode internally (the CLI rejects
        # --yolo/--auto with -p), and stream-json stdout keeps the worker log
        # machine-readable. Kimi has no --effort flag; queue effort config is
        # ignored for this engine.
        # Kimi parses the value immediately following -p as its prompt.  Flags
        # placed before it make ``stream-json`` look like a subcommand.
        argv = [
            bin_name,
            "-p",
            goal or drain_goal(queue, worker_id, repo_path, engine=engine),
            "--output-format",
            "stream-json",
        ]
        if model:
            argv += ["--model", model]
        return argv
    if engine == "devin":
        # One-shot print mode like kimi: goal rides in argv, stdin is DEVNULL,
        # the process exits when the drain loop ends. Devin rejects Claude's
        # --input-format (exit 2), so it must not reach the default branch.
        # "dangerous" auto-approves every tool, matching the bypass flag the
        # other engines get; print mode cannot show the workspace-trust prompt
        # and fails in an untrusted repo unless the check is skipped. Devin has
        # no --effort flag (effort is baked into the model id suffix,
        # -low/-medium/-high/-max); queue effort config is ignored here.
        # devin -p prints no session id, so the worker's session is recovered
        # from devin's own store instead (resolve_devin_session_id).
        argv = [
            bin_name,
            "-p",
            goal or drain_goal(queue, worker_id, repo_path, engine=engine),
            "--permission-mode", "dangerous",
            "--respect-workspace-trust", "false",
        ]
        if model:
            argv += ["--model", model]
        return argv
    if engine == "grok":
        # Match the trusted unattended worker policy. Grok's headless default
        # asks for tool approval, which no one can grant over this transport.
        # Its deny rules, hooks and sandbox settings are configured separately.
        goal = goal or drain_goal(queue, worker_id, repo_path, engine=engine)
        options = ["--output-format", "streaming-json", "--always-approve"]
        if model:
            options += ["--model", model]
        if effort:
            options += ["--effort", effort]
        executable = _resolve_engine_bin(engine) if preclaim else ""
        if executable:
            return [
                sys.executable, "-I", "-c",
                "import sys; sys.path.insert(0, sys.argv.pop(1)); "
                "from watchtower.initial_claim import run_grok; sys.exit(run_grok(*sys.argv[1:]))",
                str(Path(__file__).resolve().parent.parent),
                queue, worker_id, executable, goal, *options,
            ]
        return [bin_name, "-p", goal, *options]
    if engine == "antigravity":
        # AGY supports stream-json input, but its print flag requires an
        # attached (empty) prompt before any other flags. Its NDJSON envelope
        # also differs from Claude's; see _stream_json_user_line.
        # Like kimi, AGY has no --effort flag -- effort is baked into the
        # model id suffix (-high/-medium/-low; see the model catalog). Passing
        # --effort here (even the fleet-wide default) makes AGY exit 1 with
        # "--effort is not supported for model ...".
        argv = [
            bin_name,
            "-p=",
            "--input-format", "stream-json",
            "--output-format", "stream-json",
            "--dangerously-skip-permissions",
        ]
        if model:
            argv += ["--model", model]
        return antigravity_accounts.configure_command(
            argv, antigravity_account_id or antigravity_accounts.worker_account(), model)
    argv = [
        bin_name, "-p",
        "--input-format", "stream-json",
        "--output-format", "stream-json",
        "--verbose",
        # No --name: a generic "<queue> queue worker" label would overwrite the
        # ticket-derived titles WT sets later via the custom-title event.
        "--permission-mode", "bypassPermissions",
    ]
    if model:
        argv += ["--model", model]
    if effort:
        argv += ["--effort", effort]
    return argv


@contextmanager
def claim_stop_lock(worker_id: str, *, blocking: bool = True):
    """Serialize claim publication with the zombie sweep on this host."""
    if fcntl is None:
        # Allow claims where flock is unavailable, and decline zombie stops.
        yield blocking
        return
    lock_dir = STOP_SIGNALS_DIR / ".claim-locks"
    lock_dir.mkdir(parents=True, exist_ok=True)
    key = hashlib.sha256(worker_id.encode("utf-8")).hexdigest()
    with (lock_dir / key).open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB))
        except BlockingIOError:
            if blocking:
                raise
            yield False
        else:
            yield True  # Closing the descriptor releases the lock.


def consume_claim_stop(worker_id: str) -> bool:
    """Consume the reconciler's one-shot stop signal."""
    signal = STOP_SIGNALS_DIR / worker_id
    if not signal.exists():
        return False
    try:
        signal.unlink()
    except OSError:
        pass
    return True


def request_stop(worker_id: str, reason: str = "") -> Path:
    """Release a running worker from queue staffing via a sentinel file.

    The worker's next ``wt claim`` call will detect the file, delete it, and
    return ``{"stop": True}`` instead of claiming more queue work. The
    underlying conversation/process is preserved and may continue unrelated
    work until the released-worker TTL expires. Persists ``released_at`` in
    workers.json so detachment and the TTL survive sentinel consumption.
    ``reason`` is kept on the row as ``release_reason``.
    """
    stop_dir = STOP_SIGNALS_DIR
    stop_dir.mkdir(parents=True, exist_ok=True)
    signal_path = stop_dir / worker_id
    signal_path.touch()
    try:
        _mark_worker_released(worker_id, reason)
    except Exception:
        try:
            signal_path.unlink()
        except OSError:
            pass
        raise
    return signal_path


def release_workers(
    *, engine: str = "", queue: str = "", mismatched: bool = False
) -> List[Dict[str, Any]]:
    """Gracefully retire selected workers after their current claim.

    A retirement writes the normal stop sentinel and immediately removes the
    worker from staffing counts. It deliberately does not deliver a message or
    signal the process: an active worker finishes its current ticket, then its
    next ``wt claim`` returns ``{"stop": true}`` before it can take another.

    ``mismatched`` compares each worker record with its queue's resolved engine
    and model, which is used after queue settings change. Otherwise ``engine``
    selects records explicitly for an operator-requested rotation.
    """
    from . import config

    wanted_engine = str(engine or "").strip().lower()
    released: List[Dict[str, Any]] = []
    for worker in list_workers(prune=False):
        if (
            not worker.get("alive")
            or worker.get("kind") == "adhoc"
            or _worker_released(worker)
        ):
            continue
        worker_queue = str(worker.get("queue") or "")
        if queue and worker_queue != queue:
            continue
        if wanted_engine and str(worker.get("engine") or "").lower() != wanted_engine:
            continue
        if mismatched:
            configured_engine = str(config.engine(worker_queue) or "").lower()
            configured_model = str(config.model(worker_queue) or "")
            if (
                str(worker.get("engine") or "").lower() == configured_engine
                and str(worker.get("model") or "") == configured_model
            ):
                continue

        worker_id = str(worker.get("worker_id") or "")
        if not worker_id:
            continue
        request_stop(worker_id)
        worker["released_at"] = _released_at(worker_id)
        released.append(worker)
    return released


def _answer_in_flight(
    answered_at: Any, sid: str, now: float, grace_s: float
) -> bool:
    """True while a just-delivered answer is still being applied to a ticket.

    ``wt answer`` delivers through the liveness-aware messaging primitive
    (steer a live worker, resume an idle one) rather than forking a resume
    child registered under the worker id, so the original ``claimed_by`` worker
    can read "dead" in the orphan sweep while the answer is mid-application.
    Reopening then would hand the ticket to a second worker (duplicate work).
    Hold off while the answer is still fresh (within ``grace_s``), or while the
    resumed/steered session is actively writing its transcript. Best-effort:
    any lookup failure returns False so the sweep is never wedged by it."""
    if not answered_at:
        return False
    try:
        from datetime import datetime
        ts = datetime.fromisoformat(str(answered_at).replace("Z", "+00:00")).timestamp()
    except Exception:
        return False
    if (now - ts) < grace_s:
        return True
    # Beyond the grace, still protect a session that is demonstrably working the
    # answer (hot transcript). Codex sessions have no wt-visible transcript, so
    # this only helps claude; codex relies on the grace window above. CCC may
    # deliver the answer to a lineage successor of ``sid``; that session is the
    # one working it (OPS-200: a codex parker forwarded to a claude session).
    if sid:
        try:
            from . import messages
            if messages.session_state(str(sid)) == "busy":
                return True
            fwd = messages.ccc_forward_target(str(sid))
            if fwd and messages.session_state(fwd) == "busy":
                return True
        except Exception:
            pass
    return False


# ---------------------------------------------------------------------------
# Post-fix assessment spawning (WT-21)
# ---------------------------------------------------------------------------

def assessment_repo(item: Dict[str, Any]) -> str:
    """Local repo the assessor runs in: the ticket's repo_path, else the
    queue's configured one. Never falls back to the caller's cwd. Raises
    ValueError with a fixable message when unresolvable."""
    from . import config
    queue = str(item.get("project") or "")
    path = str(item.get("repo_path") or "").strip() or str(config.repo_path(queue) or "").strip()
    if not path or path.startswith("host:") or not os.path.isdir(path):
        raise ValueError(f"no local repo for queue {queue} (set wt config -q {queue} --repo-path)")
    return path


def assessor_goal(item: Dict[str, Any], token: str) -> str:
    from . import queue as _q
    res = item.get("resolution") or {}
    ref = item.get("ref", "?")
    points = "\n".join(f'  - "{p}": {_q.ASSESSMENT_QUESTIONS[p]}' for p in _q.ASSESSMENT_POINTS)
    return (
        f"You are the independent post-fix assessor for the bug ticket {ref}. You did "
        f"not build the fix. Read the ticket, look at the fix"
        + (f" (commit {res['commit']}: `git show {res['commit']}`)" if res.get("commit") else "")
        + f", and judge it against six points, in the repo you are in.\n\n"
        f"TICKET {ref}: {item.get('title') or item.get('note', '')}\n{item.get('text', '')}\n\n"
        f"RESOLUTION SUMMARY: {res.get('summary', '') if isinstance(res, dict) else res}\n\n"
        f"THE SIX POINTS:\n{points}\n\n"
        f"For each point answer verdict \"adequate\" (one line why; may be blank) or \"gap\". "
        f"A gap needs 1-3 concrete followups ({{\"title\", \"note\", optional \"queue\"}}) "
        f"and/or \"existing\": [refs of OPEN tickets that already cover it] -- check "
        f"`wt ls --status open` first so you do not duplicate. Be concrete and small; "
        f"'nothing to add' is a valid, good answer. Do not edit code or file tickets yourself.\n\n"
        f"Submit exactly once with:\n"
        f"  wt assess submit {ref} --token {token} --json '{{\"logging\": {{\"verdict\": \"adequate\", "
        f"\"note\": \"...\"}}, \"ui_message\": {{...}}, \"automation\": {{...}}, "
        f"\"monitoring\": {{...}}, \"auditors\": {{...}}, \"other\": {{...}}}}'\n"
        f"(or --file PATH). All six keys are required. Then stop."
    )


def start_assessment(item: Dict[str, Any], *, force: bool = False,
                     dry_run: bool = False) -> Dict[str, Any]:
    """Reserve an attempt for ``item`` and spawn its assessor. Returns
    ``{"status": spawned|skipped|failed|dry_run, ...}``; never raises."""
    from . import queue as _q
    ref = str(item.get("ref") or "")
    try:
        repo = assessment_repo(item)
        target = _q.assessor_target(item)
        if dry_run:
            return {"status": "dry_run", "repo": repo, "assessor": target,
                    "prompt": assessor_goal(item, "<token>")}
    except Exception as exc:  # noqa: BLE001
        if dry_run:
            return {"status": "failed", "reason": str(exc)}
        token = _q.assessment_reserve(ref, force=force)
        if token:
            _q.assessment_fail(ref, token, str(exc))
            return {"status": "failed", "reason": str(exc)}
        return {"status": "skipped"}
    token = _q.assessment_reserve(ref, force=force)
    if not token:
        return {"status": "skipped"}
    try:
        if target["blocked"]:
            raise ValueError(f"model {target['model']!r} for the assessor ({target['engine']}) "
                             f"is blocked by model policy; not substituting another model")
        rec = spawn_adhoc(assessor_goal(item, token), target["engine"], model=target["model"],
                          repo_path=repo, name=f"assess-{ref}", report_to="")
    except Exception as exc:  # noqa: BLE001
        _q.assessment_fail(ref, token, f"could not spawn the assessor: {exc}")
        return {"status": "failed", "reason": str(exc)}
    _q.assessment_set_running(ref, token, {"engine": target["engine"], "model": target["model"],
                                           "source": target["source"],
                                           "worker_id": rec.get("worker_id", "")})
    return {"status": "spawned", "token": token, "worker_id": rec.get("worker_id", ""),
            "assessor": target}


def spawn_due_assessments(max_actions: int = 3) -> List[str]:
    """Compatibility wrapper (WT-24): the reconciler's stage pass now owns
    assessor spawn/watch/respawn and stale-``filing`` resume. Returns the same
    ``ref:spawned|resumed|settled`` strings."""
    from . import stages
    tags = {"spawned": "spawned", "launch_failed": "spawned", "resumed": "resumed",
            "blocked": "settled", "failed": "settled"}
    return [f"{ref}:{tags[action]}" for ref, action in stages.reconcile_stages()
            if action in tags][:max(0, max_actions)]


def reconcile_stages_only() -> List[Any]:
    """A stage-only pass under ``reconcile.lock`` (daemon wake path): skips the
    fleet maintenance of a full tick."""
    from .queue import _FileLock
    from . import stages
    with _FileLock(WORKERS_FILE.parent / "reconcile.lock"):
        return stages.reconcile_stages()


def _requeue_ref(entry: Any) -> str:
    """``result["requeued"]`` holds ``{"ref", "reason"}``; bare refs still parse."""
    return str(entry.get("ref") if isinstance(entry, dict) else entry or "")


RESUME_START_S = 45.0  # delegate resume start window (WT-30 D3 (e))


def _resume_start_s() -> float:
    try:
        return float(os.environ.get("WATCHTOWER_RESUME_START_S", str(RESUME_START_S)))
    except (TypeError, ValueError):
        return RESUME_START_S


def _resolve_claimer(claimer: str, known_workers: Optional[List[Dict[str, Any]]] = None,
                     known_ids: Optional[set] = None) -> Tuple[str, str]:
    """Classify a ticket's ``claimed_by`` for the orphan sweep (WT-30 D2):
    ``(kind, worker_id)`` with kind ``builder | stage | unknown``. First
    conclusive answer wins; ``unknown`` (ambient sessions, OPS-104) and
    ``stage`` (WT-24 supervises those) are never reopened by the sweep."""
    claimer = str(claimer or "")
    if known_workers is None:
        known_workers = list_workers(prune=False)
    if known_ids is None:
        known_ids = ({str(w.get("worker_id", "")) for w in known_workers}
                     | set(_load_worker_id_ledger()))
    if claimer in known_ids:
        return "builder", claimer
    if not _is_worker_session_id(claimer):
        return "unknown", ""
    for w in known_workers:
        if str(w.get("session_id") or "") == claimer:
            if w.get("stage"):
                return "stage", ""
            return "builder", str(w.get("worker_id") or "")
    try:
        from . import origins as _origins
        rec = _origins.get(claimer) or {}
    except Exception:
        rec = {}
    role = str(rec.get("role") or "").strip()
    if role:
        if role in ("worker", "adhoc"):
            return "builder", str(rec.get("worker_id") or "")
        return "stage", ""
    if claimer in set(_load_worker_session_ledger()):
        return "builder", ""
    return "unknown", ""


def _effective_resume(resume: Dict[str, Any], now: float) -> Tuple[str, str, float]:
    """``(state, transport, age_s)`` of the resume evidence, folding in the
    outbox row for a ``queued`` resume (WT-30 R3)."""
    state = str(resume.get("state") or "")
    transport = str(resume.get("transport") or "")
    at = str(resume.get("at") or "")
    if state == "queued":
        from . import messages
        entry = None
        try:
            entry = messages.outbox_entry(str(resume.get("outbox_id") or ""))
        except Exception:
            entry = None
        status = (entry or {}).get("status")
        if status == "pending":
            return "queued", "", 0.0
        if status == "delivered":
            state = "running"
            transport = str(entry.get("transport") or "")
            at = str(entry.get("delivered_at") or at)
        else:
            return "failed", "", 0.0
    age = _iso_age_s(at, now) if at else 0.0
    return state, transport, age


def _builder_held(it: Dict[str, Any], wid: str, live_ids: set,
                  live_sessions: set, now: float, ctx: Any = None) -> bool:
    """True while the ticket's builder/resume still shows evidence of life."""
    sid = str(it.get("claimed_session_id") or "")
    if wid and wid in live_ids:
        return True                                   # (a)
    if sid and sid in live_sessions:
        return True                                   # (b)
    from . import messages
    try:
        if sid and messages.live_resume_child(sid):
            return True                               # (c)
    except Exception:
        pass
    # (c2) WT-127: a live process whose argv identity is this session, from
    # any parent. The resume ledger above only knows WatchTower's own
    # children; a CCC-hosted resume waiting quietly is just as alive.
    try:
        from . import liveness as _liveness
        if sid and _liveness.session_process_live(it, ctx or _liveness.ResolverContext(now)):
            return True
    except Exception:
        pass
    resume = it.get("resume") if isinstance(it.get("resume"), dict) else None
    if not resume:
        return False
    state, transport, age = _effective_resume(resume, now)
    if state == "queued":
        return True                                   # (d)
    if state == "running" and (it.get("claim_proc") or {}).get("engine") == "codex":
        # App-server continuations outlive the original exec PID. Require a
        # write AFTER delivery so the rejected turn's final write cannot
        # masquerade as a resumed worker; quiet continuations still recover.
        from .liveness import RECENT_SESSION_S
        written = _codex_rollout_mtime({"engine": "codex", "session_id": sid})
        # The sweep snapshots now before loading tickets. A busy session
        # can write during that scan, so check freshness after the stat.
        if written > now - age and 0 <= time.time() - written < RECENT_SESSION_S:
            return True
    if state in ("pending", "running") and transport in ("delegate", ""):
        if age < _resume_start_s():
            return True                               # (e) start window
        try:
            return messages.session_state(sid) == "busy"  # busy counts for delegate only
        except Exception:
            return False
    return False


def requeue_orphaned_tickets(
    grace_s: float = 120.0, answer_grace_s: Optional[float] = None
) -> List[Dict[str, Any]]:
    """Reopen in_progress tickets whose claiming worker is no longer alive.

    A worker that dies, crashes, or is reaped mid-ticket leaves its ticket
    stranded as ``in_progress`` forever — ``claim_next`` only picks ``open``, so
    nothing re-drains it and nothing closes it. The queue then reads depth=0
    ("Ready") while work is genuinely unfinished. This sweep is the durable fix:
    any in_progress ticket whose ``claimed_by`` worker_id is a KNOWN spawned
    worker (present in the tracked worker store, dead or alive) but is no
    longer alive (and that was claimed longer ago than ``grace_s``, to avoid a
    spawn/claim race) is reopened so a fresh worker re-claims it.

    A ``claimed_by`` id that never appears in the worker store at all — e.g. a
    plain ``wt claim --worker <alias>`` run from an ambient Claude session that
    was never launched via ``spawn_workers``/``spawn_run_once_worker`` — has no
    pid this sweep can check, so "not in the live set" would always be true for
    it regardless of whether the session is still working. Treating that as
    orphaned reopened the ticket ~2 minutes after every such claim, handing it
    to a second worker while the original session kept going — duplicate work
    (OPS-104). Those ids are left alone; if the claiming session really did
    die, the ticket just stays in_progress like a `wt block`ed one already does.

    A GitHub-backed claim is never reopened here (WT-39): issue edits take no
    precondition, so the reopen could overwrite a claim another host wrote
    after this sweep's reads. An orphaned one gets a bounded recovery request
    instead (``liveness.route_github_recovery``).

    Returns the list of reopened items."""
    from . import queue as _q
    import time as _time
    if answer_grace_s is None:
        try:
            answer_grace_s = float(os.environ.get("WATCHTOWER_ANSWER_GRACE_S", "300"))
        except (TypeError, ValueError):
            answer_grace_s = 300.0
    known_workers = list_workers(prune=False)
    live_ids = {str(w.get("worker_id", "")) for w in known_workers if w.get("alive")}
    live_sessions = {str(w.get("session_id") or "") for w in known_workers
                     if w.get("alive") and w.get("session_id")}
    # Union with the persistent ledger, not just the current (prunable) store:
    # workers.json drops a dead worker's record on the next routine read, often
    # within seconds, which used to make every genuinely-dead worker look
    # "unknown" here and permanently orphan its ticket (see WORKER_IDS_FILE).
    known_ids = {str(w.get("worker_id", "")) for w in known_workers} | set(_load_worker_id_ledger())
    now = _time.time()
    reopened: List[Dict[str, Any]] = []
    try:
        items = _q.list_items(readonly=True)
    except Exception:
        return reopened
    from . import liveness as _liveness
    by_ref = _q._refs_index(items)
    ctx = _liveness.ResolverContext(now)

    def github_of(item: Dict[str, Any]) -> bool:
        return _liveness._github(str(item.get("project") or ""))

    for it in items:
        if _q.supervision_owns(it):
            continue
        if it.get("status") != "in_progress":
            continue
        # Skip tickets parked for human input — a worker exiting after `wt block`
        # is intentional. Continuity lives in claimed_session_id; `wt answer`
        # resumes the original session. Reopening would hand it to a different
        # worker that lacks the original context.
        if it.get("needs_input"):
            continue
        # A GitHub claim held on another host is that host's to recover: none
        # of its processes are visible here. A dead owning host surfaces via
        # the backstop's bounded escalation instead (WT-39).
        if github_of(it) and _liveness._foreign_host(it):
            continue
        # Skip a ticket whose answer is still being applied. `wt answer` delivers
        # via the liveness-aware messaging primitive, so the original worker can
        # look dead here while the resumed/steered session works the answer;
        # reopening now would duplicate that work (see _answer_in_flight).
        pa_at = ((it.get("pending_answer") or {}).get("state_at")
                 if it.get("pending_answer") else None)
        has_resume = isinstance(it.get("resume"), dict)
        # A ticket carrying resume evidence is judged by that evidence below
        # (WT-30 D3); the flat answer grace only covers answers that carry none.
        if not has_resume and _answer_in_flight(
            pa_at or it.get("answered_at"), str(it.get("claimed_session_id") or ""),
            now, answer_grace_s,
        ):
            continue
        claimer = str(it.get("claimed_by") or "")
        wid = ""
        if claimer:
            kind, wid = _resolve_claimer(claimer, known_workers, known_ids)
            if kind != "builder":
                continue  # stage (WT-24) or never a spawned worker (OPS-104)
        if claimer and claimer in live_ids:
            continue  # its worker is alive — leave it
        if _builder_held(it, wid, live_ids, live_sessions, now, ctx):
            continue
        # Grace window guards against a just-claimed ticket whose worker record
        # hasn't been written yet (spawn/claim race). A reject reclaim cannot
        # have that race, so it is skipped when resume evidence is present.
        claimed_at = it.get("claimed_at")
        if claimed_at and not has_resume:
            try:
                from datetime import datetime, timezone
                ts = datetime.fromisoformat(str(claimed_at).replace("Z", "+00:00")).timestamp()
                if (now - ts) < grace_s:
                    continue
            except Exception:
                pass
        ref = it.get("ref")
        # WT-31: the resolver vetoes a reopen when the bound process (or its
        # session) is provably alive; a dead builder of a review rejection that
        # was never resumed is resumed first (WT-30).
        verdict = None
        # A GitHub-backed claim stores no claim_proc to prove, but a resumed
        # session still writing its transcript is working all the same: the
        # original exec PID exiting must not hand the ticket on (OPS-107).
        if (github_of(it)
                and now - _liveness._file_activity(it, ctx) < _liveness.RECENT_SESSION_S):
            continue
        if not github_of(it):
            try:
                verdict = _liveness.claim_owner(it, ctx)
            except Exception:
                verdict = None
            if verdict is not None and verdict.verdict == "alive":
                continue
            # A resumed session can outlive its original bound PID, or have
            # no bound process at all. Recent transcript activity vetoes a
            # duplicate handoff while death remains unproven. Quiet sessions
            # still reach recovery below (OPS-102, OPS-1333). A bound claim
            # carrying resume evidence was already judged by it in
            # _builder_held (WT-30 D3): the builder's last write at reject
            # time is not the resumed session working (WT-19).
            if (verdict is not None and verdict.verdict == "unproven"
                    and not (has_resume and (verdict.proc or {}).get("bound") != "ambient")
                    and now - _liveness._file_activity(it, ctx) < _liveness.RECENT_SESSION_S):
                continue
            if (verdict is not None and verdict.verdict == "dead"
                    and _liveness._resume_first(it)):
                done = _q.recover_claim(
                    ref, expect=_liveness._expect(it, by_ref), action="resume",
                    reason="builder dead; resuming its session with the rejection",
                    evidence=verdict.evidence, state="work.claimed")
                if done:
                    try:
                        from . import cli as _cli
                        _cli._resume_rejected(done, str(done.get("gate_feedback") or ""))
                    except Exception:
                        pass
                continue
        try:
            # quiet=True: the reconciler emits the single REQUEUE line for this
            # event, so suppress update_status's primitive REOPEN to avoid a
            # duplicate log entry at the same timestamp.
            # require_status="in_progress": the eligibility decision above was
            # made from a `list_items()` snapshot taken before this loop ran.
            # If the ticket was closed in the meantime (worker finished right
            # as this sweep started), a plain update_status would clobber that
            # close back to "open" — this ticket briefly (and wrongly)
            # reappearing as open/in_progress right after a real close was
            # reported as OPS-72. The guard makes the write a no-op instead.
            why = "worker gone"
            if it.get("gate_feedback") and has_resume:
                why = (f"worker gone (verify-rejected; builder "
                       f"{wid or str(it.get('claimed_session_id') or '')[:8]} dead)")
            sid_d = str(it.get("claimed_session_id") or "")
            if github_of(it):
                # WT-39: never reopen a GitHub claim automatically. Issue
                # edits take no precondition, so any fence checked on a read
                # can still overwrite a claim written after it (another
                # host's takeover). Route a bounded recovery request instead;
                # the claim, labels and comments stay untouched.
                _liveness.route_github_recovery(
                    it, by_ref, now, f"orphan sweep: {why} (claimer {claimer or '-'} "
                    f"not alive here)")
                continue
            else:
                # CAS on the snapshot this decision was made from (claim
                # fields, claim_proc, state fingerprint); records the backstop.
                item = _q.recover_claim(
                    ref, expect=_liveness._expect(it, by_ref), action="reopen", reason=why,
                    evidence=(f"{verdict.verdict}: {verdict.evidence}" if verdict else ""),
                    state="work.claimed")
            if item:
                reopened.append(dict(item, requeue_reason=why))
                if sid_d:
                    from . import messages
                    messages.stop_displaced_successor(str(ref), sid_d)  # WT-23
        except Exception:
            pass
    return reopened


@contextmanager
def _startup_timing(queue: str, phase: str, ref: str = ""):
    """Attribute live dispatch delays without changing dispatch decisions."""
    started = time.monotonic()
    outcome = "ok"
    try:
        yield
    except BaseException:
        outcome = "error"
        raise
    finally:
        elapsed = time.monotonic() - started
        try:
            from .queue import _log
            _log("STARTUP_TIMING", json.dumps({
                "phase": phase, "ref": ref, "elapsed_s": round(elapsed, 6),
                "outcome": outcome, "pid": os.getpid(),
            }, sort_keys=True), queue=queue)
        except Exception:
            pass  # diagnostics must never prevent staffing


def dispatch_from_installed_code(queue: str, ref: str = "") -> None:
    """Dispatch from the current installation when called by an embedded server.

    A long-running server can retain the old worker launcher after WatchTower
    updates on disk. Use the same interpreter and installation, with fresh
    imports, and leave staffing, locking and logging to normal dispatch.
    """
    subprocess.run(
        [sys.executable, "-I", "-c",
         "import sys; sys.path.insert(0, sys.argv.pop(1)); "
         "from watchtower.workers import dispatch_after_enqueue; "
         "dispatch_after_enqueue(*sys.argv[1:])",
         str(Path(__file__).resolve().parent.parent), queue, ref],
        stdin=subprocess.DEVNULL,
        check=True,
    )


def dispatch_after_enqueue(queue: str, ref: str = "") -> str:
    """Decide + act on what a newly-filed ticket needs, and log the decision.

    Called right after an enqueue (CLI `wt add` or the CCC dashboard) so a ticket
    is handled immediately instead of waiting for the next reconciler tick, and so
    the activity log explains the outcome rather than going silent after ENQUEUE.

    Also the nudge behind ▶ (``wt run`` calls it right after marking a ticket
    run_requested), which is what makes a requested run start now instead of at
    the next reconciler tick.

    Disposition, logged as `DISPATCH <ref> — <reason>`:
      - auto_drain off, no ▶      → queued as backlog (no worker)
      - somebody already holds it → no nudge (nothing left to dispatch)
      - a warm worker is live     → nudged via its FIFO (immediate pickup)
      - no eligible worker        → release verified-idle + reconcile
      - reconcile spawned nothing → no action (with the reconcile skip reason)

    Returns the reason string. Best-effort: never raises."""
    from . import config, queue as _q
    from .queue import _log
    try:
        if config.is_tracker(queue):
            reason = "tracker queue — no worker dispatch"
            _log("DISPATCH", f"{ref} — {reason}", queue=queue)
            return reason
        ref = ref or ""
        run_requested = False
        # One snapshot of this ticket and busy claims. Local queues use the
        # project/status/ref indexes instead of loading the ticket archive.
        # GitHub queues use their cached list rather than a per-issue
        # `gh issue view` (docs/github-read-caps.md), and the
        # enqueue/mark_runnable that precedes every call here already
        # invalidated the list cache in this same process, so the list is
        # read-your-own-writes fresh without costing an extra round trip.
        item = None
        dispatch_items = None
        if ref:
            with _startup_timing(queue, "ticket_read", ref):
                dispatch_items = _q.dispatch_snapshot(queue, ref) or []
                item = next(
                    (it for it in dispatch_items
                     if str(it.get("ref") or "") == ref),
                    None,
                )
        if item and item.get("status") in ("closed", "awaiting_release"):
            # A finished ticket has nothing to dispatch; nudging a live
            # worker about it sends a stale "new ticket" notice (WT-1 leak).
            reason = f"no action — {ref} is {item.get('status')}"
            _log("DISPATCH", f"{ref} — {reason}", queue=queue)
            return reason
        if item and item.get("status") == "open":
            from . import topics
            peers = topics.matches(item, dispatch_items, held_only=True)
            if peers:
                # The filing path may already have sent this. The per-claim
                # delivery key deduplicates retries and covers a racing claim.
                reason = "overlapping work — " + ", ".join(topics.steer(item, peers))
                _log("DISPATCH", f"{ref} — {reason}", queue=queue)
                return reason
        if item and _q.plan_pending(item):
            # Plan-gated (WT-22): plan first; no worker until it is accepted
            # (cmd_plan's accept verdict dispatches again).
            from . import cli as _cli
            _cli.start_pending_plans(queue)  # requests the stage; the daemon spawns it
            reason = "planning first — no worker until the plan is accepted"
            _log("DISPATCH", f"{ref} — {reason}", queue=queue)
            return reason
        if item and _q.group_role(item) and _q.claim_blocked_by_plan(item):
            # WT-33: a group parent is never claimed (its members are); a
            # member waits for its group plan (the plan accept dispatches it).
            reason = ("group parent — never claimed; its members are"
                      if _q.group_role(item) == "parent" else
                      f"group plan first — waits for {_q.group_parent_ref(item)}'s plan")
            _log("DISPATCH", f"{ref} — {reason}", queue=queue)
            return reason
        readiness = str((item or {}).get("readiness") or "")
        if readiness in _q.UNCLAIMABLE_READINESS:
            # Checked before auto_drain: workers never claim an unready
            # ticket, so blaming drain-off sent the owner to the wrong knob
            # (WATCHTOWER-2 sat 22h as "auto_drain off" after drain was on).
            reason = (f"not ready — readiness {readiness}, no worker claims it "
                      f"until `wt edit {ref} --readiness ready`")
            _log("DISPATCH", f"{ref} — {reason}", queue=queue)
            return reason
        if not config.auto_drain(queue):
            # Drain off parks the backlog, but not a run somebody just asked
            # for -- bailing here is what made ▶ report "Running" and do
            # nothing. reconcile_once() staffs requested runs on drain-off
            # queues, so the reconcile path below has real work to do.
            run_requested = bool((item or {}).get("run_requested", False))
            if not run_requested:
                reason = "queued — auto_drain off (backlog, no worker)"
                _log("DISPATCH", f"{ref} — {reason}", queue=queue)
                return reason
        # Nobody should be told to claim a ticket somebody already holds.
        # `wt run` on an in-progress ticket (a ▶ pressed seconds after the
        # claim landed) used to broadcast "New ticket X filed. Claim it" to
        # every live worker on the queue -- including the very worker holding
        # X, which read it mid-`wt claim` as an instruction to claim what it
        # had just claimed (WATCHTOWER-25). The others could not have claimed
        # it either; the claim guard would have refused them.
        holder = str((item or {}).get("claimed_by") or "")
        if holder and (item or {}).get("status") == "in_progress":
            reason = f"already claimed by {holder} — no nudge"
            _log("DISPATCH", f"{ref} — {reason}", queue=queue)
            return reason
        claim_filter = "".join(f" --type {t}" for t in config.claim_types(queue))
        from .refs import display_ref
        label = display_ref(item) if item else ref
        nudge = (
            f"A run was requested for {label} on {queue} (its queue is not "
            f"auto-draining, so this ticket only). Claim it with "
            f"`wt claim -q {queue} {ref} --worker <your-id> --json`, work it, "
            f"and do not claim anything else on this queue."
            if run_requested else
            f"New ticket {label} filed on {queue}. Claim it with "
            f"`wt claim -q {queue} --worker <your-id>{claim_filter} --json` and drain the queue."
        )
        # ...and the session that filed it (or pressed ▶) already knows.
        exclude = set(_self_identities())
        if not run_requested:
            # A worker mid-ticket is not who a new ticket is for: nudging it
            # steers it off its claim, and it drains the queue on its own
            # when it finishes (WT-15). Idle workers get first shot; if none
            # is idle the reconcile below decides whether to staff up.
            with _startup_timing(queue, "busy_read", ref):
                # Notification exclusions are advisory. Reuse the ticket
                # snapshot rather than loading the whole store twice;
                # reconcile still reads fresh capacity under its queue lock.
                if dispatch_items is None:
                    dispatch_items = _q.dispatch_snapshot(queue) or []
                exclude |= {
                    str(it.get("claimed_by") or "")
                    for it in dispatch_items
                    if it.get("status") == "in_progress" and it.get("claimed_by")
                }
        with _startup_timing(queue, "notify_workers", ref):
            # One ticket, one wake (WT-129): only one worker can claim it,
            # and every other woken worker spends a model turn on an empty
            # `wt claim`. Least-recently-woken goes first, so back-to-back
            # filings spread across idle workers; the reconcile re-nudge
            # fans out to another worker if this one has not claimed it.
            delivered = notify_workers(queue, nudge, exclude=exclude, limit=1)
        if delivered:
            reason = f"nudged {delivered} live worker(s) — immediate pickup"
            _log("DISPATCH", f"{ref} — {reason}", queue=queue)
            return reason
        # No warm worker: reconcile just this queue (WT-2) -- its pass
        # releases workers past the separate lifecycle floor, then staffs it.
        # Cache coldness alone is not a release signal.
        with _startup_timing(queue, "reconcile", ref):
            result = reconcile_once(only_queue=queue)
        spawned = [r for r in result.get("spawned", []) if r.get("queue") == queue]
        if spawned:
            wids = ", ".join(r.get("worker_id", "?") for r in spawned)
            count = len(spawned)
            reason = (f"spawned {count} worker(s): {wids}" if count > 1
                      else f"spawned worker {wids}")
            _log("DISPATCH", f"{ref} — {reason}", queue=queue)
            return reason
        # Nothing spawned — surface the reconcile skip reason for this queue.
        skip = next((s for s in result.get("skipped", [])
                     if s.get("queue") == queue), None)
        why = (skip or {}).get("reason", "no live worker accepted and none spawned")
        reason = f"no action — {why}"
        _log("DISPATCH", f"{ref} — {reason}", queue=queue)
        return reason
    except Exception:
        return ""


def backfill_claimed_session_ids() -> List[str]:
    """Write each live worker's cloud session UUID onto the ticket it holds.

    A worker claims with its non-UUID worker_id, so the ticket's
    ``claimed_session_id`` is empty until its engine process has started and WT
    has resolved the real UUID into workers.json. This propagates that UUID onto
    the in_progress ticket so consumers (CCC queue health) can resolve a live
    worker instead of showing WAITING/STUCK. Idempotent — a no-op once set.

    This is also the reliable trigger point for the WT-49 session rename: a
    fresh ``wt claim`` almost always fires before WT has resolved the
    worker's real UUID (the worker_id is a non-UUID label like
    ``wt-f8470ec0``), so ``cli.cmd_claim``'s own best-effort rename is
    usually a no-op — this is the moment the UUID (and therefore a
    renameable transcript) first becomes known.

    Returns the refs that were freshly backfilled this pass."""
    from . import queue as _q
    backfilled: List[str] = []
    # One-shot engines (codex, kimi) exit as soon as their turn ends, and the
    # cloud session UUID is often only resolvable from the tail of their log
    # (e.g. kimi's closing session.resume_hint line) -- by the time it's
    # parseable the process has frequently already exited. Requiring `alive`
    # for those engines meant a fast one-shot turn could finish, die, and get
    # pruned before the next reconciler tick ever saw a resolved session_id,
    # leaving claimed_session_id permanently empty (CCC-747: "Go to session"
    # never appears for Kimi-run tickets). Long-lived engines (claude) still
    # require `alive` -- a dead claude worker's stale UUID isn't worth trusting.
    live_workers = [
        w for w in list_workers(prune=False)
        if w.get("session_id") and (w.get("alive") or w.get("engine") in _ONE_SHOT_ENGINES)
    ]
    # worker_id -> cloud session_id for live workers that have a resolved UUID.
    wid_to_sid = {str(w.get("worker_id", "")): str(w.get("session_id", ""))
                  for w in live_workers}
    wid_to_worker = {str(w.get("worker_id", "")): w for w in live_workers}
    if not wid_to_sid:
        return backfilled
    try:
        items = _q.list_items(readonly=True)
    except Exception:
        return backfilled
    for it in items:
        if it.get("status") != "in_progress":
            continue
        sid = wid_to_sid.get(str(it.get("claimed_by") or ""))
        if not sid or it.get("claimed_session_id") == sid:
            continue
        try:
            if _q.backfill_session_id(it.get("ref"), sid):
                backfilled.append(it.get("ref", ""))
                try:
                    from . import messages as _messages
                    name = display_name(
                        it.get("project", ""),
                        it.get("ref"),
                        ticket_context(it),
                    )
                    _messages.set_session_title(sid, name)
                except Exception:
                    pass
                _upsert_codex_worker_registry(
                    wid_to_worker.get(str(it.get("claimed_by") or "")) or {},
                    ref=str(it.get("ref") or ""),
                    title=name,
                )
        except Exception:
            pass
    return backfilled


def _latest_worker_item(
    worker_id: str, session_id: str, items: List[Dict[str, Any]]
) -> Optional[Dict[str, Any]]:
    """Most useful ticket for a worker session: latest closed, else active."""
    keys = {k for k in (worker_id, session_id) if k}
    if not keys:
        return None

    def _matches(it: Dict[str, Any]) -> bool:
        return any(str(it.get(field) or "") in keys
                   for field in ("claimed_by", "claimed_session_id"))

    closed = [it for it in items if it.get("status") == "closed" and _matches(it)]
    if closed:
        return max(closed, key=_item_activity_key)
    active = [
        it for it in items
        if it.get("status") == "in_progress" and _matches(it)
    ]
    if active:
        return max(active, key=_item_activity_key)
    return None


def _item_activity_ts(item: Dict[str, Any]) -> float:
    raw = item.get("closed_at") or item.get("claimed_at") or item.get("updated_at")
    if not raw:
        return 0.0
    try:
        return datetime.strptime(str(raw), "%Y-%m-%dT%H:%M:%SZ").replace(
            tzinfo=timezone.utc
        ).timestamp()
    except (ValueError, TypeError):
        return 0.0


def _item_activity_key(item: Dict[str, Any]) -> tuple:
    try:
        seq = int(item.get("seq") or 0)
    except (TypeError, ValueError):
        seq = 0
    return (_item_activity_ts(item), seq)


def _session_title_backfill_row(
    *,
    worker_id: str,
    session_id: str,
    item: Dict[str, Any],
    dry_run: bool,
) -> Dict[str, Any]:
    title = display_name(
        str(item.get("project") or ""),
        str(item.get("ref") or ""),
        ticket_context(item),
    )
    updated = False
    if not dry_run:
        try:
            from . import messages as _messages
            # A repair pass: a brand-new session may be renamed a few minutes
            # late rather than re-scanning every project dir per tick (WT-122).
            updated = _messages.set_session_title(session_id, title, miss_ttl_s=300.0)
        except Exception:
            updated = False
    return {
        "worker_id": worker_id,
        "session_id": session_id,
        "ref": item.get("ref", ""),
        "title": title,
        "updated": updated,
    }


def backfill_worker_session_ledger(hours: float = 24 * 7) -> List[str]:
    """Ledger session ids resolvable from recent worker logs.

    The live-worker backfill in ``list_workers`` only covers workers still
    present in workers.json. One-shot engines (``codex exec``, ``kimi -p``)
    exit and are pruned quickly, and kimi's resume_hint only appears at the
    END of the log -- past the head window that pass used while the worker
    was alive. This pass re-resolves recent logs and ledgers their ids so
    CCC keeps treating those sessions as WT worker sessions (Workers tab,
    Current-sessions exclusion) after the worker record is gone.

    Idempotent; returns the ids newly added this pass."""
    added: List[str] = []
    log_dir = WORKERS_FILE.parent / "logs"
    try:
        logs = sorted(log_dir.glob("*.log"))
    except OSError:
        return added
    cutoff = time.time() - max(0.0, float(hours)) * 3600.0
    known = set(_load_worker_session_ledger())

    def _ledger(sid: str) -> None:
        if not sid or sid in known:
            return
        _add_worker_session_id(sid)
        known.add(sid)
        added.append(sid)

    for path in logs:
        try:
            if path.stat().st_mtime < cutoff:
                continue
        except OSError:
            continue
        _ledger(resolve_session_id_from_log(str(path)))
    for sid in _kimi_worker_session_ids(cutoff):
        _ledger(sid)
    return added


_KIMI_WORKER_GOAL_RE = re.compile(r"Your worker id is ([A-Za-z0-9-]+)")

# Lines of a kimi wire.jsonl head scanned for the drain-goal prompt. The goal
# is the very first turn.prompt, so this never needs to be deep.
_KIMI_WIRE_HEAD_LINES = 40


def _kimi_worker_session_ids(cutoff: float) -> List[str]:
    """Session ids of kimi sessions spawned as WT workers, from kimi's own
    session store.

    A kimi worker that dies before its closing resume_hint (quota 403, early
    launch failure) leaves no session id anywhere in its WT log, so the
    log-based backfill above can never recover it. The session itself
    survives under ``~/.kimi-code/sessions/*/session_<uuid>/`` and its first
    turn.prompt carries the drain goal's "Your worker id is <id>" line.
    Recover the link from that side. An id only counts when it appears in
    the worker-ids ledger, so a user session that merely quotes the phrase
    is never misclassified."""
    try:
        known_workers = set(_load_worker_id_ledger())
    except Exception:
        known_workers = set()
    if not known_workers:
        return []
    kimi_home = Path(os.environ.get("KIMI_CODE_HOME") or (Path.home() / ".kimi-code"))
    sessions_dir = kimi_home / "sessions"
    out: List[str] = []
    try:
        wires = sessions_dir.glob("*/session_*/agents/main/wire.jsonl")
    except OSError:
        return out
    for wire in wires:
        try:
            if wire.stat().st_mtime < cutoff:
                continue
        except OSError:
            continue
        try:
            with wire.open("r", errors="replace") as f:
                head = [next(f, "") for _ in range(_KIMI_WIRE_HEAD_LINES)]
        except OSError:
            continue
        text = "".join(head)
        m = _KIMI_WORKER_GOAL_RE.search(text)
        if not m or m.group(1) not in known_workers:
            continue
        # wire path: <sessions>/<wd>/session_<uuid>/agents/main/wire.jsonl
        sid = wire.parents[2].name
        if _is_worker_session_id(sid):
            out.append(sid)
    return out


def _devin_sessions_db() -> Path:
    override = os.environ.get("WATCHTOWER_DEVIN_SESSIONS_DB")
    if override:
        return Path(override)
    return Path.home() / ".local" / "share" / "devin" / "cli" / "sessions.db"


def resolve_devin_session_id(worker_id: str) -> str:
    """Session id of the devin session spawned as WT worker ``worker_id``.

    ``devin -p`` prints plain text and never its session id, so the log-based
    ``resolve_session_id_from_log`` can never backfill a devin worker -- which
    left every devin worker unsteerable (WATCHTOWER-32: comments parked in the
    outbox forever, ``wt answer`` could not ``devin --resume``). Devin records
    every prompt, print mode included, in its own sessions.db
    ``prompt_history`` table keyed by session id, and the drain goal's first
    prompt carries "Your worker id is <id>". Match that line exactly (the
    regex group must equal the whole id, so ``wt-1`` never claims
    ``wt-12``'s session) and take the newest hit. Read-only; any failure
    (no devin install, locked or unknown schema) returns ""."""
    wid = str(worker_id or "").strip()
    if not wid:
        return ""
    db = _devin_sessions_db()
    if not db.is_file():
        return ""
    import sqlite3
    try:
        conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=1.0)
    except sqlite3.Error:
        return ""
    try:
        rows = conn.execute(
            "SELECT session_id, content FROM prompt_history "
            "WHERE instr(content, ?) > 0 ORDER BY timestamp DESC LIMIT 20",
            (f"Your worker id is {wid}",),
        ).fetchall()
    except sqlite3.Error:
        return ""
    finally:
        conn.close()
    for sid, content in rows:
        m = _KIMI_WORKER_GOAL_RE.search(str(content or ""))
        if m and m.group(1) == wid and sid:
            return str(sid)
    return ""


# CCC's session id for a devin-cli session: its word-slug with a prefix that
# keeps it from colliding with a cloud Devin session (ccc_server/devin.py's
# DEVIN_CLI_SESSION_PREFIX). This is the address `wt send`/notifications must
# use, because it is the address CCC's /api/inject-input answers to.
DEVIN_CLI_SESSION_PREFIX = "devincli-"


def _devin_cli_locks_dirs() -> List[Path]:
    """Directories holding devin-cli's per-session lock files.

    Devin writes ``<locks>/<slug>.lock`` containing the owning pid for every
    live session. Derived from ``_devin_sessions_db()`` so the one
    ``$WATCHTOWER_DEVIN_SESSIONS_DB`` override isolates both stores in tests;
    with no override we scan devin's ``cli`` and ``cli-next`` trees, the same
    pair CCC scans."""
    if os.environ.get("WATCHTOWER_DEVIN_SESSIONS_DB"):
        return [_devin_sessions_db().parent / "session_locks"]
    base = Path.home() / ".local" / "share" / "devin"
    return [base / "cli" / "session_locks", base / "cli-next" / "session_locks"]


def _devin_cli_lock_pids() -> Dict[int, str]:
    """``{pid: slug}`` for every devin-cli session lock we can read."""
    out: Dict[int, str] = {}
    for locks_dir in _devin_cli_locks_dirs():
        try:
            entries = list(locks_dir.iterdir())
        except OSError:
            continue
        for p in entries:
            if p.suffix != ".lock" or len(p.name) <= 5:
                continue
            try:
                pid = int((p.read_text(encoding="utf-8") or "").strip())
            except (OSError, ValueError):
                continue
            if pid > 0:
                out[pid] = p.name[:-5]
    return out


def _ps_snapshot() -> Dict[int, tuple]:
    """``{pid: (ppid, command)}`` for every process on the machine."""
    try:
        proc = subprocess.run(
            ["ps", "-ax", "-o", "pid=,ppid=,comm="],
            capture_output=True, text=True, timeout=2,
        )
    except (OSError, subprocess.SubprocessError):
        return {}
    out: Dict[int, tuple] = {}
    for line in (proc.stdout or "").splitlines():
        parts = line.split(None, 2)
        if len(parts) < 2:
            continue
        try:
            out[int(parts[0])] = (int(parts[1]), parts[2] if len(parts) > 2 else "")
        except ValueError:
            continue
    return out


def current_devin_session_id(pid: Optional[int] = None) -> str:
    """CCC session id of the devin session running THIS process, or "".

    A devin-cli session sets no session env var -- neither
    ``CLAUDE_CODE_SESSION_ID`` nor ``CODEX_THREAD_ID`` -- so a ``wt add`` run
    from inside one filed with ``submitter=""`` and its filer could never be
    notified (WATCHTOWER-33). Devin does record the owning pid in a per-session
    lock file, so walk our own parent chain until a pid matches one: that lock's
    slug is the session we are running inside. Returns the ``devincli-``
    prefixed form CCC addresses, or "" when we are not inside a devin session
    (the overwhelmingly common case, and the only cost is one ``ps``).

    Locks are matched only against pids that are STILL a live ``devin``: devin
    never prunes them (199 of 201 on this machine were dead), and macOS recycles
    pids, so a bare pid match would eventually name a stranger's session as the
    filer of a ticket -- a wrong answer is worse here than none.

    We walk UP from ourselves, unlike CCC's ``_devin_cli_raw_id_for_pid``,
    which walks DOWN from a spawn pid it already knows."""
    locks = _devin_cli_lock_pids()
    if not locks:
        return ""
    procs = _ps_snapshot()
    locks = {
        p: slug for p, slug in locks.items()
        if "devin" in os.path.basename(procs.get(p, (0, ""))[1])
    }
    if not locks:
        return ""
    cur = int(pid if pid is not None else os.getpid())
    seen: Set[int] = set()
    while cur > 1 and cur not in seen:
        if cur in locks:
            return DEVIN_CLI_SESSION_PREFIX + locks[cur]
        seen.add(cur)
        cur = procs.get(cur, (0, ""))[0]
    return ""


def backfill_recent_session_titles(
    hours: float = 24.0,
    dry_run: bool = False,
) -> List[Dict[str, Any]]:
    """Rename recent WT worker transcripts from their latest ticket context.

    Scans worker logs modified within ``hours`` under ``~/.watchtower/logs``,
    resolves each log's Claude session id, finds the worker's latest closed
    ticket (or active ticket), and appends the canonical ``custom-title`` event.
    """
    from . import queue as _q
    cutoff = time.time() - max(0.0, float(hours)) * 3600.0
    log_dir = WORKERS_FILE.parent / "logs"
    try:
        logs = sorted(log_dir.glob("*.log"))
    except OSError:
        return []
    try:
        items = _q.list_items(readonly=True)
    except Exception:
        items = []
    out: List[Dict[str, Any]] = []
    candidates: Dict[str, tuple] = {}
    # Index once: scanning every item per log was O(logs x items) on every
    # reconciler tick (~0.45 s CPU with 120 logs and 1.3k tickets, WT-12).
    by_key: Dict[str, List[int]] = {}
    for n, it in enumerate(items):
        if it.get("status") not in ("closed", "in_progress"):
            continue
        for k in {str(it.get(f) or "") for f in ("claimed_by", "claimed_session_id")}:
            if k:
                by_key.setdefault(k, []).append(n)

    def _offer(worker_id: str, session_id: str, item: Dict[str, Any]) -> None:
        key = _item_activity_key(item)
        current = candidates.get(session_id)
        if current is None or key > current[0]:
            candidates[session_id] = (key, worker_id, session_id, item)

    for path in logs:
        try:
            if path.stat().st_mtime < cutoff:
                continue
        except OSError:
            continue
        worker_id = path.stem
        sid = resolve_session_id_from_log(str(path))
        if not sid:
            continue
        mine = sorted({n for k in (worker_id, sid) for n in by_key.get(k, ())})
        item = _latest_worker_item(worker_id, sid, [items[n] for n in mine])
        if not item:
            continue
        _offer(worker_id, sid, item)
    for item in sorted(items, key=_item_activity_ts):
        sid = str(item.get("claimed_session_id") or "")
        if not sid or _item_activity_ts(item) < cutoff:
            continue
        # A released ticket keeps its old claimed_session_id, but that session
        # no longer holds it; renaming it would overwrite the session's own
        # title on every tick.
        if item.get("status") == "open":
            continue
        worker_id = str(item.get("claimed_by") or item.get("closed_by") or sid)
        _offer(worker_id, sid, item)
    for _, worker_id, sid, item in candidates.values():
        row = _session_title_backfill_row(
            worker_id=worker_id,
            session_id=sid,
            item=item,
            dry_run=dry_run,
        )
        out.append(row)
    return out


@contextmanager
def _staffing_lock(queue: str):
    """Serialize one queue, sharing the barrier with other queue dispatches.

    Stage ticks/retry still take reconcile.lock exclusively: they must exclude
    every staffing pass. Ordinary queues share that barrier but hold their own
    exclusive lock through capacity reads, launch observation and registration.
    Never release a queue's lock before its new workers are registered.
    """
    from .queue import _FileLock
    key = hashlib.sha256(queue.upper().encode("utf-8")).hexdigest()
    with _FileLock(WORKERS_FILE.parent / "reconcile.lock", shared=True):
        with _FileLock(WORKERS_FILE.parent / "reconcile-queues" / f"{key}.lock"):
            yield


def reconcile_once(dry_run: bool = False,
                   only_queue: str = "",
                   supervise_stages: bool = True) -> Dict[str, Any]:
    """One reconciler tick.

    Loads the registry + live workers + queue depths and for each registered
    queue decides:
      - desired = desired_workers (default 1) if auto_drain AND depth > 0 else 0
      - if actual_live < desired: spawn the delta (or record in dry_run)

    Wind-down (drain/surplus) is deliberately NOT decided here. Counting only
    `open` on a busy queue is a bet on the future — a worker that just claimed
    the last ticket would be STOPped prematurely. The surplus decision is made
    at claim time (``cli.cmd_claim``: nothing claimable AND live>desired), and
    graceful release is the idle safety net. So ``result["stopped"]`` stays
    empty from the reconciler; the key + its log rendering remain for callers.

    Returns ``{"spawned": [...], "stopped": [...], "skipped": [...]}``.
    ``skipped`` entries explain why a queue was left alone (e.g. auto_drain=off,
    depth=0, or surplus resolved elsewhere).  In ``dry_run`` mode no subprocesses
    are started; the return value shows what *would* happen.

    Staffing for each queue is serialized under a cross-process file lock.
    The daemon tick and ``dispatch_after_enqueue`` (``wt add``) can reconcile
    concurrently; without the lock both read the same live count and each spawns the full desired
    delta, over-spawning the queue (WT-75: 4 spawned for desired=2).
    ``spawn_workers`` persists every worker via ``record_worker()`` before the
    lock is released, so a blocked pass sees the fresh workers and skips.

    ``only_queue`` is the event-driven fast path (WT-2): ``dispatch_after_
    enqueue`` already knows which queue just gained work (a filed ticket or a
    ▶), so it staffs just that queue -- its idle release, its depth read, its
    spawn decision -- and skips the fleet-wide maintenance passes (zombie
    release, reaping, requeue, backfills) and the depth reads of every other
    queue. Those belong to the periodic tick, and running them inline is what
    made a ▶ take ~13 s to reach SPAWN_PLAN.
    """
    from .queue import _FileLock
    # Fleet maintenance can spend minutes observing old sessions. It has its
    # own lock: a newly filed ticket must not wait behind that work. Scoped
    # passes and the full pass share each queue's staffing lock when counting
    # live workers and publishing launches. Other queues need not wait through
    # this queue's serial launch-failure observation windows.
    lock = (_staffing_lock(only_queue) if only_queue else
            _FileLock(WORKERS_FILE.parent / "reconcile-maintenance.lock"))
    # Measure acquisition separately from work under the lock. A completed
    # reconcile duration alone cannot distinguish contention from slow reads.
    with ExitStack() as stack:
        timing = (_startup_timing(only_queue, "staffing_lock")
                  if only_queue and not dry_run else nullcontext())
        with timing:
            stack.enter_context(lock)
        return _reconcile_once_locked(dry_run, only_queue=only_queue,
                                      supervise_stages=supervise_stages)


def reopen_legacy_floor_parks(reconcile_id: str = "") -> List[Dict[str, Any]]:
    """Reopen tickets parked by the retired claim-time model-floor park.

    Before WT-10 a worker claimed a ticket above its model and parked it
    blocked (``config.MODEL_FLOOR_BLOCK_PREFIX``), and SIDE-39 then bumped the
    WHOLE queue's model a tier every 30 minutes. Floors are now filtered at
    claim time and routed per ticket, so any such park still on the books is
    just put back in the pool; the queue's configured model is never touched.
    Ordinary human-decision blocks are left alone.
    """
    from . import queue as q

    out: List[Dict[str, Any]] = []
    actor = reconcile_id or "watchtower-reconciler"
    try:
        # Cached GitHub lists: this runs every tick on the reconciler thread,
        # and the background poller already refreshes them. The reopen below
        # still writes against the live ticket.
        blocked = q.list_blocked(snapshot_only=True) or []
    except Exception:
        return out
    for it in blocked:
        ref = str(it.get("ref") or "")
        queue_name = str(it.get("project") or "")
        floor = str(it.get("model_floor") or "").strip()
        if not (ref and queue_name and floor):
            continue
        from . import config
        if not str(it.get("block_question") or "").startswith(
            config.MODEL_FLOOR_BLOCK_PREFIX
        ):
            continue
        try:
            q.answer(
                ref,
                f"[auto] Model floor {floor!r} is now routed per ticket to a "
                "floor-model worker; reopened. (WT-10)",
                session_id=actor,
            )
            q.update_status(
                ref, "open", actor, require_status="in_progress",
                reason="legacy model-floor park reopened (WT-10)",
            )
        except Exception:
            continue
        q._log(
            "FLOOR_REOPEN",
            f"{ref} — legacy floor park ({floor!r}) reopened for routing",
            queue=queue_name,
        )
        out.append({"ref": ref, "queue": queue_name, "action": "reopened",
                    "floor": floor})
    return out


# Minimum gap before re-spawning a floor worker for the same ticket, so a
# worker that dies at launch cannot turn the reconciler into a spawn loop.
FLOOR_SPAWN_RETRY_S = 600


def spawn_floor_routed_workers(
    reconcile_id: str = "", dry_run: bool = False,
) -> List[Dict[str, Any]]:
    """WT-10: per-ticket routing for tickets whose ``model_floor`` exceeds the
    queue's model.

    Normal workers never see those tickets (``claim_next`` filters on the
    worker's model), so each one gets a single run-once worker at the floor
    model pinned to that ref. The queue's configured model is never changed.
    Tickets are taken in claim order (priority, then age), so the ticket the
    rest of the queue waits on is not starved. A queue with auto-drain off only
    routes tickets a human pressed run on. A failed spawn is logged
    (``FLOOR_SPAWN_FAIL``) and the ticket stays open; it is retried after
    ``FLOOR_SPAWN_RETRY_S``.
    """
    from . import config
    from . import queue as q

    out: List[Dict[str, Any]] = []
    try:
        tracked = list_workers()
    except Exception:
        tracked = []
    now = time.time()
    routed_refs: Set[str] = set()
    for w in tracked:
        if not w.get("ref"):
            continue
        started = 0.0
        try:
            started = datetime.strptime(
                str(w.get("started_at") or ""), "%Y-%m-%dT%H:%M:%SZ"
            ).replace(tzinfo=timezone.utc).timestamp()
        except ValueError:
            pass
        if w.get("alive") or now - started < FLOOR_SPAWN_RETRY_S:
            routed_refs.add(str(w["ref"]))
    for queue_name in sorted(config.all_queues()):
        if config.is_tracker(queue_name):
            continue
        try:
            queue_model = config.queue_model_id(queue_name)
            types = config.claim_types(queue_name) or None
            tickets = q.floor_routed_candidates(queue_name, queue_model, types)
        except Exception:
            continue
        auto_on = config.auto_drain(queue_name)
        for it in tickets:
            ref = str(it.get("ref") or "")
            floor = str(it.get("model_floor") or "")
            if not ref or ref in routed_refs:
                continue
            if not auto_on and not it.get("run_requested"):
                continue
            eng = config.floor_engine(floor)
            if not eng or not engine_available(eng):
                out.append({"ref": ref, "queue": queue_name, "action": "skipped",
                            "floor": floor,
                            "reason": f"no available engine serves {floor!r}"})
                continue
            entry = {"ref": ref, "queue": queue_name, "action": "spawn",
                     "floor": floor, "engine": eng}
            if dry_run:
                out.append(entry)
                continue
            try:
                rec = spawn_run_once_worker(
                    queue_name, ref, repo_path=str(it.get("repo_path") or ""),
                    engine=eng, model=floor,
                )
            except Exception as exc:
                q._log("FLOOR_SPAWN_FAIL",
                       f"{ref} — could not spawn a {floor} worker: {exc}",
                       queue=queue_name)
                out.append({**entry, "action": "failed", "reason": str(exc)})
                continue
            routed_refs.add(ref)
            q._log(
                "FLOOR_SPAWN",
                f"{ref} — floor {floor!r} above queue model "
                f"{queue_model or '(unset)'!r}; spawned {rec.get('worker_id')}"
                " at the floor model",
                queue=queue_name,
            )
            out.append({**entry, "worker_id": rec.get("worker_id")})
    return out


class _RosterSnapshot:
    """``list_workers(prune=False)`` shared by one fleet-wide staffing pass.

    Each read takes workers.lock and probes every recorded pid, and a pass
    visits ~100 queues that almost never change the roster. It is reread as
    soon as workers.json changes (a spawn or release by this pass or by another
    process), so capacity read under a staffing lock stays current.
    """

    def __init__(self) -> None:
        self._stamp: Optional[tuple] = None
        self._rows: List[Dict[str, Any]] = []

    def __call__(self) -> List[Dict[str, Any]]:
        try:
            st = WORKERS_FILE.stat()
            stamp: tuple = (str(WORKERS_FILE), st.st_ino, st.st_mtime_ns, st.st_size)
        except OSError:
            stamp = (str(WORKERS_FILE),)
        if stamp != self._stamp:
            # Stamped before the read: a write during it forces another read.
            self._rows = list_workers(prune=False)
            self._stamp = stamp
        return [dict(row) for row in self._rows]


def _reconcile_once_locked(dry_run: bool = False,
                           only_queue: str = "",
                           supervise_stages: bool = True) -> Dict[str, Any]:
    from . import config, health
    import sys
    reconcile_id = f"reconcile-{uuid.uuid4().hex[:12]}"

    # One-time import of legacy queue-registry.json (no-op after first run).
    try:
        config.migrate_from_registry()
    except Exception:
        pass

    # One-time drain blackout for GitHub-backed queues (no-op after first
    # run). This is the reconciler's own first tick after the upgrade, i.e.
    # the last moment before it would have spawned workers against every open
    # issue in a repo under the new eligibility rules.
    try:
        from . import queue as _q_mig
        for migrated_queue in config.migrate_github_auto_drain():
            message = config.GH_DRAIN_MIGRATION_MESSAGE.format(queue=migrated_queue)
            print(f"[watchtower] {message}", file=sys.stderr)
            _q_mig._log("MIGRATE", message, queue=migrated_queue)
    except Exception:
        pass

    result: Dict[str, Any] = {"spawned": [], "stopped": [], "skipped": [],
                              "released": [], "zombies_released": [],
                              "reaped": [], "requeued": [],
                              "model_floor_reopened": [], "model_floor_routed": [],
                              "stop_signals_swept": [],
                              "backfilled": [],
                              "session_title_backfilled": [],
                              "ledger_backfilled": [],
                              "launch_failures_pruned": [],
                              "launch_failed": [], "fallbacks": [],
                              "parked": [], "unparked": [],
                              "spawn_plans": [],
                              "reconcile_id": reconcile_id}

    from . import takeover
    result["takeover_candidates"] = [] if dry_run or only_queue else takeover.enroll_candidates()
    result["takeovers"] = [] if only_queue else takeover.reconcile(dry_run=dry_run)

    requeued_queues: Set[str] = set()
    staffing_before = list_workers(prune=False)
    eligible_before_by_q: Dict[str, List[Dict[str, Any]]] = {}
    dead_before_by_q: Dict[str, List[Dict[str, Any]]] = {}
    for worker in staffing_before:
        q_name = str(worker.get("queue") or "")
        if not q_name or worker.get("kind") == "adhoc" or worker.get("ref"):
            continue
        if worker.get("alive") and not _worker_released(worker):
            eligible_before_by_q.setdefault(q_name, []).append(worker)
        elif not worker.get("alive") and not _worker_released(worker):
            dead_before_by_q.setdefault(q_name, []).append(worker)

    # Gracefully release workers only after engine-aware activity clocks are
    # stale past the lifecycle floor. Never derive lifecycle from cache warmth.
    if not dry_run and only_queue:
        # Scoped dispatch pass: release only this queue's idle workers (so
        # replacement bookkeeping still sees them) and leave the fleet-wide
        # maintenance below to the periodic tick.
        try:
            with _startup_timing(only_queue, "idle_release"):
                result["released"] = release_idle_workers(
                    queue=only_queue, reconcile_id=reconcile_id
                )
        except Exception:
            pass
    elif not dry_run:
        try:
            result["released"] = release_idle_workers(
                reconcile_id=reconcile_id
            )
        except Exception:
            pass
        # Escape hatch: release live workers that are alive but unproductive
        # (wrong model, repeated engine errors, frozen). The normal idle path
        # misses these because stuck-queue nudges keep touching the log.
        try:
            result["zombies_released"] = release_zombie_workers(
                reconcile_id=reconcile_id
            )
        except Exception:
            pass
        # Bound the lifetime of released-but-alive workers (GH issue #1) and
        # clean up any stop-signal sentinel left behind once a worker is
        # confirmed dead. Independent of the release pass above and of every
        # staffing count below -- released workers are invisible to those by
        # design, so this is the only path that ever collects them.
        try:
            result["reaped"] = reap_released_workers()
        except Exception:
            pass
        try:
            result["run_once_ended"] = end_finished_run_once_workers()
        except Exception:
            pass
        try:
            result["stop_signals_swept"] = sweep_orphan_stop_signals()
        except Exception:
            pass
        try:
            from . import codex_app_worker
            result["codex_app_orphans_retired"] = codex_app_worker.sweep_orphans()
        except Exception:
            pass
        # Release tickets stranded in_progress by a dead/reaped/crashed worker so
        # the spawn pass below re-drains them. Without this a queue reads depth=0
        # ("Ready") while work is unfinished. Must run BEFORE the depth read.
        try:
            result["requeued"] = [
                {"ref": it.get("ref", ""), "reason": it.get("requeue_reason") or "worker gone"}
                for it in requeue_orphaned_tickets()]
        except Exception:
            pass
        # WT-34: a live session that sits on a sent-back claim without any
        # progress loses it to the pool (the orphan sweep above owns dead ones).
        if not dry_run:
            try:
                result["sent_back_released"] = [
                    {"ref": it.get("ref", "")} for it in _release_stalled_sent_back()]
            except Exception:
                pass
        # WT-28: park legacy blocks, then route answers to parked tickets.
        if not dry_run:
            try:
                from . import answers as _answers, queue as _qpa
                _qpa.migrate_legacy_blocks()
                # WT-37: a closed --wait-on dependency answers its blocked ticket.
                result["dependency_resumed"] = _answers.resume_dependency_waits()
                result["answers_routed"] = _answers.route_pending_answers(time.time())
                expire_parked_retention()
            except Exception:
                pass
        if not dry_run:
            try:
                from . import releases as _releases
                result["releases_observed"] = _releases.reconcile()
            except Exception as exc:
                from .queue import _log
                _log("RELEASE_OBSERVER_ERROR", str(exc)[:200])
            try:
                from . import landing_rechecks as _landing_rechecks
                result["landing_rechecks"] = _landing_rechecks.reconcile()
            except Exception as exc:
                from .queue import _log
                _log("LANDING_OBSERVER_ERROR", str(exc)[:200])
            try:
                from . import watches as _watches
                _watches.schedule()
            except Exception as exc:
                from .queue import _log
                _log("WATCH_SCHEDULER_ERROR", str(exc)[:200])
        # Single supervisor (WT-24): only a real auto-spawn daemon supervises stage
        # sessions -- never a --dry-run or spawn-less one.
        if supervise_stages and not dry_run:
            try:
                from . import stages as _stages
                result["stages"] = [f"{r}:{a}" for r, a in _stages.reconcile_stages()]
            except Exception:
                pass
            # WT-31 D3: the liveness backstop, after every specific handler.
            try:
                from . import liveness as _liveness
                result["backstop"] = [f"{a['ref']}:{a['action']}:{a['result']}"
                                      for a in _liveness.sweep()]
            except Exception:
                pass
        # Nudge any live worker already on an affected queue so the reopened
        # ticket is re-claimed right away. Without this, a requeue only gets
        # picked up when the spawn pass below decides actual<desired (it won't,
        # if a same-queue worker is already live and busy elsewhere) or when an
        # existing worker happens to poll again on its own — leaving the ticket
        # visibly "open" but unworked for however long that takes.
        try:
            requeued_counts: Dict[str, int] = {}
            for r in result["requeued"]:
                if _requeue_ref(r):
                    qn = _requeue_ref(r).rsplit("-", 1)[0]
                    requeued_counts[qn] = requeued_counts.get(qn, 0) + 1
            requeued_queues = set(requeued_counts)
            for q_name in requeued_queues:
                claim_filter = "".join(
                    f" --type {t}" for t in config.claim_types(q_name)
                )
                nudge = (
                    f"A ticket on {q_name} was reopened after its previous "
                    f"worker died mid-claim. Claim it with `wt claim -q {q_name} "
                    f"--worker <your-id>{claim_filter} --json` and keep draining."
                )
                # One wake per reopened ticket (WT-129), not every worker.
                notify_workers(q_name, nudge, limit=requeued_counts[q_name])
        except Exception:
            pass
        # WT-10: reopen any legacy claim-time floor parks, then route tickets
        # above the queue's model to per-ticket floor-model workers. Runs before
        # the depth reads below, which exclude those tickets for normal workers.
        try:
            result["model_floor_reopened"] = reopen_legacy_floor_parks(
                reconcile_id=reconcile_id
            )
            result["model_floor_routed"] = spawn_floor_routed_workers(
                reconcile_id=reconcile_id
            )
        except Exception:
            pass
        # Propagate live workers' cloud session UUIDs onto the tickets they hold
        # so consumers can resolve a reachable worker (no false WAITING/STUCK).
        try:
            result["backfilled"] = backfill_claimed_session_ids()
        except Exception:
            pass
        # Repair transcript titles for recent workers whose ticket/session link
        # was missed before close. The title writer is idempotent, so this can
        # safely run on every reconciler tick.
        try:
            result["session_title_backfilled"] = backfill_recent_session_titles()
        except Exception:
            pass
        # Ledger session ids resolvable from recent worker logs. One-shot
        # engines are pruned from workers.json within seconds of exiting,
        # and kimi's id only lands at the end of its log -- this keeps the
        # ledger (and therefore CCC's worker views) complete anyway.
        try:
            result["ledger_backfilled"] = backfill_worker_session_ledger()
        except Exception:
            pass
        # Expired launch-failure records for engines a queue no longer uses
        # are never re-checked per queue; sweep them so CCC stops showing a
        # resolved incident as an open alert (WATCHTOWER-8).
        try:
            result["launch_failures_pruned"] = prune_stale_launch_failures()
        except Exception:
            pass

    staffing_args = (dry_run, only_queue, result, reconcile_id, staffing_before,
                     eligible_before_by_q, dead_before_by_q, requeued_queues)
    if only_queue:
        # The scoped caller already owns this queue's staffing lock.
        _reconcile_staffing_locked(*staffing_args, staff_queue=only_queue)
    else:
        from . import queue as _q
        # Discover first-ticket queues as well as configured/released ones.
        # Every queue's capacity is read afresh INSIDE its lock: dispatch may
        # have staffed it while this pass was launching on an earlier queue.
        seen = {str(it.get("project") or "") for it in _q.list_items(readonly=True)}
        config.ensure_entries(seen - {""})
        queues = (set(config.all_queues()) | seen |
                  {str(w.get("queue") or "") for w in staffing_before} |
                  {str(w.get("queue") or "") for w in result["released"]}) - {""}
        roster = _RosterSnapshot()
        for queue in sorted(queues):
            with _staffing_lock(queue):
                _reconcile_staffing_locked(*staffing_args, staff_queue=queue,
                                           roster=roster)
    _log_reconcile_result(result, reconcile_id)
    return result


def _reconcile_staffing_locked(dry_run, only_queue, result, reconcile_id, staffing_before,
                               eligible_before_by_q, dead_before_by_q,
                               requeued_queues, *, staff_queue, roster=None):
    """Read current capacity and register launches under the staffing lock."""
    from . import config, health

    all_cfg = config.all_queues()
    released_by_q: Dict[str, List[Dict[str, Any]]] = {}
    for released_worker in result["released"]:
        released_by_q.setdefault(
            str(released_worker.get("queue") or ""), []
        ).append(released_worker)
    # A failed release-correlated SPAWN_PLAN is retried on later passes. The
    # released worker remains the durable carrier of that causal link.
    for prior_worker in staffing_before:
        prior_state = (
            prior_worker.get("lifecycle_audit")
            if isinstance(prior_worker.get("lifecycle_audit"), dict)
            else {}
        )
        pending_plan = prior_state.get("spawn_plan_pending")
        if not prior_worker.get("released_at") or not pending_plan:
            continue
        pending_row = dict(prior_worker)
        pending_row["_release_id"] = str(
            prior_state.get("release_id") or ""
        )
        if isinstance(pending_plan, dict):
            pending_row["_pending_replacement"] = bool(
                pending_plan.get("replacement")
            )
            pending_row["_pending_base_cause"] = str(
                pending_plan.get("base_cause") or ""
            )
        queue_name = str(prior_worker.get("queue") or "")
        existing_ids = {
            str(row.get("worker_id") or "")
            for row in released_by_q.get(queue_name, [])
        }
        if str(prior_worker.get("worker_id") or "") not in existing_ids:
            released_by_q.setdefault(queue_name, []).append(pending_row)
    # Build live-worker counts keyed by queue.
    live_by_queue: Dict[str, List[Dict[str, Any]]] = {}
    _live_seen: Set[str] = set()
    for w in (list_workers(prune=False) if roster is None else roster()):
        if w.get("alive") and not _worker_released(w):
            wid = str(w.get("worker_id") or "")
            if wid and wid in _live_seen:
                continue  # duplicate registry row: one process, one slot
            _live_seen.add(wid)
            q_name = w.get("queue", "")
            live_by_queue.setdefault(q_name, []).append(w)

    # A worker parked on `needs_input` is alive but produces no dispatch
    # progress until a human answers it -- which can take hours. It still
    # held its slot against desired_workers below, so one blocked ticket
    # could occupy a queue's entire worker budget and starve every other
    # claimable ticket alongside it (WT-129 blocking WT-131's dispatch despite
    # WT-131 being claimable). Track which live workers are blocked so the
    # spawn decision can staff productive capacity around them instead of
    # waiting on the block to clear.
    from . import queue as _q
    # Local first staffing uses open rows for backlog and eligibility. Without
    # live workers there is nobody to nudge using historical health, and local
    # queues do not emit the GitHub eligibility audit.
    cold_local = (only_queue and not live_by_queue.get(staff_queue)
                  and config.backend(staff_queue) != "github"
                  and not config.is_archived(staff_queue))
    timing = (_startup_timing(staff_queue, "staffing_items")
              if only_queue and not dry_run else nullcontext())
    with timing:
        open_items = _q.open_staffing_items(staff_queue) if cold_local else None
        try:
            # Read-only: every consumer below only filters and counts, and a
            # private copy of each queue's archive per tick cost ~2.6% of a
            # core (WT-122).
            _all_items = (open_items if open_items is not None
                          else _q.list_items(project=staff_queue, readonly=True) or [])
        except Exception:
            _all_items = None

    from . import queue as _q_blocked
    blocked_worker_ids: Dict[str, Set[str]] = {}
    try:
        for it in (_q_blocked.list_blocked(items=_all_items) or []):
            wid = str(it.get("claimed_by") or "")
            qn = str(it.get("project") or "")
            if wid and qn:
                blocked_worker_ids.setdefault(qn, set()).add(wid)
    except Exception:
        blocked_worker_ids = {}

    # A worker that blocked one ticket and immediately claimed the next isn't
    # idle -- it's still actively draining. Blocked-worker exclusion (above)
    # is meant to stop a worker with *nothing else to do* from hogging the
    # spawn budget, not to treat "has ever blocked a ticket" as permanently
    # unproductive. Without this, a queue full of one-off, mostly-unactionable
    # tickets spawns a fresh worker every time the current one blocks another
    # -- each new worker then blocks its own ticket too, cascading into a pile
    # of workers that all outlive their usefulness because idle-release also
    # spares any worker still holding a blocked ticket (WATCHTOWER-1).
    busy_worker_ids: Dict[str, Set[str]] = {}
    try:
        active_claims = _q_blocked.list_active_claims(items=_all_items)
        for it in active_claims:
            wid = str(it.get("claimed_by") or "")
            qn = str(it.get("project") or "")
            if wid and qn:
                busy_worker_ids.setdefault(qn, set()).add(wid)
    except Exception:
        active_claims = []
        busy_worker_ids = {}

    if not dry_run and not only_queue:
        _recover_claimed_claude_workers(live_by_queue.get(staff_queue, []), active_claims)

    try:
        retained_parked = retained_parked_ids(
            items=_all_items, rows=None if roster is None else roster())
    except Exception:
        retained_parked = set()

    # Read this queue's health and capacity again under its staffing lock.
    health_by_queue: Dict[str, Dict[str, Any]] = {}
    if open_items is None:
        timing = (_startup_timing(staff_queue, "staffing_health")
                  if only_queue and not dry_run else nullcontext())
        with timing:
            health_by_queue = {
                row["queue"]: row
                for row in health.all_status(project=staff_queue, items=_all_items)
            }

    # Raw open depth per queue, for the "N open" figure in skip/spawn messages
    # (unfiltered -- just how big the backlog is, regardless of claimability).
    _total_open_by_q: Dict[str, int] = {}
    # The same items, kept rather than only counted, so a depth==0 skip can
    # report what was actually observed about them instead of guessing
    # (see _zero_claimable_reason). Costs no extra read: this is the one
    # list pass the reconciler already makes.
    _open_items_by_q: Dict[str, List[Dict[str, Any]]] = {}
    try:
        for it in (_all_items if _all_items is not None else (_q.list_items(project=staff_queue) or [])):
            if it.get("status") != "open":
                continue
            qn = str(it.get("project") or "")
            _total_open_by_q[qn] = _total_open_by_q.get(qn, 0) + 1
            _open_items_by_q.setdefault(qn, []).append(it)
    except Exception:
        _total_open_by_q = {}
        _open_items_by_q = {}

    def _claimable_depth(qn: str) -> tuple:
        """(claimable_open, total_open) for a queue. claimable_open comes from
        queue.count_claimable(), the exact same candidate filter claim_next()
        itself uses (claim_types restriction + readiness gating, e.g.
        needs-shaping/needs-spec) -- so the reconciler can never think a
        ticket is spawn-worthy when a worker wouldn't actually be able to
        claim it. That drift is what caused WT's SPAWN -> idle -> REAP churn:
        a hand-rolled copy of the filter here disagreed with claim_next's."""
        total = _total_open_by_q.get(qn, 0)
        types = config.claim_types(qn) or None
        claimable = _q.count_claimable(
            project=qn, item_types=types, worker_model=config.queue_model_id(qn),
        )
        return claimable, total

    def _manual_depth(qn: str) -> int:
        """How many claimable tickets on this queue a human pressed ▶ on."""
        types = config.claim_types(qn) or None
        return _q.count_manual_eligible(project=qn, item_types=types)

    def _zero_claimable_reason(qn: str, total_open: int, auto_on: bool) -> str:
        """Why this queue reads as 0-claimable, from the open items in hand.

        This used to be inferred rather than observed -- `filtered =
        total_open - depth; if filtered > 0: "filtered by
        claim_types/readiness"` -- which asserts a cause nothing checked.
        Grace is the common real cause and was never one of the two named:
        a ticket younger than `grace_s` is open (so it counts in total_open)
        but not `auto_eligible` (so it counts 0 toward depth), which is the
        design, not a fault. Two workers in a row read that string as proof
        of a filter that wasn't acting and went looking for a bug that
        wasn't there (WATCHTOWER-24, WATCHTOWER-26), so the cost of guessing
        here is debugging time, not just log accuracy.

        Classification runs over `_open_items_by_q` -- the items the
        reconciler already listed this pass -- so it adds no GitHub read.
        Each item is attributed to the FIRST gate that would reject it, in
        the order the candidate filters apply. Anything no gate explains is
        reported as unexplained rather than folded into a named cause: that
        residual is the only signal that depth and total_open really did
        disagree, and it must not be disguised as a filter."""
        # The same age helper the grace gate itself uses, so "within grace"
        # here means exactly what auto_eligible means by it (an undateable
        # ticket reads as infinitely old, i.e. never inside grace).
        from .github_backend import _age_seconds

        items = _open_items_by_q.get(qn) or []
        if not items:
            # Nothing in hand to reason from (the list pass failed, or this
            # queue's depth came from a source the pass didn't cover).
            return f"depth=0 ({total_open} open, no items in hand to explain it)"
        types = set(config.claim_types(qn) or [])
        grace = config.grace_s(qn)
        counts: Dict[str, int] = {}
        readiness_seen: Set[str] = set()

        def _bump(kind: str) -> None:
            counts[kind] = counts.get(kind, 0) + 1

        for it in items:
            readiness = str(it.get("readiness") or "")
            if not _q.type_allows(it, types):
                _bump("wrong type")
            elif readiness in _q.UNCLAIMABLE_READINESS:
                readiness_seen.add(readiness)
                _bump("readiness")
            elif not _q.placement_allows(it):
                _bump(f"placement {it.get('placement')} (this machine: {_q.machine_placement()})")
            elif not auto_on and not it.get("run_requested", False):
                # Drain is off, so depth is the ▶ count: what holds this
                # ticket back is that nobody pressed ▶, not any auto gate.
                _bump("no run request (auto_drain off)")
            elif "auto_eligible" not in it or it.get("auto_eligible"):
                # A file-backed item carries no auto_eligible because the file
                # backend's candidate filter has no gate past type/readiness;
                # a GitHub item that HAS it and is True passed every gate. In
                # both cases nothing observed here rejects this ticket, yet it
                # counted 0 toward depth.
                _bump("unexplained")
            elif it.get("no_auto_drain", False):
                _bump("opted out of auto-drain")
            elif _age_seconds(it.get("created_at")) < grace:
                _bump(f"within grace_s={grace}")
            elif (it.get("auto_drain_trust") or {}).get("trusted") is False:
                _bump("not from a maintainer")
            else:
                # auto_eligible is False and neither the opt-out nor grace
                # explains it. Name only what we know -- the predicate said
                # no -- rather than picking one of its remaining inputs.
                _bump("not auto-eligible")

        if "readiness" in counts and readiness_seen:
            counts[f"readiness {'/'.join(sorted(readiness_seen))}"] = counts.pop(
                "readiness"
            )
        parts = [f"{n} {kind}" for kind, n in sorted(counts.items())]
        detail = ", ".join(parts)
        if counts.get("unexplained"):
            # depth and total_open came from reads that disagree -- say so
            # plainly instead of naming a filter we did not see act.
            detail += " (open here but counted 0 claimable; reads may disagree)"
        return f"0 claimable ({total_open} open: {detail})"

    planned_queues: set = set()

    def _base_spawn_cause(qn: str, manual_run: bool) -> str:
        if manual_run:
            return "manual_or_run_once"
        if dead_before_by_q.get(qn):
            return "dead_worker_recovery"
        if not eligible_before_by_q.get(qn):
            return "initial_staffing"
        return "scale_up"

    def _record_spawn_plan(
        qn: str,
        *,
        total_open: int,
        claimable_depth: int,
        desired: int,
        actual: int,
        requested: int,
        manual_run: bool,
        zero_spawn_reason: str = "",
    ) -> Dict[str, Any]:
        if qn in planned_queues:
            return next(
                plan for plan in result["spawn_plans"] if plan["queue"] == qn
            )
        released_rows = released_by_q.get(qn, [])
        before_count = len(eligible_before_by_q.get(qn, []))
        before_deficit = max(0, desired - before_count)
        after_deficit = max(0, desired - actual)
        pending_replacement_slots = sum(
            1 for row in released_rows if row.get("_pending_replacement")
        )
        replacement_slots = min(
            requested,
            max(
                pending_replacement_slots,
                max(0, after_deficit - before_deficit),
            ),
        )
        pending_base_cause = next(
            (
                str(row.get("_pending_base_cause") or "")
                for row in released_rows
                if row.get("_pending_base_cause")
            ),
            "",
        )
        base_cause = (
            pending_base_cause or _base_spawn_cause(qn, manual_run)
        )
        plan = {
            "queue": qn,
            "reconcile_id": reconcile_id,
            "total_open": total_open,
            "claimable_depth": claimable_depth,
            "desired": desired,
            "eligible_before": before_count,
            "eligible_after": actual,
            "released_worker_ids": [
                str(row.get("worker_id") or "") for row in released_rows
            ],
            "release_ids": [
                str(row.get("_release_id") or "") for row in released_rows
            ],
            "unclaimed_work": max(0, claimable_depth - actual),
            "deficit": max(0, desired - actual),
            "requested": requested,
            "replacement_slots": replacement_slots,
            "base_cause": base_cause,
            "cause": (
                "release_replacement" if released_rows else base_cause
            ),
            "zero_spawn_reason": zero_spawn_reason or "none",
        }
        result["spawn_plans"].append(plan)
        planned_queues.add(qn)
        plan_detail = _spawn_plan_summary(plan) + " " + _audit_detail(
                reconcile_id=plan["reconcile_id"],
                queue=plan["queue"],
                total_open=plan["total_open"],
                claimable_depth=plan["claimable_depth"],
                desired=plan["desired"],
                eligible_before=plan["eligible_before"],
                eligible_after=plan["eligible_after"],
                released_worker_ids=plan["released_worker_ids"],
                release_ids=plan["release_ids"],
                unclaimed_work=plan["unclaimed_work"],
                deficit=plan["deficit"],
                requested=plan["requested"],
                cause=plan["cause"],
                base_cause=plan["base_cause"],
                replacement_slots=plan["replacement_slots"],
                zero_spawn_reason=plan["zero_spawn_reason"],
            )
        plan["logged"] = _q._log(
            "SPAWN_PLAN", plan_detail, queue=plan["queue"]
        )
        if not plan["logged"]:
            # One immediate retry handles a transient append race without
            # delaying the reconcile loop.
            plan["logged"] = _q._log(
                "SPAWN_PLAN", plan_detail, queue=plan["queue"]
            )
        for released_index, released_row in enumerate(released_rows):
            worker_id = str(released_row.get("worker_id") or "")
            if not worker_id:
                continue
            if plan["logged"]:
                _patch_worker_audit_state(
                    worker_id, remove=["spawn_plan_pending"]
                )
            else:
                _patch_worker_audit_state(
                    worker_id,
                    updates={
                        "spawn_plan_pending": {
                            "replacement": (
                                released_index < plan["replacement_slots"]
                            ),
                            "base_cause": plan["base_cause"],
                        }
                    },
                )
        if not plan["logged"]:
            print(
                f"[watchtower] failed to log SPAWN_PLAN for {qn}",
                file=sys.stderr,
            )
        return plan

    def _annotate_spawn_records(
        records: List[Dict[str, Any]],
        plan: Dict[str, Any],
        spawn_reason: str,
    ) -> None:
        released_rows = released_by_q.get(plan["queue"], [])
        for fallback_index, rec in enumerate(records):
            spawn_index = int(rec.get("_spawn_index", fallback_index))
            is_replacement = spawn_index < int(plan["replacement_slots"])
            if is_replacement and released_rows:
                related = released_rows[min(spawn_index, len(released_rows) - 1)]
                cause = "release_replacement"
                release_ids = [str(related.get("_release_id") or "")]
                previous_worker_ids = [str(related.get("worker_id") or "")]
            else:
                cause = plan["base_cause"]
                release_ids = []
                previous_worker_ids = []
            rec["spawn_reason"] = spawn_reason
            rec["_reconcile_id"] = reconcile_id
            rec["_spawn_cause"] = cause
            rec["_related_release_ids"] = release_ids
            rec["_previous_worker_ids"] = previous_worker_ids

    # A queue can have real, visible-in-`wt status` tickets yet no entry in
    # queue-config.json (its very first ticket was filed before it was ever
    # `wt drain on`-ed, or filed through a path that never called
    # queue.enqueue()'s own backfill). Such a queue is invisible to the loop
    # below -- not even into `skipped` -- so a manual ▶ run on it silently
    # no-ops forever, surfacing only the generic "no live worker accepted
    # and none spawned" with no hint the real cause is "never registered"
    # (WT-131). Backfill a (default auto_drain=off, so no staffing-behavior
    # change) entry for every project seen above; auto_drain stays off, so
    # this only makes the queue visible to the manual-run path, not to
    # automatic spawning.
    try:
        if config.ensure_entries(_total_open_by_q.keys()):
            all_cfg = config.all_queues()
    except Exception:
        pass

    loop_queues = set(all_cfg) | set(released_by_q)
    loop_queues &= {staff_queue}
    for q_name in sorted(loop_queues):
        if config.is_tracker(q_name):
            result["skipped"].append({"queue": q_name, "reason": "tracker queue"})
            continue
        if not dry_run:
            unpark_reason = _maybe_auto_unpark(q_name)
            if unpark_reason:
                result["unparked"].append(
                    {"queue": q_name, "reason": unpark_reason})
        auto = config.auto_drain(q_name)
        desired = config.desired_workers(q_name) if auto else 0
        manual_run = False
        def audit_eligibility(depth, total, reason):
            # Observation only: an audit failure must never strand work.
            try:
                from . import dispatch_audit
                dispatch_audit.record(
                    q_name, items=_open_items_by_q.get(q_name, []),
                    depth=depth, total_open=total,
                    health=health_by_queue.get(q_name, {}),
                    live=len(live_by_queue.get(q_name, [])), desired=desired,
                    reconcile_id=reconcile_id, scoped=bool(only_queue),
                    reason=reason, dry_run=dry_run,
                )
            except Exception as audit_error:
                print(f"[watchtower] eligibility audit failed for {q_name}: "
                      f"{type(audit_error).__name__}", file=sys.stderr)

        timing = (_startup_timing(q_name, "staffing_depth")
                  if only_queue and not dry_run else nullcontext())
        try:
            with timing:
                if auto:
                    depth, total_open = _claimable_depth(q_name)
                else:
                    # auto_drain=off means "no *automatic* work" -- it is not a veto
                    # on a run a human explicitly asked for. Without this the ▶
                    # button is a dead end: the ticket is marked run_requested and
                    # then nothing ever spawns for it. Only the requested tickets
                    # count as depth here, so the rest of the backlog stays parked.
                    depth = _manual_depth(q_name)
                    total_open = _total_open_by_q.get(q_name, 0)
                    manual_run = depth > 0
        except Exception as exc:  # A remote queue must not abort every queue.
            audit_eligibility(None, _total_open_by_q.get(q_name, 0),
                              f"depth_lookup_failed:{type(exc).__name__}")
            result["skipped"].append(
                {
                    "queue": q_name,
                    "reason": (
                        "depth lookup failed: "
                        f"{type(exc).__name__}: {exc}"
                    ),
                }
            )
            if released_by_q.get(q_name):
                _record_spawn_plan(
                    q_name,
                    total_open=_total_open_by_q.get(q_name, 0),
                    claimable_depth=0,
                    desired=desired,
                    actual=len(live_by_queue.get(q_name, [])),
                    requested=0,
                    manual_run=manual_run,
                    zero_spawn_reason="depth_lookup_failed",
                )
            continue
        if not auto:
            if not manual_run:
                result["skipped"].append({"queue": q_name, "reason": "auto_drain=off"})
                if released_by_q.get(q_name):
                    _record_spawn_plan(
                        q_name,
                        total_open=total_open,
                        claimable_depth=depth,
                        desired=desired,
                        actual=len(live_by_queue.get(q_name, [])),
                        requested=0,
                        manual_run=False,
                        zero_spawn_reason="auto_drain_off",
                    )
                continue
            # A drain-off queue has no worker budget of its own (desired is
            # forced to 0 above), so requested runs need one to spawn into.
            # Keeping the queue's own desired_workers as the floor is what makes
            # three ▶ presses run serially, in order, instead of at once.
            desired = max(config.desired_workers(q_name), 1)
        if depth == 0:
            # Distinguish "truly empty" from "only non-claimable items
            # remain", and say WHICH gate was observed to hold each one back
            # rather than asserting a cause (see _zero_claimable_reason).
            reason = (_zero_claimable_reason(q_name, total_open, bool(auto))
                      if total_open > 0 else "depth=0")
            audit_eligibility(depth, total_open, reason)
            result["skipped"].append({"queue": q_name, "reason": reason})
            if released_by_q.get(q_name):
                _record_spawn_plan(
                    q_name,
                    total_open=total_open,
                    claimable_depth=depth,
                    desired=desired,
                    actual=len(live_by_queue.get(q_name, [])),
                    requested=0,
                    manual_run=manual_run,
                    zero_spawn_reason="no_claimable_work",
                )
            # Wind-down is NOT decided here. Counting only `open` on a drained
            # queue is a bet on the future: the instant a worker claims the last
            # ticket it flips open->in_progress, depth reads 0, and STOPping the
            # busy worker is premature. The surplus/idle decision is made at
            # claim time (cmd_claim, live>desired) when the real current state is
            # known, and graceful release is the idle safety net.
            continue
        audit_eligibility(depth, total_open, "eligible_work")
        # Keep single-ticket workers visible for claim recovery, but they
        # cannot claim unrelated work or fill a drain slot (OPS-2016).
        live = [w for w in live_by_queue.get(q_name, []) if not w.get("ref")]
        actual = len(live)
        blocked_ids_here = blocked_worker_ids.get(q_name, set())
        busy_ids_here = busy_worker_ids.get(q_name, set())
        blocked_only = [
            w for w in live
            if str(w.get("worker_id") or "") in blocked_ids_here
            and str(w.get("worker_id") or "") not in busy_ids_here
        ]
        # A blocked-only worker that's still reachable (CLIENT-CHAT-21) can be
        # woken to retry `wt claim` instead of a second worker spawning into
        # the same budget slot -- so it still counts toward `staffed` below,
        # same as before this split existed. One that can't be reached (no
        # FIFO channel, or past the release ceiling and about to be reclaimed
        # anyway) can't cover the budget, so it's excluded exactly like the
        # old unconditional blocked_count did.
        wakeable_blocked = [w for w in blocked_only if _worker_wakeable(w)]
        unwakeable_blocked = [w for w in blocked_only if not _worker_wakeable(w)]
        blocked_count = len(unwakeable_blocked)
        # Blocked workers don't do dispatch work, so they shouldn't consume the
        # queue's spawn budget -- `staffed` is what actually gates spawn/surplus
        # decisions below, while `actual` (raw live count) stays around for
        # logging and the nudge/stuck check, which cares about real processes.
        # A worker that holds a blocked ticket but is *also* actively working
        # an in_progress one isn't idle, so it stays out of blocked_count.
        # WT-28: an idle worker retaining a parked ticket is waiting for its
        # answer, not draining; it must not consume the spawn budget either.
        retained_here = [
            w for w in live
            if str(w.get("worker_id") or "") in retained_parked
            and str(w.get("worker_id") or "") not in busy_ids_here
            and w not in unwakeable_blocked
        ]
        # Idle-but-alive workers with no claim (wedged, errored mid-session)
        # were still counted as staffed until idle release reaped them an
        # hour later, so claimable work sat with no worker spawned for it.
        stale_idle = [
            w for w in live
            if str(w.get("worker_id") or "") not in busy_ids_here
            and w not in unwakeable_blocked
            and w not in retained_here
            and _worker_idle_s(w) >= STALE_IDLE_S
        ]
        staffed = actual - blocked_count - len(retained_here) - len(stale_idle)
        blocked_note = f", {blocked_count} blocked" if blocked_count else ""
        if stale_idle:
            blocked_note += f", {len(stale_idle)} stale-idle"

        if not dry_run and depth > 0 and wakeable_blocked:
            _maybe_wake_blocked_workers(q_name, wakeable_blocked)

        # A queue can be fully staffed (actual > 0) yet show zero progress --
        # e.g. every live worker's last turn errored out on a transient API or
        # connectivity fault and it's sitting idle mid-session rather than
        # crashed (a crash is caught by the reap+requeue pass above, which
        # frees the slot for a fresh spawn). Detect via the queue's own stuck
        # ground truth (no ticket closed in stuck_minutes despite claimable
        # work) and nudge the live worker(s) to retry/continue -- unless every
        # live worker just started (startup grace, WT-101): a ticket that sat
        # unclaimed for a while reads `stuck` the moment it's staffed, before
        # the fresh worker has had any chance to run its first `wt claim`.
        if (not dry_run and actual > 0
                and (health_by_queue.get(q_name) or {}).get("stuck")
                and not _all_workers_within_startup_grace(live)):
            held = busy_ids_here | blocked_ids_here
            claimed_claude = {w.get("worker_id") for w in live
                              if w.get("engine") == "claude" and w.get("worker_id") in held}
            _maybe_nudge_stuck_queue(q_name, actual, claimed_claude=claimed_claude)
        elif (not dry_run and depth > 0 and q_name not in requeued_queues
                and not _all_workers_within_startup_grace(live)):
            # Claimable work, nobody mid-nudge: wake idle workers (a ticket
            # filed inside grace_s got no nudge at filing time).
            _renudge_idle_workers(
                q_name, live, busy_ids_here | blocked_ids_here, depth=depth,
                depth_fn=((lambda qn=q_name: _claimable_depth(qn)[0])
                          if auto else None))

        # One bounded overflow slot for a ready Eve request when every
        # configured drain slot is mid-claim. A starting worker is already
        # capacity. Keep the normal pacing, placement and fleet limits.
        if (auto and desired > 0 and staffed == desired
                and sum(w.get("worker_id") in busy_ids_here for w in live) == staffed
                and any(_q.eve_request(it) for it in _open_items_by_q.get(q_name, ()))
                and _q.count_claimable(project=q_name, item_types=config.claim_types(q_name) or None,
                                       worker_model=config.queue_model_id(q_name), eve_only=True)):
            desired += 1
        if staffed < desired:
            # Never spawn more workers than unclaimed tickets. Don't assume a live
            # worker will fail to claim: cap at (depth - staffed) to avoid overspawning
            # while workers are still claiming. E.g., 1 ticket + 1 live worker should
            # spawn 0 more, not 1. Blocked workers are excluded from `staffed` (see
            # above) so one ticket parked on a human question can't by itself starve
            # every other claimable ticket in the queue.
            # Only IDLE staffed workers can take a claimable ticket now; one
            # mid-ticket (holding an in_progress claim) won't look at the queue
            # until it finishes, which can be an hour. Counting it against
            # depth left a 2-worker queue running one worker with a claimable
            # ticket waiting (BYM-FUTURE-2407/2408).
            idle_staffed = sum(
                1 for w in live
                if str(w.get("worker_id") or "") not in busy_ids_here
                and w not in unwakeable_blocked
                and w not in retained_here
                and w not in stale_idle
            )
            to_spawn = min(desired - staffed, max(0, depth - idle_staffed))
            plan = _record_spawn_plan(
                q_name,
                total_open=total_open,
                claimable_depth=depth,
                desired=desired,
                actual=actual,
                requested=to_spawn,
                manual_run=manual_run,
                zero_spawn_reason=(
                    "live_workers_cover_claimable_work" if to_spawn == 0 else ""
                ),
            )
            if (
                not plan["logged"]
                and (
                    plan["replacement_slots"] > 0
                    or plan["base_cause"]
                    not in {"initial_staffing", "dead_worker_recovery"}
                )
            ):
                result["skipped"].append(
                    {
                        "queue": q_name,
                        "reason": (
                            "spawn deferred: SPAWN_PLAN audit append failed"
                        ),
                    }
                )
                continue
            from . import queue as _q
            repo_path = config.repo_path(q_name)
            if not repo_path:
                peeked = _q.peek_next(
                    project=q_name, worker_model=config.queue_model_id(q_name),
                )
                repo_path = (peeked or {}).get("repo_path", "")
            engine = config.engine(q_name)
            # A fallback engine is a launch-time substitution only
            # (WATCHTOWER-30): the queue's stored engine/model are the user's
            # and stay put, so once the preferred engine's cooldown ends the
            # next tick tries it again.
            launch_engine = engine
            launch_model = ""
            substitute_note = ""
            cooldown = (
                None if dry_run else active_launch_failure_cooldown(q_name, engine)
            )
            if cooldown:
                until = cooldown.get("cooldown_until_human", "later")
                reason = cooldown.get("reason", "recent worker launch failure")
                substitute = _launch_substitute(q_name, engine)
                if not substitute:
                    skip_reason = f"launch cooldown until {until} — {reason}"
                    result["skipped"].append(
                        {"queue": q_name, "reason": skip_reason}
                    )
                    hint = (
                        _no_fallback_hint()
                        if config.fallback_to_default_worker(q_name)
                        else "fallback to the default worker is off for this queue"
                    )
                    _q._log(
                        "SPAWN_SKIP",
                        f"spawn of {to_spawn} blocked: {engine} is cooling down "
                        f"until {until} ({reason}); {hint} | "
                        + _audit_detail(
                            reconcile_id=reconcile_id, queue=q_name,
                            engine=engine, requested=to_spawn,
                            cooldown_until=until,
                            fallback_to_default_worker=config.fallback_to_default_worker(q_name),
                        ),
                        queue=q_name,
                    )
                    continue
                launch_engine = substitute
                launch_model = config.fallback_model(substitute)
                substitute_note = (
                    f"; fallback from {engine} ({reason}) until {until}"
                )
                result["fallbacks"].append({
                    "queue": q_name,
                    "from_engine": engine,
                    "to_engine": substitute,
                    "reason": reason,
                })
            launch_effort: Dict[str, str] = {}
            if not cooldown and not dry_run:
                # Headroom-aware dispatch (31K B25, opt-in): proactively
                # launch on the engine whose quota expires soonest instead of
                # waiting for the queue engine to hit its usage wall.
                choice = headroom_launch_choice(q_name)
                if choice:
                    launch_engine = choice["engine"]
                    launch_model = choice["model"]
                    launch_effort = {"effort": choice["effort"]}
                    substitute_note = (
                        f"; headroom dispatch {engine}->{launch_engine} "
                        f"({choice['reason']})"
                    )
                    result["fallbacks"].append({
                        "queue": q_name,
                        "from_engine": engine,
                        "to_engine": launch_engine,
                        "reason": choice["reason"],
                        "kind": "headroom",
                    })
                    _q._log(
                        "HEADROOM_DISPATCH",
                        f"launching {q_name} on {launch_engine} instead of "
                        f"{engine}: {choice['reason']} | "
                        + _audit_detail(
                            reconcile_id=reconcile_id, queue=q_name,
                            engine=engine, launch_engine=launch_engine,
                            requested=to_spawn,
                        ),
                        queue=q_name,
                    )
            elif launch_engine != engine:
                launch_effort = {
                    "effort": config.fallback_effort(q_name, launch_engine)
                }
            if not dry_run:
                # WT-126: fleet-wide cold-start pacing; the next pass resumes.
                from . import spawn_pacing
                admitted, deferred = spawn_pacing.admit(
                    q_name, to_spawn, manual=manual_run,
                    unstaffed=staffed == 0,
                    client=staffed == 0 and _q.count_claimable(
                        project=q_name, item_types=config.claim_types(q_name) or None,
                        worker_model=config.queue_model_id(q_name), client_only=True) > 0)
                if deferred:
                    _q._log(
                        "SPAWN_DEFERRED",
                        f"spawning {admitted} of {to_spawn}: {deferred['reason']}; "
                        "the next reconcile pass retries | "
                        + _audit_detail(
                            reconcile_id=reconcile_id, queue=q_name,
                            requested=to_spawn, admitted=admitted,
                            **{k: v for k, v in deferred.items() if k != "reason"},
                        ),
                        queue=q_name,
                    )
                    result["skipped"].append({
                        "queue": q_name,
                        "reason": f"spawn deferred: {deferred['reason']}",
                    })
                if not admitted:
                    continue
                to_spawn = admitted
            launch_failed: List[Dict[str, Any]] = []
            spawned = spawn_workers(
                q_name, n=to_spawn, engine=launch_engine, model=launch_model,
                inherit_queue_model=launch_engine == engine,
                **launch_effort,
                repo_path=repo_path, dry_run=dry_run,
                launch_failures=launch_failed,
                # On a drain-off queue the worker exists only for the tickets
                # that were asked for. The GitHub backend already refuses to
                # claim anything else there; the file backend has no such gate,
                # so say it in the goal rather than let the worker drain a
                # backlog its owner deliberately parked.
                extra_instructions=(
                    _MANUAL_RUN_INSTRUCTIONS.format(queue=q_name) if manual_run else ""
                ),
            )
            # Why this spawn happened: open depth + how short of desired we were.
            unclaimed = max(0, depth - staffed)
            counted = "requested to run" if manual_run else "open"
            spawn_reason = (
                f"{depth} {counted}, {staffed} staffed < {desired} desired "
                f"({actual} live{blocked_note}), {unclaimed} unclaimed, spawn {to_spawn}"
                f"{substitute_note}"
            )
            _annotate_spawn_records(spawned, plan, spawn_reason)
            _annotate_spawn_records(launch_failed, plan, spawn_reason)
            swap_failures = [
                rec for rec in launch_failed if _warrants_engine_swap(rec)
            ]
            swap_cause = (
                str(swap_failures[0].get("reason") or "repeated launch failure")
                if swap_failures
                else ""
            )
            attempted_engines = {engine, launch_engine}
            fallback = (
                _launch_substitute(q_name, engine, attempted=attempted_engines)
                if swap_failures and not dry_run
                else ""
            )
            while fallback:
                attempted_engines.add(fallback)
                fallback_model = config.fallback_model(fallback)
                fallback_reason = f"fallback from {engine} ({swap_cause})"
                fallback_failures: List[Dict[str, Any]] = []
                failed_indices = [
                    int(rec.get("_spawn_index", index))
                    for index, rec in enumerate(swap_failures)
                ]
                fallback_spawned = spawn_workers(
                    q_name, n=len(failed_indices), engine=fallback,
                    model=fallback_model, inherit_queue_model=False,
                    effort=config.fallback_effort(q_name, fallback),
                    repo_path=repo_path, dry_run=False,
                    launch_failures=fallback_failures,
                    extra_instructions=(
                        _MANUAL_RUN_INSTRUCTIONS.format(queue=q_name)
                        if manual_run else ""
                    ),
                )
                for rec in fallback_spawned + fallback_failures:
                    local_index = int(rec.get("_spawn_index", 0))
                    if local_index < len(failed_indices):
                        rec["_spawn_index"] = failed_indices[local_index]
                _annotate_spawn_records(
                    fallback_spawned,
                    plan,
                    f"{spawn_reason}; {fallback_reason}",
                )
                _annotate_spawn_records(
                    fallback_failures,
                    plan,
                    f"{spawn_reason}; {fallback_reason}",
                )
                result["fallbacks"].append({
                    "queue": q_name,
                    "from_engine": launch_engine,
                    "to_engine": fallback,
                    "reason": swap_cause,
                })
                spawned.extend(fallback_spawned)
                launch_failed.extend(fallback_failures)
                launch_engine = fallback
                swap_failures = [rec for rec in fallback_failures
                                 if _warrants_engine_swap(rec)]
                swap_cause = (str(swap_failures[0].get("reason") or "launch failure")
                              if swap_failures else "")
                fallback = (_launch_substitute(q_name, engine, attempted=attempted_engines)
                            if swap_failures else "")
            if swap_failures and not dry_run:
                # No engine left to fall back to. A cooldown alone would keep
                # this queue in a spawn-then-die loop for as long as the
                # breakage lasts (5 days on hermes INTAKE), so park it: the
                # ticket filed by the streak alert says why, and `wt drain on`
                # is the deliberate act that resumes it once the engine is
                # fixed. Only repeated failures park -- a one-off usage limit
                # with no fallback is what the cooldown is for.
                repeated = [
                    rec for rec in swap_failures
                    if int(rec.get("consecutive") or 0)
                    >= _LAUNCH_FAILURE_ALERT_STREAK
                ]
                if repeated and config.auto_drain(q_name):
                    config.set_auto_drain(
                        q_name, False,
                        source=f"auto-park (launch failures: {launch_engine})",
                        auto_parked={
                            "engine": engine,
                            "engines": sorted(e for e in attempted_engines if e),
                            "at": _iso_from_epoch(time.time()),
                            "reason": swap_cause,
                        },
                    )
                    why_not = (
                        _no_fallback_hint()
                        if config.fallback_to_default_worker(q_name)
                        else "fallback to the CCC default worker is off for "
                        "this queue"
                    )
                    park_reason = (
                        f"parked: {launch_engine} keeps failing at launch "
                        f"({swap_cause}) and {why_not} "
                        f"— resumes by itself when the queue's engine changes "
                        f"or the cooldown ends, or run `wt drain on {q_name}`"
                    )
                    result["parked"].append(
                        {"queue": q_name, "engine": launch_engine,
                         "reason": swap_cause}
                    )
                    result["skipped"].append(
                        {"queue": q_name, "reason": park_reason}
                    )
                    try:
                        from watchtower.queue import _log
                        _log("QUEUE_PARKED", park_reason, queue=q_name)
                    except Exception:
                        pass
            result["spawned"].extend(spawned)
            result["launch_failed"].extend(launch_failed)
        elif staffed > desired:
            # Surplus is NOT wound down here. A worker discovers it is surplus at
            # claim time (cmd_claim: nothing claimable AND live>desired) and exits
            # itself; graceful release handles the persistently-idle case. The
            # reconciler no longer pushes a speculative STOP based on a momentary
            # count.
            result["skipped"].append(
                {"queue": q_name,
                 "reason": (
                     f"surplus ({staffed}>{desired}) — resolved at claim/release "
                     f"({actual} live{blocked_note})"
                 )}
            )
            if released_by_q.get(q_name):
                _record_spawn_plan(
                    q_name,
                    total_open=total_open,
                    claimable_depth=depth,
                    desired=desired,
                    actual=actual,
                    requested=0,
                    manual_run=manual_run,
                    zero_spawn_reason="surplus_staffing_after_release",
                )
        else:
            result["skipped"].append(
                {"queue": q_name,
                 "reason": f"staffed={staffed}==desired={desired} ({actual} live{blocked_note})"}
            )
            if released_by_q.get(q_name):
                _record_spawn_plan(
                    q_name,
                    total_open=total_open,
                    claimable_depth=depth,
                    desired=desired,
                    actual=actual,
                    requested=0,
                    manual_run=manual_run,
                    zero_spawn_reason="staffing_sufficient_after_release",
                )


def _log_reconcile_result(result, reconcile_id):
    """Emit each launch/requeue once, after all queues have been considered."""
    # Log the reconcile event to the unified activity log via queue._log().
    try:
        from watchtower.queue import _log
        for w in result.get("spawned", []):
            wid = w.get("worker_id", "?")
            q = w.get("queue", "?")
            pid = w.get("pid", "?")
            reason = w.get("spawn_reason", "")
            eng = w.get("engine", "claude")
            mdl = w.get("model", "")
            engine_label = f"{eng}:{mdl}" if mdl else eng
            if w.get("dry_run"):
                legacy = f"{wid} (dry-run; no process started) [{engine_label}]"
                if reason:
                    legacy += f" — plan: {reason}"
            else:
                legacy = f"{wid} (pid {pid}) [{engine_label}]"
                if reason:
                    legacy += f" — {reason}"
            detail = _audit_detail(
                worker_id=wid,
                reconcile_id=w.get("_reconcile_id") or reconcile_id,
                queue=q,
                cause=w.get("_spawn_cause") or "initial_staffing",
                release_ids=w.get("_related_release_ids") or [],
                previous_worker_ids=w.get("_previous_worker_ids") or [],
                detail=legacy,
            )
            _log("SPAWN", detail, queue=q)
        for failure in result.get("launch_failed", []):
            _log(
                "SPAWN_FAIL",
                _audit_detail(
                    worker_id=failure.get("worker_id") or "missing",
                    reconcile_id=(
                        failure.get("_reconcile_id") or reconcile_id
                    ),
                    queue=failure.get("queue") or "missing",
                    cause=(
                        failure.get("_spawn_cause") or "initial_staffing"
                    ),
                    release_ids=(
                        failure.get("_related_release_ids") or []
                    ),
                    previous_worker_ids=(
                        failure.get("_previous_worker_ids") or []
                    ),
                    reason=failure.get("reason") or "unknown",
                    cooldown_until=(
                        failure.get("cooldown_until_human") or "missing"
                    ),
                ),
                queue=failure.get("queue") or "",
            )
        for w in result.get("stopped", []):
            wid = w.get("worker_id", w) if isinstance(w, dict) else w
            q = (w.get("queue", "") if isinstance(w, dict) else "")
            reason = (w.get("reason", "") if isinstance(w, dict) else "")
            _log("STOP", str(wid) + (f" — {reason}" if reason else ""), queue=q)
        for entry in result.get("requeued", []):
            ref = _requeue_ref(entry)
            reason = (entry.get("reason") if isinstance(entry, dict) else "") or "worker gone"
            q = ref.rsplit("-", 1)[0] if "-" in ref else ""
            _log("REQUEUE", f"{ref} — {reason}, reopened for re-drain", queue=q)
        for fallback in result.get("fallbacks", []):
            if fallback.get("kind") == "headroom":
                continue  # proactive, already logged as HEADROOM_DISPATCH; nothing failed
            _log(
                "FALLBACK",
                f"{fallback.get('from_engine')} launch failed "
                f"({fallback.get('reason') or 'unknown reason'}) — this launch "
                f"used {fallback.get('to_engine')}; queue engine unchanged",
                queue=fallback.get("queue", ""),
            )
    except Exception:
        pass

    return result


def spawn_workers(
    queue: str,
    n: int = 1,
    engine: str = "claude",
    *,
    repo_path: str = "",
    model: str = "",
    extra_instructions: str = "",
    kind: str = "",
    dry_run: bool = False,
    launch_failures: Optional[List[Dict[str, Any]]] = None,
    inherit_queue_model: bool = True,
    effort: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """Launch ``n`` worker subprocesses draining ``queue``.

    ``repo_path`` is the tree the workers operate in (defaults to the current
    working directory) — it becomes the subprocess ``cwd`` and is injected into
    the drain goal. Each worker's stdout+stderr go to
    ``~/.watchtower/logs/<worker_id>.log`` so a dead worker leaves a trail
    instead of vanishing into ``/dev/null``. Returns records (with ``pid``).
    ``dry_run`` builds + records the command without spawning (tests).

    ``extra_instructions`` is appended to the drain goal (bespoke spawns that
    need dispatcher guidance beyond the standard drain contract). ``kind``
    tags the worker record (e.g. ``"bespoke"`` for one-off custom spawns) so
    dashboards can tell them from reconciler-spawned drain workers.

    ``inherit_queue_model=False`` keeps an empty ``model`` empty (the engine's
    own default) instead of reading the queue's configured model -- for a
    worker substituted onto a different engine than the queue's own.
    """
    from . import config
    from .startup_check import LOCAL_STARTUP_QUEUES
    config.require_work_queue(queue)
    preclaim_queues = (*LOCAL_STARTUP_QUEUES, "OPS") if engine == "grok" else LOCAL_STARTUP_QUEUES
    preclaim = (
        engine in ("codex", "grok")
        and queue.upper() in preclaim_queues
        and not (kind or extra_instructions)
        and config.backend(queue) == "file"
    )
    agy_account = antigravity_accounts.worker_account() if engine == "antigravity" else ""
    repo_path = repo_path or os.getcwd()
    if not model and inherit_queue_model:
        from . import config
        model = config.model(queue)
    from . import config
    effort = config.effort(queue) if effort is None else effort
    if _is_fable_model(model):
        import sys
        print(
            f"[watchtower] warning: refusing fable model {model!r} for {queue} worker"
            " — not a coding model; falling back to CLI default",
            file=sys.stderr, flush=True,
        )
        model = ""
    effort = _launch_effort(queue, engine, model, effort)
    log_dir = WORKERS_FILE.parent / "logs"
    spawned: List[Dict[str, Any]] = []
    for spawn_index in range(n):
        worker_id = f"{queue.lower()}-{uuid.uuid4().hex[:8]}"
        goal = drain_goal(
            queue, worker_id, repo_path, engine=engine,
            extra_instructions=extra_instructions,
        )
        try:
            argv = build_drain_command(
                queue, engine, worker_id, repo_path, model, goal=goal, effort=effort,
                antigravity_account_id=agy_account,
                preclaim=preclaim,
            )
        except CodexSandboxError as e:
            # WT-61: fail closed -- never fall back to danger-full-access.
            log_dir.mkdir(parents=True, exist_ok=True)
            log_path = log_dir / f"{worker_id}.log"
            with open(log_path, "ab") as logf:
                logf.write(f"LAUNCH FAILED: sandbox policy: {e}\n".encode("utf-8"))
            failure = _record_launch_failure(
                queue=queue, engine=engine, worker_id=worker_id, pid=0,
                log_path=log_path, reason=f"sandbox policy: {e}", model=model,
            )
            failure["_spawn_index"] = spawn_index
            if launch_failures is not None:
                launch_failures.append(failure)
            continue
        logical_bin = _ENGINE_BIN.get(engine, engine)
        if argv and argv[0] == logical_bin:
            resolved_bin = _resolve_engine_bin(engine)
            if resolved_bin:
                argv = [resolved_bin] + argv[1:]
        if dry_run:
            rec = {
                "worker_id": worker_id,
                "pid": 0,
                "queue": queue,
                "engine": engine,
                "repo_path": repo_path,
                "argv": argv,
                "dry_run": True,
                "_spawn_index": spawn_index,
            }
            if agy_account:
                rec["antigravity_account_id"] = agy_account
            if model:
                rec["model"] = model
            if effort:
                rec["effort"] = effort
            if kind:
                rec["kind"] = kind
            spawned.append(rec)
            continue
        log_dir.mkdir(parents=True, exist_ok=True)
        log_path = log_dir / f"{worker_id}.log"
        # Popen(cwd=...) raises a bare OSError indistinguishable from "the
        # engine binary itself is missing" -- precheck so a bad repo_path is
        # reported as the broken thing instead of sending the operator to
        # reinstall a CLI that's fine.
        if not os.path.isdir(repo_path):
            reason = f"repo_path not found: {repo_path}"
            with open(log_path, "ab") as logf:
                logf.write(f"LAUNCH FAILED: {reason}\n".encode("utf-8"))
            failure = _record_launch_failure(
                queue=queue,
                engine=engine,
                worker_id=worker_id,
                pid=0,
                log_path=log_path,
                reason=reason,
                model=model,
            )
            failure["_spawn_index"] = spawn_index
            if launch_failures is not None:
                launch_failures.append(failure)
            continue
        worker_codex_home = _codex_spawn_home(engine)
        if agy_account:
            antigravity_accounts.bind_pending(str(log_path), agy_account)
        logf = open(log_path, "ab")
        # claude workers get a stream-json FIFO stdin so they stay live and
        # pushable; one-shot engines (codex exec, kimi -p) keep the goal in
        # argv + DEVNULL.
        fifo_path = None
        child_stdin_fd = None
        if engine not in _ONE_SHOT_ENGINES:
            fifo_path, child_stdin_fd = _make_stdin_fifo(log_path)
        stdin_arg = child_stdin_fd if child_stdin_fd is not None else subprocess.DEVNULL
        proc = None
        popen_error = None
        try:
            proc = subprocess.Popen(
                argv,
                stdin=stdin_arg,
                stdout=logf,
                stderr=subprocess.STDOUT,
                start_new_session=True,
                cwd=repo_path,
                env=_spawn_env(worker_id, role="worker", codex_home=worker_codex_home,
                           antigravity_account_id=agy_account, queue=queue, engine=engine),
            )
        except OSError as e:
            popen_error = e
            try:
                logf.write(f"LAUNCH FAILED: {e}\n".encode("utf-8"))
                logf.flush()
            except OSError:
                pass
        finally:
            logf.close()  # the child holds its own dup'd fd
            # The child inherited a dup of the RDWR fd as its stdin; the parent's
            # copy is no longer needed (the child's keeps the FIFO from EOF).
            _close_fd_quiet(child_stdin_fd)
        if popen_error is not None or proc is None:
            _unlink_path_quiet(fifo_path)
            reason = f"engine executable unavailable: {popen_error}"
            failure = _record_launch_failure(
                queue=queue,
                engine=engine,
                worker_id=worker_id,
                pid=0,
                log_path=log_path,
                reason=reason,
                model=model,
            )
            failure["_spawn_index"] = spawn_index
            if launch_failures is not None:
                launch_failures.append(failure)
            continue
        # Leave the filer's cgroup before anything else. A oneshot that
        # called wt add exits as soon as this function returns, and its
        # default KillMode=control-group would signal this process before
        # the first claim (OPS-1759).
        _protect_spawned_worker_cgroup(proc.pid, worker_id, queue)
        # SPAWN is emitted only after observation (and, for a fleet pass,
        # after staffing other queues). Record actual process creation too,
        # otherwise those audit timestamps misrepresent enqueue-to-start.
        from .queue import _log
        _log("SPAWN_START", _audit_detail(
            worker_id=worker_id, pid=proc.pid, engine=engine,
            model=model, started_at=datetime.now(timezone.utc).isoformat(),
        ), queue=queue)
        # Deliver the drain goal as the first stream-json user message. The
        # child's inherited RDWR fd is already a reader, so the open succeeds;
        # a goal larger than the FIFO buffer blocks until the engine starts
        # reading stdin (after its startup hooks), hence the long deadline.
        if fifo_path is not None:
            if not write_to_worker_fifo(fifo_path, goal, engine=engine,
                                        timeout_s=_goal_write_timeout_s()):
                # FIFO write failed -> the worker never got its task. Kill it so
                # we don't leave a stuck, goal-less process behind.
                try:
                    os.kill(proc.pid, 15)
                except OSError:
                    pass
                _close_fd_quiet(None)
        failure = _wait_for_immediate_launch_failure(
            proc,
            queue=queue,
            engine=engine,
            worker_id=worker_id,
            log_path=log_path,
            model=model,
        )
        if failure is not None:
            _unlink_path_quiet(fifo_path)
            failure["_spawn_index"] = spawn_index
            if launch_failures is not None:
                launch_failures.append(failure)
            continue
        rec = record_worker(
            proc.pid, queue, engine, worker_id, repo_path, str(log_path),
            fifo=fifo_path or "", model=model, kind=kind, codex_home=worker_codex_home,
            antigravity_account_id=agy_account,
        )
        if fifo_path:  # other engines exit on their own
            watch_unserviced_worker(worker_id)
        rec["argv"] = argv
        rec["_spawn_index"] = spawn_index
        spawned.append(rec)
    return spawned


def run_once_goal(queue: str, worker_id: str, ref: str, repo_path: str = "") -> str:
    """The bounded, single-ticket goal for a "drain once" spawn (CCC-437):
    claim exactly ``ref``, resolve it, then stop -- no re-poll drain loop."""
    from . import config
    goal = RUN_ONCE_GOAL_TEMPLATE.format(
        queue=queue, worker_id=worker_id, ref=ref, repo=repo_path or os.getcwd(),
    )
    if config.product_gate(queue):
        goal += PRODUCT_GATE_CONTRACT.format(worker_id=worker_id)
    return goal


def spawn_run_once_worker(
    queue: str, ref: str, *, repo_path: str = "", engine: str = "", model: str = "",
) -> Dict[str, Any]:
    """Spawn exactly one worker scoped to a single ticket.

    CCC-437's per-row "drain once" play button on non-auto-drain queue rows.
    Unlike ``spawn_workers``/``dispatch_after_enqueue``, this deliberately
    ignores ``config.auto_drain`` -- a one-click action on a backlog queue is
    the whole point (an auto-drain queue already has, or will get, a worker
    for any open ticket, so the caller only offers this button there). The
    spawned worker gets ``run_once_goal`` instead of ``drain_goal``, so it
    exits after this one ticket instead of looping. Reuses the same
    subprocess/FIFO/log-file plumbing as ``spawn_workers`` so the worker is
    tracked in ``workers.json`` like any other.
    """
    from . import config
    config.require_work_queue(queue)
    repo_path = repo_path or config.repo_path(queue) or os.getcwd()
    engine = engine or config.engine(queue) or "claude"
    agy_account = antigravity_accounts.worker_account() if engine == "antigravity" else ""
    if not model:
        model = config.model(queue)
    effort = config.effort(queue)
    if _is_fable_model(model):
        model = ""
    effort = _launch_effort(queue, engine, model, effort)
    worker_id = f"{queue.lower()}-{uuid.uuid4().hex[:8]}"
    goal = run_once_goal(queue, worker_id, ref, repo_path)
    argv = build_drain_command(
        queue, engine, worker_id, repo_path, model, goal=goal, effort=effort,
        antigravity_account_id=agy_account,
    )
    logical_bin = _ENGINE_BIN.get(engine, engine)
    if argv and argv[0] == logical_bin:
        resolved_bin = _resolve_engine_bin(engine)
        if resolved_bin:
            argv = [resolved_bin] + argv[1:]
    log_dir = WORKERS_FILE.parent / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    log_path = log_dir / f"{worker_id}.log"
    worker_codex_home = _codex_spawn_home(engine)
    if agy_account:
        antigravity_accounts.bind_pending(str(log_path), agy_account)
    logf = open(log_path, "ab")
    fifo_path = None
    child_stdin_fd = None
    if engine not in _ONE_SHOT_ENGINES:
        fifo_path, child_stdin_fd = _make_stdin_fifo(log_path)
    stdin_arg = child_stdin_fd if child_stdin_fd is not None else subprocess.DEVNULL
    try:
        proc = subprocess.Popen(
            argv,
            stdin=stdin_arg,
            stdout=logf,
            stderr=subprocess.STDOUT,
            start_new_session=True,
            cwd=repo_path,
            env=_spawn_env(worker_id, role="worker", codex_home=worker_codex_home,
                           antigravity_account_id=agy_account, queue=queue, engine=engine),
        )
    finally:
        logf.close()
        _close_fd_quiet(child_stdin_fd)
    _protect_spawned_worker_cgroup(proc.pid, worker_id, queue)
    if fifo_path is not None:
        if not write_to_worker_fifo(fifo_path, goal, engine=engine,
                                    timeout_s=_goal_write_timeout_s()):
            try:
                os.kill(proc.pid, 15)
            except OSError:
                pass
            _close_fd_quiet(None)
    rec = record_worker(
        proc.pid, queue, engine, worker_id, repo_path, str(log_path),
        fifo=fifo_path or "", model=model, ref=ref, codex_home=worker_codex_home,
        antigravity_account_id=agy_account,
    )
    rec["argv"] = argv
    if effort:
        rec["effort"] = effort
    # WT-103: run-once spawns bypass reconcile(), which is the only other
    # place that writes a SPAWN row -- without this, the "drain once" play
    # button leaves no trace in the activity log at all.
    try:
        from watchtower.queue import _log
        engine_label = f"{engine}:{model}" if model else engine
        _log(
            "SPAWN",
            _audit_detail(
                worker_id=worker_id,
                reconcile_id=f"manual-{uuid.uuid4().hex[:12]}",
                cause="manual_or_run_once",
                release_ids=[],
                previous_worker_ids=[],
                detail=(
                    f"{worker_id} (pid {proc.pid}) [{engine_label}] "
                    f"— run-once for {ref}"
                ),
            ),
            queue=queue,
        )
    except Exception:
        pass
    return rec


# --------------------------------------------------------------- ad-hoc spawns
# `wt spawn` / `wt critique` (WT-100): one-shot agents with an arbitrary goal,
# spawned natively (no CCC dependency) and tracked in workers.json like any
# other worker, but marked kind="adhoc" so queue machinery (reap, reconcile
# nudges) leaves them alone. Reply-to is WT-native: the goal gets a footer
# telling the agent to deliver its report with `wt send <report_to>` -- the
# same delivery path (and outbox fallback) every other WT message uses.

ADHOC_ENGINES = ("claude", "codex", "antigravity", "kimi")
# Linux caps ONE argv string at MAX_ARG_STRLEN (128 KiB): a stage goal that
# inlines a ticket + accepted plan + supplements outgrew it and Popen died with
# E2BIG (OPS-239). Bigger prompts go through a file: on stdin for the engines
# that read their prompt there, as a pointer for the rest.
ADHOC_ARGV_PROMPT_MAX = 96 * 1024
ADHOC_STDIN_ENGINES = ("claude", "codex")

# The footer pipes the report over stdin via a quoted heredoc: a report is
# multi-paragraph markdown full of double quotes, $variables, and `backticks`,
# and putting that inside "..." on a shell command line breaks (quote ends the
# string, $ and ` expand). <<'WT_REPORT' disables all expansion.
ADHOC_REPORT_FOOTER = (
    "\n\nWHEN DONE: deliver your full findings (the complete report text, not "
    "a pointer to a file or session) back to your dispatcher over stdin -- "
    "quote-safe, no shell escaping needed:\n\n"
    "wt send {report_to} - <<'WT_REPORT'\n"
    "<your full report>\n"
    "WT_REPORT\n\n"
    "If the send fails it parks in the WT outbox for later delivery -- do "
    "not retry in a loop. Then end your turn."
)


def compact_env() -> Dict[str, str]:
    """Copy of the environment with the worker auto-compact window set for
    Claude (an operator-set value wins)."""
    env = os.environ.copy()
    from . import config as _config
    compact = _config.worker_auto_compact_tokens()
    if compact > 0:
        env.setdefault("CLAUDE_CODE_AUTO_COMPACT_WINDOW", str(compact))
    return user_bin_env(env)


def codex_app_worker_command(
    exec_argv: List[str], worker_id: str, repo_path: str, goal: str,
) -> List[str]:
    """Re-express a ``codex exec`` argv as a steerable app-server worker.

    Same model/effort/compact settings: ``--model`` and every ``-c``/``--config``
    override carry over; the exec-only sandbox bypass becomes the thread's
    ``danger-full-access`` sandbox + ``never`` approvals inside the worker. A
    ``--sandbox MODE`` (WT-61 workspace-write policy) carries over as the
    thread's sandbox instead."""
    resolved = _resolve_engine_bin("codex") or exec_argv[0]
    # -c with an explicit sys.path entry: the worker's cwd is the queue repo,
    # and `-m` would import a `watchtower` package found there instead.
    pkg_parent = str(Path(__file__).resolve().parent.parent)
    argv = [sys.executable, "-c",
            "import sys; sys.path.insert(0, sys.argv.pop(1)); "
            "from watchtower.codex_app_worker import main; sys.exit(main())",
            pkg_parent, "run", "--codex-bin", resolved, "--worker-id", worker_id]
    if repo_path:
        argv += ["--cwd", repo_path]
    rest = exec_argv[2:]
    i = 0
    while i < len(rest):
        flag = rest[i]
        if flag in ("--model", "-c", "--config", "--sandbox") and i + 1 < len(rest):
            argv += ["-c" if flag == "--config" else flag, rest[i + 1]]
            i += 2
            continue
        i += 1
    return argv + [goal]


def codex_compact_args() -> List[str]:
    """``-c model_auto_compact_token_limit=N`` for every codex spawn: Codex
    ignores CLAUDE_CODE_AUTO_COMPACT_WINDOW and otherwise runs to ~780K."""
    from . import config as _config
    compact = _config.worker_auto_compact_tokens()
    return ["-c", f"model_auto_compact_token_limit={compact}"] if compact > 0 else []


def build_adhoc_command(
    engine: str, prompt: str, *, model: str = "", repo_path: str = "",
    log_path: str = "", session_id: str = "", prompt_stdin: bool = False,
    antigravity_account_id: str = "",
) -> List[str]:
    """Argv for a one-shot ad-hoc agent. All engines run in print/exec mode
    with the goal in argv -- no FIFO, no drain loop; the process exits when
    the goal is done. ``prompt_stdin`` (claude/codex only) leaves the goal out
    of argv so the caller feeds it on stdin. Raises ValueError for an engine we
    can't build, and for an engine whose CLI binary isn't installed -- a clean
    error here beats a FileNotFoundError out of Popen."""
    if prompt_stdin and engine not in ADHOC_STDIN_ENGINES:
        raise ValueError(f"{engine} cannot read its prompt from stdin")
    if engine == "codex":
        if not shutil.which(_ENGINE_BIN["codex"]):
            raise ValueError("codex CLI not found on PATH")
        # Ad-hoc critics need the same trusted launch policy as queue workers:
        # the default Linux sandbox may fail before even read-only commands
        # run, and a headless process cannot answer approval prompts.
        argv = [
            _ENGINE_BIN["codex"], "exec",
            "--dangerously-bypass-approvals-and-sandbox",
        ]
        if model:
            argv += ["--model", model]
        argv += codex_compact_args()
        argv.append("-" if prompt_stdin else prompt)
        return argv
    if engine == "antigravity":
        bin_path = _resolve_antigravity_bin()
        if not bin_path:
            raise ValueError(
                "antigravity CLI not found (install agy or set "
                "WATCHTOWER_ANTIGRAVITY_BIN)"
            )
        argv = [bin_path, "--dangerously-skip-permissions"]
        if repo_path:
            argv += ["--add-dir", repo_path]
        if log_path:
            # AGY's internal CLI log goes to a sibling file: the .log itself
            # captures the agent's stdout/stderr (spawn_adhoc redirects it),
            # and appending would have produced a `.log.agy.log` orphan.
            agy_log = re.sub(r"\.log$", "", log_path) + ".agy.log"
            argv += ["--log-file", agy_log]
        if model:
            argv += ["--model", model]
        argv += ["-p", prompt]
        account = antigravity_account_id or (antigravity_accounts.session_account(session_id)
                                             if session_id else antigravity_accounts.worker_account())
        return antigravity_accounts.configure_command(argv, account, model)
    if engine == "claude":
        if not shutil.which(_ENGINE_BIN["claude"]):
            raise ValueError("claude CLI not found on PATH")
        argv = [_ENGINE_BIN["claude"], "-p",
                "--permission-mode", "bypassPermissions"]
        if model:
            argv += ["--model", model]
        if not session_id and origins.env_parent():
            # WT-27: a worker (or its descendant) building a claude command
            # itself -- a probe, a test -- gets a pinned session id plus a
            # durable origin record, so CCC can badge it.
            session_id = str(uuid.uuid4())
            origins.note_spawn(session_id, role="probe", engine="claude",
                               via="build_adhoc_command")
        if session_id:
            # Plain `-p` text output never names the session, so the log
            # backfill can't ledger it; pin the id instead (CCC-1241).
            argv += ["--session-id", session_id]
        if not prompt_stdin:
            argv.append(prompt)
        return argv
    if engine == "kimi":
        bin_path = _resolve_engine_bin("kimi")
        if not bin_path:
            raise ValueError(
                "kimi CLI not found (install kimi-code or set WATCHTOWER_KIMI_BIN)"
            )
        # Print mode auto-approves internally; --yolo/--auto are rejected
        # with -p by the CLI, so there is no permission flag to pass.
        argv = [bin_path, "-p"]
        if model:
            argv += ["--model", model]
        argv.append(prompt)
        return argv
    raise ValueError(
        f"unsupported engine {engine!r} (supported: {', '.join(ADHOC_ENGINES)})"
    )


def spawn_adhoc(
    prompt: str,
    engine: str = "claude",
    *,
    model: str = "",
    repo_path: str = "",
    name: str = "",
    report_to: str = "",
    dry_run: bool = False,
    verify: bool = False,
    stage: str = "",
    ticket_ref: str = "",
    ticket_queue: str = "",
) -> Dict[str, Any]:
    """Spawn one one-shot ad-hoc agent on ``prompt`` and return its record.

    ``stage`` (planner/plan_reviewer/verifier/assessor, WT-24) marks a stage
    session owned by ``stages.py``: its argv runs under ``_exitwrap`` (exit
    forensics), the start goes through ``_spawn_gate``, the record carries
    ``stage``/``ref``/``ticket_queue``, and an immediate launch failure comes
    back on the record as ``launch_failure`` (classified -> shared cooldown).

    ``report_to`` (worker id, @agent name, or session UUID) appends the
    WT-native reply-to footer so the agent reports back via `wt send`.
    ``dry_run`` builds + returns the record without spawning (tests).

    ``report_to`` is validated up front via ``messages.resolve_target``: an
    unresolvable target (typo'd worker id, unregistered @agent name) errors
    here instead of only surfacing minutes later when the spawned agent's own
    `wt send` fails and silently drops the report -- unresolvable targets
    don't get parked in the outbox (nothing to retry against), so without
    this check the report is just lost (OPS-89)."""
    from . import config
    from . import queue as _queue
    config.require_work_queue(ticket_queue or _queue._project_from_ident(ticket_ref))
    agy_account = antigravity_accounts.worker_account() if engine == "antigravity" else ""
    repo_path = repo_path or os.getcwd()
    if report_to:
        from . import messages
        try:
            messages.resolve_target(report_to)
        except ValueError as e:
            raise ValueError(f"--report-to {report_to!r} is unresolvable: {e}") from e
    if report_to:
        # shlex.quote: the target is interpolated into a shell command the
        # agent runs verbatim -- a resolvable but hostile target ("x; rm ...")
        # must arrive as one inert token, not as shell syntax. Normal targets
        # (UUIDs, @names, worker ids) are unchanged by quoting.
        prompt = prompt + ADHOC_REPORT_FOOTER.format(
            report_to=shlex.quote(report_to)
        )
    label = re.sub(r"[^a-z0-9]+", "-", (name or "adhoc").lower()).strip("-") or "adhoc"
    worker_id = f"{label}-{engine}-{uuid.uuid4().hex[:8]}"
    log_dir = WORKERS_FILE.parent / "logs"
    log_path = log_dir / f"{worker_id}.log"
    # Claude's print mode is the one engine whose log never carries its session
    # id, so mint it here: the ledger then knows the planner/reviewer/verifier
    # session at spawn time and CCC files it under Workers (CCC-1241).
    session_id = str(uuid.uuid4()) if engine == "claude" else ""
    prompt_file = ""
    prompt_stdin = False
    if len(prompt.encode("utf-8")) > ADHOC_ARGV_PROMPT_MAX:
        prompt_file = f"{log_path}.prompt.md"
        prompt_stdin = engine in ADHOC_STDIN_ENGINES
        full_prompt = prompt
        if not prompt_stdin:
            prompt = (f"Your full instructions are in the file {prompt_file} "
                      f"({len(full_prompt)} chars). Read ALL of it before doing "
                      f"anything else; it is your goal, verbatim.")
    argv = build_adhoc_command(
        engine, prompt, model=model, repo_path=repo_path, log_path=str(log_path),
        session_id=session_id, prompt_stdin=prompt_stdin,
        antigravity_account_id=agy_account,
    )
    if dry_run:
        rec = {
            "worker_id": worker_id, "pid": 0, "queue": label.upper(),
            "engine": engine, "repo_path": repo_path, "argv": argv,
            "kind": "adhoc", "dry_run": True,
        }
        if agy_account:
            rec["antigravity_account_id"] = agy_account
        if session_id:
            rec["session_id"] = session_id
        if model:
            rec["model"] = model
        if prompt_file:
            rec["prompt_file"] = prompt_file
            rec["prompt_stdin"] = prompt_stdin
        return rec
    log_dir.mkdir(parents=True, exist_ok=True)
    if prompt_file:
        Path(prompt_file).write_text(full_prompt, encoding="utf-8")
    exit_file = ""
    if stage:
        exit_file = f"{log_path}.exit"
        argv = [sys.executable, str(Path(__file__).with_name("_exitwrap.py")),
                "--exit-file", exit_file, "--"] + list(argv)
        _spawn_gate(engine)
    worker_codex_home = _codex_spawn_home(engine, session_id)
    if agy_account:
        antigravity_accounts.bind_pending(str(log_path), agy_account)
    logf = open(log_path, "ab")
    stdin = open(prompt_file, "rb") if prompt_stdin else subprocess.DEVNULL
    try:
        proc = subprocess.Popen(
            argv,
            stdin=stdin,
            stdout=logf,
            stderr=subprocess.STDOUT,
            start_new_session=True,
            cwd=repo_path,
            env=claude_login_env(
                _spawn_env(worker_id, verify=verify, session_id=session_id,
                           ref=ticket_ref, queue=ticket_queue,
                           role=stage or "adhoc", codex_home=worker_codex_home,
                           antigravity_account_id=agy_account,
                           engine=engine if engine == "antigravity" else ""),
                engine),
        )
    finally:
        logf.close()
        if prompt_stdin:
            stdin.close()
    _protect_spawned_worker_cgroup(proc.pid, worker_id, ticket_queue or label.upper())
    rec = record_worker(
        proc.pid, label.upper(), engine, worker_id, repo_path, str(log_path),
        model=model, kind="adhoc", session_id=session_id,
        ref=ticket_ref, stage=stage, ticket_queue=ticket_queue, exit_file=exit_file,
        # The session running `wt spawn` (worker or a user's agent session) is
        # the parent, so CCC nests the spawn under it and its idea ticket.
        parent_session_id=origins.caller_session_id(),
        codex_home=worker_codex_home,
        antigravity_account_id=agy_account,
    )
    rec["argv"] = argv
    if stage:
        try:
            failure = _wait_for_immediate_launch_failure(
                proc, queue=ticket_queue or label.upper(), engine=engine,
                worker_id=worker_id, log_path=log_path, model=model,
                classified_only=True)
        except Exception:  # noqa: BLE001 - a probe must never fail the spawn
            failure = None
        if failure:
            rec["launch_failure"] = failure
    return rec
