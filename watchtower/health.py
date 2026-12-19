#!/usr/bin/env python3
# Copyright (c) 2026 Amir Fish. All rights reserved.
# SPDX-License-Identifier: LicenseRef-WatchTower-Software-License

"""Queue health: depth, oldest-open age, and the stuck flag.

Queue ground-truth. WatchTower decides a queue is *stuck* from the queue
file alone (no CCC), probing claim liveness only to clear the flag (WT-33).
A queue is stuck when:

    open > 0  AND  no worker progress (no ticket closed) in the last N minutes.

Once that fires, a queue at its staffing cap whose every claim is proven alive
and recently active reads ``busy`` instead: a worker on a long ticket.

"No progress" is measured from the most recent ``closed_at`` (or, if nothing
has ever been closed, from the oldest open item's ``created_at``). That makes a
queue that has open work and nobody draining it visibly stuck — which is the
whole point of WatchTower.
"""

from __future__ import annotations

import functools
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional

from . import config
from . import takeover
from . import queue as q

# Minutes of no progress (no ticket closed) before an open queue is "stuck".
STUCK_MINUTES = 10

# History events that count as queue progress besides a close or a claim
# (WT-31 D5): stage sessions, plan / verify / review / assessment steps,
# answers and backstop actions. Prefix match on the ``plan`` family.
PROGRESS_EVENTS = ("stage_spawn", "stage_death", "stage_escalated", "stage_retry",
                   "verify", "in_review", "assessment", "answer_route", "answer",
                   "backstop")
PROGRESS_PREFIXES = ("plan",)


def _progress_event(event: Any) -> bool:
    ev = str(event or "")
    return ev in PROGRESS_EVENTS or ev.startswith(PROGRESS_PREFIXES)


def _last_event_at(it: Dict[str, Any], stage_only: bool = False) -> Optional[str]:
    """ISO time of the ticket's latest progress event (stage events only when
    ``stage_only``)."""
    best: Optional[str] = None
    for h in it.get("history") or []:
        if not isinstance(h, dict) or not isinstance(h.get("at"), str):
            continue
        ev = h.get("event")
        if (str(ev or "").startswith("stage_") if stage_only else _progress_event(ev)):
            if best is None or h["at"] > best:
                best = h["at"]
    if best is None and it.get("history_resolved") is False:
        # WT-47: None never reads fresh, so an unknown clock stays stale.
        best = q.history_last_at(it, "stage" if stage_only else "progress")[0]
    return best


def _stage_clock(it: Dict[str, Any]) -> str:
    """Latest stage event, else ``updated_at``. An unresolved archive makes the
    clock unknown: read it as stale so the stage alerts (WT-47), since
    ``updated_at`` would read fresh on any comment."""
    at = _last_event_at(it, stage_only=True)
    if at:
        return at
    if it.get("history_resolved") is False and not q.history_last_at(it, "stage")[1]:
        return "1970-01-01T00:00:00Z"
    return str(it.get("updated_at") or "")


# History events that cannot put a ticket back into the claim pool, so they
# don't restart its claimable clock (WT-22). ``filed`` is ``created_at``.
_NOT_READINESS_EVENTS = ("filed", "comment", "possible_duplicate", "duplicate_link",
                         "duplicate_result", "duplicate_clear")


def _fmt_iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _claimable_since(it: Dict[str, Any], by_ref: Dict[str, Dict[str, Any]],
                     now_ts: float) -> Optional[str]:
    """ISO time a currently claimable ticket entered the claim pool (WT-22):
    the latest of its filing, an answer-affinity window, a
    blocker's close, and any history event that could release it (reopen,
    answer, release, edit, plan step)."""
    stamps = [it.get("created_at")]
    for until in ((it.get("pending_answer") or {}).get("affinity_until"),):
        if until and 0 < q._iso_ts(until) <= now_ts:
            stamps.append(_fmt_iso(q._iso_ts(until)))
    for b in it.get("blocked_by") or []:
        stamps.append((by_ref.get(str(b)) or {}).get("closed_at"))
        if q._replacement(by_ref.get(str(b)) or {}):
            _, replacement = q._effective_blocker(str(b), by_ref)
            stamps.append(replacement.get("closed_at"))
    for h in it.get("history") or []:
        if (isinstance(h, dict) and isinstance(h.get("at"), str)
                and h.get("event") not in _NOT_READINESS_EVENTS):
            stamps.append(h["at"])
    if it.get("history_resolved") is False:
        stamps.append(q.history_last_at(it, "readiness")[0])
    return max((s for s in stamps if isinstance(s, str) and _parse_iso(s)),
               default=None)


def _claim_working(it: Dict[str, Any], ctx: Any) -> bool:
    """WT-33: the claim's process is proven alive and the claim (store or
    transcript) moved within the backstop's stall window, so a long ticket
    is a busy worker, not a stall. Any probe failure reads not working."""
    from . import liveness
    try:
        if liveness.claim_owner(it, ctx).verdict != "alive":
            return False
        return ctx.now - liveness.last_activity(it, ctx) < liveness.stall_s()
    except Exception:  # noqa: BLE001 - health must never raise on a probe
        return False


def stage_stuck_after_s(stuck_minutes: int = STUCK_MINUTES) -> float:
    """A stage-owned ticket with no stage event for this long reads stuck:
    past the stage idle limit (plus a tick), never sooner than the queue rule."""
    from . import stages
    return max(stuck_minutes * 60.0, stages.idle_limit_s() + 120.0)

# Window (minutes) over which the drain rate is measured: tickets closed in the
# last DRAIN_WINDOW_MINUTES divided by the window gives closes/min, which feeds
# the ETA estimate. A short window keeps the rate responsive to current pace.
DRAIN_WINDOW_MINUTES = 30


def _parse_iso(value: Optional[str]) -> Optional[datetime]:
    if not value or not isinstance(value, str):
        return None
    return _parse_iso_str(value)


@functools.lru_cache(maxsize=16384)
def _parse_iso_str(value: str) -> Optional[datetime]:
    """Exactly ``%Y-%m-%dT%H:%M:%SZ``. strptime cost ~1% of daemon CPU on
    the status refresh (WT-122); the same timestamps recur every refresh."""
    try:
        if len(value) == 20 and value[10] == "T" and value[19] == "Z":
            dt = datetime.fromisoformat(value[:19])
        else:  # rare unpadded forms strptime also accepts
            dt = datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ")
    except ValueError:
        return None
    return dt.replace(tzinfo=timezone.utc)


def _age_seconds(value: Optional[str], now: datetime) -> Optional[int]:
    dt = _parse_iso(value)
    if dt is None:
        return None
    return max(0, int((now - dt).total_seconds()))


def _fmt_age(seconds: Optional[int]) -> str:
    if seconds is None:
        return "-"
    if seconds < 60:
        return f"{seconds}s"
    mins = seconds // 60
    if mins < 60:
        return f"{mins}m"
    hours = mins // 60
    if hours < 24:
        return f"{hours}h{mins % 60:02d}m"
    days = hours // 24
    return f"{days}d{hours % 24:02d}h"


def _fmt_eta(seconds: Optional[int]) -> Optional[str]:
    """Human ETA string from seconds-to-empty. None -> 'stalled' is the
    caller's job (we return None here so JSON can carry a real null)."""
    if seconds is None:
        return None
    if seconds < 60:
        return f"~{max(1, seconds)}s"
    mins = round(seconds / 60)
    if mins < 60:
        return f"~{mins}m"
    hours = mins / 60
    if hours < 24:
        return f"~{round(hours)}h"
    days = round(hours / 24)
    return f"~{days}d"


def queue_status(
    project: str,
    items: List[Dict[str, Any]],
    now: Optional[datetime] = None,
    stuck_minutes: int = STUCK_MINUTES,
    drain_window_minutes: int = DRAIN_WINDOW_MINUTES,
    auto_drain: bool = True,
    claim_types: Optional[List[str]] = None,
    waiting_refs: Optional[set] = None,
    worker_model: Optional[str] = None,
    by_ref: Optional[Dict[str, Dict[str, Any]]] = None,
    claim_working: Optional[Callable[[Dict[str, Any]], bool]] = None,
    worker_cap: Optional[int] = None,
    group_index: Optional[Dict[str, Dict[str, Any]]] = None,
    auto_parked: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Compute the status row for a single queue from its items.

    ``auto_parked`` (WT-124): the reconciler's launch-failure park marker
    (see ``parked_status``). A parked queue reports ``state="parked"``
    instead of ``backlog``/``active``: auto-drain is off because its engine
    keeps failing at launch, not because someone chose a backlog.

    ``group_index``: ``q._refs_index`` of every ticket, when the caller already
    holds the full list; otherwise a queue with group tickets lists them all
    again (once per queue per status refresh; WT-122).

    ``claim_working`` / ``worker_cap`` (WT-33): when the stuck rule fires but
    the queue holds at least ``worker_cap`` (default: its desired_workers)
    in-progress claims and ``claim_working`` (default: live process + recent
    activity, see ``_claim_working``) holds for every one, the queue is a
    serial worker busy on a long ticket: ``busy`` is set and it is not stuck.

    ``by_ref``: every ticket by ref (all queues), so a cross-queue blocker's
    close time can date when its dependant became claimable (WT-22).

    ``waiting_refs``: refs of open tickets held back by an unsatisfied
    ``blocked_by`` dependency (WT-4). They count toward ``depth`` but not
    ``claimable_depth``, and are reported separately as ``blocked``.

    ``placement_blocked`` counts open tickets by the machine kind they
    require when that kind differs from this host's. This is a local view
    of eligibility, so it does not assert whether another host is available.

    ``auto_drain`` (the queue's policy) shapes the *display* ``state`` but not
    the raw ``stuck`` ground-truth: a queue that's opted out of auto-drain
    (a prioritization backlog) reports ``state="backlog"`` — calm, expected —
    instead of ``state="stuck"`` (alarm), so a parking lot isn't mistaken for a
    fire. ``stuck`` itself stays true to the queue so nothing is hidden.

    ``claim_types`` (the queue's type restriction, e.g. ``['bug']``) gates
    ``stuck`` on *claimable* depth, not raw depth: a bug-only queue whose open
    tickets are all features has open work but ZERO claimable work, so the
    drainer sitting idle is correct — ``state="backlog"``, never ``stuck``.

    Readiness gates the same way: tickets marked ``needs-shaping``/``needs-spec``
    are excluded from ``claimable_depth`` because ``claim_next`` won't hand them
    to a default worker either (mirrors the exclusion in ``queue.claim_next``) —
    otherwise a queue whose only open work needs human scoping reports
    ``claimable_depth > 0`` and the reconciler spawns workers that can never
    claim anything, forever."""
    now = now or datetime.now(timezone.utc)
    now_ts = now.timestamp()
    open_items = [it for it in items if it.get("status") == "open"]
    in_progress = [it for it in items if it.get("status") == "in_progress"]
    closed = [it for it in items if it.get("status") == "closed"]

    depth = len(open_items)
    machine = q.machine_placement()
    placement_blocked: Dict[str, int] = {}
    for it in open_items:
        if not q.placement_allows(it, machine):
            required = q._norm_placement(it.get("placement"))
            placement_blocked[required] = placement_blocked.get(required, 0) + 1

    group_idx = ((group_index if group_index is not None
                  else q._refs_index(q.list_items(readonly=True)))
                 if any(q.group_role(it) for it in open_items) else {})
    # WT-116: a tracker queue keeps records only; claim_next/count_claimable
    # refuse it outright, so none of its open tickets is claimable work.
    tracker = config.is_tracker(project)
    claimable_open = [] if tracker else [
        it for it in open_items
        if it.get("claimable", True)
        and it.get("readiness", "") not in q.UNCLAIMABLE_READINESS
        and it.get("ref") not in (waiting_refs or ())
        # WT-49: a duplicate follower completes with its original, never by claim.
        and not it.get("duplicate_of")
        # Mirror the remaining claim_next() gates (queue._claim_candidates):
        # an unsettled plan or a model_floor above the queue's worker model
        # means the drainer's `wt claim` returns nothing, so it isn't "stuck".
        and not q.plan_pending(it)
        # WT-33: a group parent is never claimed; a member waits for its group plan.
        and not (q.group_role(it) and q.claim_blocked_by_plan(it, group_idx))
        # WT-28/31: an answer reserved for its parked worker is claimable by
        # that worker only, so it is not open work for the pool.
        and not q._affinity_reserved(it, now_ts)
        # Placement: a ticket pinned to the other kind of machine is not open
        # work for this machine's pool either.
        and q.placement_allows(it, machine)
        and (
            not worker_model
            or config.model_meets_floor(worker_model, it.get("model_floor") or "")
        )
    ]
    if claim_types:
        claimable_open = [
            it for it in claimable_open
            if q.effective_type(it) in claim_types  # untyped == bug, matches claim filter
        ]
    claimable_depth = len(claimable_open)
    oldest_created = min(
        (it.get("created_at") for it in open_items if it.get("created_at")),
        default=None,
    )
    oldest_open_age = _age_seconds(oldest_created, now)
    # Age of the oldest ticket a worker could actually claim, measured from
    # when it became claimable: a long-gated ticket beside a minutes-old
    # claimable one is not "work waiting 6h", and neither is a ticket whose
    # defer expired a minute ago (WT-22).
    refs = by_ref if by_ref is not None else q._refs_index(items)
    oldest_claimable_age = _age_seconds(min(
        (s for s in (_claimable_since(it, refs, now_ts) for it in claimable_open) if s),
        default=None,
    ), now)

    # Most recent progress = most recent close OR claim (a fresh claim means a
    # worker just started on previously-idle work, which resets the clock --
    # otherwise a ticket that sat open for a while before being claimed makes
    # the queue read "stuck" the instant a worker picks it up, before it's had
    # any chance to work). If neither ever happened, fall back to the oldest
    # open item's creation time (so a never-touched queue still ages).
    last_close = max(
        (str(it["closed_at"]) for it in closed if it.get("closed_at") and isinstance(it.get("closed_at"), str)),
        default=None,
    )
    last_claim = max(
        (str(it["claimed_at"]) for it in in_progress if it.get("claimed_at") and isinstance(it.get("claimed_at"), str)),
        default=None,
    )
    # WT-31 D5: stage sessions, plan/verify/assessment steps, answers and the
    # backstop are progress too.
    last_event = max((e for e in (_last_event_at(it) for it in items) if e), default=None)
    progress_ref = max((r for r in (last_close, last_claim, last_event) if r),
                       default=None) or oldest_created
    since_progress = _age_seconds(progress_ref, now)

    # Stage-owned tickets (planner / reviewer / verifier / assessor due): a
    # queue whose only live work is a dead stage reads stuck at depth 0.
    from . import stages
    owned = stages.desired(items)
    stage_owned = len(owned)
    stage_stuck = False
    if owned:
        by_ref = {str(it.get("ref")): it for it in items}
        last_stage = max((_stage_clock(by_ref[d["ref"]]) for d in owned), default="")
        stage_age = _age_seconds(last_stage, now)
        stage_stuck = stage_age is not None and stage_age >= stage_stuck_after_s(stuck_minutes)

    # WT-22: since_progress is queue-wide, so a quiet queue read stuck the
    # instant a ticket woke from a defer or was filed. The oldest claimable
    # ticket must also have waited the whole window (undated tickets fall
    # back to the queue-wide rule).
    stuck = bool(
        claimable_depth > 0
        and since_progress is not None
        and since_progress >= stuck_minutes * 60
        and (oldest_claimable_age is None
             or oldest_claimable_age >= stuck_minutes * 60)
    )
    # WT-33: claims and closes are the only worker progress the queue sees,
    # so one worker spending >10m on a ticket read stuck while a batch
    # waited. At the staffing cap with every claim alive and moving, more
    # workers can't be spawned and nudging the busy ones helps nobody. Probed
    # only once the cheap rule fires.
    # WT-48: a claim parked on a human/dependency block (needs_input, liveness
    # row human.block) holds no worker, so it neither fills the cap nor
    # counts as a stalled claim; otherwise one parked block anywhere in the
    # queue made busy unreachable.
    busy = False
    working_claims = [it for it in in_progress if not it.get("needs_input")]
    if stuck and working_claims:
        cap = worker_cap if worker_cap is not None else config.desired_workers(project)
        if len(working_claims) >= max(1, cap):
            if claim_working is None:
                from . import liveness
                ctx = liveness.ResolverContext(now=now_ts)
                claim_working = lambda it: _claim_working(it, ctx)  # noqa: E731
            busy = all(claim_working(it) for it in working_claims)
    stuck = stuck and not busy

    # Drain rate: closes within the recent window / window minutes => closes/min.
    window_start = now - timedelta(minutes=drain_window_minutes)
    closed_in_window = 0
    for it in closed:
        dt = _parse_iso(it.get("closed_at"))
        if dt is not None and dt >= window_start:
            closed_in_window += 1
    drain_rate = round(closed_in_window / drain_window_minutes, 2)

    # With placement waits, this host's drain rate cannot predict when the
    # queue will empty. Leave the ETA unknown while that work is open.
    if drain_rate > 0 and depth > 0 and not placement_blocked:
        eta_seconds: Optional[int] = int(round(depth / drain_rate * 60))
    elif depth == 0:
        eta_seconds = 0
    else:
        eta_seconds = None
    eta_human = "empty" if eta_seconds == 0 else _fmt_eta(eta_seconds)

    # Display state, derived from raw `stuck` + the queue's auto_drain policy.
    # ``stuck`` stays the claimable-work signal (nudges and spawns read it); a
    # stalled stage sets state=stuck with stuck_reason=stage (health field
    # only: no alarm banner).
    stuck_reason = ""
    if stuck and auto_drain and claimable_depth > 0:
        stuck_reason = "claimable"
    elif stage_stuck:
        stuck_reason = "stage"
    if stuck_reason == "stage":
        state = "stuck"
    elif depth == 0:
        state = "clear"
    elif claimable_depth == 0:
        # Open items exist but none is claimable (claim_types, gates, or a
        # tracker queue that never drains): parked, not an alarm.
        state = "backlog"
    elif stuck and not auto_drain:
        state = "backlog"   # opted out: non-empty is normal, not an alarm
    elif stuck:
        state = "stuck"     # real alarm: open work, no progress, should drain
    else:
        state = "active"    # open work, progressing
    if auto_parked and not auto_drain and state in ("backlog", "active"):
        # WT-124: auto-drain is off because the reconciler parked the queue
        # for launch failures, not by choice; don't let it read as backlog.
        state = "parked"

    return {
        "queue": project,
        "kind": "tracker" if tracker else "work",
        "group": config.queue_group(project),
        "depth": depth,
        "claimable_depth": claimable_depth,
        "machine_placement": machine,
        "placement_blocked": placement_blocked,
        "blocked": sum(1 for it in open_items if it.get("ref") in (waiting_refs or ())),
        "in_progress": len(in_progress),
        "in_review": sum(1 for it in items if it.get("status") == "in_review"),
        "awaiting_answer": sum(1 for it in items if it.get("status") == "awaiting_answer"),
        "awaiting_release": sum(1 for it in items if it.get("status") == "awaiting_release"),
        "closed": len(closed),
        "oldest_open_age_s": oldest_open_age,
        "oldest_open_age": _fmt_age(oldest_open_age),
        "oldest_claimable_age_s": oldest_claimable_age,
        "since_progress_s": since_progress,
        "since_progress": _fmt_age(since_progress),
        "stuck": stuck,
        "busy": busy,
        "stage_owned": stage_owned,
        "stage_stuck": stage_stuck,
        "stuck_reason": stuck_reason,
        "auto_drain": bool(auto_drain),
        "auto_parked": dict(auto_parked) if auto_parked else None,
        "stranded": takeover.stranded_rows(items),
        "state": state,
        "drain_rate_per_min": drain_rate,
        "eta_seconds": eta_seconds,
        "eta_human": eta_human,
    }


def all_status(
    project: Optional[str] = None,
    now: Optional[datetime] = None,
    stuck_minutes: int = STUCK_MINUTES,
    drain_window_minutes: int = DRAIN_WINDOW_MINUTES,
    fresh: bool = False,
    items: Optional[List[Dict[str, Any]]] = None,
    include_archived: bool = False,
) -> List[Dict[str, Any]]:
    """Status rows for every queue (or one, if ``project`` is given).

    Archived queues (``wt queue archive``) are omitted unless
    ``include_archived``; naming one via ``project`` still shows it.

    Empty queues (all closed, depth 0) are still listed so a drained queue
    shows up as healthy rather than vanishing.

    ``fresh`` revalidates GitHub-backed queues instead of serving the list
    cache; CLI reads set it, the dashboard's own polling loop does not.

    ``items``, when given, is used instead of calling ``q.list_items()``
    internally. A caller that needs the raw item list for something else
    (e.g. the dashboard also feeds it to ``workers.annotate_activity``)
    should fetch once and pass it here, rather than triggering a second
    round of GitHub fetches for the same data.
    """
    now = now or datetime.now(timezone.utc)
    by_queue: Dict[str, List[Dict[str, Any]]] = {}
    configured = config.all_queues(include_archived=True)
    fetched = items if items is not None else q.list_items(project=project, fresh=fresh, readonly=True)
    # Repair older stranded tickets and work arriving through other backends.
    # Persist the restoration so config-based queue pickers agree with health.
    for item in fetched:
        name = item.get("project") or "GEN"
        if isinstance(configured.get(name), dict) and configured[name].get("archived"):
            if config.restore_queue_for_ticket(item):
                configured[name] = config.get_queue_config(name)
    # Archiving hides a dead queue, but a ticket filed into it afterwards
    # (automation, a stray `wt add`) must stay visible, not strand unseen (OPS-248).
    unclosed = {it.get("project") or "GEN" for it in fetched
                if it.get("status") != "closed" and not config.ticket_is_archived(it)}
    hidden = (
        set() if include_archived
        else {n for n in configured
              if config.is_archived(n) and n != project and n not in unclosed}
    )
    configured = {n: v for n, v in configured.items() if n not in hidden}
    if project:
        if project in configured:
            by_queue.setdefault(project, [])
    else:
        for name in configured:
            by_queue.setdefault(name, [])
    for it in fetched:
        if (it.get("project") or "GEN") in hidden:
            continue
        if not include_archived and not project and config.ticket_is_archived(it):
            continue
        by_queue.setdefault(it.get("project") or "GEN", []).append(it)
    from .dependencies import resolve, with_blockers
    by_ref = q._refs_index(fetched) if project else with_blockers(fetched, fresh=fresh)
    # Unscoped, ``fetched`` is every ticket: the group-plan index each queue
    # row needs. A scoped read holds one queue, so rows list the rest.
    group_index = None if project else by_ref
    # Resolve only named parents for scoped health; never enumerate unrelated
    # GitHub queues just to explain a local dependency.
    if project:
        by_ref = resolve(fetched, [b for it in fetched
                         if it.get("status") == "open"
                         for b in (it.get("blocked_by") or [])], fresh=fresh)
    waiting_refs = {
        str(it.get("ref")) for it in fetched
        if it.get("status") == "open" and (it.get("blocked_by") or it.get("duplicate_of"))
        and q.blocker_verdict(it, by_ref)[0] != "ok"
    }
    failures: Optional[Dict[str, Any]] = None
    parked: Dict[str, Optional[Dict[str, Any]]] = {}
    for name in by_queue:
        marker = config.auto_parked(name)
        if marker:
            if failures is None:
                failures = _launch_failures()
            parked[name] = parked_status(name, marker, failures)
    rows = [
        queue_status(
            name,
            items,
            waiting_refs=waiting_refs,
            now=now,
            stuck_minutes=stuck_minutes,
            drain_window_minutes=drain_window_minutes,
            auto_drain=config.auto_drain(name),
            claim_types=config.claim_types(name),
            worker_model=config.queue_model_id(name) or None,
            by_ref=by_ref,
            group_index=group_index,
            auto_parked=parked.get(name),
        )
        for name, items in by_queue.items()
    ]
    # Real alarms first (stuck AND meant to drain), then deepest, then name.
    # A backlog (opted out) is calm, so it sorts with the normal rows.
    rows.sort(key=lambda r: (r["state"] != "stuck", -r["depth"], r["queue"]))
    return rows


def _launch_failures() -> Dict[str, Any]:
    try:
        from .workers import _load_launch_failures
        return _load_launch_failures()
    except Exception:  # noqa: BLE001 - status must render without it
        return {}


def parked_status(queue: str, marker: Dict[str, Any],
                  failures: Dict[str, Any]) -> Dict[str, Any]:
    """The ``auto_parked`` field of a status row (WT-124).

    ``marker`` is the reconciler's park marker (``config.auto_parked``:
    engine, engines, at, reason). ``failures`` is launch-failures.json; the
    records for the engines tried add when the launch-failure cooldown ends
    (the queue resumes by itself then, or when its engine changes) and the
    alert ticket the failure streak filed, so a reader is pointed at the
    real cause rather than at turning drain back on."""
    engines = [str(e) for e in (marker.get("engines") or []) if e]
    engine = str(marker.get("engine") or "")
    if not engines and engine:
        engines = [engine]
    until = 0.0
    alert_refs: List[str] = []
    for eng in engines:
        rec = failures.get(f"{queue}:{eng or 'claude'}")
        if not isinstance(rec, dict):
            continue
        try:
            until = max(until, float(rec.get("cooldown_until") or 0))
        except (TypeError, ValueError):
            pass
        ref = str(rec.get("alerted_ref") or "")
        if ref and ref not in alert_refs:
            alert_refs.append(ref)
    cooldown_until = (
        datetime.fromtimestamp(until, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        if until else None
    )
    return {
        "at": marker.get("at") or None,
        "reason": marker.get("reason") or "repeated launch failures",
        "engine": engine or None,
        "engines": engines,
        "cooldown_until": cooldown_until,
        "alert_ref": alert_refs[0] if alert_refs else None,
        "alert_refs": alert_refs,
    }


# GitHub connectivity alert threshold (2026-07-27 design): a single failed
# poll must not flip a global "GitHub is down" banner -- only sustained
# failure does. Time-since-`broken_since`, not a failure count, for the same
# reason `stuck` above is measured by age: it's directly displayable ("down
# for 6m") and doesn't depend on how often polling happens to run.
GH_ALERT_THRESHOLD_S = 300


def github_connectivity(now: Optional[datetime] = None) -> Dict[str, Any]:
    """Global "is GitHub reachable" signal, computed from the real polling
    every GitHub-backed queue already does (see
    ``github_backend._record_gh_success``/``_record_gh_failure``) rather than
    a synthetic ping, so it can never report healthy while the queues'
    actual fetches are failing."""
    from . import github_backend
    now = now or datetime.now(timezone.utc)
    state = github_backend._load_connectivity()
    broken_since = state.get("broken_since")
    outage_s = _age_seconds(broken_since, now) if broken_since else None
    alert = outage_s is not None and outage_s >= GH_ALERT_THRESHOLD_S
    # A rate-limit hold is a distinct condition from "GitHub is unreachable":
    # the API answers fine, the account is just out of quota (WATCHTOWER-19).
    # Surfaced separately so the banner can say which one it is.
    rate_limited_until = state.get("rate_limited_until")
    parsed_hold = github_backend._parse_iso(rate_limited_until)
    return {
        "alert": alert,
        "rate_limited": parsed_hold is not None and now < parsed_hold,
        "rate_limited_until": rate_limited_until,
        "broken_since": broken_since,
        "outage_duration_s": outage_s,
        "outage_duration": _fmt_age(outage_s) if outage_s is not None else None,
        "consecutive_failures": int(state.get("consecutive_failures") or 0),
        "last_error": str(state.get("last_error") or ""),
    }
