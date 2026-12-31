"""Ticket liveness state table (WT-31).

Every ticket state is a point in a product of declared dimensions
(``project``). The table below gives each reachable point exactly one row:
who owns progress from there (``owner``), what proves the owner is working
(``proof``) and what recovers the ticket when it is not (``recover``). Points
no code path can produce are listed in UNREACHABLE with the reason. The
tests (tests/test_liveness_table.py) hold the table to the code: coverage and
disjointness over the whole product, ``stages.desired()`` agreement, frozen
vocabularies, and real-transition goldens.

The claim resolver (``claim_owner``) answers "is the process bound to this
claim alive": ``alive`` on any live source, ``dead`` only on death evidence
plus the engine's checks, else ``unproven``. Nothing here acts on a ticket.

Adding a state or an edge: docs/worker-lifecycle.md.
"""

from __future__ import annotations

import collections
import os
import subprocess
import time
from typing import Any, Callable, Dict, FrozenSet, List, Optional, Tuple

from . import queue as q
from .dependencies import with_blockers
from . import config


class UndeclaredState(ValueError):
    """A stored value outside the declared vocabularies."""


class UnreachableState(ValueError):
    """A projected state the table declares unreachable."""


class UnclassifiedState(ValueError):
    """A reachable state with zero or several matching rows."""


DIMS = ("status", "gated", "backend", "plan", "disc", "awaiting", "gate_pending",
        "assessment", "block", "readiness", "dep", "claimed", "parked", "answer",
        "group", "gplan", "gint", "gproof")
# The plan-group dims (WT-33) default to "not in a group", so a State built by
# name for a non-group ticket need not spell them out.
State = collections.namedtuple("State", DIMS, defaults=("none", "n/a", "n/a", "n/a"))

_BOOLS = (False, True)

# Frozen copies of the live vocabularies (queue.py). Rows are written against
# these; D2.4 holds them equal to the live tuples, so a value added there fails
# until a row (or UNREACHABLE entry) covers it.
_FROZEN: Dict[str, tuple] = {
    "status": ("open", "in_progress", "in_review", "awaiting_answer", "awaiting_release", "closed"),
    "gated": _BOOLS,
    "backend": ("file", "github"),
    "plan": ("", "planning", "reviewing", "discussing", "accepted", "failed", "blocked"),
    "disc": ("none", "active", "agreed", "escalated"),
    "awaiting": ("none", "planner", "reviewer"),
    "gate_pending": ("none", "verify", "review"),
    "assessment": ("none", "due", "running", "filing", "done", "failed"),
    "block": ("none", "input", "rationale", "awaiting-client"),
    "readiness": ("claimable", "needs-shaping", "needs-spec", "needs-rationale"),
    "dep": ("ok", "waiting", "stuck"),
    "claimed": _BOOLS,
    "parked": _BOOLS,
    "answer": ("none", "routing", "delivering", "queued", "delivered", "affinity",
               "affinity_expired", "handed_off"),
    # WT-33 plan groups: the ticket's role; its group plan (a child reads its
    # parent's); a parent's integration state (gating past its lease TTL reads
    # gating_stale) and integration proof (the live child commit map vs the
    # proven one; forced = force-accepted with proof none).
    "group": ("none", "parent", "child"),
    "gplan": ("n/a", "pending", "settled"),
    "gint": ("n/a", "idle", "gating", "gating_stale", "verifying", "reviewing", "fixing",
             "capped", "done"),
    "gproof": ("n/a", "none", "match", "stale", "forced"),
}
_FROZEN_SETTLED = ("none", "delivered", "handed_off")
_FROZEN_INFLIGHT = ("routing", "delivering", "queued", "affinity", "affinity_expired")


def ALL(dim: Optional[str] = None) -> Any:
    """Frozen vocabulary of ``dim`` (a copy of all of them when None)."""
    if dim is None:
        return {d: tuple(v) for d, v in _FROZEN.items()}
    return tuple(_FROZEN[dim])


def live_vocab() -> Dict[str, tuple]:
    """The live vocabularies, read from queue.py at call time."""
    return {
        "status": tuple(q.VALID_STATUSES), "gated": _BOOLS,
        "backend": tuple(q.BACKENDS), "plan": tuple(q.PLAN_STATUSES),
        "disc": tuple(q.DISC_STATUSES), "awaiting": tuple(q.DISC_AWAITING),
        "gate_pending": tuple(q.GATE_KINDS), "assessment": tuple(q.ASSESSMENT_STATUSES),
        "block": ("none",) + tuple(q.BLOCK_KINDS),
        "readiness": ("claimable",) + tuple(q.UNCLAIMABLE_READINESS),
        "dep": tuple(q.DEP_VERDICTS), "claimed": _BOOLS, "parked": _BOOLS,
        "answer": tuple(q.ANSWER_STATES),
        "group": ("none",) + tuple(q.GROUP_ROLES),
        "gplan": ("n/a",) + tuple(q.GROUP_PLAN_STATES),
        "gint": ("n/a",) + _with_stale(tuple(q.INTEGRATION_STATES)),
        "gproof": ("n/a",) + tuple(q.GROUP_PROOF_STATES),
    }


def _with_stale(states: tuple) -> tuple:
    """The stored integration states plus the projection-only gating_stale."""
    if "gating" not in states:
        return states
    i = states.index("gating") + 1
    return states[:i] + ("gating_stale",) + states[i:]


# ------------------------------------------------------------------ boxes
# A box fixes a set of values per dim (unlisted dims: every value). A row is a
# union of boxes, so conditions like "not PLAN_ACTIVE" stay plain data.
Box = Dict[str, FrozenSet[Any]]


def _box(**dims: Any) -> Box:
    out: Box = {}
    for d in DIMS:
        if d in dims:
            v = dims[d]
            vals = frozenset(v) if isinstance(v, (tuple, list, set, frozenset)) else frozenset((v,))
            unknown = vals - set(_FROZEN[d])
            if unknown:
                raise UndeclaredState(f"row uses undeclared {d} values {sorted(map(str, unknown))}")
            out[d] = vals
        else:
            out[d] = frozenset(_FROZEN[d])
    return out


def _not(dim: str, *vals: Any) -> tuple:
    return tuple(v for v in _FROZEN[dim] if v not in vals)


_PA_PLANS = ("", "planning", "reviewing", "discussing", "blocked")
_PENDING_PLANS = ("", "planning", "reviewing", "discussing")
# PLAN_ACTIVE = gated and plan not in {accepted, failed}; its complement as boxes.
PA = {"gated": True, "plan": _PA_PLANS}
NOT_PA = ({"gated": False}, {"gated": True, "plan": ("accepted", "failed")})
SETTLED = _FROZEN_SETTLED
INFLIGHT = _FROZEN_INFLIGHT
_LIVE = ("open", "in_progress")
# WT-33: a ticket the pool may claim as far as plan groups go: not in a group,
# or a member whose group plan has settled.
_POOL_GROUP = ({"group": "none"}, {"group": "child", "gplan": "settled"})


def _and(alts1: Tuple[Dict[str, Any], ...], alts2: Tuple[Dict[str, Any], ...]
         ) -> Tuple[Dict[str, Any], ...]:
    """Every alt of ``alts1`` combined with every alt of ``alts2`` (their
    dims are disjoint)."""
    return tuple(dict(a, **b) for a in alts1 for b in alts2)


_GROUP_SETTLED = {"group": "parent", "gated": True, "plan": ("accepted", "failed"),
                  "gplan": "settled"}
_GROUP_OPEN = dict(status="open", readiness="claimable", block="none", answer=SETTLED)

Row = collections.namedtuple("Row", "id owner proof recover boxes")


def _row(rid: str, owner: str, proof: str, recover: str,
         alts: Tuple[Dict[str, Any], ...] = ({},), **common: Any) -> Row:
    return Row(rid, owner, proof, recover,
               tuple(_box(**dict(common, **alt)) for alt in alts))


# proof kinds: "stage:<role>" (a supervised stage session; key from prove()),
# "claim_owner", "system_op", "lease", "staffing", "tick", "-" (a human).
ROWS: Tuple[Row, ...] = (
    _row("closed", "terminal", "-", "-",
         ({"assessment": ("none", "done")}, {"assessment": "failed", "block": "none"}),
         status="closed"),
    _row("assess.escalated", "human", "-", "-",
         status="closed", assessment="failed", block=_not("block", "none")),
    _row("assess.filing", "reconciler", "system_op", "assessment_run_ops",
         status="closed", assessment="filing"),
    _row("assess.run.file", "assessor", "stage:assessor", "stage",
         status="closed", assessment=("due", "running"), backend="file"),
    _row("assess.run.github", "human", "-", "-",
         status="closed", assessment=("due", "running"), backend="github"),
    _row("release.wait", "release", "event", "release_observed", status="awaiting_release"),
    _row("human.block", "human", "-", "-",
         status=("open", "in_progress", "in_review"), block=_not("block", "none")),
    _row("answer.await_human", "human", "-", "-",
         ({"backend": "file"}, {"backend": "github", "answer": _not("answer", "routing")}),
         status="awaiting_answer", block=_not("block", "none")),
    # WT-50: a GitHub answer routes the sidecar BEFORE the issue edit (WT-40,
    # WT-44); when that edit fails (e.g. the body is at GitHub's cap) the
    # block stays set over a routing record. Nothing retries it on its own: the
    # answerer re-runs `wt answer`, which adopts the posted comment by its
    # entry key and keeps the routed generation.
    _row("answer.unlanded", "human", "-", "wt answer (retry)",
         status="awaiting_answer", backend="github", block=_not("block", "none"),
         answer="routing"),
    _row("answer.parked_bare", "reconciler", "system_op", "update_status(open, handoff)",
         status="awaiting_answer", block="none", answer="none"),
    _row("answer.routing", "answer_router", "lease", "E5", NOT_PA,
         status="awaiting_answer", block="none", answer="routing"),
    _row("answer.plan_conflict", "reconciler", "tick", "E5/E10/E11",
         status=("awaiting_answer", "open", "in_progress"), block="none",
         answer=INFLIGHT, **PA),
    _row("answer.delivering", "bound_worker", "claim_owner", "E10", NOT_PA,
         status="in_progress", block="none", answer="delivering"),
    _row("answer.queued", "bound_worker", "claim_owner", "E7/E10", NOT_PA,
         status="in_progress", block="none", answer="queued"),
    _row("answer.affinity", "prior_worker", "claim_owner", "E11", NOT_PA,
         status="open", block="none", answer="affinity"),
    _row("answer.affinity_expired", "reconciler", "tick", "E11", NOT_PA,
         status="open", block="none", answer="affinity_expired"),
    _row("review.verify", "verifier", "stage:verifier", "stage",
         status="in_review", gate_pending="verify", block="none"),
    _row("review.gate", "human", "-", "-",
         status="in_review", gate_pending="review", block="none"),
    _row("plan.github", "human", "-", "-",
         status=_LIVE, backend="github", block="none", answer=SETTLED, **PA),
    _row("plan.blocked", "human", "-", "BACKSTOP_UNBLOCKED_PLAN",
         status=_LIVE, gated=True, plan="blocked", backend="file", block="none",
         answer=SETTLED),
    _row("plan.start", "planner", "stage:planner", "stage",
         ({"status": "open"}, {"status": "in_progress", "claimed": True}),
         gated=True, plan="", backend="file", block="none", answer=SETTLED),
    _row("plan.start.unclaimed_ip", "human", "-", "-",
         status="in_progress", claimed=False, gated=True, plan="", backend="file",
         block="none", answer=SETTLED),
    _row("plan.planning", "planner", "stage:planner", "stage",
         status=_LIVE, gated=True, plan="planning", backend="file", block="none",
         answer=SETTLED),
    _row("plan.reviewing", "plan_reviewer", "stage:plan_reviewer", "stage",
         status=_LIVE, gated=True, plan="reviewing", disc=_not("disc", "active"),
         backend="file", block="none", answer=SETTLED),
    _row("plan.discuss.planner", "planner", "stage:planner", "stage",
         status=_LIVE, gated=True, plan="discussing", disc="active", awaiting="planner",
         backend="file", block="none", answer=SETTLED),
    _row("plan.discuss.reviewer", "plan_reviewer", "stage:plan_reviewer", "stage",
         status=_LIVE, gated=True, plan="reviewing", disc="active", awaiting="reviewer",
         backend="file", block="none", answer=SETTLED),
    _row("plan.discuss.orphan", "human", "-", "-",
         ({"plan": "reviewing", "disc": "active", "awaiting": ("none", "planner")},
          {"plan": "discussing", "disc": _not("disc", "active")},
          {"plan": "discussing", "disc": "active", "awaiting": ("none", "reviewer")}),
         status=_LIVE, gated=True, backend="file", block="none", answer=SETTLED),
    _row("human.readiness", "human", "-", "-", NOT_PA,
         status="open", readiness=_not("readiness", "claimable"), block="none",
         answer=SETTLED),
    _row("dep.waiting", "dependency", "-", "-", _and(NOT_PA, _POOL_GROUP),
         status="open", readiness="claimable", dep="waiting", block="none", answer=SETTLED),
    _row("dep.stuck", "reconciler", "system_op", "_escalate_stuck_blockers", NOT_PA,
         status="open", readiness="claimable", dep="stuck", block="none", answer=SETTLED),
    _row("work.claimed", "worker", "claim_owner", "reopen", NOT_PA,
         status="in_progress", claimed=True, block="none", answer=SETTLED),
    # in_progress with no claimer (``update_status(in_progress, worker='')``):
    # nobody owns it, so after STALL_S idle the backstop reopens it to the
    # pool unless a session bound to it is provably alive (GitHub: routed to
    # an explicit recovery request, never blocked, WT-39).
    _row("work.unowned", "reconciler", "claim_owner", "reopen", NOT_PA,
         status="in_progress", claimed=False, block="none", answer=SETTLED),
    _row("work.open", "pool", "staffing", "spawn", _and(NOT_PA, _POOL_GROUP),
         status="open", readiness="claimable", dep="ok", block="none", answer=SETTLED),
    # WT-33 plan groups. A member waits (unclaimable) until its parent's plan
    # settles; the planner/reviewer rows above own that plan.
    _row("group.child.plan_wait", "dependency", "-", "-", NOT_PA,
         group="child", gplan="pending", dep=("ok", "waiting"), **_GROUP_OPEN),
    # An unsealed parent has no plan gate yet: a human attaches and seals.
    _row("group.parent.forming", "human", "-", "-",
         group="parent", gated=False, dep=("ok", "waiting"), **_GROUP_OPEN),
    # Sealed, plan settled: the members (and fixes) build; the parent waits.
    _row("group.parent.wait", "dependency", "-", "-",
         gint=("idle", "fixing"), dep="waiting", **_GROUP_SETTLED, **_GROUP_OPEN),
    # Every child closed: the integration is due (the reconciler's group_sweep).
    _row("group.parent.ready", "reconciler", "system_op", "group_sweep",
         gint=("idle", "fixing"), dep="ok", **_GROUP_SETTLED, **_GROUP_OPEN),
    _row("group.parent.gating", "reconciler", "lease", "group_sweep (lease TTL)",
         gint="gating", dep=("ok", "waiting"), **_GROUP_SETTLED, **_GROUP_OPEN),
    _row("group.parent.gating_stale", "reconciler", "system_op", "group_sweep",
         gint="gating_stale", dep=("ok", "waiting"), **_GROUP_SETTLED, **_GROUP_OPEN),
    # Out of fix allowance with the block answered away: a human decides.
    _row("group.parent.capped", "human", "-", "-",
         gint="capped", dep=("ok", "waiting"), **_GROUP_SETTLED, **_GROUP_OPEN),
)
ROWS_BY_ID = {r.id: r for r in ROWS}

Unreachable = collections.namedtuple("Unreachable", "id reason cite boxes")


def _unreach(uid: str, reason: str, cite: str, *alts: Dict[str, Any]) -> Unreachable:
    return Unreachable(uid, reason, cite, tuple(_box(**a) for a in (alts or ({},))))


UNREACHABLE: Tuple[Unreachable, ...] = (
    # WT-50: on GitHub a parked answer whose issue edit failed leaves the block
    # over a routing record (row answer.unlanded); every other pair stays out.
    _unreach("block_inflight", "a block supersedes the answer record; the stuck-blocker "
             "escalation skips in-flight answers", "E17, queue._escalate_stuck_blockers",
             {"block": _not("block", "none"), "answer": INFLIGHT, "backend": "file"},
             {"block": _not("block", "none"), "backend": "github",
              "answer": tuple(a for a in INFLIGHT if a != "routing")},
             {"block": _not("block", "none"), "answer": "routing", "backend": "github",
              "status": _not("status", "awaiting_answer")}),
    _unreach("parked_claimed", "parking releases the claim; a block on a parked ticket "
             "never claims", "queue._park_unlocked, queue.block",
             {"status": "awaiting_answer", "claimed": True}),
    _unreach("parked_answer", "a parked ticket's answer is none or routing; every other "
             "state leaves awaiting_answer", "E1, E3-E5, E15-E17",
             {"status": "awaiting_answer", "answer": _not("answer", "none", "routing")}),
    _unreach("routing_unparked", "routing leaves only by E2-E5, E14-E17",
             "answers.route_answer", {"answer": "routing", "status": _not("status", "awaiting_answer")}),
    _unreach("delivering_not_ip", "delivering/queued exist only on the resumed claim",
             "E3, E6, E7, E10, E14", {"answer": ("delivering", "queued"),
                                       "status": _not("status", "in_progress")}),
    _unreach("affinity_not_open", "affinity is entered by a reopen and left by E11/E12",
             "E4, E11, E12", {"answer": ("affinity", "affinity_expired"),
                              "status": _not("status", "open")}),
    _unreach("terminal_answer", "close / hold_review clears the record", "E16",
             {"status": ("closed", "in_review"), "answer": _not("answer", "none")}),
    _unreach("review_no_gate", "hold_review always writes gate_pending; accept/reject "
             "pop it with the status change", "queue.update_status(hold_review)",
             {"status": "in_review", "gate_pending": "none"}),
    _unreach("parked_record_elsewhere", "every exit from awaiting_answer drops parked",
             "update_status, resume_claim, _release_claim_to_open_unlocked, close",
             {"parked": True, "status": _not("status", "awaiting_answer")}),
    _unreach("parked_without_record", "_park_unlocked writes parked with the status",
             "queue._park_unlocked", {"parked": False, "status": "awaiting_answer"}),
    # ---- WT-33 plan groups: dims follow the role
    _unreach("group_dims_none", "a ticket outside a group projects n/a group dims",
             "liveness.project",
             {"group": "none", "gplan": _not("gplan", "n/a")},
             {"group": "none", "gint": _not("gint", "n/a")},
             {"group": "none", "gproof": _not("gproof", "n/a")}),
    _unreach("group_dims_child", "a member reads its parent's plan; integration is the "
             "parent's", "liveness.project",
             {"group": "child", "gplan": "n/a"}, {"group": "child", "gint": _not("gint", "n/a")},
             {"group": "child", "gproof": _not("gproof", "n/a")}),
    _unreach("group_dims_parent", "a parent always has a plan state, an integration "
             "record and a proof state", "liveness.project",
             {"group": "parent", "gplan": "n/a"}, {"group": "parent", "gint": "n/a"},
             {"group": "parent", "gproof": "n/a"}),
    _unreach("group_github", "plan groups are local-store only",
             "queue._validate_group_unlocked",
             {"group": ("parent", "child"), "backend": "github"}),
    _unreach("group_child_gated", "a member never has a plan gate of its own; its "
             "parent plans for it", "queue.plan_gate", {"group": "child", "gated": True}),
    _unreach("group_parent_claimed", "a parent is never claimed, parked or answered: "
             "update_status / claim / block refuse it", "queue.update_status, "
             "queue._group_claim_check_unlocked, queue.block",
             {"group": "parent", "status": ("in_progress", "awaiting_answer")},
             {"group": "parent", "claimed": True},
             {"group": "parent", "answer": _not("answer", "none")},
             {"group": "parent", "readiness": _not("readiness", "claimable")}),
    _unreach("group_parent_plan_gate", "a parent's plan gate opens at seal; its group "
             "plan is settled iff sealed and the plan accepted/failed",
             "queue.plan_gate, queue.group_plan_settled",
             {"group": "parent", "gated": False, "plan": _not("plan", "")},
             {"group": "parent", "gated": False, "gplan": "settled"},
             {"group": "parent", "gated": True, "gplan": "pending",
              "plan": ("accepted", "failed")},
             {"group": "parent", "gplan": "settled", "plan": _not("plan", "accepted", "failed")}),
    _unreach("group_parent_unplanned_integration", "integration starts only after the "
             "group plan settles; a plan restart needs a pending plan",
             "queue._group_due_unlocked, queue.group_detach",
             {"group": "parent", "gplan": "pending", "gint": _not("gint", "idle")},
             {"group": "parent", "gplan": "pending", "gproof": _not("gproof", "none")}),
    _unreach("group_parent_status_integration", "the parent's status follows its "
             "integration: in_review iff verifying/reviewing, closed iff done",
             "queue._group_integration_commit, queue._group_close_unlocked",
             {"group": "parent", "status": "in_review",
              "gint": _not("gint", "verifying", "reviewing")},
             {"group": "parent", "gint": ("verifying", "reviewing"),
              "status": _not("status", "in_review")},
             {"group": "parent", "gint": "verifying", "gate_pending": _not("gate_pending", "verify")},
             {"group": "parent", "gint": "reviewing", "gate_pending": _not("gate_pending", "review")},
             {"group": "parent", "status": "closed", "gint": _not("gint", "done")},
             {"group": "parent", "gint": "done", "status": _not("status", "closed")}),
    # D8 (amended): the live child map must equal the proven one only while an
    # integration is unfinished (verifying / reviewing): a child change there
    # is refused or invalidates it in the same write. A done parent keeps its
    # historical proof and is NOT re-evaluated: done x stale stays reachable
    # (a member reopened and reclosed after the group closed; row "closed").
    _unreach("group_proof", "an unfinished integration holds a matching proof; a "
             "forced proof exists only on a closed parent; a done parent has a proof",
             "queue._group_child_change_unlocked, queue._group_close_unlocked",
             {"group": "parent", "gint": ("verifying", "reviewing"),
              "gproof": _not("gproof", "match")},
             {"group": "parent", "gproof": "forced", "gint": _not("gint", "done")},
             {"group": "parent", "gint": "done", "gproof": "none"}),
)


def _vecs(boxes: Tuple[Box, ...]) -> Tuple[Tuple[FrozenSet[Any], ...], ...]:
    return tuple(tuple(b[d] for d in DIMS) for b in boxes)


def _in(state: Any, vecs: Tuple[Tuple[FrozenSet[Any], ...], ...]) -> bool:
    for vec in vecs:
        for value, allowed in zip(state, vec):
            if value not in allowed:
                break
        else:
            return True
    return False


def _by_status(entries: Tuple[Any, ...]) -> Dict[str, Tuple[Any, ...]]:
    """Per status, the (entry, vecs) pairs with a box admitting it (fast path)."""
    out: Dict[str, Tuple[Any, ...]] = {}
    for st in _FROZEN["status"]:
        out[st] = tuple((e, tuple(v for v in _vecs(e.boxes) if st in v[0]))
                        for e in entries if any(st in b["status"] for b in e.boxes))
    return out


_UNREACH_BY_STATUS = _by_status(UNREACHABLE)
_ROWS_BY_STATUS = _by_status(ROWS)


def unreachable_reason(state: Any) -> Optional[Unreachable]:
    for u, vecs in _UNREACH_BY_STATUS.get(state[0], ()):
        if _in(state, vecs):
            return u
    return None


def matching_rows(state: Any) -> List[Row]:
    return [r for r, vecs in _ROWS_BY_STATUS.get(state[0], ()) if _in(state, vecs)]


def classify(state: Any) -> Row:
    """The one row of a reachable state; raises UnreachableState or
    UnclassifiedState."""
    u = unreachable_reason(state)
    if u is not None:
        raise UnreachableState(f"{u.id}: {u.reason} ({u.cite})")
    rows = matching_rows(state)
    if len(rows) != 1:
        raise UnclassifiedState(f"{len(rows)} rows match {state}: {[r.id for r in rows]}")
    return rows[0]


def pair_unreachable(answer: str, status: str) -> bool:
    """Whether (answer state, status) is unreachable whatever the other dims
    (the scanner drops such expanded call-site pairs)."""
    for u in UNREACHABLE:
        for b in u.boxes:
            if (answer in b["answer"] and status in b["status"]
                    and all(b[d] == frozenset(_FROZEN[d]) for d in DIMS
                            if d not in ("answer", "status"))):
                return True
    return False


# ------------------------------------------------------------- projection
def _github(project: str) -> bool:
    try:
        return q._github_backend_for_project(project) is not None
    except Exception:  # noqa: BLE001
        return False


def _check(dim: str, value: Any, vocab: Dict[str, tuple]) -> Any:
    if value not in vocab[dim]:
        raise UndeclaredState(f"undeclared {dim} value {value!r}")
    return value


def project(item: Dict[str, Any], by_ref: Optional[Dict[str, Dict[str, Any]]] = None,
            now: Optional[float] = None) -> State:
    """The declared dims of ``item``. ``by_ref`` resolves ``blocked_by``
    (loaded from the store when needed and not given)."""
    now = time.time() if now is None else now
    vocab = live_vocab()
    plan = item.get("plan") or {}
    disc = plan.get("discussion") or {}
    gp = str(item.get("gate_pending") or "")
    if not gp:
        gate = "none"
    elif gp == "review" or gp.startswith("review:"):
        gate = "review"
    else:
        gate = gp
    assessment = (item.get("assessment") or {}).get("status") or "none"
    block = str(item.get("block_kind") or "input") if item.get("needs_input") else "none"
    readiness = str(item.get("readiness") or "")
    if readiness not in q.UNCLAIMABLE_READINESS:
        if readiness not in q.VALID_READINESS:
            raise UndeclaredState(f"undeclared readiness value {readiness!r}")
        readiness = "claimable"
    if item.get("blocked_by") or item.get("duplicate_of"):
        if by_ref is None:
            by_ref = q._refs_index(q.list_items(readonly=True))
        dep = q.blocker_verdict(item, by_ref)[0]
    else:
        dep = "ok"
    role = q.group_role(item) or "none"
    gplan, gint, gproof = "n/a", "n/a", "n/a"
    if role == "parent":
        readiness = "claimable"   # a parent is never claimed; readiness is moot
        if by_ref is None and (item.get("group") or {}).get("members"):
            by_ref = q._refs_index(q.list_items(readonly=True))
        gplan = "settled" if q.group_plan_settled(item) else "pending"
        gint = q.group_integration_state(item, now)
        gproof = q.group_proof_state(item, by_ref)
    elif role == "child":
        parent = q.group_parent_of(item, by_ref)
        gplan = "settled" if parent is not None and q.group_plan_settled(parent) else "pending"
    pa = item.get("pending_answer")
    if not pa:
        answer = "none"
    else:
        answer = str(pa.get("state") or "")
        if answer == "affinity_expired":
            raise UndeclaredState("affinity_expired is projection-only; never stored")
        if answer == "affinity" and not q._affinity_reserved(item, now):
            answer = "affinity_expired"
    return State(
        status=_check("status", item.get("status") or "open", vocab),
        gated=q.plan_gate(item) is not None,
        backend="github" if _github(str(item.get("project") or "")) else "file",
        plan=_check("plan", str(plan.get("status") or ""), vocab),
        disc=_check("disc", str(disc.get("status") or "none"), vocab),
        awaiting=_check("awaiting", str(disc.get("awaiting") or "none"), vocab),
        gate_pending=_check("gate_pending", gate, vocab),
        assessment=_check("assessment", assessment, vocab),
        block=_check("block", block, vocab),
        readiness=_check("readiness", readiness, vocab),
        dep=_check("dep", dep, vocab),
        claimed=bool(item.get("claimed_by")),
        parked=bool(item.get("parked")),
        answer=_check("answer", answer, vocab),
        group=_check("group", role, vocab),
        gplan=_check("gplan", gplan, vocab),
        gint=_check("gint", gint, vocab),
        gproof=_check("gproof", gproof, vocab),
    )


def prove(item: Dict[str, Any], row: Row) -> Dict[str, str]:
    """What proves ``row``'s owner is working: ``{"kind": ...}``; a stage row
    adds the supervision ``role`` and ``key`` ``stages.desired()`` must emit."""
    if not row.proof.startswith("stage:"):
        return {"kind": row.proof}
    role = row.proof[len("stage:"):]
    plan = item.get("plan") or {}
    rnd = int(plan.get("round") or 1)
    disc = plan.get("discussion") or {}
    mv = q.group_mv_suffix(item)
    if row.id == "assess.run.file":
        key = f"assess:{int((item.get('assessment') or {}).get('cycle') or 1)}"
    elif row.id == "review.verify":
        key = f"verify:{int(item.get('verify_cycle') or 0)}"
    elif row.id == "plan.start":
        key = f"plan:r1{mv}"
    elif row.id == "plan.planning":
        key = f"plan:r{rnd}{mv}"
    elif row.id == "plan.reviewing":
        key = f"review:r{rnd}{mv}"
    elif row.id == "plan.discuss.planner":
        key = f"discuss:r{rnd}:d{int(disc.get('round') or 1)}:planner{mv}"
    elif row.id == "plan.discuss.reviewer":
        key = f"discuss:r{rnd}:v{int(plan.get('version') or rnd)}:reviewer{mv}"
    else:  # pragma: no cover - a new stage row needs its key here
        raise UnclassifiedState(f"no stage key rule for row {row.id}")
    return {"kind": "stage_session", "role": role, "key": key}


def row_of(item: Dict[str, Any], by_ref: Optional[Dict[str, Dict[str, Any]]] = None,
           now: Optional[float] = None) -> Row:
    return classify(project(item, by_ref, now))


# ------------------------------------------------ answer-transition scanner specs
# D2.6: the static scan (tests/test_liveness_table.py) reads these. A wrapper's
# from/to/status sides come from its call sites' literal arguments.
PA_WRAPPERS: Dict[str, Dict[str, Any]] = {
    "pa_transition": {"from": ("param", "from_state"), "to": ("param", "to_state"),
                      "from_status": ("param", "from_status"),
                      "to_status": ("reopen", "reopen")},
    "pa_bump_attempts": {"from": ("param", "state"), "to": ("same",),
                         "from_status": ("literal", ("in_progress",)),
                         "to_status": ("same",)},
}
# In-lock writers that change pending_answer directly, and the edges each may make.
PA_INLOCK_WRITERS: Dict[str, Tuple[str, ...]] = {
    "_write_pending_answer_unlocked": ("E1", "E18"),
    "resume_claim": ("E3",),
    "_bind_pending_unlocked": ("E12",),
    "_reopen_pending_unlocked": ("E14", "E15"),
    "_clear_parked_unlocked": ("E16",),
    "_supersede_pending_unlocked": ("E17",),
}
# The only functions allowed to move an answer to ``delivered``: each holds a
# receipt (the confirmed ledger row, the claim output, the stage's ledger row).
RECEIPT_CONFIRMED_WRITERS = frozenset({"_on_answer_confirmed", "_bind_pending_unlocked",
                                       "_confirm_stage_answer"})


# --------------------------------------------------------------- resolver
Verdict = collections.namedtuple("Verdict", "verdict source evidence proc")


class ResolverContext:
    """Per-sweep caches: one worker listing, one ``ps`` argv scan."""

    def __init__(self, now: Optional[float] = None):
        self.now = time.time() if now is None else now
        self._rows: Optional[List[Dict[str, Any]]] = None
        self._ps: Any = False

    def rows(self) -> List[Dict[str, Any]]:
        if self._rows is None:
            try:
                from . import workers
                self._rows = workers.list_workers(prune=False)
            except Exception:  # noqa: BLE001
                self._rows = []
        return self._rows

    def ps(self) -> Optional[List[str]]:
        """Every process's argv, or None when ``ps`` failed."""
        if self._ps is False:
            self._ps = ps_argv()
        return self._ps


def ps_argv() -> Optional[List[str]]:
    try:
        proc = subprocess.run(["ps", "-ax", "-o", "command="], capture_output=True,
                              text=True, timeout=3)
    except (OSError, subprocess.SubprocessError):
        return None
    if proc.returncode != 0:
        return None
    return (proc.stdout or "").splitlines()


def claim_proc_of(item: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """The process record bound to the ticket's claim (or park)."""
    if item.get("status") == q.PARKED_STATUS:
        return (item.get("parked") or {}).get("proc") or None
    return item.get("claim_proc") or None


def _legacy_proc(item: Dict[str, Any], ctx: ResolverContext) -> Optional[Dict[str, Any]]:
    """A claim without ``claim_proc``: its worker record is trusted only when
    it launched before the claim and its pid token / exit file is valid."""
    wid = str(item.get("claimed_by") or "")
    rec = next((w for w in reversed(ctx.rows()) if str(w.get("worker_id") or "") == wid), None)
    if not rec:
        return None
    started = q._iso_ts(rec.get("started_at"))
    claimed = q._iso_ts(item.get("claimed_at"))
    if not started or not claimed or started > claimed:
        return None
    if not (rec.get("pid_started") or rec.get("exit_file")):
        return None
    return q._claim_proc_from_record(rec, str(item.get("claimed_session_id") or ""), "legacy")


def _registry_state(sid: str) -> Tuple[str, str]:
    """('alive'|'dead'|'unproven'|'', why) for the Claude registry row of
    ``sid`` ('' = no row). Alive needs a live pid AND a matching start token
    (``workers.claude_session_row_liveness``): a stale row whose pid was
    reused by an unrelated process is not alive proof."""
    from . import workers
    row = workers._find_claude_session_row(sid) if sid else None
    if not row:
        return "", ""
    return workers.claude_session_row_liveness(row)


def _registry_alive(sid: str) -> bool:
    return _registry_state(sid)[0] == "alive"


def _registry_readable() -> bool:
    home = os.environ.get("CLAUDE_CONFIG_DIR") or os.path.join(os.path.expanduser("~"), ".claude")
    try:
        os.listdir(os.path.join(home, "sessions"))
        return True
    except OSError:
        return False


def _transcript_mtime(engine: str, sid: str) -> float:
    from . import workers
    probe = {"engine": engine, "session_id": sid}
    if engine == "codex":
        return workers._codex_rollout_mtime(probe)
    if engine == "kimi":
        return workers._kimi_wire_mtime(probe)
    if engine == "claude":
        return workers._claude_transcript_mtime(probe)
    return 0.0


_TRANSCRIPT_ENGINES = ("claude", "codex", "kimi")

RECENT_TRANSCRIPT_S = 120.0
RECENT_SESSION_S = 600.0  # ambient claim: session files written this recently = working


def _hosted_thread_live(sid: str) -> bool:
    """A WT app-server worker is still serving ``sid`` (its record retires
    itself when the worker pid is gone)."""
    try:
        from . import codex_app_worker
        return codex_app_worker.find_worker(sid) is not None
    except Exception:  # noqa: BLE001 - a failed probe is not proof of life
        return False


def _engine_checks(cp: Dict[str, Any], sid: str, died_at: float,
                   ctx: ResolverContext) -> str:
    """'' when the engine's death checks pass, else why death is unproven."""
    engine = str(cp.get("engine") or "claude")
    if engine == "claude":
        return "" if _registry_readable() else "claude session registry unreadable"
    if engine == "codex" and q._hosted_codex_thread_owns_worker(
            str(cp.get("worker_id") or ""), sid) and _hosted_thread_live(sid):
        # WT-64: the registry entry names the worker for good, so on its own
        # it can never read dead (a SIGKILLed app-server worker stayed
        # in_progress). It vetoes only while its thread shows life; a quiet
        # one falls through to the transcript-age check below.
        return "hosted codex thread owns the worker"
    argv = ctx.ps()
    if argv is None:
        return "ps scan failed"
    if sid and any(sid in line for line in argv):
        return "a process still names the session"
    mt = _transcript_mtime(engine, sid)
    if not mt:
        return f"{engine} transcript not found"
    if mt > died_at:
        return f"{engine} transcript written after the process died"
    # A goal continuation can outlive the pid the claim was bound to, and a
    # claim with no recorded death time falls back to died_at == now, which
    # makes the check above vacuous (OPS-1331): a transcript touched within
    # the last RECENT_TRANSCRIPT_S is a session still working.
    if ctx.now - mt < RECENT_TRANSCRIPT_S:
        return f"{engine} transcript written {int(ctx.now - mt)}s ago"
    return ""


# Engine executables whose argv can carry a session identity, and the flags
# (or codex's ``resume`` subcommand) that name it. A process matching both is
# the session itself, whoever launched it: a WT worker, a WT resume child, or
# a CCC-hosted ``claude -p --resume <sid>`` (WT-127).
_SESSION_ENGINES = ("claude", "codex", "kimi")
_SESSION_FLAGS = ("--resume", "-r", "--session-id", "resume")


def argv_names_session(command: str, sid: str) -> bool:
    """True when ``command`` is an engine process whose argv identity is
    ``sid``. A shell loop, grep or ``tail`` merely mentioning the id is not."""
    if not sid:
        return False
    tokens = str(command or "").split()
    if not tokens or tokens[0].rsplit("/", 1)[-1] not in _SESSION_ENGINES:
        return False
    for i, tok in enumerate(tokens[1:], 1):
        if tok in _SESSION_FLAGS and i + 1 < len(tokens) and tokens[i + 1] == sid:
            return True
        if any(tok == f"{flag}={sid}" for flag in _SESSION_FLAGS if flag.startswith("--")):
            return True
    return False


def session_process_live(item: Dict[str, Any], ctx: ResolverContext) -> bool:
    """A live process on this host runs the claim's session (WT-127).

    Covers sessions no WatchTower record or resume ledger knows about, such
    as a CCC-hosted resume blocked in a long background wait whose
    transcript has gone quiet. A claim recorded on another host is never
    proven from this host's process table."""
    sid = str(item.get("claimed_session_id") or "")
    if not sid or _foreign_host(item):
        return False
    argv = ctx.ps()
    return bool(argv) and any(argv_names_session(line, sid) for line in argv)


def _active_handback(item: Dict[str, Any], ctx: ResolverContext) -> str:
    """A helper reclaiming for a peer stamps its own session on GitHub.
    Require evidence of both identities on this ticket before trusting the
    original builder after its worker record has been pruned (OPS-2083).
    """
    wid, sid = item.get("claimed_by"), item.get("claimed_session_id")
    host = item.get("claimed_machine")
    if not wid or not sid or host != q.machine_tag() or not _github(item.get("project") or ""):
        return ""
    claims = [(h.get("worker"), h.get("session_id")) for h in item.get("history") or []
              if isinstance(h, dict) and h.get("event") == "claim" and h.get("machine") == host]
    if not any(worker and worker != wid and session == sid for worker, session in claims):
        return ""
    original = next((session for worker, session in claims if worker == wid), "")
    if (not original or original == sid or not q._SESSION_ID_RE.fullmatch(str(original))
            or any(worker != wid and session == original for worker, session in claims)
            or not _registry_alive(original)):
        return ""
    mt = _transcript_mtime("claude", original)
    return original if mt and ctx.now - mt < RECENT_SESSION_S else ""


def _bound_session_working(item: Dict[str, Any], ctx: ResolverContext) -> str:
    """Proof source when a claim with no ``claim_proc`` (a GitHub-backed claim,
    or a legacy local one) is held by a native session bound to this exact
    claim and working now, else ''. The binding is the claim's own
    (``claimed_by``, ``claimed_session_id``) pair: a hosted Codex thread whose
    registry entry names that worker (it outlives its ``codex exec`` PID), or a
    WT worker record carrying both. A direct Codex GitHub claimant can also
    bind itself as ``codex-<thread id>`` without a WT record. Its rollout must
    have been written since the claim. Working requires activity within
    RECENT_SESSION_S, so a quiet session still reaches recovery.
    A claim held on another host is never proven from here (WT-38)."""
    wid = str(item.get("claimed_by") or "")
    sid = str(item.get("claimed_session_id") or "")
    if not wid or not sid:
        return ""
    machine = str(item.get("claimed_machine") or "")
    if machine and machine != q.machine_tag():
        return ""
    if session_process_live(item, ctx):
        return "session_process"
    claimed_at = 0.0
    if q._hosted_codex_thread_owns_worker(wid, sid):
        source, engine = "hosted_codex_thread", "codex"
    else:
        rec = next((w for w in reversed(ctx.rows())
                    if str(w.get("worker_id") or "") == wid
                    and str(w.get("session_id") or "") == sid), None)
        if rec:
            source, engine = "wt_record_session", str(rec.get("engine") or "claude")
        elif (machine and wid == f"codex-{sid}" and q._SESSION_ID_RE.fullmatch(sid)
              and _github(str(item.get("project") or ""))):
            claimed_at = q._iso_ts(item.get("claimed_at"))
            if not claimed_at:
                return ""
            source, engine = "native_codex_rollout", "codex"
        else:
            return ""
    try:
        mt = _transcript_mtime(engine, sid)
    except Exception:  # noqa: BLE001 - a failed probe is not proof of life
        return ""
    if claimed_at and not claimed_at <= mt <= ctx.now:
        return ""
    return source if mt and ctx.now - mt < RECENT_SESSION_S else ""


# WT-39: a GitHub claim held on another host. This host sees none of the
# owner's processes, transcripts or registries, so their absence here is not
# evidence. The owning host's sweep renews ``claim_heartbeat`` on the shared
# issue while its local proof reads alive (``_renew_claim_heartbeat``); a
# foreign observer defers only to a renewal of exactly this claim (same
# machine, worker and session) younger than the stall window. Anything else
# -- no stamp, an expired one, a stamp from an earlier claim, or one dated
# more than CLOCK_SKEW_S in the future -- is not proof of death either
# (WT-38): the observer stays read-only on the issue and routes one recovery
# request to the owning host (``route_owner_host``), never a block.
CLOCK_SKEW_S = 300.0


def _foreign_host(item: Dict[str, Any]) -> str:
    """The claim's host when it is recorded and is not this one, else ''."""
    machine = str(item.get("claimed_machine") or "")
    return machine if machine and machine != q.machine_tag() else ""


def claim_heartbeat_age(item: Dict[str, Any], now: float) -> Optional[float]:
    """Seconds since the owning host renewed exactly this claim, or None."""
    hb = item.get("claim_heartbeat")
    if not isinstance(hb, dict) or not item.get("claimed_by"):
        return None
    for key, field in (("machine", "claimed_machine"), ("claimed_by", "claimed_by"),
                       ("session_id", "claimed_session_id")):
        if str(hb.get(key) or "") != str(item.get(field) or ""):
            return None
    at = q._iso_ts(hb.get("at"))
    if not at or at - now > CLOCK_SKEW_S:
        return None
    return max(0.0, now - at)


def _foreign_claim(item: Dict[str, Any], now: float,
                   stall: float) -> Tuple[str, str, float]:
    """(verdict, evidence, min_idle) for a GitHub claim held on another host.

    * a valid stamp younger than ``stall``: ``remote``, no action;
    * a valid stamp that aged out: the owning host was renewing this claim
      and stopped (host down, session quiet, or writes failing for three
      renewals in a row), so route after the usual ``stall`` of store idle;
    * no valid stamp: nothing is known either way -- the owning host may
      predate WT-39, or never got a renewal through -- so route only after
      UNOBSERVED_STALL_FACTOR stall windows of store idle.

    Either way the result is a request to the owning host (``_route_owner_host``),
    never a block or a human question on the claim: only that host can tell
    a quiet live worker from a dead one."""
    host = _foreign_host(item)
    age = claim_heartbeat_age(item, now)
    if age is not None and age < stall:
        return "remote", f"held on {host}; owning host renewed it {int(age)}s ago", stall
    if age is not None:
        return "unproven", f"held on {host}; owning-host heartbeat {int(age)}s old", stall
    return ("unobserved", f"held on {host}; no owning-host heartbeat",
            stall * UNOBSERVED_STALL_FACTOR)


UNOBSERVED_STALL_FACTOR = 4.0
# Where a foreign observer routes recovery of a claim it cannot judge: this
# host's OPS lane (``workers._alert_launch_failure_queue``), which must be a
# local queue so the request dedupes per claim.
OWNER_ROUTE_QUEUE = "OPS"
# Recovery requests per claim. One is open at a time; once it closes and the
# claim still has no owning-host signal, the next is filed no sooner than one
# stall window after that close, and after the last nothing more is filed
# (``wt liveness`` shows the exhausted routes).
OWNER_ROUTE_MAX = 3


def _owner_route_key(item: Dict[str, Any]) -> str:
    """The claim identity a recovery request is filed under: a new claim of
    the ticket routes anew. Each request appends ``#<n>``."""
    return "owner-host:" + ":".join(str(item.get(k) or "") for k in (
        "ref", "claimed_machine", "claimed_by", "claimed_session_id", "claimed_at"))


def _owner_routes(item: Dict[str, Any],
                  by_ref: Dict[str, Dict[str, Any]]) -> List[Dict[str, Any]]:
    """This claim's recovery requests, oldest first."""
    key = _owner_route_key(item) + "#"
    rows = [i for i in by_ref.values() if str(i.get("dedupe_key") or "").startswith(key)]
    return sorted(rows, key=lambda i: int(str(i["dedupe_key"]).rsplit("#", 1)[1] or 0))


def _owner_route_due(item: Dict[str, Any], by_ref: Dict[str, Dict[str, Any]],
                     now: float, stall: float) -> Tuple[bool, str]:
    """(file a request now?, evidence). An open request is the recovery in
    progress; a closed one is history, not proof the claim recovered."""
    routes = _owner_routes(item, by_ref)
    if not routes:
        return True, ""
    last = routes[-1]
    if last.get("status") != "closed":
        return False, f"recovery routed to {last.get('ref')}"
    if len(routes) >= OWNER_ROUTE_MAX:
        return False, (f"{len(routes)} recovery requests closed without a signal "
                       f"(last {last.get('ref')}); routing exhausted, still unrecovered: "
                       f"next step is `wt liveness {item.get('ref')}` on "
                       f"{_foreign_host(item)}")
    closed = q._iso_ts(last.get("closed_at")) or 0.0
    if now - closed < stall:
        return False, f"recovery request {last.get('ref')} closed {int(now - closed)}s ago"
    return True, f"recovery request {last.get('ref')} closed; signal still missing"


def _route_owner_host(item: Dict[str, Any], a: Dict[str, Any],
                      by_ref: Dict[str, Dict[str, Any]], now: float) -> str:
    """File the next owning-host recovery request for a GitHub claim the
    automation will not touch; returns its ref. Touches nothing on the claimed
    ticket: the claim, any open question and any answer stay exactly as the
    owner left them.

    A foreign claim is routed because this host cannot see its processes. A
    claim held here is routed too (WT-39): GitHub issue edits take no
    precondition, so a reopen or block decided from any read can overwrite a
    claim written after it. Only an explicit `wt release` on the owning host
    hands it back."""
    from . import workers
    ref = a["ref"]
    host = _foreign_host(item)
    if not host:
        return _route_local_github(item, a, by_ref, now)
    routes = _owner_routes(item, by_ref)
    n = len(routes) + 1
    age = claim_heartbeat_age(item, now)
    prior = (f"Earlier requests for this claim: "
             f"{', '.join(str(r.get('ref')) for r in routes)} (closed, yet the claim "
             f"still has no owning-host signal). " if routes else "")
    last = " This is the last request the backstop files for this claim." \
        if n >= OWNER_ROUTE_MAX else ""
    text = f"""\
Observed by host {q.machine_tag()} (WatchTower backstop, read-only on {ref}).

Claim: {ref} ({a['queue']}) status in_progress, claimed by {item.get('claimed_by')}
session {item.get('claimed_session_id') or '-'} on host {host}
since {item.get('claimed_at') or '?'}.
Evidence: {a['evidence']}; heartbeat age {'none' if age is None else f'{int(age)}s'};
{a['idle_s']}s of store idle. {prior}This host cannot see {host}'s processes, so
none of this shows the worker is dead.

Steps (request {n} of at most {OWNER_ROUTE_MAX}):
1. Re-read {ref} first (`wt find {ref} --json`). If the claim changed (other
   worker/session/host), it closed, its heartbeat is fresh, or it has an open
   question, close this request: nothing to recover.
2. On {host}: `wt liveness {ref}`, and check the session/process named above.
   - Alive: make sure {host} runs a WatchTower with the claim heartbeat
     (WT-39; `wt deploy --json`, then `wt deploy --sync`), so its sweep renews
     it. Close this request once a fresh heartbeat shows on {ref}.
   - Dead: {host}'s own backstop recovers it. Close this request once it has.
3. {host} unreachable (ssh or `wt` there fails): record the evidence gap,
   preserve any existing credential/device owner decision, and close this
   recovery request with an unresolved item if no runnable permanent connectivity
   check exists. Never park it on a timer. A permanent monitor must file a new
   linked request on failure.{last}

Safe stop. This request does not authorize `wt release --force`, closing or
editing {ref}, stopping its worker, or resetting or extending any budget,
review, deadline or grant. Hand {ref} back only when {host} proves the claimed
session dead, or its owner says so in writing on {ref}.

Done when: {ref}'s claim carries a heartbeat from {host} younger than the stall
window, or {ref} was recovered or released through {host} as described above.
"""
    item_ = q.enqueue(
        note=f"Recover {ref}: claim held on {host} has no live owning-host signal",
        title=f"Owner-host recovery: {ref} on {host} (#{n})",
        text=text, accept_line=f"{ref} renewed from {host}, or recovered or released through {host}",
        project=workers._alert_launch_failure_queue(OWNER_ROUTE_QUEUE),
        source="wt", item_type="bug", priority="p2", readiness="ready",
        dedupe_key=f"{_owner_route_key(item)}#{n}")
    return str(item_.get("ref") or "")


def _route_local_github(item: Dict[str, Any], a: Dict[str, Any],
                        by_ref: Dict[str, Dict[str, Any]], now: float) -> str:
    """`_route_owner_host` for a GitHub claim held on this host (or with no
    recorded host): same dedupe key, same OWNER_ROUTE_MAX cap."""
    from . import workers
    ref, host = a["ref"], q.machine_tag()
    routes = _owner_routes(item, by_ref)
    n = len(routes) + 1
    prior = (f"Earlier requests for this claim: "
             f"{', '.join(str(r.get('ref')) for r in routes)} (closed, yet the claim "
             f"is still unrecovered). " if routes else "")
    last = " This is the last request the backstop files for this claim." \
        if n >= OWNER_ROUTE_MAX else ""
    text = f"""\
Observed by host {host} (WatchTower backstop / orphan sweep, read-only on {ref}).

Claim: {ref} ({a['queue']}) status in_progress, claimed by {item.get('claimed_by') or '-'}
session {item.get('claimed_session_id') or '-'} on host {item.get('claimed_machine') or '(none recorded)'}
since {item.get('claimed_at') or '?'}.
Evidence: {a['evidence']}; {a.get('idle_s', 0)}s of store idle. {prior}

{ref} is GitHub-backed. GitHub issue edits take no precondition, so an
automatic reopen or block could overwrite a claim another host wrote after
this host read it (WT-39). The automation therefore leaves {ref} untouched
and asks for an explicit recovery instead. Missing local evidence does not
prove the worker is dead.

Steps (request {n} of at most {OWNER_ROUTE_MAX}):
1. Re-read {ref} (`wt find {ref} --json`). If the claim changed (other
   worker/session/host), it closed, or it has an open question, close this
   request: nothing to recover.
2. On {host}: `wt liveness {ref}`, and check the session/process named above.
   - Alive or working: close this request.
   - Dead: hand it back explicitly with `wt release {ref}` from {host}
     (it refuses a ticket with an open question; leave that one alone), then
     close this request citing the release.
3. Unsure: record the evidence gap and preserve a real named-person or ticket
   gate. Future evidence needs a permanent check on a close, never a timer.
   Ask a human (`wt block`) only for a credential or device you established
   is missing.{last}

Safe stop. This request does not authorize closing or editing {ref}'s body,
stopping a worker you have not proven dead, or resetting or extending any
budget, review, deadline or grant.

Done when: {ref} was released after its claimed session was proven dead, or its
claim is shown alive or changed.
"""
    item_ = q.enqueue(
        note=f"Recover {ref}: GitHub claim on {host} looks orphaned; automation will not reopen it",
        title=f"Claim recovery: {ref} on {host} (#{n})",
        text=text, accept_line=f"{ref} released after proven death, or shown alive or changed",
        project=workers._alert_launch_failure_queue(OWNER_ROUTE_QUEUE),
        source="wt", item_type="bug", priority="p2", readiness="ready",
        dedupe_key=f"{_owner_route_key(item)}#{n}")
    return str(item_.get("ref") or "")


def route_github_recovery(item: Dict[str, Any], by_ref: Dict[str, Dict[str, Any]],
                          now: float, evidence: str, stall: float = 0.0) -> str:
    """Route recovery of a GitHub claim the orphan sweep judged orphaned (WT-39)
    instead of reopening it. Returns the filed ref, or '' when a request is
    open, routing is exhausted, or one closed less than ``stall`` ago."""
    due, _ = _owner_route_due(item, by_ref, now, stall or stall_s())
    if not due:
        return ""
    project = str(item.get("project") or "")
    a = {"ref": item.get("ref"), "queue": project, "evidence": evidence,
         "idle_s": int(max(0.0, now - _store_activity(item)))}
    routed = _route_owner_host(item, a, by_ref, now)
    if routed:
        where = _foreign_host(item) or q.machine_tag()
        q._log("ORPHAN_ROUTE", f"{item.get('ref')} held on {where}: {evidence}; "
               f"routed to {routed} (GitHub claims are never auto-reopened)", queue=project)
    return routed


HEARTBEAT_RENEW_S = 600.0


def _renew_claim_heartbeat(item: Dict[str, Any], now: float) -> str:
    """Owning-host side: renew the shared claim heartbeat of a GitHub claim
    held here whose local proof reads alive, at most every HEARTBEAT_RENEW_S.
    The backend re-reads the issue and writes only if the claim is unchanged."""
    if _foreign_host(item) or not item.get("claimed_machine"):
        return ""
    age = claim_heartbeat_age(item, now)
    if age is not None and age < HEARTBEAT_RENEW_S:
        return ""
    backend = q._github_backend_for_project(str(item.get("project") or ""))
    if backend is None or not hasattr(backend, "renew_claim_heartbeat"):
        return ""
    try:
        ok = backend.renew_claim_heartbeat(
            item.get("ref"), claimed_by=str(item.get("claimed_by") or ""),
            session_id=str(item.get("claimed_session_id") or ""))
    except Exception as exc:  # noqa: BLE001 - the next sweep retries
        return f"failed: {exc}"
    return "renewed" if ok else "claim changed"


def claim_owner(item: Dict[str, Any], ctx: Optional[ResolverContext] = None) -> Verdict:
    """Is the process bound to this claim alive? ``alive`` on any live source;
    ``dead`` = death evidence + engine checks + no live source; else
    ``unproven``. An ambient claim is never dead."""
    from . import workers
    ctx = ctx or ResolverContext()
    cp = claim_proc_of(item)
    if cp is None and item.get("status") != q.PARKED_STATUS:
        cp = _legacy_proc(item, ctx)
    if cp is None:
        if item.get("status") == "in_progress":
            builder = _active_handback(item, ctx)
            if builder:
                return Verdict("alive", "active_handback", "",
                               {"session_id": builder, "engine": "claude"})
        source = _bound_session_working(item, ctx) \
            if item.get("status") != q.PARKED_STATUS else ""
        if source:
            return Verdict("alive", source, "", None)
        return Verdict("unproven", "", "no claim_proc (legacy claim)", None)
    sid = str(cp.get("session_id") or item.get("claimed_session_id") or "")
    if sid and _registry_alive(sid):
        return Verdict("alive", "claude_registry", "", cp)
    if sid and session_process_live(dict(item, claimed_session_id=sid), ctx):
        # WT-127: the bound pid can be gone while the session runs on in a
        # resume no record knows (e.g. CCC-hosted), quietly waiting.
        return Verdict("alive", "session_process", "", cp)
    if sid and any(w.get("alive") and str(w.get("session_id") or "") == sid
                   and workers.record_liveness(w)[0] == "alive" for w in ctx.rows()):
        return Verdict("alive", "wt_record", "", cp)
    if (cp.get("bound") == "ambient" or not cp.get("pid")) and sid:
        # An ambient claim has no process to probe, but a session whose
        # transcript/rollout was written recently is demonstrably working
        # (OPS-1487): any engine, since an ambient claim records none.
        engines = [cp["engine"]] if cp.get("engine") else _TRANSCRIPT_ENGINES
        for engine in engines:
            mt = _transcript_mtime(str(engine), sid)
            if mt and ctx.now - mt < RECENT_SESSION_S:
                return Verdict("alive", "session_transcript", "", cp)
    if cp.get("bound") == "ambient" or not cp.get("pid"):
        return Verdict("unproven", "", "ambient claim (no bound process)"
                       if cp.get("bound") == "ambient" else "no pid recorded", cp)
    state, why, extra = workers.record_liveness(cp)
    if state == "alive":
        return Verdict("alive", "bound_process", "", cp)
    died_at = q._iso_ts(extra.get("ended_at")) or float(cp.get("died_at") or 0) or ctx.now
    blocked = _engine_checks(cp, sid, died_at, ctx)
    if blocked:
        return Verdict("unproven", "", f"{why}; {blocked}", cp)
    reg, reg_why = _registry_state(sid) if sid else ("", "")
    if reg == "unproven":
        # a live registry pid with no start token: neither proof of life nor
        # of death (a reused pid with a mismatched token does not veto)
        return Verdict("unproven", "", f"{why}; {reg_why}", cp)
    return Verdict("dead", "", why, cp)


# --------------------------------------------------------------- backstop (D3)
# A floor under every row's own handler: once per reconciler tick (after
# reconcile_stages) and on ``wt stages tick``. It acts only where the row's
# owner is not proven at work and the ticket has been idle for STALL_S (the
# answer floors and 1-tick rows use their own clocks), and never twice on the
# same (ref, row, fingerprint): a second stall escalates to a human instead.
# Every write is a CAS (``queue.recover_claim`` / ``queue.pa_transition``).

STALL_S = 1800.0
_SKIP_OWNERS = ("human", "terminal", "dependency", "time", "release")
_LOOP_GUARDED = ("stage", "spawn", "reopen", "resume", "assessment_run_ops")
# "1 tick" rows whose state can be transient between two writes of one
# command (plan_verdict, then block) wait this long before acting.
ONE_TICK_S = 120.0


def stall_s() -> float:
    try:
        return float(os.environ.get("WATCHTOWER_STALL_S", STALL_S))
    except (TypeError, ValueError):
        return STALL_S


def fingerprint(item: Dict[str, Any],
                by_ref: Optional[Dict[str, Dict[str, Any]]] = None) -> str:
    """The state a backstop decision was made on: the projected dims plus the
    fields any owner's progress moves (``updated_at``, history length,
    ``answered_at``, ``pending_answer``, the backstop count, the stage key).
    ``backstop.fingerprint`` / ``.at`` are left out, so the record can store
    the fingerprint it produced."""
    import hashlib
    import json
    try:
        dims: Any = list(project(item, by_ref if by_ref is not None else {}))
    except Exception as exc:  # noqa: BLE001 - an unprojectable state still fingerprints
        dims = ["unprojectable", str(exc)]
    bs = item.get("backstop") if isinstance(item.get("backstop"), dict) else {}
    payload = [dims, item.get("updated_at"), q.history_total(item),
               item.get("answered_at"), item.get("pending_answer"),
               [bs.get("state"), bs.get("action"), bs.get("count")],
               (item.get("stage_session") or {}).get("key")]
    return hashlib.sha1(json.dumps(payload, sort_keys=True, default=str).encode()
                        ).hexdigest()[:16]


def _store_activity(item: Dict[str, Any]) -> float:
    ss = item.get("stage_session") or {}
    hist = item.get("history") or []
    ts = [q._iso_ts(item.get("updated_at")), q._iso_ts(item.get("claimed_at")),
          q._iso_ts(ss.get("spawned_at")),
          q._iso_ts((item.get("pending_answer") or {}).get("state_at")),
          q._iso_ts((item.get("parked") or {}).get("at"))]
    ts += [q._iso_ts(h.get("at")) for h in hist[-5:] if isinstance(h, dict)]
    return max(ts)


def _file_activity(item: Dict[str, Any], ctx: "ResolverContext") -> float:
    """Transcript / log mtimes of the claim's session and the stage session."""
    ts = [0.0]
    cp = claim_proc_of(item) or {}
    sid = str(cp.get("session_id") or item.get("claimed_session_id") or "")
    if sid:
        # An ambient claim records no engine (no worker record to copy it
        # from), so its session may be a Codex rollout or Kimi wire as well
        # as a Claude transcript: probe every engine rather than guess (OPS-102).
        for engine in ([cp["engine"]] if cp.get("engine") else _TRANSCRIPT_ENGINES):
            try:
                ts.append(_transcript_mtime(str(engine), sid))
            except Exception:  # noqa: BLE001
                pass
    ss = item.get("stage_session") or {}
    if ss.get("worker_id"):
        rec = next((w for w in ctx.rows() if str(w.get("worker_id") or "") == ss["worker_id"]),
                   None)
        try:
            from . import stages
            ts.append(stages._activity_mtime(rec or {"log": ss.get("log", "")}))
        except Exception:  # noqa: BLE001
            pass
    return max(ts)


def last_activity(item: Dict[str, Any], ctx: Optional["ResolverContext"] = None) -> float:
    """Latest sign of progress: store timestamps (``updated_at``, history, the
    stage spawn, ``pending_answer.state_at``, ``parked.at``) and the claim's /
    stage's transcript or log mtime."""
    return max(_store_activity(item), _file_activity(item, ctx or ResolverContext()))


def _stage_verdict(item: Dict[str, Any], proof: Dict[str, str], ctx: "ResolverContext",
                   now: float) -> Tuple[str, str]:
    from . import workers
    ss = item.get("stage_session") or {}
    if ss.get("key") != proof.get("key"):
        return "none", f"no stage session for {proof.get('key')}"
    wid = str(ss.get("worker_id") or "")
    if wid:
        rec = next((w for w in ctx.rows() if str(w.get("worker_id") or "") == wid), None)
        if rec and rec.get("alive") and workers.record_liveness(rec)[0] == "alive":
            return "alive", f"stage {wid} running"
        return "dead", f"stage {wid} not running"
    if q._iso_ts(ss.get("waiting_until")) > now:
        return "alive", f"launch cooldown until {ss.get('waiting_until')}"
    return "none", "no stage session running"


def _staffed(queue: str, ctx: "ResolverContext") -> bool:
    from . import workers
    return any(str(w.get("queue") or "") == queue and w.get("alive")
               and not workers._worker_released(w) and w.get("kind") != "adhoc"
               and not w.get("stage") for w in ctx.rows())


def _sent_back_window(item: Dict[str, Any], now: float) -> bool:
    """A live sent-back claim inside its release window (WT-34 owns it)."""
    sb = item.get("sent_back")
    if not isinstance(sb, dict) or sb.get("progress_at"):
        return False
    dl = q._sent_back_deadline(item, q._sent_back_minutes(item))
    return bool(dl) and now < dl


def _resume_first(item: Dict[str, Any]) -> bool:
    """A review rejection whose builder session was never resumed (WT-30):
    resume it before handing the work to someone else."""
    r = item.get("resume")
    if not (item.get("gate_feedback") and isinstance(r, dict) and r.get("state") == "pending"):
        return False
    sid = str(item.get("claimed_session_id") or "")
    engine = str((item.get("claim_proc") or {}).get("engine") or "claude")
    try:
        from . import answers
        return answers._resumable(engine, sid)
    except Exception:  # noqa: BLE001
        return False


def _answer_floor(item: Dict[str, Any], row: Row, ctx: "ResolverContext",
                  now: float) -> Tuple[str, str, str, str]:
    """(verdict, evidence, action, reason) for the answer rows."""
    from . import answers
    pa = item.get("pending_answer") or {}
    age = now - q._iso_ts(pa.get("state_at"))
    lease = float(answers.ROUTE_LEASE_S)
    if row.id == "answer.parked_bare":
        return "none", "parked with no answer record", "reopen", "parked with no answer (handoff)"
    if q._release_reserved(item, now):
        return "reserved", f"explicit reservation until {pa.get('affinity_until')}", "", ""
    if row.id == "answer.plan_conflict":
        return "conflict", f"answer {pa.get('state')} under an active plan gate", \
            "answer_plan_conflict", answers.PLAN_ACTIVE_REASON
    if row.id == "answer.affinity_expired":
        return "expired", f"reserved until {pa.get('affinity_until')}", "answer_handoff", \
            "affinity expired (backstop)"
    if row.id == "answer.affinity":
        if answers.worker_alive(str(pa.get("prior_worker_id") or "")):
            return "alive", "prior worker alive", "", ""
        if age < lease:
            return "unproven", "prior worker gone", "", ""
        return "dead", "prior worker gone", "answer_handoff", "prior worker gone (backstop)"
    if row.id == "answer.routing":
        if age < 2 * lease:
            return "lease", f"routing {int(age)}s", "", ""
        return "stale", f"routing {int(age)}s > 2x lease", "answer_handoff", \
            f"answer stuck routing {int(age)}s (backstop)"
    if row.id in ("answer.queued", "answer.delivering"):
        led = delivery_row(answers.answer_key(str(item.get("ref") or ""),
                                              str(pa.get("prior_session_id") or ""),
                                              pa.get("gen")))
        if led and led.get("state") in ("sending", "pending"):
            # D4: the delivery sweep owns a sent answer until its window closes
            sent_age = now - float(led.get("sent_at") or 0)
            if sent_age < float(led.get("expire_s") or 0) + 2 * _receipt_window_s() + lease:
                return "pending", f"receipt pending {int(sent_age)}s", "", ""
    if row.id == "answer.queued":
        floor = float(answers.ANSWER_QUEUE_TTL_S) + lease
        if age < floor:
            return "lease", f"queued {int(age)}s", "", ""
        return "stale", f"queued {int(age)}s > TTL+lease", "answer_handoff", \
            f"queued answer never delivered in {int(age)}s (backstop)"
    # answer.delivering
    v = claim_owner(item, ctx)
    if age >= lease * (answers.MAX_DELIVERY_ATTEMPTS + 1):
        return v.verdict, f"delivering {int(age)}s", "answer_handoff", \
            f"answer delivery stuck {int(age)}s (backstop)"
    if v.verdict == "dead" and age >= lease:
        return "dead", v.evidence, "answer_handoff", f"resumed session dead: {v.evidence}"
    return v.verdict, v.evidence or f"delivering {int(age)}s", "", ""


# ------------------------------------------------ silent live claims (WT-153)
# claim_owner "alive" proves the process exists, not that it works: a worker
# whose turn ended (or wedged) keeps its registry row and its claim forever.
# A claim whose session transcript / worker log has been quiet for
# silent_claim_s is nudged once per silence (purpose "nudge", ledger meta kind
# silent_claim). If the nudge gets no reply within silent_response_s
# and the session has been silent for at least SILENT_RELEASE_S,
# the WatchTower worker is released (stop sentinel): the released-worker
# reaper ends it after RELEASED_TTL_S without a session write (WT-202), the
# dead-owner reopen hands the ticket
# back, and staffing spawns a fresh worker that inherits the worktree.

# Claude's prompt cache lives one hour after the session's last call. A nudge
# sent at 60 min always missed it (23 of 23 in Dec 18-24); sweeps landed up to
# 5 min late, so 50 min keeps the wake-up inside the hour (WT-194).
SILENT_CLAIM_S = 3000.0
SILENT_RESPONSE_S = 1800.0
# Releasing keeps the full hour of silence, so nudging sooner does not take
# claims away sooner from a worker that read the nudge.
SILENT_RELEASE_S = 3600.0
# The nudge itself lands in the transcript, so a bare file write this soon after
# it proves nothing. Inside the window only the claimant's own ticket entry or
# model output is a reply (WT-202); any later write is one.
SILENT_REPLY_GRACE_S = 120.0
_REPLY_TAIL_BYTES = 2 << 20
_SILENT_ACTIONS = ("nudge_claim", "release_silent_worker")


def _env_s(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, default))
    except (TypeError, ValueError):
        return default


def silent_claim_s() -> float:
    return _env_s("WATCHTOWER_SILENT_CLAIM_S", SILENT_CLAIM_S)


def silent_response_s() -> float:
    return _env_s("WATCHTOWER_SILENT_RESPONSE_S", SILENT_RESPONSE_S)


def _claim_session(item: Dict[str, Any]) -> str:
    cp = claim_proc_of(item) or {}
    return str(cp.get("session_id") or item.get("claimed_session_id") or "")


def _claim_worker_row(item: Dict[str, Any], sid: str,
                      ctx: "ResolverContext") -> Optional[Dict[str, Any]]:
    """The live WatchTower worker record running this claim's session."""
    wid = str(item.get("claimed_by") or "")
    rows = [w for w in ctx.rows() if w.get("alive") and sid
            and str(w.get("session_id") or "") == sid]
    return next((w for w in rows if str(w.get("worker_id") or "") == wid),
                rows[0] if rows else None)


def _session_writes(item: Dict[str, Any], sid: str,
                    row: Optional[Dict[str, Any]], now: float) -> float:
    """Newest session write: transcript/rollout/wire and the worker log.
    0 when no clock is readable (then silence is never inferred)."""
    cp = claim_proc_of(item) or {}
    engines = [cp["engine"]] if cp.get("engine") else list(_TRANSCRIPT_ENGINES)
    if row and row.get("engine") and row["engine"] not in engines:
        engines.append(str(row["engine"]))
    ts = [0.0]
    for engine in engines:
        try:
            ts.append(_transcript_mtime(str(engine), sid))
        except Exception:  # noqa: BLE001
            pass
    if row:
        log = str(row.get("log") or "")
        if log:
            try:
                ts.append(os.path.getmtime(log))
            except OSError:
                pass
    return max(ts)


def _entry_actor(h: Dict[str, Any]) -> Dict[str, Any]:
    """Who wrote a history entry. The local store nests it under ``by``; GitHub
    keeps it on the entry, mostly as a bare ``worker`` whose ``kind`` is absent
    or means something else (a block's ``input``)."""
    if isinstance(h.get("by"), dict):
        return h["by"]
    kind = h.get("kind")
    if kind not in ("worker", "human", "system"):
        kind = "worker" if h.get("worker") or h.get("session_id") else "system"
    return dict(h, kind=kind)


def _claim_progress(item: Dict[str, Any]) -> float:
    """Store-side progress by a person or worker: the claim, an answer, a
    resume, or any non-system history event. System writes (heartbeats,
    backstop marks, syncs) are not the worker's progress."""
    ts = [q._iso_ts(item.get("claimed_at")), q._iso_ts(item.get("answered_at")),
          q._iso_ts((claim_proc_of(item) or {}).get("resumed_at"))]
    for h in (item.get("history") or [])[-20:]:
        if isinstance(h, dict) and _entry_actor(h).get("kind") not in (None, "system"):
            ts.append(q._iso_ts(h.get("at")))
    return max(ts)


def _silent_nudges(ref: str, claimed_at: str) -> List[Dict[str, Any]]:
    return [r for r in deliveries(purpose="nudge")
            if (r.get("meta") or {}).get("kind") == "silent_claim"
            and r.get("ref") == ref
            and (r.get("meta") or {}).get("claimed_at") == claimed_at]


def _claimant_wrote_since(item: Dict[str, Any], sid: str, since: float) -> bool:
    """The claimant itself added a ticket event (comment, progress) after ``since``."""
    ids = {str(item.get("claimed_by") or ""), sid} - {""}
    for h in (item.get("history") or [])[-20:]:
        if not isinstance(h, dict):
            continue
        by = _entry_actor(h)
        if (by.get("kind") == "worker"
                and ids & {str(by.get("worker") or ""), str(by.get("session_id") or "")}
                and q._iso_ts(h.get("at")) > since):
            return True
    return False


def _model_output_at(ev: Dict[str, Any], engine: str) -> float:
    """When this transcript record is the model's own text or tool call: its
    time, else 0. API-error stand-ins are not output: a worker that only hit
    an error is the stuck case the nudge exists for."""
    if engine == "claude":
        msg = ev.get("message")
        if (ev.get("type") != "assistant" or ev.get("isApiErrorMessage") or ev.get("error")
                or not isinstance(msg, dict) or msg.get("model") == "<synthetic>"):
            return 0.0
        content = msg.get("content")
        if isinstance(content, list) and not any(
                isinstance(c, dict) and c.get("type") in ("text", "tool_use") for c in content):
            return 0.0
        return q._iso_ts(ev.get("timestamp")) if content else 0.0
    if engine == "codex":
        p = ev.get("payload")
        if ev.get("type") != "response_item" or not isinstance(p, dict):
            return 0.0
        kind = str(p.get("type") or "")
        if (kind == "message" and p.get("role") == "assistant") or kind.endswith("_call"):
            return q._iso_ts(ev.get("timestamp"))
        return 0.0
    e = ev.get("event")
    if ev.get("type") == "context.append_loop_event" and isinstance(e, dict) and (
            e.get("type") == "tool.call"
            or (e.get("type") == "content.part"
                and (e.get("part") or {}).get("type") == "text")):
        try:
            return float(ev.get("time") or 0) / 1000.0
        except (TypeError, ValueError):
            return 0.0
    return 0.0


def _model_replied_since(engine: str, sid: str, since: float) -> bool:
    """The session's transcript holds model output newer than ``since``."""
    import glob
    import json
    from . import receipts
    if engine == "kimi":
        home = os.environ.get("KIMI_CODE_HOME") or os.path.expanduser("~/.kimi-code")
        paths = glob.glob(os.path.join(glob.escape(home), "sessions", "*", glob.escape(sid),
                                       "agents", "*", "wire.jsonl"))
    else:
        paths = [str(receipts._transcript_stat(sid, engine).get("path") or "")]
    for path in filter(None, paths):
        try:
            with open(path, "rb") as f:
                start = os.fstat(f.fileno()).st_size - _REPLY_TAIL_BYTES
                if start > 0:
                    f.seek(start)
                    f.readline()  # partial first line
                for raw in f:
                    try:
                        ev = json.loads(raw)
                    except ValueError:
                        continue
                    if isinstance(ev, dict) and _model_output_at(ev, engine) > since:
                        return True
        except OSError:
            continue
    return False


def _silent_claim(item: Dict[str, Any], ctx: "ResolverContext",
                  now: float) -> Dict[str, Any]:
    """WT-153 decision for a claim whose owner reads alive: ``action`` ''
    (working, or no readable clock), ``nudge_claim`` or
    ``release_silent_worker``; ``evidence`` for ``wt liveness``."""
    from . import workers
    out: Dict[str, Any] = {"action": "", "reason": "", "evidence": "", "silent_s": 0}
    pa_state = (item.get("pending_answer") or {}).get("state", "none")
    if (item.get("status") != "in_progress" or item.get("needs_input")
            or item.get("parked") or pa_state not in q.ANSWER_SETTLED
            or (item.get("claimed_machine") or q.machine_tag()) != q.machine_tag()):
        return out
    sid = _claim_session(item)
    if not sid:
        return out
    row = _claim_worker_row(item, sid, ctx)
    writes = _session_writes(item, sid, row, now)
    if writes <= 0:
        return out
    last = max(writes, _claim_progress(item))
    silent = max(0.0, now - last)
    claimed_at = str(item.get("claimed_at") or "")
    ref = str(item.get("ref") or "")
    nudges = _silent_nudges(ref, claimed_at)
    nudge = max(nudges, key=lambda r: float(r.get("sent_at") or 0)) if nudges else None
    nudged_at = float(nudge.get("sent_at") or 0) if nudge else 0.0
    engine = str((row or {}).get("engine") or (claim_proc_of(item) or {}).get("engine")
                 or "claude")
    answered = bool(nudge) and (last > nudged_at + SILENT_REPLY_GRACE_S
                                or _claimant_wrote_since(item, sid, nudged_at)
                                or _model_replied_since(engine, sid, nudged_at))
    out.update(silent_s=silent, session_id=sid, claimed_at=claimed_at,
               worker_id=str((row or {}).get("worker_id") or item.get("claimed_by") or ""),
               engine=engine,
               fifo=str((row or {}).get("fifo") or ""), has_worker=bool(row))
    mins = int(silent // 60)
    if row is not None and workers._worker_released(row):
        if nudge and not answered:
            out["evidence"] = (f"silent {mins}m; silent-claim nudge unanswered; worker "
                               "released, the reaper ends it and the claim reopens")
        return out
    if silent < silent_claim_s():
        if nudge and answered:
            out["evidence"] = "answered the silent-claim nudge"
        return out
    if row is None or row.get("kind") == "adhoc" or row.get("stage"):
        # An ambient/interactive claim (wt-cli-*, CCC-hosted) may be a person's
        # conversation: report the silence, never steer it automatically.
        out["evidence"] = (f"silent {mins}m (no session write); not a WatchTower "
                           "queue worker, so not nudged")
        return out
    if nudge is None or answered:
        out.update(action="nudge_claim", evidence=f"silent {mins}m (no session write)",
                   reason=f"live claim owner silent {mins}m")
        return out
    since = now - nudged_at
    out["evidence"] = (f"silent {mins}m; silent-claim nudge {int(since // 60)}m ago "
                       f"({nudge.get('state') or '?'}) unanswered")
    if since < silent_response_s() or silent < SILENT_RELEASE_S:
        return out
    out.update(action="release_silent_worker",
               reason=f"silent-claim nudge unanswered for {int(since // 60)}m")
    return out


def _silent_nudge_text(item: Dict[str, Any], silent: Dict[str, Any]) -> str:
    from .refs import display_ref
    ref = display_ref(item)
    mins = int(float(silent.get("silent_s") or 0) // 60)
    return (f"WatchTower: you hold {ref} (claimed {silent.get('claimed_at')}) but your session "
            f"has written nothing for {mins} minutes. If your last turn stopped or errored, "
            f"continue {ref} now: run the Resume Check in the worker runbook before you edit, "
            "commit or close anything, then carry on from the last verified checkpoint. If it "
            "needs a person, `wt block` it; if it is finished, `wt close` it. If you no longer "
            f"hold {ref}, ignore this. This message grants no new authorization. If nothing "
            "happens, this worker is released and the ticket goes to a fresh worker.")


def _nudge_silent_claim(item: Dict[str, Any], silent: Dict[str, Any]) -> str:
    """Send the WT-153 stuck-claim nudge (verified ledger) and log it."""
    from . import workers
    ref = str(item.get("ref") or "")
    sid = str(silent.get("session_id") or "")
    wid = str(silent.get("worker_id") or "")
    res = workers.nudge_silent_claim(item, silent, _silent_nudge_text(item, silent))
    state = str(res.get("state") or "")
    q._log("SILENT_CLAIM_NUDGE", f"{ref} {wid or sid[:8]} silent "
           f"{int(float(silent.get('silent_s') or 0) // 60)}m state={state} "
           f"transport={res.get('transport') or '-'} sid={sid}", queue=str(item.get("project") or ""))
    if state == "deferred":
        return "deferred (turn open)"
    return "done" if res.get("ok") or state == "queued" else f"nudge {state}: {res.get('error')}"


def _release_silent_worker(item: Dict[str, Any], silent: Dict[str, Any]) -> str:
    from . import workers
    wid = str(silent.get("worker_id") or "")
    if not wid or not silent.get("has_worker"):
        return "no worker record"
    workers.request_stop(wid, reason=workers.RELEASE_SILENT_CLAIM)
    q._log("SILENT_CLAIM_RELEASE", f"{item.get('ref')} {wid} released: silent-claim nudge "
           "unanswered; the reaper ends it and the dead-owner backstop reopens the claim",
           queue=str(item.get("project") or ""))
    return "done"


def assess(item: Dict[str, Any], by_ref: Optional[Dict[str, Dict[str, Any]]] = None,
           ctx: Optional[ResolverContext] = None, now: Optional[float] = None,
           stall: Optional[float] = None) -> Dict[str, Any]:
    """Read-only: the ticket's row, owner, proof verdict, idle time and the
    backstop action it is due (``action`` '' = none). ``wt liveness`` prints
    this; ``sweep`` applies it."""
    ctx = ctx or ResolverContext()
    now = ctx.now if now is None else now
    stall = stall_s() if stall is None else stall
    by_ref = by_ref if by_ref is not None else {}
    out: Dict[str, Any] = {"ref": str(item.get("ref") or ""),
                           "queue": str(item.get("project") or ""), "row": "", "owner": "",
                           "proof": "", "verdict": "", "evidence": "", "idle_s": 0,
                           "action": "", "reason": ""}
    supervision = item.get("supervision") or {}
    if q.supervision_owns(item) and (supervision.get("state") not in ("cancelled", "completed")
                                   or item.get("status") != "in_progress" or item.get("needs_input")):
        # Same-session supervision keeps the claim while the session is proven
        # at work or still inside the ordinary stall lease. An unproven local
        # claim idle for stall_s is parking (WT-89): fall through so the
        # backstop can reopen it. audit-no-parking flags that shape one sweep
        # later. A person block and an unreadable process scan stay retained.
        expired = False
        if (item.get("status") == "in_progress" and not item.get("needs_input")
                and supervision.get("state") in ("pending_delivery", "paused_unreachable", "running")
                and ctx.ps() is not None):
            v = claim_owner(item, ctx)
            idle = now - max(_store_activity(item), _file_activity(item, ctx))
            expired = v.verdict != "alive" and idle >= stall
        if not expired:
            out.update(owner="takeover", verdict="retained", reason="Same-session supervision owns recovery")
            return out
    if (item.get("pipeline_foreign") and item.get("status") == "in_review"
            and not item.get("needs_input")):
        # The shared hold identifies the owner but only its sidecar knows
        # which gate is pending and how to supervise it.
        host = item.get("pipeline_owner_host")
        out.update(row="review.foreign", owner="pipeline_host", verdict="remote",
                   evidence=f"review held on {host}")
        return out
    if (item.get("status") == "in_progress" and item.get("needs_input") and item.get("claimed_by")
            and _github(out["queue"]) and item.get("claimed_machine") == q.machine_tag()
            and callable(getattr(q._github_backend_for_project(out["queue"]), "park_expired_person_claim", None))):
        v = claim_owner(item, ctx)
        if v.verdict == "alive":
            out.update(row="human.block", owner="human", verdict="alive", proof="claim_owner", evidence=v.evidence)
            return out  # keep owning-host heartbeat evidence current
        idle = now-max(_store_activity(item), _file_activity(item, ctx))
        if ctx.ps() is not None and idle >= stall:
            out.update(row="human.block", owner="human", verdict=v.verdict,
                       evidence=v.evidence, idle_s=int(idle), action="park_person_claim",
                       reason="Expired claim on an unanswered person decision")
            return out
    try:
        row = row_of(item, by_ref, now)
    except (UndeclaredState, UnreachableState, UnclassifiedState) as exc:
        out.update(row="?", verdict="unclassified", evidence=str(exc))
        return out
    proof = prove(item, row)
    out.update(row=row.id, owner=row.owner, proof=proof["kind"]
               + (f":{proof['role']}:{proof['key']}" if proof["kind"] == "stage_session" else ""))
    github = _github(out["queue"])
    verdict, evidence, action, reason = "", "", "", ""
    min_idle: Optional[float] = stall
    if row.id == "answer.unlanded":
        pa = item.get("pending_answer") or {}
        verdict = "human"
        evidence = (f"answer gen {pa.get('gen')} routed at {pa.get('state_at')} but the issue "
                    f"edit never landed (needs_input still set); retry `wt answer` with the "
                    f"same text: it adopts the posted comment and keeps the generation")
    elif row.id.startswith("answer.") and row.id != "answer.await_human":
        verdict, evidence, action, reason = _answer_floor(item, row, ctx, now)
        min_idle = None
    elif row.id == "plan.blocked":
        verdict, evidence = "unowned", "plan blocked with no open question"
        action, reason, min_idle = "unblocked_plan", "plan blocked but nobody is asked", ONE_TICK_S
    elif row.id in ("group.parent.ready", "group.parent.gating_stale"):
        verdict, evidence = "due", f"integration {row.id.rsplit('.', 1)[-1]}"
        action, reason = "group_sweep", "group integration due but not run"
    elif row.id == "group.parent.gating":
        verdict, evidence = "lease", "integration gates running"
    elif row.id == "dep.stuck":
        verdict, evidence = "unescalated", f"blocker {q.blocker_verdict(item, by_ref)[1]} stuck"
        action, reason, min_idle = "escalate_blockers", "stuck blocker not escalated", None
    elif row.owner in _SKIP_OWNERS:
        verdict = "human" if row.owner == "human" else row.owner
    elif proof["kind"] == "stage_session":
        verdict, evidence = _stage_verdict(item, proof, ctx, now)
        if verdict != "alive":
            action, reason = "stage", f"{proof['role']} not at work ({evidence})"
    elif row.id == "assess.filing":
        verdict, evidence = "due", "assessment ops pending"
        action, reason = "assessment_run_ops", "assessment filing stalled"
    elif row.id == "work.unowned":
        # No claimer to protect; only a provably live bound session vetoes.
        v = claim_owner(item, ctx) if claim_proc_of(item) else None
        if v is not None and v.verdict == "alive":
            verdict, evidence = "alive", v.evidence or v.source
        else:
            verdict = "unowned"
            evidence = "in_progress with no claimer" + (f" ({v.evidence})" if v else "")
            if github:
                # WT-39: no claimer on the read is no promise at write time:
                # a foreign claim can land before an unconditional body write.
                due, routed = _owner_route_due(item, by_ref, now, stall)
                evidence += f"; {routed}" if routed else ""
                if due:
                    action, reason = "route_owner_host", "in_progress with no claimer (GitHub)"
            else:
                action, reason = "reopen", "in_progress with no claimer and no live owner"
    elif proof["kind"] == "claim_owner" and github and _foreign_host(item):
        verdict, evidence, min_idle = _foreign_claim(item, now, stall)
        if verdict != "remote":
            due, routed = _owner_route_due(item, by_ref, now, stall)
            evidence += f"; {routed}" if routed else ""
            if due:
                action, reason = "route_owner_host", f"claim owner {verdict} ({evidence})"
    elif proof["kind"] == "claim_owner":
        v = claim_owner(item, ctx)
        verdict, evidence = v.verdict, v.evidence or v.source
        if _sent_back_window(item, now):
            evidence = "sent back; inside its release window (WT-34)"
        elif v.verdict == "alive":
            # WT-153: a live owner is not proof of progress. A session that
            # has written nothing for silent_claim_s is nudged, then released.
            owner_item = dict(item, claimed_session_id=v.proc["session_id"]) if (
                v.source == "active_handback") else item
            silent = _silent_claim(owner_item, ctx, now)
            if silent["evidence"]:
                evidence = f"{evidence}; {silent['evidence']}"
                out["idle_s"] = int(silent["silent_s"])
            if silent["action"]:
                action, reason, min_idle = silent["action"], silent["reason"], None
                out["silent"] = silent
        elif (github and item.get("claimed_machine") == q.machine_tag()
              and callable(getattr(q._github_backend_for_project(out["queue"]), "recover_expired_claim", None))):
            # Cross-host body exclusion now fences the fresh re-read and
            # release. The owning host still re-proves liveness inside it.
            action, reason = "reopen", f"owning-host GitHub claim lease expired ({v.evidence})"
        elif github:
            # Old/unknown host or backend without serialized lease recovery:
            # preserve the claim and request owning-host evidence.
            due, routed = _owner_route_due(item, by_ref, now, stall)
            evidence += f"; {routed}" if routed else ""
            if due:
                action, reason = "route_owner_host", f"claim owner {v.verdict} ({v.evidence})"
        elif v.verdict == "dead":
            action = "resume" if _resume_first(item) else "reopen"
            reason = f"claim owner dead ({v.evidence})"
        elif ctx.ps() is None:
            evidence += "; process scan unavailable; lease recovery needs readable liveness evidence"
        else:
            # An unobserved local claim is a lease, not permanent ownership.
            # The ordinary idle threshold and recent bound-session evidence
            # still protect active work. No fictional person question is made.
            action, reason = "reopen", f"unobserved local claim lease expired ({v.evidence})"
    elif proof["kind"] == "staffing":
        from . import config, workers
        queue = out["queue"]
        if not q.placement_allows(item):
            # This host cannot staff the ticket. Repeated local spawn attempts
            # must not turn a deliberate machine pin into an owner question.
            verdict, evidence = "remote", f"placement {item.get('placement')} (this machine: {q.machine_placement()})"
        elif _staffed(queue, ctx):
            verdict = "staffed"
        elif github or not config.auto_drain(queue):
            verdict, evidence = "unstaffed", "auto_drain off" if not github else "github"
        else:
            engine = config.engine(queue)
            cooldown = workers.active_launch_failure_cooldown(queue, engine)
            if cooldown:
                verdict, evidence = "unstaffed", f"{engine} launch cooldown"
            else:
                verdict, evidence = "unstaffed", "no effective worker"
                action, reason = "spawn", "open work, no effective worker"
    if action and min_idle is not None:
        idle = now - _store_activity(item)
        # A foreign claim's session files are not on this host (WT-39).
        if idle >= min_idle and not (github and _foreign_host(item)):
            idle = now - max(_store_activity(item), _file_activity(item, ctx))
        out["idle_s"] = int(max(0.0, idle))
        if idle < min_idle:
            action, reason = "", ""
    elif action and action not in _SILENT_ACTIONS:
        out["idle_s"] = int(max(0.0, now - _store_activity(item)))
    if action in _LOOP_GUARDED:
        bs = item.get("backstop") if isinstance(item.get("backstop"), dict) else {}
        if bs.get("state") == row.id and bs.get("fingerprint") == fingerprint(item, by_ref):
            if bs.get("action") == "resume" and action in ("resume", "reopen"):
                action, reason = "reopen", "resumed builder made no progress"
            else:
                action = "escalate"
                reason = (f"second stall in {row.id} after backstop "
                          f"{bs.get('action')} ({reason})")
    if action == "stage":
        from . import stages
        if not any(d["role"] == proof["role"] and d["key"] == proof["key"]
                   for d in stages.desired([item])):
            action, reason = "escalate", f"no supervisor for state {row.id}"
    out.update(verdict=verdict, evidence=evidence, action=action, reason=reason)
    return out


# Answer floors: one declared edge each (E5 / E10 / E11), CAS on the gen.
def _floor_routing(ref: str, gen: int, reason: str) -> Optional[Dict[str, Any]]:
    return q.pa_transition(ref, gen, "routing", "handed_off", from_status="awaiting_answer",
                           reopen=True, route="reopen", reason=reason)


def _floor_bound(ref: str, gen: int, reason: str) -> Optional[Dict[str, Any]]:
    return q.pa_transition(ref, gen, ("delivering", "queued"), "handed_off",
                           from_status="in_progress", reopen=True, route="reopen",
                           reason=reason)


def _floor_affinity(ref: str, gen: int, reason: str) -> Optional[Dict[str, Any]]:
    return q.pa_transition(ref, gen, "affinity", "handed_off", from_status="open",
                           reason=reason)


def _answer_handoff(item: Dict[str, Any], reason: str) -> bool:
    pa = item.get("pending_answer") or {}
    ref, gen, state = str(item["ref"]), int(pa.get("gen") or 0), pa.get("state")
    if state == "routing":
        return _floor_routing(ref, gen, reason) is not None
    if state in ("delivering", "queued"):
        return _floor_bound(ref, gen, reason) is not None
    if state == "affinity":
        return _floor_affinity(ref, gen, reason) is not None
    return False


def _escalation_question(item: Dict[str, Any], a: Dict[str, Any]) -> str:
    ref = a["ref"]
    return (f"WatchTower backstop: {ref} stalled in state {a['row']} (owner {a['owner']}, "
            f"{a['verdict'] or '-'}: {a['evidence'] or '-'}); {a['reason']}. Decide: "
            f"`wt answer {ref} \"...\"` to continue, `wt release {ref} --force` to hand "
            f"it to the pool, or close it.")


def _expect(item: Dict[str, Any], by_ref: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    return {"status": item.get("status"), "claimed_by": item.get("claimed_by"),
            "claimed_session_id": item.get("claimed_session_id"),
            "claim_proc": item.get("claim_proc"), "supervision": item.get("supervision"),
            "fingerprint": fingerprint(item, by_ref)}


def _log_backstop(a: Dict[str, Any], result: str) -> None:
    q._log("BACKSTOP", f"{a['ref']} state={a['row']} owner={a['owner']} proof={a['proof']} "
           f"verdict={a['verdict'] or '-'} evidence={(a['evidence'] or '-')[:200]} "
           f"idle={a['idle_s']}s action={a['action']}"
           + ("" if result == "done" else f" ({result})"), queue=a["queue"])


_CLAIM_KEYS = ("status", "claimed_by", "claimed_session_id", "claimed_machine",
               "needs_input")
_BLOCK_EXPECT = _CLAIM_KEYS + ("claim_heartbeat",)


def _github_snapshot_stale(item: Dict[str, Any], a: Dict[str, Any],
                           by_ref: Dict[str, Dict[str, Any]],
                           now: Optional[float]) -> Tuple[str, Dict[str, Any]]:
    """('', expect) when a fresh read of the issue still calls for this
    escalation, else (why not, {}) (WT-39). The sweep decides from a list snapshot that can lag
    the shared issue (a cached list, another host's writes) and GitHub has no
    compare-and-swap, so re-read the claim and re-decide before asking a
    human. A failed read posts nothing; the next sweep retries. ``expect`` is
    what the block re-checks under the backend's body lock right before it
    writes (see ``GitHubIssuesBackend.block``)."""
    try:
        fresh = q.get(a["ref"])
    except Exception as exc:  # noqa: BLE001 - transient lookup is not a decision
        return f"fresh read failed: {exc}", {}
    if not fresh:
        return "race (issue not found)", {}
    changed = [k for k in _CLAIM_KEYS if fresh.get(k) != item.get(k)]
    if changed:
        return f"race (claim changed: {','.join(changed)})", {}
    again = assess(fresh, by_ref, ResolverContext(now))
    if again["action"] != a["action"]:
        return (f"race (fresh read: {again['verdict'] or '-'} "
                f"{again['evidence'] or ''})".rstrip(), {})
    return "", {k: fresh.get(k) for k in _BLOCK_EXPECT}


def _apply(item: Dict[str, Any], a: Dict[str, Any], by_ref: Dict[str, Dict[str, Any]],
           spawned: set, now: Optional[float] = None) -> str:
    """Carry out one decided action; returns ``done`` or why it did not."""
    ref, action, reason = a["ref"], a["action"], a["reason"]
    evidence = f"{a['verdict']}: {a['evidence']}"
    if action in _SILENT_ACTIONS:
        silent = a.get("silent") or {}
        return (_nudge_silent_claim(item, silent) if action == "nudge_claim"
                else _release_silent_worker(item, silent))
    if action == "park_person_claim":
        backend = q._github_backend_for_project(a["queue"])
        expect = {key: item.get(key) for key in (*_CLAIM_KEYS, "claimed_at", "blocked_at", "block_question", "wait")}
        result = backend.park_expired_person_claim(ref, expect=expect)
        return "done" if result else "race or live proof"
    if action in ("answer_handoff", "answer_plan_conflict"):
        ok = _answer_handoff(item, reason)
        if ok:
            q._log("BACKSTOP_ANSWER_PLAN_CONFLICT" if action == "answer_plan_conflict"
                   else "BACKSTOP_ANSWER_HANDOFF", f"{ref} {a['row']}: {reason}",
                   queue=a["queue"])
        return "done" if ok else "race"
    if action == "group_sweep":
        out = q.group_sweep(only_ref=ref)
        return "done" if out else "not due"
    if action == "escalate_blockers":
        q.escalate_stuck_blockers()
        now_it = q.get(ref) or {}
        if not now_it.get("needs_input"):
            q._log("BACKSTOP_NO_ESCALATION", f"{ref} dep.stuck: the stuck-blocker "
                   "escalation did not flag it", queue=a["queue"])
            return "no_escalation"
        return "done"
    if action == "route_owner_host":
        stale, _ = _github_snapshot_stale(item, a, by_ref, now)
        if stale:
            return stale
        try:
            routed = _route_owner_host(item, a, by_ref, time.time() if now is None else now)
        except Exception as exc:  # noqa: BLE001 - the next sweep retries
            return f"route failed: {exc}"
        where = _foreign_host(item) or q.machine_tag()
        q._log("BACKSTOP_OWNER_ROUTE", f"{ref} held on {where}: {reason}; "
               f"routed to {routed or '?'}", queue=a["queue"])
        return "done" if routed else "route failed: no ref"
    if action == "escalate" or action == "unblocked_plan":
        if _github(a["queue"]):
            # WT-39: never an automated block on a GitHub ticket. A block is
            # a whole-body write GitHub cannot condition on the claim read.
            q._log("BACKSTOP_SKIP", f"{ref} {action} refused: GitHub tickets are "
                   "routed, never blocked automatically (WT-39)", queue=a["queue"])
            return "refused (GitHub: route, never block)"
        question = _escalation_question(item, a)
        if action == "unblocked_plan":
            question = (f"The plan for {ref} is blocked and nobody is asked: "
                        f"`wt plan decide {ref} --accept` or `--retry`, or "
                        f"`wt answer {ref} \"retry\"`.")
            q._log("BACKSTOP_UNBLOCKED_PLAN", f"{ref} plan blocked with no open question",
                   queue=a["queue"])
        if a["row"] == "assess.run.file":
            asmt = item.get("assessment") or {}
            q.assessment_fail(ref, str(asmt.get("token") or ""), a["reason"])
            item = q.get(ref) or item
        done = q.recover_claim(ref, expect=_expect(item, by_ref), action="escalate",
                               reason=reason, evidence=evidence, state=a["row"],
                               question=question)
        return "done" if done else "race"
    if action in ("reopen", "resume"):
        done = q.recover_claim(ref, expect=_expect(item, by_ref), action=action,
                               reason=f"backstop: {reason}", evidence=evidence,
                               state=a["row"])
        if not done:
            return "race"
        if action == "resume":
            from . import cli
            try:
                cli._resume_rejected(done, str(done.get("gate_feedback") or ""))
            except Exception as exc:  # noqa: BLE001 - the next stall reopens it
                return f"resume failed: {exc}"
        return "done"
    # stage / spawn / assessment_run_ops: record first (CAS), then act.
    if action == "spawn" and a["queue"] in spawned:
        return "queue already staffed this sweep"
    if action == "spawn":
        from . import spawn_pacing
        admitted, deferred = spawn_pacing.admit(
            a["queue"], 1, unstaffed=bool(item.get("client_id")),
            client=bool(item.get("client_id")))
        if not admitted:
            q._log("SPAWN_DEFERRED", f"backstop spawn for {ref}: {deferred['reason']}; "
                   "the next sweep retries", queue=a["queue"])
            return f"spawn deferred: {deferred['reason']}"
    marked = q.recover_claim(ref, expect=_expect(item, by_ref), action="mark",
                             reason=f"backstop {action}: {reason}", evidence=evidence,
                             state=a["row"])
    if not marked:
        return "race"
    try:
        if action == "stage":
            from . import stages
            stages.reconcile_stages(only_ref=ref)
        elif action == "assessment_run_ops":
            q.assessment_run_ops(ref)
        elif action == "spawn":
            from . import config, workers
            queue = a["queue"]
            repo = config.repo_path(queue) or str(item.get("repo_path") or "")
            if not repo:
                return "no repo path for the queue"
            spawned.add(queue)
            choice = workers.headroom_launch_choice(queue)
            if choice:
                q._log("HEADROOM_DISPATCH",
                       f"backstop launching {queue} on {choice['engine']} instead of "
                       f"{config.engine(queue)}: {choice['reason']}", queue=queue)
                workers.spawn_workers(queue, 1, engine=choice["engine"],
                                      model=choice["model"], inherit_queue_model=False,
                                      effort=choice["effort"], repo_path=repo)
            else:
                workers.spawn_workers(queue, 1, engine=config.engine(queue), repo_path=repo)
    except Exception as exc:  # noqa: BLE001 - one ticket never stops the sweep
        return f"failed: {exc}"
    return "done"


def report(queue: str = "", ref: str = "", now: Optional[float] = None) -> List[Dict[str, Any]]:
    """``assess`` for every ticket (or one), read-only (``wt liveness``)."""
    items = q.list_items(readonly=True)
    by_ref = with_blockers(items)
    ctx = ResolverContext(now)
    out = []
    for it in items:
        if not ref and config.ticket_is_archived(it):
            continue
        if ref and str(it.get("ref") or "") != ref:
            continue
        if queue and str(it.get("project") or "") != queue:
            continue
        if not ref and it.get("status") == "closed" and \
                (it.get("assessment") or {}).get("status") in (None, "", "none", "done"):
            continue
        out.append(assess(it, by_ref, ctx))
    return out


def sweep(now: Optional[float] = None, only_ref: str = "") -> List[Dict[str, Any]]:
    """One backstop pass: ``assess`` every live ticket and apply the due
    actions. Logs one BACKSTOP line per action. Returns the acted rows."""
    try:
        items = q.list_items(readonly=True)
    except Exception:  # noqa: BLE001
        return []
    by_ref = with_blockers(items)
    ctx = ResolverContext(now)
    acted: List[Dict[str, Any]] = []
    spawned: set = set()
    for it in items:
        if config.ticket_is_archived(it) or config.is_tracker(it.get("project", "")):
            continue
        if only_ref and str(it.get("ref") or "") != only_ref:
            continue
        if it.get("status") == "closed" and \
                (it.get("assessment") or {}).get("status") not in ("due", "running", "filing"):
            continue
        try:
            a = assess(it, by_ref, ctx)
            if not a["action"]:
                if a["verdict"] == "alive" and _github(a["queue"]):
                    hb = _renew_claim_heartbeat(it, ctx.now)
                    if hb.startswith("failed"):
                        q._log("CLAIM_HEARTBEAT", f"{a['ref']} {hb}", queue=a["queue"])
                continue
            result = _apply(it, a, by_ref, spawned, ctx.now)
            _log_backstop(a, result)
            acted.append(dict(a, result=result))
        except Exception as exc:  # noqa: BLE001 - one ticket never stops the sweep
            q._log("BACKSTOP", f"{it.get('ref', '?')} error: {exc}",
                   queue=str(it.get("project") or ""))
    return acted


# ------------------------------------------------------- verified delivery (D4)
# "The transport said ok" is not delivery. ``deliver`` puts a nonce
# ``⟨wt:<delivery_id>⟩`` on the message's last line, records a receipt before
# the send (receipts.record(nonce=), offset = the pre-send transcript size)
# and registers a ledger row under a dedupe key. ``sweep_deliveries`` (daemon
# tick) moves a row to ``confirmed`` only when that nonce landed at/after the
# offset, and to ``lost`` when the receipt is lost / missing / pending past
# twice the window, or the delivery had no receipt source (``unverified``);
# then it runs the purpose's handler (HANDLERS below).

DELIVERIES_FILE: Optional[str] = None   # module override (tests); env wins
DELIVERY_PRUNE_S = 24 * 3600.0
DELIVERY_MAX_ROWS = 2000
DELIVERY_PURPOSES = ("nudge", "release", "plan", "review", "answer", "stage_answer", "resume", "takeover", "provider_recovery")
# Native receipt engines eligible for the existing standalone headless/spawn
# paths. Takeover uses broker receipts for arbitrary engines, without this list.
RECEIPT_ENGINES = ("claude", "codex")
_LIVE_STATES = ("sending", "pending")
# A failed send whose caller did not settle it itself (``settle_failed``) is
# settled by the sweep once this old, so the two never race.
FAILED_SETTLE_GRACE_S = 30.0

# D2.8: every call of a low-level transport (deliver_via_uds,
# write_to_worker_fifo, _write_fifo_frame, peer_uds.send_lines,
# messages.send / deliver_message, cli._resume_session_headless,
# cli._deliver_to_blocked_session) and of ``liveness.deliver`` sits in exactly
# one list. A verified sender reaches a session only through ``deliver``
# (nonce + ledger); an advisory sender's result never feeds a ticket-state
# write; the transport layer is the plumbing itself.
VERIFIED_SENDERS = frozenset({
    "takeover.reconcile", "answers._deliver", "cli._deliver_to_blocked_session", "workers._nudge_one",
    "workers._recover_claimed_claude_workers",
    "workers._deliver_release_instruction", "cli._plan_send", "queue._notify_review", "cli.cmd_plan", "cli._resume_rejected",
    "cli._deliver_reopened_client_reply",
    "cli._deliver_answer", "cli.cmd_gate_ack", "workers.nudge_silent_claim",
})
ADVISORY_SENDERS = frozenset({
    "topics.steer", "answers._wake", "queue._notify_ticket_event", "cli.cmd_comment", "cli.cmd_send",
    "cli.cmd_chat_new", "cli.cmd_chat_nudge", "cli._daemon_loop_ticks", "dashboard._do_post",
    "messages.ask", "messages.stop_displaced_successor",
})
TRANSPORT_LAYER = frozenset({
    "liveness.deliver", "liveness._send_headless", "messages._deliver_fifo",
    "messages._deliver_uds", "workers.write_to_worker_fifo", "workers.interrupt_worker_turn",
    "workers.deliver_via_uds", "workers._deliver_release_instruction_via_uds",
    "workers._send_claude_recovery",
    "workers.spawn_workers", "workers.spawn_run_once_worker",
})


def deliveries_file():
    """``~/.watchtower/deliveries.json`` (next to the outbox, so tests are
    sandboxed by $WATCHTOWER_OUTBOX_FILE); $WATCHTOWER_DELIVERIES_FILE or
    ``DELIVERIES_FILE`` override it."""
    from pathlib import Path
    from . import messages
    env = os.environ.get("WATCHTOWER_DELIVERIES_FILE")
    if env:
        return Path(env).expanduser()
    if DELIVERIES_FILE:
        return Path(DELIVERIES_FILE).expanduser()
    return messages._outbox_file().parent / "deliveries.json"


def _deliveries_lock():
    return deliveries_file().with_suffix(".lock")


def _load_deliveries() -> List[Dict[str, Any]]:
    import json
    try:
        with open(deliveries_file(), "r") as f:
            data = json.load(f)
    except (OSError, ValueError):
        return []
    rows = data.get("deliveries") if isinstance(data, dict) else None
    return [r for r in rows if isinstance(r, dict)] if isinstance(rows, list) else []


def _save_deliveries(rows: List[Dict[str, Any]], now: float) -> None:
    import json
    cutoff = now - DELIVERY_PRUNE_S
    rows = [r for r in rows if float(r.get("sent_at") or 0) >= cutoff][-DELIVERY_MAX_ROWS:]
    path = deliveries_file()
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = str(path) + ".tmp"
    with open(tmp, "w") as f:
        json.dump({"deliveries": rows}, f, indent=1)
    os.replace(tmp, path)


def _mutate_deliveries(fn: Callable[[List[Dict[str, Any]]], Any],
                       now: Optional[float] = None) -> Any:
    now = time.time() if now is None else now
    with q._FileLock(_deliveries_lock()):
        rows = _load_deliveries()
        out = fn(rows)
        _save_deliveries(rows, now)
    return out


def deliveries(state: str = "", purpose: str = "") -> List[Dict[str, Any]]:
    return [r for r in _load_deliveries()
            if (not state or r.get("state") == state)
            and (not purpose or r.get("purpose") == purpose)]


def delivery_row(dedupe_key: str) -> Optional[Dict[str, Any]]:
    """The current row for ``dedupe_key`` (newest not superseded/failed)."""
    for r in reversed(_load_deliveries()):
        if r.get("dedupe_key") == dedupe_key and r.get("state") not in ("superseded", "failed"):
            return r
    return None


def new_delivery_id() -> str:
    import uuid
    return f"dlv-{uuid.uuid4().hex[:12]}"


def _receipt_window_s() -> float:
    from . import receipts
    return receipts._wait_window_s()


def _pre_receipt(sid: str, engine: str, body: str, nonce: str, did: str,
                 transport: str) -> Optional[Dict[str, Any]]:
    """The nonce receipt, recorded before the send; None without a receipt
    source (no session id, or an engine whose transcript is unreadable)."""
    if not nonce or not sid:
        return None
    from . import receipts
    try:
        return receipts.record(sid, body, transport, engine=engine, nonce=nonce,
                               delivery_id=did)
    except Exception:  # noqa: BLE001 - no receipt: the row reads unverified
        return None


def _drop_receipt(rec: Optional[Dict[str, Any]]) -> None:
    if rec:
        from . import receipts
        try:
            receipts.discard(rec["id"])
        except Exception:  # noqa: BLE001
            pass


def _register(row: Dict[str, Any], now: float) -> None:
    def _do(rows):
        rows.append(row)
    _mutate_deliveries(_do, now)


def _finish(did: str, key: str, fields: Dict[str, Any], now: float) -> None:
    """Settle the row after the send; a live outcome supersedes the key's
    older live rows (one pending delivery per dedupe key)."""
    def _do(rows):
        for r in rows:
            if r.get("delivery_id") == did:
                r.update(fields)
            elif (fields.get("state") == "pending" and r.get("dedupe_key") == key
                  and r.get("state") in _LIVE_STATES):
                r["state"] = "superseded"
                r["settled_at"] = now
    _mutate_deliveries(_do, now)


def _unregister(did: str, now: float) -> None:
    def _do(rows):
        rows[:] = [r for r in rows if r.get("delivery_id") != did]
    _mutate_deliveries(_do, now)


def deliver(target: str, text: str, *, purpose: str, dedupe_key: str, ref: str = "",
            queue: str = "", worker_id: str = "", session_id: str = "", engine: str = "",
            transports: Tuple[str, ...] = ("uds", "fifo", "message", "headless"),
            fifo: str = "", fifo_ready: Optional[Callable[[], bool]] = None,
            fifo_busy: str = "skip", uds_fn: Optional[Callable[[str], Any]] = None,
            from_name: str = "watchtower", message: Optional[Dict[str, Any]] = None,
            headless: Optional[Dict[str, Any]] = None,
            meta: Optional[Dict[str, Any]] = None, on_lost: str = "",
            attempt: int = 1) -> Dict[str, Any]:
    """Send ``text`` over the first transport that takes it (UDS -> FIFO ->
    ``messages.deliver_message``/``send`` -> headless resume, as listed) with
    a nonce, a pre-send receipt and a ledger row.

    Returns ``{"ok", "state", "transport", "delivery_id", "nonce",
    "receipt_id", "error"}``; ``state``: ``pending`` (sent, awaiting the
    receipt), ``unverified`` (sent, no receipt source: the sweep reads it
    lost), ``queued`` (+``msg_id``; the outbox holds it), ``deferred``
    (``fifo_busy="defer"`` and the FIFO is not ready), ``in_flight`` /
    ``duplicate`` (the messages ledger already holds the key; no row),
    ``failed`` (the row keeps ``failed_at``; it is settled through the
    purpose's handler exactly once -- by the caller via ``settle_failed`` or
    by the sweep after FAILED_SETTLE_GRACE_S). ``ok`` = sent now (pending /
    unverified / duplicate).

    A headless resume needs a receipt source: an engine outside
    RECEIPT_ENGINES is never resumed (``failed``); its callers hand off
    before reaching here (D2.8). A slash command carries no nonce (it would become the
    command's argument), so it is always ``unverified``."""
    from . import receipts
    from . import workers
    from . import sender_envelope as envelope
    attr = envelope.service("wt:" + str(purpose), target, from_name)
    envelope.journal(attr, app="wt", event="liveness")
    text = envelope.carry(text, attr, app="wt")
    now = time.time()
    purpose = str(purpose)
    if purpose not in DELIVERY_PURPOSES:
        raise ValueError(f"undeclared delivery purpose {purpose!r}")
    engine = str(engine or "claude")
    did = new_delivery_id()
    slash = bool(workers._SLASH_COMMAND_RE.match(str(text or "")))
    nonce = "" if slash else receipts.make_nonce(did)
    body = str(text) if slash else receipts.with_nonce(text, nonce)
    row = {"attr": attr, "message_id": attr["message_id"], "delivery_id": did, "purpose": purpose, "dedupe_key": str(dedupe_key),
           "target": str(target or ""), "sid": str(session_id or ""), "engine": engine,
           "ref": str(ref or ""), "queue": str(queue or ""), "worker_id": str(worker_id or ""),
           "nonce": nonce, "receipt_id": "", "sent_at": now, "attempts": int(attempt),
           "state": "sending", "transport": "", "text": str(text)[:4000],
           "meta": dict(meta or {}), "on_lost": str(on_lost or "")}
    _register(row, now)
    out: Dict[str, Any] = {"ok": False, "state": "failed", "transport": "", "delivery_id": did,
                           "nonce": nonce, "receipt_id": "", "error": ""}
    errors: List[str] = []
    msg_error = ""

    def _failed(error: str, transport: str = "") -> Dict[str, Any]:
        # An outright failed send is settled through its purpose's handler
        # like a lost one: synchronously by a caller that owns the outcome
        # (``settle_failed``), else by the sweep after FAILED_SETTLE_GRACE_S.
        _finish(did, dedupe_key, {"state": "failed", "failed_at": now,
                                  "reason": f"send failed: {error}"[:500]}, now)
        out.update(transport=transport, error=error)
        return out

    def _sent(transport: str, rec: Optional[Dict[str, Any]], **extra: Any) -> Dict[str, Any]:
        rid = (rec or {}).get("id", "") or str(extra.pop("receipt_id", "") or "")
        state = "pending" if rid and nonce else "unverified"
        _finish(did, dedupe_key, dict(state="pending", unverified=state == "unverified",
                                      transport=transport, receipt_id=rid, **extra), now)
        out.update(ok=True, state=state, transport=transport, receipt_id=rid, error="")
        return out

    sid = str(session_id or "")
    for step in transports:
        if step == "uds":
            if engine != "claude" or not sid:
                continue
            rec = _pre_receipt(sid, engine, body, nonce, did, "uds")
            try:
                got = (uds_fn(body) if uds_fn is not None
                       else workers.deliver_via_uds(sid, body, from_name=from_name, **({"attr": attr} if envelope.enabled("wt") else {})))
            except Exception as exc:  # noqa: BLE001 - fall through
                got, errors = None, errors + [f"uds: {exc}"]
            if got:
                return _sent("uds", rec)
            _drop_receipt(rec)
            errors.append("uds: declined")
        elif step == "fifo":
            if fifo_ready is not None and not fifo_ready():
                if fifo_busy == "defer":
                    _unregister(did, now)
                    out.update(state="deferred", error="turn open")
                    return out
                continue
            if not fifo:
                continue
            rec = _pre_receipt(sid, engine, body, nonce, did, "fifo")
            try:
                got = workers.write_to_worker_fifo(fifo, body, engine=engine)
            except Exception as exc:  # noqa: BLE001
                _drop_receipt(rec)
                return _failed(f"{type(exc).__name__}: {exc}", "fifo")
            if got:
                return _sent("fifo", rec)
            _drop_receipt(rec)
            errors.append("fifo: write failed")
        elif step == "message":
            if not target:
                continue
            from . import messages
            kw = dict(message or {})
            if envelope.enabled("wt"):
                kw["attr"] = attr
            fn = kw.pop("fn", "deliver_message")
            try:
                res = (messages.send(target, body, **kw) if fn == "send"
                       else messages.deliver_message(target, body, **kw)) or {}
            except Exception as exc:  # noqa: BLE001 - never lose a message to a crash
                res = {"ok": False, "error": str(exc)}
            if res.get("deduped") and (res.get("ok") or res.get("queued") or res.get("in_flight")):
                # the messages ledger already holds this key: no second row
                _unregister(did, now)
                out.update(ok=bool(res.get("ok")), transport=str(res.get("transport") or "ledger"),
                           msg_id=str(res.get("id") or ""), busy=bool(res.get("busy")),
                           state="duplicate" if res.get("ok") else
                           ("queued" if res.get("queued") else "in_flight"),
                           error=str(res.get("error") or ""))
                return out
            if res.get("ok"):
                return _sent(str(res.get("transport") or "?"), None,
                             receipt_id=str(res.get("receipt_id") or ""))
            if purpose == 'takeover' and res.get('delivery_uncertain'):
                # A timed-out broker may already have persisted the input.
                # Keep the original nonce pending, then pause on lost proof;
                # never turn an ambiguous attempt into a new delivery.
                return _sent(str(res.get('transport') or 'delegate'), None,
                             receipt_id=str(res.get('receipt_id') or ''),
                             delivery_uncertain=True)
            if res.get("queued"):
                expire = kw.get("expire", kw.get("ttl_s"))
                _finish(did, dedupe_key, {"state": "pending", "queued": True,
                                          "msg_id": str(res.get("id") or ""),
                                          "expire_s": float(expire or 0)}, now)
                out.update(state="queued", msg_id=str(res.get("id") or ""),
                           busy=bool(res.get("busy")), error=str(res.get("error") or ""))
                return out
            if res.get("in_flight"):
                _unregister(did, now)
                out.update(state="in_flight", error=str(res.get("error") or ""))
                return out
            msg_error = str(res.get("error") or "delivery failed")
            out["message_result"] = res
            errors.append(f"message: {msg_error}")
        elif step == "headless":
            h = dict(headless or {})
            if not sid:
                errors.append("headless: no session id")
                continue
            if engine not in RECEIPT_ENGINES:
                errors.append(f"headless: {engine} has no receipt source; handed off")
                continue
            rec = _pre_receipt(sid, engine, body, nonce, did, "headless-resume")
            started = _send_headless(sid, body, engine, h)
            if started:
                return _sent("headless-resume", rec)
            _drop_receipt(rec)
            errors.append("headless: resume did not start")
    out["errors"] = errors
    return _failed(msg_error or "; ".join(errors) or "no transport")


def _send_headless(sid: str, body: str, engine: str, h: Dict[str, Any]) -> bool:
    try:
        from . import cli
        return bool(cli._resume_session_headless(
            sid, str(h.get("repo") or os.getcwd()), body, engine,
            queue=str(h.get("queue") or ""), worker_id=str(h.get("worker_id") or "")))
    except Exception:  # noqa: BLE001
        return False


def register_spawn_delivery(*, purpose: str, dedupe_key: str, nonce: str, delivery_id: str,
                            session_id: str, engine: str, ref: str = "", queue: str = "",
                            worker_id: str = "", meta: Optional[Dict[str, Any]] = None,
                            text: str = "") -> Dict[str, Any]:
    """Ledger row for a message that rode a fresh session's spawn (a stage
    prompt): the session did not exist before, so the receipt baseline is
    offset 0. No session id / receipt source -> unverified."""
    now = time.time()
    rid = ""
    if session_id and engine in RECEIPT_ENGINES and nonce:
        from . import receipts
        try:
            rid = receipts.record(session_id, text, "stage-spawn", engine=engine, nonce=nonce,
                                  delivery_id=delivery_id,
                                  at_send={"path": "", "size": 0, "mtime": 0.0})["id"]
        except Exception:  # noqa: BLE001
            rid = ""
    row = {"delivery_id": delivery_id, "purpose": purpose, "dedupe_key": dedupe_key,
           "target": session_id, "sid": session_id, "engine": engine, "ref": ref,
           "queue": queue, "worker_id": worker_id, "nonce": nonce, "receipt_id": rid,
           "sent_at": now, "attempts": 1, "state": "sending", "transport": "stage-spawn",
           "text": "", "meta": dict(meta or {}), "on_lost": ""}
    _register(row, now)
    _finish(delivery_id, dedupe_key, {"state": "pending", "unverified": not rid}, now)
    return dict(row, state="pending", unverified=not rid)


# ------------------------------------------------------------- the sweep
def _outcome(row: Dict[str, Any], receipt_rows: List[Dict[str, Any]],
             now: float) -> Tuple[str, str]:
    """('confirmed' | 'lost' | '', reason) for one pending row."""
    from . import receipts
    if row.get("unverified"):
        return "lost", "unverified: no receipt source"
    window = _receipt_window_s()
    age = now - float(row.get("sent_at") or 0)
    st = receipts.by_nonce(str(row.get("nonce") or ""), receipt_rows)
    if st == "landed":
        return "confirmed", "nonce landed"
    if st == "lost":
        return "lost", "receipt lost (nonce never landed)"
    if row.get("queued"):
        if age > float(row.get("expire_s") or 0) + 2 * window:
            return "lost", "queued message never landed"
        return "", ""
    if not st:
        return "lost", "receipt missing"
    if age > 2 * window:
        return "lost", f"receipt pending {int(age)}s > 2x window"
    return "", ""


def sweep_deliveries(now: Optional[float] = None, verify: bool = True,
                     ref: str = "") -> List[Dict[str, Any]]:
    """Settle every pending ledger row and run its handler (daemon tick).
    ``ref`` limits the sweep to one ticket's rows.
    A row is settled under the ledger lock before its handler runs, so two
    sweeps never both act on it. ``sending`` rows older than the dedupe
    lease were cut off mid-send and read lost too."""
    from . import receipts
    now = time.time() if now is None else now
    if verify:
        try:
            receipts.sweep(now)
        except Exception:  # noqa: BLE001
            pass
    receipt_rows = receipts._load()
    settled: List[Dict[str, Any]] = []

    def _do(rows):
        for r in rows:
            if ref and str(r.get("ref") or "") != ref:
                continue
            if r.get("state") == "sending":
                if now - float(r.get("sent_at") or 0) > 2 * _receipt_window_s():
                    outcome, why = "lost", "send never finished"
                else:
                    continue
            elif r.get("state") == "pending":
                outcome, why = _outcome(r, receipt_rows, now)
                if not outcome:
                    continue
            elif _failed_unsettled(r):
                if now - float(r.get("failed_at") or 0) < FAILED_SETTLE_GRACE_S:
                    continue   # the sending caller may still settle it itself
                outcome, why = "failed", str(r.get("reason") or "send failed")
            else:
                continue
            r.update(state=outcome, reason=why, settled_at=now)
            settled.append(dict(r))
    _mutate_deliveries(_do, now)
    return [_run_handler(r) for r in settled]


def _failed_unsettled(r: Dict[str, Any]) -> bool:
    """A failed send nobody has settled yet (rows from before failed sends
    were settled carry no ``failed_at`` and are left alone)."""
    return r.get("state") == "failed" and bool(r.get("failed_at")) and not r.get("settled_at")


def _run_handler(r: Dict[str, Any]) -> Dict[str, Any]:
    try:
        result = _handle(r)
    except Exception as exc:  # noqa: BLE001 - one row never stops the sweep
        result = f"error: {exc}"
    q._log("DELIVERY", f"{r.get('ref') or r.get('worker_id') or '-'} {r['purpose']} "
           f"{r['dedupe_key']} {r['delivery_id']} {r['state']} ({r.get('reason')}) "
           f"-> {result}", queue=str(r.get("queue") or ""))
    return dict(r, result=result)


def settle_failed(delivery_id: str) -> Optional[str]:
    """Run the handler of an outright failed send now, for a caller that owns
    the outcome synchronously (answer fallback, resume hand-off, plan
    reminder). The row is claimed under the ledger lock, so the handler runs
    exactly once whether this or the sweep gets it first. Returns the
    handler's result, or None when the row is not an unsettled failure."""
    if not delivery_id:
        return None
    now = time.time()
    claimed: List[Dict[str, Any]] = []

    def _do(rows):
        for r in rows:
            if r.get("delivery_id") == delivery_id and _failed_unsettled(r):
                r["settled_at"] = now
                claimed.append(dict(r))
    _mutate_deliveries(_do, now)
    return _run_handler(claimed[0])["result"] if claimed else None


def _handle(row: Dict[str, Any]) -> str:
    kind = str(row.get("on_lost") or row["purpose"])
    fn = HANDLERS.get(kind)
    if fn is None:
        return "no handler"
    return fn(row, row["state"] == "confirmed") or "done"


def _gen_of(row: Dict[str, Any]) -> int:
    return int((row.get("meta") or {}).get("gen") or 0)


def _on_answer_confirmed(row: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """E9: the parked session's answer landed (its nonce is in the
    transcript). A CAS on gen + state: after E14/E17 it is a no-op."""
    return q.pa_transition(str(row["ref"]), _gen_of(row), ("delivering", "queued"), "delivered",
                           from_status="in_progress", route="resume")


def _h_answer(row: Dict[str, Any], confirmed: bool) -> str:
    if confirmed:
        return "E9" if _on_answer_confirmed(row) else "noop (state moved on)"
    from . import answers
    verb = "failed" if row.get("state") == "failed" else "lost"
    done = answers._fallback_reopen(str(row["ref"]), _gen_of(row),
                                    f"answer delivery {verb} ({row.get('reason')}); handed off")
    return "E10" if done else "noop (state moved on)"


def _h_stage_answer(row: Dict[str, Any], confirmed: bool) -> str:
    if not confirmed:
        return "stays handed_off"   # carried into the next stage attempt
    from . import stages
    return "E13" if stages._confirm_stage_answer(str(row["ref"]), _gen_of(row)) \
        else "noop (state moved on)"


def _h_nudge(row: Dict[str, Any], confirmed: bool) -> str:
    from . import workers
    wid = str(row.get("worker_id") or "")
    if confirmed:
        workers._set_undeliverable(wid, None)
        return "confirmed"
    if int(row.get("attempts") or 1) < 2:
        w = next((x for x in workers.list_workers() if str(x.get("worker_id") or "") == wid
                  and x.get("alive")), None)
        if w is not None:
            return "resent: " + workers._nudge_one(w, str(row.get("text") or ""), attempt=2)
    workers._set_undeliverable(wid, time.time())
    return "undeliverable_since"


def _h_release(row: Dict[str, Any], confirmed: bool) -> str:
    if confirmed:
        return "confirmed"
    from . import workers
    wid = str(row.get("worker_id") or "")
    if int(row.get("attempts") or 1) < 2:
        w = next((x for x in workers.list_workers(prune=False)
                  if str(x.get("worker_id") or "") == wid), None)
        if w is not None:
            res = workers._deliver_release_instruction(w, str(row.get("text") or ""), attempt=2)
            return f"resent: {res.get('transport')}"
    q._log("RELEASE_UNDELIVERED", f"{wid or '-'}: release instruction never landed "
           f"({row.get('reason')})", queue=str(row.get("queue") or ""))
    return "RELEASE_UNDELIVERED"


def _h_plan(row: Dict[str, Any], confirmed: bool) -> str:
    """Plan messages (``plan:<ref>:<role>:<kind>``). The ledger owns the
    outcome: a fallback ``reminder`` (WT-29, tickets the supervisor does not
    own) counts toward the nudge budget only here, on its confirmed nonce,
    and a lost one blocks the plan for a human. A lost message to a live
    stage session marks that session lost, so the supervisor kills and
    respawns it within the stage's attempt budget (escalating past it)."""
    ref = str(row.get("ref") or "")
    meta = row.get("meta") or {}
    from . import cli, stages
    if meta.get("kind") == "reminder":
        did = str(row.get("delivery_id") or "")
        if confirmed:
            item = q.plan_discussion_record_nudge(ref, True, delivery_id=did)
        else:
            how = "undelivered" if row.get("state") == "failed" else "never landed"
            item = q.plan_discussion_record_nudge(
                ref, False, f"reminder to {meta.get('role')} {how} "
                            f"({row.get('reason')})", delivery_id=did)
        if item is None:
            return "noop (discussion moved on)"
        if cli._block_stalled_plan(ref, item):
            return "escalated"
        return "nudge counted"
    if confirmed:
        return "confirmed"
    wid = str(row.get("worker_id") or "")
    if stages.mark_delivery_lost(ref, wid, f"plan {meta.get('kind') or 'message'} to "
                                           f"{meta.get('role') or wid} never landed "
                                           f"({row.get('reason')})"):
        stages.request(ref, "plan message lost")
        return "respawn: stage session marked lost"
    return "recorded only (target is not the live stage session)"


def _h_review(row: Dict[str, Any], confirmed: bool) -> str:
    if confirmed:
        return "confirmed"
    ref = str(row.get("ref") or "")
    item = q.get(ref) or {}
    meta = row.get("meta") or {}
    if item.get("status") != "in_review" or str(item.get("gate_pending") or "") != meta.get("gate"):
        return "noop (review moved on)"
    if int(row.get("attempts") or 1) < 2:
        res = q._notify_review(item, str(meta.get("gate") or ""), None, attempt=2)
        if res is not None:
            # a second row now exists: its own outcome (landed / lost /
            # failed) settles it, and blocks if it never lands
            return "renotified" if res.get("ok") or res.get("state") in (
                "queued", "in_flight", "duplicate") else "renotify failed (its row settles it)"
        # nothing could be sent at all (target gone): straight to a human
    q.block(ref, "", origin="system", kind="input",
            question=(f"The review request for {ref} never reached {row.get('target')} "
                      f"({row.get('reason') or 'no receipt'}; renotified once). Review it "
                      f"yourself: `wt accept {ref}` or `wt reject {ref} --reason \"...\"`."))
    return "blocked"


def _h_resume(row: Dict[str, Any], confirmed: bool) -> str:
    if confirmed:
        return "confirmed"
    ref, sid = str(row.get("ref") or ""), str(row.get("sid") or "")
    if ref and sid:
        q.set_resume_state(ref, sid, "failed", error=f"delivery lost: {row.get('reason')}")
    return "resume failed"


HANDLERS: Dict[str, Callable[[Dict[str, Any], bool], str]] = {
    "answer": _h_answer, "stage_answer": _h_stage_answer, "nudge": _h_nudge,
    "release": _h_release, "plan": _h_plan, "review": _h_review, "resume": _h_resume,
}
