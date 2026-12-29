"""Routing a human answer back to the session that parked a ticket (WT-28).

``q.answer`` on a parked (``awaiting_answer``) ticket only persists
``pending_answer`` (state ``routing``, keyed by ``gen``). This module moves it
forward, every step a compare-and-swap in ``queue.pa_transition`` so a stale
router (CLI vs reconciler, or a ticket that was re-blocked/closed meanwhile)
can never deliver or rebind a ticket whose state moved on.

Routes: ``reopen`` (no resumable session / over the context budget: next
claimer gets question + answer + transcript pointer), ``affinity`` (parked
worker alive: ticket opens reserved for it, it is woken, nothing is bound),
``resume`` (worker gone but session resumable: ticket rebinds to the parked
session and the answer is delivered to it).

Delivery is at-least-once between a started transport and the ledger write; the
``[answer REF#gen]`` tag in the prompt lets a session ignore a repeat. A sent
answer stays ``delivering``/``queued`` until the verified-delivery sweep
(``liveness.sweep_deliveries``) sees its nonce land (E9, ``_on_answer_confirmed``)
or reads it lost (E10, ``_fallback_reopen``).
"""

from __future__ import annotations

import os
import time
from typing import Any, Dict, List, Optional

from . import fyi, queue as q

ROUTE_LEASE_S = 60.0
MAX_DELIVERY_ATTEMPTS = 3
ANSWER_QUEUE_TTL_S = 30 * 60.0
LEGACY_INACTIVITY_ANSWER = "client went quiet; push and close"


def affinity_s() -> float:
    try:
        return float(os.environ.get("WATCHTOWER_ANSWER_AFFINITY_S", "1800"))
    except ValueError:
        return 1800.0


def requeue_bytes() -> int:
    try:
        return int(os.environ.get(
            "WATCHTOWER_ANSWER_REQUEUE_BYTES",
            str(2 * int(os.environ.get("WATCHTOWER_CONTEXT_RECYCLE_BYTES", "2500000") or 0)),
        ) or 0)
    except (TypeError, ValueError):
        return 5_000_000


def _iso(ts: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts))


def answer_key(ref: str, sid: str, gen: Any) -> str:
    return f"answer:{ref}:{sid}:{gen}"


def wake_key(ref: str, gen: Any) -> str:
    return f"wake:{ref}:{gen}"


# ------------------------------------------------------------------ facts
def engine_for(worker_id: str, session_id: str) -> str:
    """The parked session's engine: worker record, kimi session shape, Codex
    registry, else claude."""
    if str(session_id or "").startswith("session_"):
        return "kimi"
    try:
        from . import workers
        known = workers.list_workers(prune=False)
        for field, value in (("session_id", session_id), ("worker_id", worker_id)):
            if not value:
                continue
            for w in reversed(known):
                if str(w.get(field) or "") == value:
                    eng = str(w.get("engine") or "")
                    if eng in ("claude", "codex", "kimi", "devin"):
                        return eng
    except (OSError, ValueError):
        pass
    if session_id:
        try:
            from . import codex_registry
            if (codex_registry.entry(session_id) or {}).get("engine") == "codex":
                return "codex"
        except (OSError, ValueError, ImportError):
            pass
    return "claude"


def transcript_for(session_id: str) -> str:
    if not session_id:
        return ""
    try:
        from . import messages
        return str(messages.locate_transcript(session_id, "claude") or "")
    except Exception:  # noqa: BLE001
        return ""


def _resumable(engine: str, sid: str) -> bool:
    if not sid:
        return False
    if engine == "claude":
        return bool(transcript_for(sid))
    if engine == "codex":
        try:
            from . import codex_registry
            return bool(codex_registry.entry(sid))
        except Exception:  # noqa: BLE001
            return False
    # kimi / devin: resumable in principle, but no receipt can confirm the
    # resumed turn (WT-31 D2.8: no receipt source -> hand off before resume)
    return False


def worker_alive(worker_id: str) -> bool:
    """Alive and not released from queue staffing."""
    if not worker_id:
        return False
    try:
        from . import workers
        for w in workers.list_workers(prune=False):
            if str(w.get("worker_id") or "") == worker_id:
                return bool(w.get("alive")) and not workers._worker_released(w)
    except Exception:  # noqa: BLE001
        pass
    return False


# ---------------------------------------------------------------- prompts
def _carried_text(pa: Dict[str, Any], item: Dict[str, Any]) -> str:
    rows = list(pa.get("carried") or []) + list(item.get("carried_answers") or [])
    lines = []
    for row in rows:
        question, answer = row.get("question", ""), row.get("answer", "")
        if answer == LEGACY_INACTIVITY_ANSWER:
            lines.append(f"\nEarlier automated intake inactivity timer (question: {question})")
        else:
            lines.append(f"\nEarlier answer (superseded by your new question): {answer} (to: {question})")
    return "".join(lines)


def ownership_check(ref: str, worker_id: str) -> str:
    """Sentence telling a resumed session to re-check the claim before acting.

    The answer may be delivered to a CCC lineage successor of the parked
    session, or the ticket may be reopened for another worker while the
    resumed session is still working (WT-23, BECKY-2970). Naming the claimed
    worker id makes ``claimed_by_you`` answer by worker id, so the check works
    from a successor whose own session id never held the claim. Empty when
    the worker id is unknown: a session-id check would then wrongly fail for
    a legitimate successor."""
    if not worker_id:
        return ""
    return (f" Before each edit, commit, or close, run `wt find {ref} --json --worker "
            f"{worker_id}`: unless it reports `claimed_by_you: true`, {ref} was reassigned, "
            f"so stop, change nothing more, and do not commit or close it.")


def rules_notice(item: Dict[str, Any]) -> str:
    """Rule files revised since the block (see rule_revision); never fatal."""
    try:
        from . import rule_revision
        return rule_revision.notice(item)
    except Exception:  # noqa: BLE001 - a notice must never stop an answer
        return ""


def answer_prompt(item: Dict[str, Any], pa: Dict[str, Any]) -> str:
    return _answer_prompt(item, pa) + rules_notice(item) + fyi.notice(item) + ownership_check(
        str(item["ref"]), str(pa.get("prior_worker_id") or ""))


def answer_sender(by_kind: Any) -> str:
    """Who sent an answer, for the prompt the parked worker reads (WT-46).

    ``wt answer --by worker`` (an agent session, e.g. a root-delegated
    answer) must not read as an owner's words, and an owner answer must not
    read as an agent's. Records written before WT-46 carry no kind and were
    always labelled human."""
    kind = str(by_kind or "human")
    if kind == "worker":
        return "An agent session (not a human)"
    if kind == "system":
        return "WatchTower (automated)"
    return "A human"


def client_tid_prompt(ref: str, text: str) -> str:
    # Older intake versions submitted silence as --tid using the same sender
    # metadata as a real client reply. Recognize the exact legacy payload.
    if text == LEGACY_INACTIVITY_ANSWER:
        return (
            f"The automated intake inactivity timer fired for {ref}. "
            "The client question is still outstanding. Restore the awaiting-client "
            "wait for the same external contact without sending a notification."
        )
    return (
        f"The client answered on ticket {ref} and indicated the conversation was done "
        f"(Topic-Is-Done): {text}. Push verified work as appropriate and close only after "
        f"you verify the ticket's acceptance criteria. Use `wt close {ref} --worker "
        '<your-id> --summary "..." --commit <SHA>` (or `--no-code`). '
        "If the client still needs to answer an open question, restore the awaiting-client "
        "wait for the same external contact."
    )


def _answer_prompt(item: Dict[str, Any], pa: Dict[str, Any]) -> str:
    ref, gen, text = item["ref"], pa.get("gen"), pa.get("answer", "")
    if pa.get("auto_decision"):
        # CCC-370: never the human "apply the answer and close" wording.
        return text + _carried_text(pa, item)
    tag = (f"[answer {ref}#{gen}; ignore a repeat of a tag you already applied] ")
    kind = str(item.get("block_kind") or "")
    if kind == "rationale":
        comment = f" The approver added: {text}." if text and text != "approved" else ""
        return (tag + f"Your product-gate pitch on ticket {ref} was APPROVED — proceed to "
                f"implementation now.{comment} Implement, verify, and close with `wt close "
                f"{ref} --worker <your-id> --summary \"...\" --commit <SHA>` (or `--no-code`).")
    if kind == "awaiting-client" and pa.get("tid"):
        return tag + client_tid_prompt(ref, text) + _carried_text(pa, item)
    if kind == "awaiting-client":
        return (tag + f"The client replied on ticket {ref}: {text}. Do this turn, then park "
                f"again with `wt block {ref} --worker <your-id> --kind awaiting-client` "
                f"unless the topic is finished, in which case close it instead."
                f"{_carried_text(pa, item)}")
    return (tag + f"{answer_sender(pa.get('by_kind'))} answered your blocked question on "
            f"ticket {ref}. The answer: "
            f"{text}.{_carried_text(pa, item)} Apply it, finish the ticket, and close it with "
            f"`wt close {ref} --worker <your-id> --summary \"...\" --commit <SHA>` (or "
            f"`--no-code` if no code changed). If it still cannot be resolved, run `wt block` "
            f"again with the new open question and `--wait-on` naming who it now waits on.")


def _answered_label(pa: Dict[str, Any]) -> str:
    if pa.get("auto_decision"):
        return "WatchTower AUTO-DECISION (not a human)"
    return {"worker": "Agent answered", "system": "WatchTower answered"}.get(
        str(pa.get("by_kind") or ""), "Human answered")


def claim_brief(item: Dict[str, Any], worker_id: str = "", session_id: str = "") -> str:
    """Q&A block for a claim's output (prior session vs. a handoff)."""
    pa = item.get("pending_answer")
    if not pa or pa.get("state") != "delivered":
        return ""
    if (item.get("block_kind") == "awaiting-client" and pa.get("tid")
            and pa.get("answer") == LEGACY_INACTIVITY_ANSWER):
        return f"Prior worker asked: {pa.get('question', '')}\n" + client_tid_prompt(
            item["ref"], pa["answer"])
    owner = ((worker_id and worker_id == pa.get("prior_worker_id"))
             or (session_id and session_id == pa.get("prior_session_id")))
    extra = _carried_text(pa, item)
    if owner:
        return (f"Your question: {pa.get('question', '')}\n"
                f"{_answered_label(pa)}: {pa.get('answer', '')}{extra}")
    where = f"; prior transcript at {pa['transcript_path']}" if pa.get("transcript_path") else ""
    return (f"Prior worker asked: {pa.get('question', '')}\n"
            f"{_answered_label(pa)}: {pa.get('answer', '')}{extra}{where}")


# --------------------------------------------------------------- delivery
def _deliver(item: Dict[str, Any], pa: Dict[str, Any]) -> Dict[str, Any]:
    """Deliver the answer to the parked session, verified (WT-31 D4): a nonce
    and a ledger row (``answer:<ref>:<sid>:<gen>``) before the send.
    ``status``: ``ok`` (sent or a headless resume started; the answer stays
    ``delivering`` until the receipt confirms it, E9), ``queued`` (+msg_id),
    ``in_flight`` (try later) or ``failed``. An engine whose transcript no
    receipt can read is handed off rather than resumed headless."""
    from . import liveness, messages
    ref, gen = item["ref"], pa["gen"]
    sid = str(pa.get("prior_session_id") or "")
    target = sid or str(pa.get("prior_worker_id") or "")
    engine = str(pa.get("prior_engine") or "") or engine_for(
        str(pa.get("prior_worker_id") or ""), sid)
    hold = not (engine == "kimi" and not messages._delegate_base())
    key = answer_key(ref, sid, gen)
    sent = liveness.deliver(
        target, answer_prompt(item, pa), purpose="answer", dedupe_key=key, ref=ref,
        queue=str(item.get("project") or ""), worker_id=str(pa.get("prior_worker_id") or ""),
        session_id=sid, engine=engine, transports=("message", "headless"),
        message={"verb": "steer", "engine": engine, "on_busy": "hold" if hold else "reject",
                 "expire": ANSWER_QUEUE_TTL_S, "ticket_ref": ref, "ticket_session": sid,
                 "dedupe_key": key, "ticket_gen": int(gen)},
        headless={"repo": str(pa.get("repo_path") or item.get("repo_path") or os.getcwd()),
                  "queue": str(item.get("project") or ""),
                  "worker_id": str(pa.get("prior_worker_id") or "")},
        meta={"gen": int(gen)})
    if sent.get("ok"):
        return {"status": "ok", "transport": sent.get("transport", "?"),
                "delivery": sent.get("state")}
    if sent.get("state") == "queued":
        return {"status": "queued", "msg_id": sent.get("msg_id", ""),
                "busy": bool(sent.get("busy"))}
    if sent.get("state") == "in_flight":
        return {"status": "in_flight"}
    return {"status": "failed", "error": str(sent.get("error") or "delivery failed"),
            "delivery_id": str(sent.get("delivery_id") or "")}


def _wake(item: Dict[str, Any], pa: Dict[str, Any]) -> None:
    """Tell an alive parked worker its answer is waiting. Binds nothing: if it
    is lost, the worker's next claim or the affinity expiry covers it."""
    from . import messages, sender_envelope as envelope
    ref = item["ref"]
    sid = str(pa.get("prior_session_id") or "")
    target = sid or str(pa.get("prior_worker_id") or "")
    if not target:
        return
    try:
        messages.deliver_message(
            target,
            f"Answer for {ref} arrived; when done (or now if idle) run "
            f"`wt claim -q {item.get('project', '')} --worker {pa.get('prior_worker_id', '<your-id>')} --json`.",
            **({"attr": envelope.service("wt:notify", target)} if envelope.enabled("wt") else {}),
            verb="steer", on_busy="hold", expire=affinity_s(),
            dedupe_key=wake_key(ref, pa["gen"]))
    except Exception:  # noqa: BLE001
        pass


# ---------------------------------------------------------------- routing
PLAN_ACTIVE_REASON = "plan gate active; answer handed to the plan stage"


def _fallback_reopen(ref: str, gen: int, reason: str) -> Optional[Dict[str, Any]]:
    return q.pa_transition(ref, gen, ("routing", "delivering", "queued"), "handed_off",
                           from_status=("awaiting_answer", "in_progress"), reopen=True,
                           route="reopen", reason=reason)


def route_answer(ref: str, gen: int, tid: bool = False) -> Dict[str, Any]:
    """Route one pending answer. No-op unless ``gen`` matches and the record
    is still ``routing``. Returns ``{"route": ..., "reason": ...}``."""
    item = q.get(ref)
    pa = (item or {}).get("pending_answer") or {}
    if (not item or int(pa.get("gen") or -1) != int(gen) or pa.get("state") != "routing"
            or item.get("status") != q.PARKED_STATUS):
        return {"route": "noop", "reason": "nothing to route"}
    if tid and not pa.get("tid"):
        q.pa_transition(ref, gen, "routing", "routing", from_status="awaiting_answer",
                        fields={"tid": True})
        pa = (q.get(ref) or {}).get("pending_answer") or pa
    if q._plan_active_unlocked(item):
        # WT-31 D1a: the plan stage owns the ticket; never resume the parked
        # session past the gate (E5).
        done = q.pa_transition(ref, gen, "routing", "handed_off", from_status="awaiting_answer",
                               reopen=True, route="reopen", reason=PLAN_ACTIVE_REASON)
        return {"route": "reopen" if done else "noop", "reason": PLAN_ACTIVE_REASON}
    wid, sid = str(pa.get("prior_worker_id") or ""), str(pa.get("prior_session_id") or "")
    engine = str(pa.get("prior_engine") or "") or engine_for(wid, sid)
    limit = requeue_bytes()
    size = 0
    if sid and limit > 0:
        try:
            from . import workers
            size = workers._claude_transcript_bytes(sid)
        except Exception:  # noqa: BLE001
            size = 0
    if not sid:
        why = "no prior session recorded"
    elif limit > 0 and size >= limit:
        why = f"prior session over the answer context budget ({size} bytes)"
    else:
        why = ""
    if why:
        done = q.pa_transition(ref, gen, "routing", "handed_off", from_status="awaiting_answer",
                               reopen=True, route="reopen", reason=why)
        return {"route": "reopen" if done else "noop", "reason": why}
    if worker_alive(wid):
        until = _iso(time.time() + affinity_s())
        done = q.pa_transition(ref, gen, "routing", "affinity", from_status="awaiting_answer",
                               reopen=True, route="affinity",
                               reason="parked worker alive; reserved for it",
                               fields={"affinity_until": until})
        if not done:
            return {"route": "noop", "reason": "superseded"}
        _wake(done, done["pending_answer"])
        return {"route": "affinity", "reason": "parked worker alive; it will claim the answer",
                "until": until}
    if not _resumable(engine, sid):
        why = "parked session is gone and not resumable"
        done = q.pa_transition(ref, gen, "routing", "handed_off", from_status="awaiting_answer",
                               reopen=True, route="reopen", reason=why)
        return {"route": "reopen" if done else "noop", "reason": why}
    bound = q.resume_claim(ref, gen)
    if bound is None:
        # The parked worker/session holds another claim (or the CAS lost).
        now_it = q.get(ref) or {}
        if now_it.get("pending_answer", {}).get("gen") != gen:
            return {"route": "noop", "reason": "superseded"}
        why = (PLAN_ACTIVE_REASON if q._plan_active_unlocked(now_it)
               else "parked session already holds another ticket")
        done = q.pa_transition(ref, gen, "routing", "handed_off", from_status="awaiting_answer",
                               reopen=True, route="reopen", reason=why)
        return {"route": "reopen" if done else "noop", "reason": why}
    return _deliver_bound(bound, gen)


def _deliver_bound(item: Dict[str, Any], gen: int) -> Dict[str, Any]:
    """Deliver for a ticket already rebound to the parked session."""
    ref = item["ref"]
    pa = item["pending_answer"]
    res = _deliver(item, pa)
    st = res["status"]
    if st == "ok":
        # Sent is not delivered (WT-31 D4): the answer stays ``delivering``
        # until the ledger sweep sees its nonce in the transcript (E9) or
        # reads it lost (E10).
        return {"route": "resume", "reason": f"sent via {res.get('transport')}; "
                                             "delivered once its receipt lands",
                "transport": res.get("transport")}
    if st == "queued":
        q.pa_transition(ref, gen, "delivering", "queued", from_status="in_progress",
                        fields={"msg_id": res.get("msg_id", "")})
        return {"route": "resume", "reason": "answer queued for delivery",
                "queued": True, "msg_id": res.get("msg_id", "")}
    if st == "in_flight":
        return {"route": "resume", "reason": "delivery in flight; the reconciler retries"}
    # An outright failed send is settled by the ledger's answer handler, like
    # a lost one (E10), exactly once: now, since the row is ours.
    from . import liveness
    if liveness.settle_failed(str(res.get("delivery_id") or "")) is None:
        # no ledger row (deliver raised before registering) or the sweep
        # already settled it: the CAS keeps this a no-op if E10 happened
        _fallback_reopen(ref, gen, f"delivery failed: {res.get('error', 'unknown')}")
    return {"route": "reopen", "reason": f"delivery failed ({res.get('error', 'unknown')}); handed off"}


# ------------------------------------------------------------- reconciler
def _age(pa: Dict[str, Any], now: float) -> float:
    return now - q._iso_ts(pa.get("state_at"))


def route_pending_answers(now: Optional[float] = None, only: str = "") -> List[str]:
    """Reconciler pass (local queues). Every step is a CAS, so a race with the
    CLI is a no-op for the loser. ``only`` limits it to one ticket."""
    now = time.time() if now is None else now
    acted: List[str] = []
    try:
        items = [it for it in [q.get(only)] if it] if only else q.list_items(readonly=True)
    except Exception:  # noqa: BLE001
        return acted
    try:
        if not only and q.migrate_legacy_blocks():
            acted.append("migrated")
    except Exception:  # noqa: BLE001
        pass
    from . import config, answer_dispatch
    acted.extend(f"{ref}:dispatch" for ref in answer_dispatch.reconcile(items, now=now))
    for it in items:
        if config.is_tracker(it.get("project", "")):
            continue
        pa = it.get("pending_answer")
        ref = str(it.get("ref") or "")
        if not pa or not ref:
            continue
        try:
            if q._github_backend_for_project(str(it.get("project") or "")) is not None:
                continue
            gen, state = int(pa.get("gen") or 0), pa.get("state")
            if q._release_reserved(it, now):
                continue  # Explicit reservation, no parked answer to reroute.
            if q._plan_active_unlocked(it) and state in ("delivering", "queued", "affinity"):
                # WT-31 D1a: the gate turned on mid-flight; hand the answer to
                # the plan stage (E10 / E11).
                if state == "affinity":
                    done = q.pa_transition(ref, gen, "affinity", "handed_off", from_status="open",
                                           reason=PLAN_ACTIVE_REASON)
                else:
                    done = _fallback_reopen(ref, gen, PLAN_ACTIVE_REASON)
                if done:
                    acted.append(f"{ref}:plan_handoff")
                continue
            if state == "routing" and _age(pa, now) >= ROUTE_LEASE_S:
                route_answer(ref, gen)
                acted.append(f"{ref}:routed")
            elif state == "delivering" and _age(pa, now) >= ROUTE_LEASE_S:
                tag = _retry(it, gen, now)
                if tag:
                    acted.append(f"{ref}:{tag}")
            elif state == "queued":
                tag = _check_queued(it, gen, now)
                if tag:
                    acted.append(f"{ref}:{tag}")
            elif state == "affinity":
                if (q._iso_ts(pa.get("affinity_until")) <= now
                        or not worker_alive(str(pa.get("prior_worker_id") or ""))):
                    if q.pa_transition(ref, gen, "affinity", "handed_off", from_status="open",
                                       reason="affinity expired"):
                        q._log("AFFINITY-EXPIRED", f"{ref} worker={pa.get('prior_worker_id')}",
                               queue=str(it.get("project") or ""))
                        acted.append(f"{ref}:affinity_expired")
        except Exception:  # noqa: BLE001 - one ticket never stops the pass
            continue
    return acted


def dependency_answer_text(dep: Dict[str, Any]) -> str:
    """The system answer for a completed dependency (WT-37): says it is not a
    human, names the ref, and carries the first line of its resolution."""
    res = dep.get("resolution") if isinstance(dep.get("resolution"), dict) else {}
    first = next((ln.strip() for ln in str(res.get("summary") or "").splitlines()
                  if ln.strip()), "")
    state = "code complete, awaiting release" if dep.get("status") == "awaiting_release" else "closed"
    return (f"WatchTower (system, not a human): dependency {dep.get('ref')} {state}"
            + (f": {q._clip(first, 300)}" if first else "."))


def _wait_host(it: Dict[str, Any], w: Dict[str, Any]) -> str:
    """The machine that recorded the wait; older records carry it only on the
    block event."""
    if w.get("host"):
        return str(w["host"])
    for h in reversed(it.get("history") or []):
        if h.get("event") == "block":
            by = h.get("by") if isinstance(h.get("by"), dict) else {}
            return str(h.get("machine") or by.get("machine") or "")
    return str((q.history_digest(it) or {}).get("last_block_host") or "")


def _foreign_local_ref(it: Dict[str, Any], dep: Dict[str, Any], w: Dict[str, Any]) -> bool:
    """OPS-230: local queues are per host, so OPS-202 here and OPS-202 on the Mac
    are different tickets. A shared (GitHub) ticket waiting on a local ref is
    only resolvable on the host that recorded the wait."""
    from . import config
    if config.backend(q._norm_project(dep.get("project"))) == "github":
        return False
    if config.backend(q._norm_project(it.get("project"))) != "github":
        return False
    # An explicit ``ref_host`` names where the local dependency lives; without
    # it the only safe reading is the host that recorded the wait.
    return str(w.get("ref_host") or _wait_host(it, w)) != q.machine_tag()


def resume_dependency_waits(items: Optional[List[Dict[str, Any]]] = None) -> List[str]:
    """Reconciler pass (WT-37): answer every ticket blocked ``--wait-on
    dependency --wait-ref X`` once X has completed, through the same path
    `wt answer` uses, attributed to the system.

    "Completed" is ``q._blocker_state == "satisfied"`` -- the one predicate the
    claim gate uses: a dependency closed declined or with unresolved items is
    ``stuck`` and stays a human decision, like any stuck blocker. Owner,
    external and worker waits are never touched. Once per block generation:
    the answer clears ``needs_input`` (so ``current_wait`` is gone), and it is
    a compare-and-swap on ``blocked_at``, so a re-block or a human answer in
    between makes it a no-op. Indexes every queue (local and GitHub), since a
    dependency may live in another queue."""
    acted: List[str] = []
    if items is None:
        try:
            items = q.list_items(readonly=True)
        except Exception:  # noqa: BLE001
            return acted
    by_ref = {str(it.get("ref") or "").upper(): it for it in items if it.get("ref")}
    for it in items:
        try:
            if it.get("status") == "closed" or q.group_role(it) == "parent":
                continue
            w = q.current_wait(it)
            if not w or w.get("on") != "dependency":
                continue
            dep_ref = q.canonical_ref(w.get("ref"))
            dep = by_ref.get(dep_ref)
            if dep is None or _foreign_local_ref(it, dep, w):
                continue
            if q._replacement(dep):
                from .dependencies import resolve

                dep_ref, dep = q._effective_blocker(dep_ref, resolve(list(by_ref.values()), [dep_ref]))
            if q._blocker_state(dep) != "satisfied":
                continue
            ref = str(it.get("ref") or "")
            from . import cli as _cli
            if _cli.deliver_dependency_answer(ref, dependency_answer_text(dep),
                                              str(it.get("blocked_at") or "")):
                q._log("DEP-RESUME", f"{ref} — dependency {dep_ref} complete; answered",
                       queue=str(it.get("project") or ""))
                acted.append(f"{ref}:{dep_ref}")
        except Exception:  # noqa: BLE001 - one ticket never stops the pass
            continue
    return acted


def _still_bound(it: Dict[str, Any], pa: Dict[str, Any]) -> bool:
    return (it.get("status") == "in_progress"
            and str(it.get("claimed_session_id") or "") == str(pa.get("prior_session_id") or ""))


def _awaiting_receipt(it: Dict[str, Any], gen: int) -> bool:
    """A sent answer whose ledger row the delivery sweep owns (pending, or
    already settled and handled there): no resend."""
    from . import liveness
    pa = it.get("pending_answer") or {}
    row = liveness.delivery_row(answer_key(str(it["ref"]),
                                           str(pa.get("prior_session_id") or ""), gen))
    return bool(row) and row.get("state") in ("sending", "pending", "confirmed", "lost")


def _retry(it: Dict[str, Any], gen: int, now: float) -> str:
    ref, pa = str(it["ref"]), it["pending_answer"]
    if _awaiting_receipt(it, gen):
        return ""
    if not _still_bound(it, pa):
        return "stale"
    if int(pa.get("attempts") or 0) + 1 >= MAX_DELIVERY_ATTEMPTS:
        _fallback_reopen(ref, gen, "answer delivery gave up; handed off")
        return "handed_off"
    bumped = q.pa_bump_attempts(ref, gen, "delivering")
    if not bumped:
        return "stale"  # CAS lost (re-block / new gen / state moved): no delivery
    _deliver_bound(bumped, gen)
    return "redelivered"


def _check_queued(it: Dict[str, Any], gen: int, now: float) -> str:
    from . import messages
    ref, pa = str(it["ref"]), it["pending_answer"]
    row = messages.outbox_row(str(pa.get("msg_id") or "")) if pa.get("msg_id") else None
    status = (row or {}).get("status")
    if status in ("delivered", "pending", "held"):
        # delivered by the outbox is still only sent: the delivery sweep
        # confirms it on the nonce (E9) or reads it lost (E10).
        return ""
    if not _still_bound(it, pa):
        return ""
    if int(pa.get("attempts") or 0) + 1 >= MAX_DELIVERY_ATTEMPTS:
        _fallback_reopen(ref, gen, "queued answer never delivered; handed off")
        return "handed_off"
    if not q.pa_bump_attempts(ref, gen, "queued"):
        return ""
    moved = q.pa_transition(ref, gen, "queued", "delivering", from_status="in_progress")
    if moved:
        _deliver_bound(moved, gen)  # the CAS-returned item, never a reload
        return "redelivered"
    return ""
