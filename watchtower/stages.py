"""Stage sessions owned by the reconciler daemon (WT-24).

The planner, plan reviewer, verifier and assessor are ad-hoc agent sessions
that a ticket's *state* calls for. Before WT-24 they were spawned as a side
effect of whichever build worker ran ``wt claim`` / ``wt close``, outside every
worker protection: a dead session left ``plan.status=planning`` or
``status=in_review`` forever.

Model:

* **Intent is the persisted ticket state** (``plan.status``, ``in_review`` +
  ``gate_pending=verify`` + ``verify_cycle``, ``assessment.status``).
  ``desired()`` derives the needed sessions from the store, so a lost wake or a
  down daemon loses nothing: the next tick of any daemon spawns from state.
* **CLI transitions only ``request()``**: append to the wake file, log
  STAGE_QUEUED, return. This module's ``request`` / ``request_assessment`` never
  reach ``spawn_adhoc`` / ``Popen`` (a test enforces it). Only the daemon tick
  (``reconcile_stages``) or an explicit ``wt stages tick`` spawns.
* **Supervision** (``item["stage_session"]``): per supervision key
  (``plan:r<round>``, ``review:r<round>``, ``verify:<cycle>``, ``assess:<cycle>``)
  two attempts. A dead / idle / over-age session is a death; the first death
  respawns once, the second escalates to ``needs_input`` with the reasons.
* **Launch failures**: a *classified* failure (auth, usage limit, ...) sets the
  shared ``(queue, engine)`` cooldown and is refunded (attempt not consumed,
  capped at 3 per key); an unclassified immediate death consumes an attempt and
  sets no cooldown.
* Every spawn and death is in the activity log: STAGE_QUEUED / STAGE_SPAWN /
  STAGE_DEAD / STAGE_WAIT / STAGE_DEFER / STAGE_BLOCK / STAGE_QUEUED, and
  ASSESS_RESUME for stale ``filing`` recovery.
"""

from __future__ import annotations

import json
import os
import signal
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from . import queue as q
from . import workers

ROLES = ("planner", "plan_reviewer", "verifier", "assessor")
MAX_ATTEMPTS = 2
MAX_REFUNDS = 3
_ADOPT_DEAD_AFTER_S = 30.0
_ASSESSOR_ROTATE_GAP_S = 60.0


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, default))
    except (TypeError, ValueError):
        return float(default)


def idle_limit_s() -> float:
    return _env_float("WATCHTOWER_STAGE_IDLE_S", 1200)


def max_age_s() -> float:
    return _env_float("WATCHTOWER_STAGE_MAX_AGE_S", 5400)


def spawns_per_tick() -> int:
    return int(_env_float("WATCHTOWER_STAGE_SPAWNS_PER_TICK", 3))


def _now() -> float:
    return time.time()


def _iso(ts: Optional[float] = None) -> str:
    return datetime.fromtimestamp(ts if ts is not None else _now(), tz=timezone.utc
                                  ).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_iso(value: Any) -> float:
    try:
        return datetime.strptime(str(value), "%Y-%m-%dT%H:%M:%SZ").replace(
            tzinfo=timezone.utc).timestamp()
    except (TypeError, ValueError):
        return 0.0


def _log(verb: str, detail: str, queue: str = "") -> None:
    try:
        q._log(verb, detail, queue=queue)
    except Exception:  # noqa: BLE001 - logging never breaks supervision
        pass


# --------------------------------------------------------------------- request

def wake_path():
    return workers.WORKERS_FILE.parent / "stage-wake"


def _daemon_pid_path() -> str:
    return os.environ.get("WATCHTOWER_DAEMON_PID") or os.path.join(
        os.path.expanduser("~"), ".watchtower", "daemon.pid")


def supervisor_marker_path():
    """Written by a foreground daemon at start: ``on`` when it supervises
    stage sessions (``--auto-spawn``), ``off`` when it does not (WT-7)."""
    from pathlib import Path
    return Path(_daemon_pid_path()).with_suffix(".stages")


def daemon_supervises_stages() -> bool:
    """False only when the live daemon recorded that it was started without
    ``--auto-spawn``; a missing marker (older daemon) is not evidence."""
    try:
        return supervisor_marker_path().read_text().strip() != "off"
    except OSError:
        return True


def proc_start_token(pid: int) -> str:
    """Opaque start-time identity of ``pid`` ('' when unreadable).

    /proc starttime (jiffies since boot) when available, else ``ps -o lstart``.
    A PID reused by a different process, e.g. after a container restart gives
    the new watcher the old daemon's PID, has a different token (WT-62)."""
    try:
        with open(f"/proc/{int(pid)}/stat") as f:
            return "proc:" + f.read().rpartition(")")[2].split()[19]
    except (OSError, ValueError, IndexError):
        pass
    try:
        import subprocess
        env = dict(os.environ, LC_ALL="C", TZ="UTC")
        out = subprocess.check_output(["ps", "-p", str(int(pid)), "-o", "lstart="],
                                      env=env, text=True, timeout=2)
        return "ps:" + " ".join(out.split())
    except Exception:  # noqa: BLE001
        return ""


def _token_path(pidfile) -> str:
    return str(pidfile) + ".start"


def write_pid_record(pidfile, pid: int) -> None:
    """Write ``pidfile`` (a bare int, which other readers parse) plus a sibling
    ``<pidfile>.start`` identity token."""
    pidfile = str(pidfile)
    with open(pidfile, "w") as f:
        f.write(str(pid))
    token = proc_start_token(pid)
    try:
        if token:
            with open(_token_path(pidfile), "w") as f:
                f.write(token)
        else:
            os.unlink(_token_path(pidfile))
    except OSError:
        pass


def clear_pid_record(pidfile) -> None:
    for p in (str(pidfile), _token_path(pidfile)):
        try:
            os.unlink(p)
        except OSError:
            pass


def live_pid_from_record(pidfile, *, exclude_self: bool = True) -> int:
    """PID named by ``pidfile`` if it is the SAME live process that wrote it,
    else 0. Rejects our own PID (a reused PID after a container restart can
    equal the current process) and a PID whose start token no longer matches.
    A record with no token (older daemon) is judged by liveness alone."""
    try:
        pid = int(open(str(pidfile)).read().strip())
        os.kill(pid, 0)
    except PermissionError:
        pass
    except (OSError, ValueError):
        return 0
    if exclude_self and pid == os.getpid():
        return 0
    try:
        recorded = open(_token_path(pidfile)).read().strip()
    except OSError:
        recorded = ""
    if recorded:
        now = proc_start_token(pid)
        if now and now != recorded:
            return 0
    return pid


def daemon_running() -> bool:
    """Whether a ``wt start`` daemon's pidfile names the live daemon process."""
    return bool(live_pid_from_record(_daemon_pid_path(), exclude_self=False))


def _touch_wake(ref: str, why: str) -> None:
    import fcntl
    path = wake_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    line = json.dumps({"ref": ref, "why": why, "at": _iso()}) + "\n"
    with open(path, "a") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        f.write(line)
        f.flush()
    # A fresh mtime even when the filesystem's timestamp granularity is coarse.
    now = _now()
    try:
        os.utime(path, (now, max(now, os.stat(path).st_mtime + 0.001)))
    except OSError:
        pass


def request(ref: str, why: str = "") -> Dict[str, Any]:
    """A ticket transition wants a stage session: persist nothing here (the
    ticket state already is the intent), wake the daemon and log. Never spawns."""
    role = ""
    try:
        item = q.get(ref)
        if item:
            for d in desired([item]):
                role = d["role"]
                break
    except Exception:  # noqa: BLE001
        pass
    try:
        _touch_wake(ref, why)
    except OSError:
        pass
    watcher = daemon_running()
    supervised = watcher and daemon_supervises_stages()
    if not watcher:
        hint = " (no watcher running: run 'wt start' or 'wt stages tick')"
    elif not supervised:
        hint = (" (watcher started without --auto-spawn does not supervise stage"
                " sessions: restart it with --auto-spawn or run 'wt stages tick')")
    else:
        hint = ""
    _log("STAGE_QUEUED", f"{ref} {role or 'stage'} ({why})" + hint,
         queue=ref.rsplit("-", 1)[0])
    return {"ref": ref, "role": role, "watcher": watcher, "supervised": supervised}


def request_assessment(ref: str, force: bool = False) -> Optional[Dict[str, Any]]:
    """Queue a (forced) assessment cycle: one store transaction that bumps the
    cycle (fencing the old token / assessor, abandoning a half-filed one) and
    resets supervision; then wake the daemon. Never spawns."""
    def _do(it, a, data):
        if it.get("status") != "closed":
            return "skip"
        st = a.get("status", "")
        if not a:
            a.update(status="due", attempt=0, token="", cycle=1)
        elif st == "due" and not force:
            return "skip"
        elif st in ("due", "running", "filing", "failed", "done") and (force or st == "failed"):
            if st == "filing":
                done = [{"attempt": a.get("attempt", 0), "ref": o.get("result_ref"),
                         "kind": o.get("kind")}
                        for o in (a.get("pending") or {}).get("ops", [])
                        if o.get("result_ref") and o.get("outcome") == "filed"]
                a["abandoned"] = list(a.get("abandoned") or []) + done
            a.pop("pending", None)
            q._assessment_new_cycle(a, "forced run" if force else "retry")
        else:
            return "skip"
        it["stage_session"] = {"retry_cycle": int((it.get("stage_session") or {}).get("retry_cycle") or 0) + 1,
                               "key": f"assess:{a.get('cycle', 1)}", "role": "assessor",
                               "attempt": 0, "escalated": False,
                               "deaths": list((it.get("stage_session") or {}).get("deaths") or [])[-10:]}
    item = q._assessment_update(ref, _do)
    if item is None:
        return None
    request(item["ref"], "assess run")
    return item


# --------------------------------------------------------------------- desired

def _github_backed(item: Dict[str, Any]) -> bool:
    try:
        return q._github_backend_for_project(str(item.get("project") or "")) is not None
    except Exception:  # noqa: BLE001
        return False


def desired(items: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The stage sessions the stored ticket states call for: one entry
    ``{ref, role, key, project}`` per ticket at most."""
    from . import config
    out: List[Dict[str, Any]] = []
    for it in items:
        if config.is_tracker(it.get("project", "")):
            continue
        ref = str(it.get("ref") or "")
        if not ref or it.get("duplicate_of"):
            continue
        if (it.get("pending_answer") or {}).get("state") in q.ANSWER_INFLIGHT:
            # WT-31 D1a: an answer in flight owns the ticket until it settles
            # (row answer.* / answer.plan_conflict); no stage session meanwhile.
            continue
        project = str(it.get("project") or "")
        status = str(it.get("status") or "")
        plan = it.get("plan") or {}
        entry: Optional[Tuple[str, str]] = None
        sup = q.plan_open_supplement(it)
        if (sup and status in ("open", "in_progress") and plan.get("status") == "accepted"
                and (it.get("pipeline_local") or not _github_backed(it))):
            # OPS-232: review-only, so a human block on the build does not hold it.
            entry = ("plan_reviewer", f"supplement:s{int(sup.get('n') or 1)}")
        elif (status == "in_review" and it.get("gate_pending") == "verify"
                and not it.get("needs_input")
                and (it.get("pipeline_local") or not _github_backed(it))):
            entry = ("verifier", f"verify:{int(it.get('verify_cycle') or 0)}")
        elif status == "closed" and (it.get("assessment") or {}).get("status") in ("due", "running"):
            if not _github_backed(it):
                entry = ("assessor", f"assess:{int((it.get('assessment') or {}).get('cycle') or 1)}")
        elif (status in ("open", "in_progress") and q.plan_gate(it) is not None
                and not it.get("needs_input")
                and (it.get("pipeline_local") or not _github_backed(it))):
            # OPS-201: a GitHub ticket plans only from this host's sidecar
            # gates (overlay); queue-config gates never start one.
            pst = str(plan.get("status") or "")
            rnd = int(plan.get("round") or 1)
            mv = q.group_mv_suffix(it)   # WT-33: a membership change is a new key
            if pst == "":
                if status == "open" or it.get("claimed_by"):
                    entry = ("planner", f"plan:r1{mv}")
            elif pst == "planning":
                entry = ("planner", f"plan:r{rnd}{mv}")
            elif pst == "reviewing" and (plan.get("discussion") or {}).get("status") != "active":
                entry = ("plan_reviewer", f"review:r{rnd}{mv}")
            else:
                # WT-29: each planner<->reviewer discussion turn is its own
                # supervised session (own key, own attempt budget).
                disc = plan.get("discussion") or {}
                if disc.get("status") == "active":
                    if pst == "discussing" and disc.get("awaiting") == "planner":
                        entry = ("planner",
                                 f"discuss:r{rnd}:d{int(disc.get('round') or 1)}:planner{mv}")
                    elif pst == "reviewing" and disc.get("awaiting") == "reviewer":
                        entry = ("plan_reviewer",
                                 f"discuss:r{rnd}:v{int(plan.get('version') or rnd)}:reviewer{mv}")
        if entry:
            # OPS-204: a re-gated GitHub ticket is a new pipeline generation;
            # its keys never adopt the cleared generation's sessions.
            gen = int(it.get("pipeline_gen") or 0)
            k = f"{entry[1]}:g{gen}" if gen > 1 else entry[1]
            out.append({"ref": ref, "role": entry[0], "key": k, "project": project})
    return out


# ------------------------------------------------------------- role metadata

def _legacy_meta(item: Dict[str, Any], role: str) -> Dict[str, Any]:
    if role == "planner":
        return dict((item.get("plan") or {}).get("planner") or {})
    if role == "plan_reviewer":
        return dict((item.get("plan") or {}).get("reviewer") or {})
    if role == "verifier":
        return dict(item.get("verifier") or {})
    return dict((item.get("assessment") or {}).get("assessor") or {})


# ---------------------------------------------------------------- liveness

def _read_exit(path: str) -> Dict[str, Any]:
    return workers.read_exit_file(path)


def _activity_mtime(rec: Dict[str, Any]) -> float:
    """Last sign of life. claude -p (text mode) writes NOTHING to its log until
    it exits, so claude sessions use the transcript mtime; other engines (and a
    claude session whose transcript is not found) use the log mtime."""
    mt = 0.0
    sid = str(rec.get("session_id") or "")
    if str(rec.get("engine") or "") == "claude" and sid:
        try:
            from . import messages
            tp = messages.locate_transcript(sid, "claude")
            if tp:
                mt = max(mt, os.stat(tp).st_mtime)
        except Exception:  # noqa: BLE001
            pass
    if not mt:
        try:
            mt = os.stat(str(rec.get("log") or "")).st_mtime
        except OSError:
            pass
    return mt


def _record_for(worker_id: str, rows: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    for w in rows:
        if str(w.get("worker_id") or "") == worker_id:
            return w
    return None


def _log_facts(rec: Optional[Dict[str, Any]]) -> str:
    if not rec or not rec.get("log"):
        return ""
    try:
        size = os.path.getsize(str(rec["log"]))
    except OSError:
        return ""
    tail = workers._last_log_line(Path(str(rec["log"]))) if size else ""
    return f"{size}-byte log" + (f": {tail}" if tail else "")


def mark_delivery_lost(ref: str, worker_id: str, reason: str) -> bool:
    """A verified message to the ticket's live stage session never landed
    (WT-31 D4): the session is not listening. Mark it lost so the next
    ``_supervise`` pass kills it, records the death (attempt budget) and
    respawns or escalates. False when ``worker_id`` is not the current,
    unescalated stage session (nothing to respawn)."""
    hit: List[bool] = []

    def _do(it, ss):
        if (not worker_id or str(ss.get("worker_id") or "") != str(worker_id)
                or ss.get("escalated")):
            return "skip"
        ss["lost"] = {"worker_id": str(worker_id), "reason": str(reason)[:300], "at": _iso()}
        hit.append(True)
    q.stage_session_update(ref, _do)
    if hit:
        _log("STAGE_LOST", f"{ref} {worker_id}: {reason}", queue=ref.rsplit("-", 1)[0])
    return bool(hit)


def _check_session(item: Dict[str, Any], ss: Dict[str, Any],
                   rows: List[Dict[str, Any]], adopted: bool
                   ) -> Tuple[str, str, Dict[str, Any]]:
    """('alive'|'dead', reason, extra). ``extra`` may carry rc/signal."""
    wid = str(ss.get("worker_id") or "")
    rec = _record_for(wid, rows) if wid else None
    now = _now()
    lost = ss.get("lost") if isinstance(ss.get("lost"), dict) else {}
    if wid and str(lost.get("worker_id") or "") == wid:
        # WT-31 D4: a message to this session never landed; it is not working
        # the stage. Kill it so the respawn is the only session on the key.
        if rec is not None and rec.get("alive"):
            _kill(int(rec.get("pid") or 0))
        return "dead", f"delivery lost: {lost.get('reason') or 'message never landed'}", \
            {"killed": True}
    if rec is None:
        ref_ts = _parse_iso(ss.get("spawned_at")) or _parse_iso(item.get("updated_at"))
        if wid and (now - ref_ts) < _ADOPT_DEAD_AFTER_S:
            return "alive", "", {}
        return "dead", ("worker record gone (pre-supervision spawn)" if adopted
                        else "worker record gone"), {}
    state, why, extra = workers.record_liveness(dict(rec, alive=bool(rec.get("alive"))),
                                                str(ss.get("exit_file") or ""))
    if state == "dead":
        if "pid reused" not in why:
            facts = _log_facts(rec)
            why += f"; {facts}" if facts else ""
        return "dead", why, {k: v for k, v in extra.items() if k in ("rc", "signal")}
    spawned = _parse_iso(rec.get("started_at")) or _parse_iso(ss.get("spawned_at"))
    age = now - spawned if spawned else 0
    if max_age_s() > 0 and spawned and age >= max_age_s():
        _kill(int(rec.get("pid") or 0))
        return "dead", f"no progress (age {int(age)}s)", {"killed": True}
    last = max(_activity_mtime(rec), spawned)
    idle = now - last if last else 0
    if idle_limit_s() > 0 and last and idle >= idle_limit_s():
        _kill(int(rec.get("pid") or 0))
        return "dead", f"no progress (idle {int(idle)}s)", {"killed": True}
    return "alive", "", {}


def session_alive(worker_id: str) -> bool:
    """True when the worker's process is running right now: a worker record,
    a live pid with the matching start token, and no ``ended_at`` in its exit
    file. The same facts ``_check_session`` uses, minus the age/idle limits."""
    if not worker_id:
        return False
    try:
        rec = _record_for(worker_id, workers.list_workers(prune=False))
    except Exception:  # noqa: BLE001
        return False
    if rec is None or not rec.get("alive"):
        return False
    return workers.record_liveness(rec)[0] == "alive"


def _kill(pid: int) -> None:
    if not pid:
        return
    try:
        os.killpg(pid, signal.SIGTERM)
    except (ProcessLookupError, PermissionError, OSError):
        return
    deadline = _now() + 5.0
    while _now() < deadline:
        if not workers._pid_alive(pid):
            return
        time.sleep(0.1)
    try:
        os.killpg(pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError, OSError):
        pass


# ------------------------------------------------------------------- targets

def _role_target(item: Dict[str, Any], role: str) -> Dict[str, Any]:
    from . import config as _config, roles
    if role == "verifier":
        return q.verifier_target(item)
    if role == "assessor":
        return q.assessor_target(item)
    ticket = dict(item)
    gate_model = q.plan_gate(item)
    if role == "planner" and gate_model:
        ticket["planner_model"] = gate_model
    eng, mdl, source = roles.effective_role_model(item.get("project", ""), ticket, role)
    return {"engine": eng, "model": mdl, "source": source,
            "blocked": bool(mdl and _config.is_blocked_model(mdl))}


def _goal(item: Dict[str, Any], role: str, *, token: str, respawn: bool,
          note: str, key: str = "", nonce: str = "") -> str:
    from . import cli
    if key.startswith("supplement:"):
        goal = cli._plan_supplement_review_goal(item)
    elif key.startswith("discuss:") and role in ("planner", "plan_reviewer"):
        goal = cli._plan_discussion_goal(item, "planner" if role == "planner" else "reviewer")
    elif role == "planner":
        plan = item.get("plan") or {}
        reviews = plan.get("reviews") or []
        feedback = ""
        if int(plan.get("round") or 1) > 1 and reviews:
            feedback = str(reviews[-1].get("reasons") or "") or "see the review history"
        goal = cli._plan_goal(item, feedback=feedback)
    elif role == "plan_reviewer":
        goal = cli._plan_review_goal(item)
    elif role == "verifier" and q.group_role(item) == "parent":
        goal = cli._integration_verifier_goal(item)
    elif role == "verifier":
        goal = cli._verifier_goal(item)
    else:
        goal = workers.assessor_goal(item, token)
    if respawn:
        goal += (f"\n\nNote: a previous {role.replace('_', ' ')} session for this stage "
                 f"died without finishing; start fresh.")
    if note:
        goal += f"\n\nHuman note: {note}"
    pa = item.get("pending_answer") or {}
    if pa.get("state") == "handed_off" and pa.get("answer"):
        # WT-31 D1a: an answer handed to the plan stage reaches it here; it is
        # confirmed (E13) only by the stage's receipt, not by this spawn.
        q_ = str(pa.get("question") or "").strip()
        goal += ("\n\nA human answered the ticket's open question"
                 + (f" ({q_[:500]})" if q_ else "") + f":\n{pa['answer']}")
        if nonce:
            goal += f"\n{nonce}"   # D4: the receipt for this hand-off (last line)
    return goal


def _stage_answer_nonce(item: Dict[str, Any]) -> Tuple[str, str]:
    """(delivery_id, nonce) when the stage prompt carries a handed-off
    answer, else ('', '')."""
    pa = item.get("pending_answer") or {}
    if pa.get("state") != "handed_off" or not pa.get("answer"):
        return "", ""
    from . import liveness, receipts
    did = liveness.new_delivery_id()
    return did, receipts.make_nonce(did)


def _confirm_stage_answer(ref: str, gen: int) -> Optional[Dict[str, Any]]:
    """The plan stage confirmed it received the handed-off answer (E13; the
    status is untouched). Called by the phase-C receipt ledger; a stage that
    dies first leaves the record handed_off for its next attempt."""
    return q.pa_transition(ref, gen, "handed_off", "delivered",
                           from_status=("open", "in_progress"))


# -------------------------------------------------------------------- spawn

class _Budget:
    def __init__(self, spawns: int):
        self.spawns = spawns
        self.acted: List[Tuple[str, str]] = []


def _ss_set(ref: str, **fields: Any) -> Optional[Dict[str, Any]]:
    def _do(it, ss):
        ss.update(fields)
    return q.stage_session_update(ref, _do)


def _ss_replace(ref: str, fields: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    def _do(it, ss):
        cycle = int(ss.get("retry_cycle") or 0)
        if ss.get("key") and ss.get("key") != fields.get("key"):
            cycle += 1
        ss.clear()
        ss.update(fields)
        ss["retry_cycle"] = cycle
    return q.stage_session_update(ref, _do)


def _record_death(ref: str, project: str, role: str, key: str, reason: str,
                  extra: Dict[str, Any], rec: Optional[Dict[str, Any]],
                  refunded: bool = False, unspawned: bool = False) -> Dict[str, Any]:
    captured: Dict[str, Any] = {}

    def _do(it, ss):
        attempt_no = int(ss.get("attempt") or 0)
        death = {"key": key, "attempt": attempt_no, "worker_id": ss.get("worker_id", ""),
                 "at": _iso(), "reason": reason[:500], "rc": extra.get("rc"),
                 "signal": extra.get("signal"), "log": (rec or {}).get("log", "")}
        if refunded:
            death["refunded"] = True
            ss["refunds"] = int(ss.get("refunds") or 0) + 1
            if not unspawned:   # a spawn that never started did not bump the attempt
                ss["attempt"] = max(0, attempt_no - 1)
        ss["deaths"] = (list(ss.get("deaths") or []) + [death])[-10:]
        ss["worker_id"] = ""
        ss.pop("lost", None)
        ss["dead_reason"] = reason[:500]
        captured.update(death)
        q._append_history(it, "stage_death", by=q._by("system"), at=q._now_iso(),
                          role=role, key=key, reason=reason[:500], attempt=attempt_no)
    q.stage_session_update(ref, _do)
    _log("STAGE_DEAD", f"{ref} {role} {captured.get('worker_id') or '-'} "
         f"{reason} attempt {captured.get('attempt')}/{MAX_ATTEMPTS}"
         + (" (refunded)" if refunded else ""), queue=project)
    return captured


def _escalate(item: Dict[str, Any], role: str, key: str, ss: Dict[str, Any]) -> None:
    ref, project = str(item["ref"]), str(item.get("project") or "")
    deaths = [d for d in (ss.get("deaths") or []) if d.get("key") == key]
    reasons = "; ".join(f"attempt {d.get('attempt')}: {d.get('reason')}" for d in deaths[-2:]) \
        or str(ss.get("dead_reason") or "unknown")
    logs = ", ".join(str(d.get("log")) for d in deaths[-2:] if d.get("log"))
    exits = {
        "planner": f"`wt answer {ref} \"retry\"` to retry, or `wt plan decide {ref} --accept` / `--retry`",
        "plan_reviewer": f"`wt answer {ref} \"retry\"` to retry, or `wt plan decide {ref} --accept` / `--retry`",
        "verifier": f"`wt answer {ref} \"retry\"`, `wt verdict {ref} --pass|--fail"
                    + (f" --verify-cycle {int(item.get('verify_cycle') or 0)}"
                       if q.group_role(item) == "parent" else "")
                    + f"`, or `wt accept {ref} --force`",
        "assessor": f"`wt answer {ref} \"retry\"` or `wt assess run {ref}`",
    }[role]
    question = (f"The {role.replace('_', ' ')} {'discussion turn' if key.startswith('discuss:') else 'stage'} ({key}) died twice: {reasons}."
                + (f" Logs: {logs}." if logs else "") + f" Decide: {exits}.")
    plan_status = (item.get("plan") or {}).get("status", "")
    if key.startswith("supplement:"):
        # OPS-232: a dead supplement review fails the supplement only; the
        # accepted plan and the build ticket are left exactly as they were.
        q.stage_session_update(ref, lambda it, s: s.update(escalated=True,
                                                           escalated_from=plan_status))
        q.plan_supplement_verdict(ref, False, f"supplement reviewer died twice: {reasons}",
                                  status="failed")
        _log("STAGE_BLOCK", f"{ref} {role} {key}: {reasons}", queue=project)
        return

    def _do(it, s):
        s["escalated"] = True
        s["escalated_from"] = plan_status
        q._append_history(it, "stage_escalated", by=q._by("system"), at=q._now_iso(),
                          role=role, key=key, reason=reasons[:500])
        if role in ("planner", "plan_reviewer"):
            plan = dict(it.get("plan") or {})
            plan.update(status="blocked", escalated="stage_watch")
            it["plan"] = plan
    q.stage_session_update(ref, _do)
    if role == "assessor":
        a = item.get("assessment") or {}
        q.assessment_fail(ref, a.get("token", ""), f"assessor died twice: {reasons}")
    q.block(ref, "", origin="stage", question=question, kind="input")
    _log("STAGE_BLOCK", f"{ref} {role} {key}: {reasons}", queue=project)


def _spawn(item: Dict[str, Any], role: str, key: str, ss: Dict[str, Any],
           cause: str, budget: _Budget) -> str:
    """Spawn one stage session. Returns a short action tag; never raises."""
    ref, project = str(item["ref"]), str(item.get("project") or "")
    from . import config
    if config.is_tracker(project):
        return "tracker"
    attempt = int(ss.get("attempt") or 0) + 1
    engine = ""
    try:
        target = _role_target(item, role)
        if target["blocked"]:
            raise ValueError(f"model {target['model']!r} for the {role} ({target['engine']}) "
                             f"is blocked by model policy; not substituting another model")
        engine = target["engine"]
        cooldown = workers.active_launch_failure_cooldown(project, engine)
        if cooldown:
            until = cooldown.get("cooldown_until")
            if ss.get("waiting_until") != until:
                _ss_set(ref, waiting_until=until)
                _log("STAGE_WAIT", f"{ref} {role} {key}: {engine} launch cooldown until "
                     f"{cooldown.get('cooldown_until_human', '')} ({cooldown.get('reason', '')})",
                     queue=project)
            return "wait"
        # ticket repo_path, else the queue's repo; never the daemon's cwd
        repo = workers.assessment_repo(item)
        token = ""
        if role == "assessor":
            a = item.get("assessment") or {}
            if a.get("status") == "due":
                token = q.assessment_reserve(ref) or ""
            elif a.get("status") == "running":
                token = q.assessment_rotate(ref, str(a.get("token") or "")) or ""
            if not token:
                return "skip"
            item = q.get(ref) or item
        if not _reserve(ref, role, key, attempt):
            return "skip"
        did, nonce = _stage_answer_nonce(item)
        goal = _goal(item, role, token=token, respawn=cause in ("respawn", "adopted"),
                     note=str(ss.get("retry_note") or ""), key=key, nonce=nonce)
        plan_now = item.get("plan") or {}
        name = {"planner": f"plan-{ref}-r{plan_now.get('round', 1)}",
                "plan_reviewer": f"plan-review-{ref}",
                "verifier": f"verify-{ref}", "assessor": f"assess-{ref}"}[role]
        if key.startswith("supplement:"):
            name = f"plan-supplement-review-{ref}-{key.split(':')[1]}"
        elif key.startswith("discuss:"):
            name = (f"plan-{ref}-r{plan_now.get('round', 1)}-d"
                    f"{(plan_now.get('discussion') or {}).get('round', 1)}"
                    if role == "planner"
                    else f"plan-review-{ref}-v{plan_now.get('version', 1)}")
        rec = workers.spawn_adhoc(goal, engine, model=target["model"], repo_path=repo,
                                  name=name, report_to="", verify=(role == "verifier"),
                                  stage=role, ticket_ref=ref, ticket_queue=project)
    except Exception as exc:  # noqa: BLE001
        _unreserve(ref, key)
        return _spawn_error(item, role, key, ss, exc, engine=engine)
    if nonce and not rec.get("launch_failure"):
        # WT-31 D4: the hand-off is confirmed (E13) only when this nonce lands
        # in the stage session's transcript; a stage that dies first leaves
        # the answer handed_off for its next attempt.
        try:
            from . import liveness
            gen = int((item.get("pending_answer") or {}).get("gen") or 0)
            liveness.register_spawn_delivery(
                purpose="stage_answer", dedupe_key=f"stage_answer:{ref}:{gen}:{key}",
                nonce=nonce, delivery_id=did, session_id=str(rec.get("session_id") or ""),
                engine=engine, ref=ref, queue=project,
                worker_id=str(rec.get("worker_id") or ""), meta={"gen": gen})
        except Exception:  # noqa: BLE001 - unconfirmed stays handed_off
            pass
    info = {"engine": engine, "model": target["model"], "source": target["source"],
            "worker_id": rec.get("worker_id", ""), "stage_key": key}
    if key.startswith("supplement:"):
        q.plan_supplement_set_reviewer(ref, int(key.split(":s")[1]), info)
    elif role == "planner":
        q.plan_set_role(ref, "planner", info)
    elif role == "plan_reviewer":
        q.plan_set_role(ref, "reviewer", info)
    elif role == "verifier":
        q.set_verifier_info(ref, info)
    else:
        q.assessment_set_running(ref, token, info)

    def _do(it, s):
        s.update(key=key, role=role, attempt=attempt, worker_id=rec.get("worker_id", ""),
                 pid=rec.get("pid"), pid_started=rec.get("pid_started", ""), engine=engine,
                 model=target["model"], log=rec.get("log", ""),
                 exit_file=rec.get("exit_file", ""), spawned_at=_iso(), escalated=False,
                 waiting_until=None)
        s.pop("retry_note", None)
        s.pop("retry_at", None)
        s.pop("lost", None)
        s.pop("reserved", None)
        q._append_history(it, "stage_spawn", by=q._by("system"), at=q._now_iso(),
                          role=role, key=key, attempt=attempt, cause=cause,
                          worker_id=rec.get("worker_id", ""))
    q.stage_session_update(ref, _do)
    budget.spawns -= 1
    _log("STAGE_SPAWN", f"{ref} {role} {rec.get('worker_id', '?')} (pid {rec.get('pid')}) "
         f"[{engine}{':' + target['model'] if target['model'] else ''}] attempt "
         f"{attempt}/{MAX_ATTEMPTS} cause={cause}", queue=project)
    failure = rec.get("launch_failure")
    if failure:
        classified = bool(failure.get("classified"))
        refunded = classified and int(ss.get("refunds") or 0) < MAX_REFUNDS
        _record_death(ref, project, role, key,
                      str(failure.get("reason") or "launch failed"),
                      {"rc": failure.get("exit_code")}, rec, refunded=refunded)
        return "launch_failed"
    return "spawned"


RESERVE_TTL_S = 300


def _reserve(ref: str, role: str, key: str, attempt: int) -> bool:
    """Reserve this attempt in the store BEFORE spawning (OPS-204 #10/#11):
    re-check, under the lock, that the ticket still wants this stage (a verdict
    or gate clear may have landed since the tick read it) and that no other
    tick already reserved or spawned the attempt. A reservation that never
    became a spawn (crash) expires after RESERVE_TTL_S."""
    ok: List[bool] = []

    def _do(it, s):
        if not [x for x in desired([it]) if x["role"] == role and x["key"] == key]:
            return "skip"
        if s.get("key") == key and int(s.get("attempt") or 0) >= attempt:
            return "skip"   # another tick spawned this attempt already
        r = s.get("reserved") or {}
        if (r.get("key") == key and int(r.get("attempt") or 0) == attempt
                and time.time() - float(r.get("ts") or 0) < RESERVE_TTL_S):
            return "skip"
        s["reserved"] = {"key": key, "attempt": attempt, "ts": time.time(), "pid": os.getpid()}
        ok.append(True)
    q.stage_session_update(ref, _do)
    return bool(ok)


def _unreserve(ref: str, key: str) -> None:
    def _do(it, s):
        if (s.get("reserved") or {}).get("key") != key:
            return "skip"
        s.pop("reserved", None)
    try:
        q.stage_session_update(ref, _do)
    except Exception:  # noqa: BLE001 - an unreleased reservation expires anyway
        pass


def _spawn_error(item: Dict[str, Any], role: str, key: str, ss: Dict[str, Any],
                 exc: Exception, engine: str = "") -> str:
    """A spawn that could not start: blocked model / missing repo / engine. The
    pre-WT-24 semantics: plan stage fails open; verifier and assessor need a human.
    A missing engine CLI is the exception: it is an engine-missing launch failure
    (shared cooldown + refunded death), so the plan gate is not released."""
    ref, project = str(item["ref"]), str(item.get("project") or "")
    _log("STAGE_DEAD", f"{ref} {role} - could not spawn: {exc}", queue=project)
    if engine and "CLI not found" in str(exc):
        reason = f"engine CLI missing: {exc}"[:300]
        workers._record_launch_failure(
            queue=project, engine=engine, worker_id="", pid=0, log_path=Path(os.devnull),
            reason=reason, exit_code=None)
        refunded = int(ss.get("refunds") or 0) < MAX_REFUNDS
        _record_death(ref, project, role, str(key), reason, {"rc": None}, None,
                      refunded=refunded, unspawned=True)
        return "launch_failed"
    if key.startswith("supplement:"):
        # OPS-239: like a dead supplement review (OPS-232), an unspawnable one
        # fails the supplement only; plan_fail would flip the ACCEPTED plan.
        q.plan_supplement_verdict(ref, False, f"could not spawn the supplement reviewer: {exc}",
                                  status="failed")
        _log("STAGE_BLOCK", f"{ref} {role} {key}: {exc}", queue=project)
        return "failed"
    if role in ("planner", "plan_reviewer"):
        q.plan_fail(ref, f"could not spawn the {role}: {exc}")
        return "failed"
    if role == "assessor":
        a = item.get("assessment") or {}
        q.assessment_fail(ref, a.get("token", ""), f"could not spawn the assessor: {exc}")
        q.block(ref, "", origin="stage", question=f"Could not spawn the assessor: {exc}. Fix it, then "
                                   f"`wt assess run {ref}`.", kind="input")
        return "failed"
    q.block(ref, "", origin="stage", question=f"Could not spawn the verifier: {exc}. File a verdict with "
                              f"`wt verdict {ref}` or `wt accept {ref} --force`.", kind="input")
    _log("STAGE_BLOCK", f"{ref} {role} {key}: {exc}", queue=project)
    return "failed"


# --------------------------------------------------------------------- tick

def _supervise(d: Dict[str, Any], rows: List[Dict[str, Any]], budget: _Budget) -> None:
    ref, role, key = d["ref"], d["role"], d["key"]
    item = q.get(ref)
    if not item:
        return
    still = [x for x in desired([item]) if x["role"] == role and x["key"] == key]
    if not still:
        return
    project = str(item.get("project") or "")
    ss = dict(item.get("stage_session") or {})
    ss_old = dict(ss)
    adopted = False
    if ss.get("escalated") and ss.get("key") == key:
        return  # waiting for a human (needs_input is set)
    if plan_no_start(item, role):
        # First touch of a plan-gated ticket: plan_start, then the planner.
        started = q.plan_start(ref)
        if started is None:
            return
        item = q.get(ref) or item
    if ss.get("key") != key:
        legacy = _legacy_meta(item, role)
        retired = q.stage_retired_ids(item)   # WT-33 D10: never adopt a retired session
        if (not ss and legacy.get("worker_id") and legacy["worker_id"] not in retired
                and q.RETIRED_UNKNOWN not in retired
                and (not legacy.get("stage_key") or legacy.get("stage_key") == key)):
            adopted = True
            ss = {"key": key, "role": role, "attempt": 1, "worker_id": legacy["worker_id"],
                  "engine": legacy.get("engine", ""), "model": legacy.get("model", ""),
                  "spawned_at": "", "escalated": False, "deaths": []}
            _ss_set(ref, **ss)
            _log("STAGE_SPAWN", f"{ref} {role} {legacy['worker_id']} (legacy) attempt 1/"
                 f"{MAX_ATTEMPTS} cause=adopted", queue=project)
        else:
            ss = {"key": key, "role": role, "attempt": 0, "worker_id": "", "escalated": False,
                  "deaths": list(ss.get("deaths") or [])[-10:], "refunds": 0}
            if key.startswith("discuss:"):
                # WT-29: a participant that is still running is adopted (no
                # message, no budget); otherwise a fresh turn spawns this tick.
                prior = _legacy_meta(item, role)
                pwid = str(prior.get("worker_id") or "")
                if pwid and pwid not in retired and session_alive(pwid):
                    prec = _record_for(pwid, workers.list_workers(prune=False)) or {}
                    ss.update(worker_id=pwid, pid=prec.get("pid"),
                              pid_started=prec.get("pid_started", ""),
                              exit_file=prec.get("exit_file", ""), log=prec.get("log", ""),
                              engine=prior.get("engine", ""), model=prior.get("model", ""),
                              spawned_at=str(prec.get("started_at") or _iso()))
                    _log("STAGE_SPAWN", f"{ref} {role} {pwid} (live) attempt 0/"
                         f"{MAX_ATTEMPTS} cause=adopted_prior", queue=project)
            for carry in ("retry_note", "retry_at"):   # a human retry moved the key (assess:N+1)
                if ss_old.get(carry):
                    ss[carry] = ss_old[carry]
            # Replace, not merge: a merge kept the previous key's pid/log/
            # exit_file attached to the new key (OPS-239, s13 -> dead s12).
            _ss_replace(ref, ss)
    elif not ss.get("role"):
        ss["role"] = role

    if ss.get("worker_id"):
        state, reason, extra = _check_session(item, ss, rows, adopted or ss.get("spawned_at") == "")
        if state == "alive":
            return
        rec = _record_for(str(ss["worker_id"]), rows)
        # A provider can reject startup after the immediate launch window.
        quota_failure = (rec and extra.get("rc") and not extra.get("signal")
                         and workers._postmortem_launch_failure(
                             rec, required_reason="engine usage limit"))
        refunded = bool(quota_failure) and int(ss.get("refunds") or 0) < MAX_REFUNDS
        _record_death(ref, project, role, key, reason, extra, rec, refunded=refunded)
        ss = dict((q.get(ref) or item).get("stage_session") or ss)
        if int(ss.get("attempt") or 0) >= MAX_ATTEMPTS:
            _escalate(q.get(ref) or item, role, key, ss)
            budget.acted.append((ref, "blocked"))
            return
        if (role == "assessor" and (q.get(ref) or {}).get("assessment", {}).get("status")
                not in ("running", "due")):
            return  # the ticket moved on (submitted / forced): not a death to act on
        cause = "respawn"
    elif role == "assessor" and int(ss.get("attempt") or 0) > 0 and ss.get("escalated") is False \
            and (item.get("assessment") or {}).get("status") == "running" \
            and not (item.get("assessment") or {}).get("assessor") \
            and _now() - _parse_iso((item.get("assessment") or {}).get("reserved_at")) \
            > _ASSESSOR_ROTATE_GAP_S and not ss.get("dead_reason_seen"):
        # Crash between rotate and set_running: the lost spawn is a death.
        _record_death(ref, project, role, key, "spawn interrupted (no assessor recorded)",
                      {}, None)
        ss = dict((q.get(ref) or item).get("stage_session") or ss)
        if int(ss.get("attempt") or 0) >= MAX_ATTEMPTS:
            _escalate(q.get(ref) or item, role, key, ss)
            budget.acted.append((ref, "blocked"))
            return
        cause = "respawn"
    else:
        last = (ss.get("deaths") or [{}])[-1]
        if (int(ss.get("attempt") or 0) >= MAX_ATTEMPTS and last.get("key") == key
                and not ss.get("retry_at")):
            # The last attempt died at launch (no worker left to check): out of budget.
            _escalate(q.get(ref) or item, role, key, ss)
            budget.acted.append((ref, "blocked"))
            return
        cause = "retry" if ss.get("retry_at") else (
            "respawn" if ss.get("deaths") and ss.get("attempt") else "initial")
    if budget.spawns <= 0:
        if not ss.get("deferred_key") == key:
            _ss_set(ref, deferred_key=key)
            _log("STAGE_DEFER", f"{ref} {role} {key}: per-tick spawn cap reached", queue=project)
        return
    item = q.get(ref) or item
    tag = _spawn(item, role, key, ss, cause, budget)
    budget.acted.append((ref, tag))


def plan_no_start(item: Dict[str, Any], role: str) -> bool:
    return role == "planner" and not (item.get("plan") or {}).get("status")


def _filing_maintenance(budget: _Budget, only_ref: str) -> None:
    for it in q.assessment_targets_for_sweep()["filing"]:
        if only_ref and it["ref"] != only_ref:
            continue
        try:
            q.assessment_run_ops(it["ref"])
            _log("ASSESS_RESUME", str(it["ref"]), queue=str(it.get("project") or ""))
            budget.acted.append((it["ref"], "resumed"))
        except Exception:  # noqa: BLE001
            pass


def _retire_pass(items: List[Dict[str, Any]], only_ref: str = "") -> List[Tuple[str, str]]:
    """WT-33 D10: stop every stage session a state change retired
    (``item["stage_retired"]``). A pid is killed only when its start token
    still matches (a recycled pid is never signalled); the outcome is recorded
    and the entry dropped."""
    acted: List[Tuple[str, str]] = []
    rows: Optional[List[Dict[str, Any]]] = None
    for it in items:
        ref = str(it.get("ref") or "")
        if only_ref and ref != only_ref:
            continue
        for e in list(it.get("stage_retired") or []):
            if not isinstance(e, dict) or not e.get("worker_id"):
                continue
            wid = str(e["worker_id"])
            pid, token = int(e.get("pid") or 0), str(e.get("pid_started") or "")
            if not pid:
                if rows is None:
                    try:
                        rows = workers.list_workers(prune=False)
                    except Exception:  # noqa: BLE001
                        rows = []
                rec = _record_for(wid, rows) or {}
                pid, token = int(rec.get("pid") or 0), str(rec.get("pid_started") or "")
            if not pid or not workers._pid_alive(pid):
                outcome = "already_gone"
            elif not token or workers._pid_start_token(pid) != token:
                outcome = "token_mismatch"
            else:
                _kill(pid)
                outcome = "killed"
            try:
                q.stage_retired_done(ref, wid, outcome)
            except Exception:  # noqa: BLE001 - retried next tick
                continue
            _log("STAGE_RETIRED", f"{ref} {e.get('role') or '-'} {wid} (pid {pid or '-'}) "
                 f"{outcome}: {e.get('reason') or '-'}", queue=str(it.get("project") or ""))
            acted.append((ref, f"retired:{outcome}"))
    return acted


def reconcile_stages(only_ref: str = "") -> List[Tuple[str, str]]:
    """One supervision pass (daemon tick, ``wt stages tick``). Returns
    ``(ref, action)`` pairs: spawned / respawn-related / blocked / resumed / wait.
    Plan-group integrations (WT-33) run first, then retired stage sessions
    are stopped, then the stage sessions the states call for are supervised."""
    # Late accounting scans all sessions; leave it to unscoped daemon passes
    # so a ticket-specific repair never waits on unrelated transcripts.
    if not only_ref:
        from . import usage
        try:
            usage.reconcile()
        except Exception as exc:  # One corrupt telemetry record cannot stop stages.
            _log("USAGE", type(exc).__name__)
    budget = _Budget(spawns_per_tick())
    try:
        _filing_maintenance(budget, only_ref)
    except Exception:  # noqa: BLE001
        pass
    try:
        for ref, outcome in q.group_sweep(only_ref):
            budget.acted.append((ref, f"integration:{outcome}"))
    except Exception as exc:  # noqa: BLE001 - one group never stops the pass
        _log("INTEGRATE", f"group sweep error: {exc}")
    try:
        for ref in q.sync_duplicates(only_ref):
            budget.acted.append((ref, "duplicate:synced"))
    except Exception as exc:  # one broken local link must not stop stage supervision
        _log("DUPLICATE", f"local duplicate sweep error: {exc}")
    from . import config
    items = [it for it in (q.list_items(readonly=True) or []) if not config.is_tracker(it.get("project", ""))]
    try:
        from . import github_duplicates
        for ref in github_duplicates.sweep(items, only_ref) + github_duplicates.sweep_local(items, only_ref):
            budget.acted.append((ref, "duplicate:synced"))
    except Exception as exc:  # noqa: BLE001 - one follower never stops the pass
        _log("DUPLICATE", f"duplicate sweep error: {exc}")
    try:
        budget.acted.extend(_retire_pass(items, only_ref))
    except Exception as exc:  # noqa: BLE001
        _log("STAGE_RETIRED", f"retire pass error: {exc}")
    try:
        from . import cli
        for project in sorted({str(i.get("project") or "") for i in items
                               if (i.get("plan") or {}).get("discussion", {}).get("status") == "active"
                               and (not only_ref or i.get("ref") == only_ref)}):
            cli.recover_plan_discussions(project)
    except Exception:  # noqa: BLE001
        pass
    targets = [d for d in desired(items) if not only_ref or d["ref"] == only_ref]
    if not targets:
        return budget.acted
    rows = workers.list_workers(prune=True)
    for d in targets:
        try:
            _supervise(d, rows, budget)
            rows = workers.list_workers(prune=False) if budget.acted else rows
        except Exception as exc:  # noqa: BLE001 - one ticket never stops the pass
            _log("STAGE_DEAD", f"{d['ref']} {d['role']} supervision error: {exc}",
                 queue=d.get("project", ""))
    return budget.acted


def sleep_until_wake(interval: float, sleep: Callable[[float], None] = time.sleep) -> bool:
    """Sleep up to ``interval`` in 0.5 s chunks; return True early when the wake
    file's mtime advances (a CLI transition queued a stage)."""
    path = wake_path()

    def mt() -> float:
        try:
            return os.stat(path).st_mtime
        except OSError:
            return 0.0

    base = mt()
    remaining = float(interval)
    while remaining > 0:
        chunk = min(0.5, remaining)
        sleep(chunk)
        remaining -= chunk
        if mt() > base:
            return True
    return False
