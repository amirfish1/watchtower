"""Comments that need nothing from the ticket's holder (WT-195).

``wt comment REF TEXT --fyi`` saves the text on the ticket without starting a
turn in the holder's session. The next message that does wake the holder for
that ticket carries the saved text. Every other comment still wakes it.
"""

from __future__ import annotations

from typing import Any, Dict, List

_MAX_SHOWN = 5
_MAX_CHARS = 600
# Events that wake the holder with a message built by a caller of ``notice``.
_WAKES = ("answer", "gate_ack", "gate_nack")


def _actor(event: Dict[str, Any]) -> Dict[str, Any]:
    # Local events nest the actor under "by"; GitHub metadata keeps it flat.
    by = event.get("by")
    return by if isinstance(by, dict) else event


def _woke_holder(event: Dict[str, Any], holder: str) -> bool:
    if event.get("event") in _WAKES:
        return True
    actor = _actor(event)
    return (event.get("event") == "comment" and not event.get("fyi")
            and actor.get("kind") != "system"
            and not (holder and actor.get("worker") == holder))


def pending(item: Dict[str, Any], *, trigger_recorded: bool = True) -> List[Dict[str, Any]]:
    """``--fyi`` comments the holder has not been shown yet.

    Derived from history, so nothing is written on delivery. A claim shows the
    whole ticket, and each wake shows what was saved before it.
    ``trigger_recorded`` says the wake being built already has its own event at
    the end of the history; that event has not shown anything yet. When in
    doubt a comment is shown twice rather than dropped.
    """
    holder = str(item.get("claimed_by") or "")
    notes: List[Dict[str, Any]] = []
    shown = 0  # notes[:shown] went out with an earlier wake
    before_last = 0
    for event in item.get("history") or []:
        if not isinstance(event, dict):
            continue
        if event.get("event") == "claim":
            notes, shown, before_last = [], 0, 0
        elif event.get("event") == "comment" and event.get("fyi"):
            notes.append(event)
        elif _woke_holder(event, holder):
            before_last, shown = shown, len(notes)
    return notes[before_last if trigger_recorded else shown:]


def notice(item: Dict[str, Any], *, trigger_recorded: bool = True) -> str:
    """Text to append to a message that is waking the holder anyway."""
    try:
        notes = pending(item, trigger_recorded=trigger_recorded)
        if not notes:
            return ""
        lines = []
        for event in notes[-_MAX_SHOWN:]:
            text = str(event.get("text") or "").strip()
            if len(text) > _MAX_CHARS:
                text = text[:_MAX_CHARS].rstrip() + " ..."
            who = _actor(event).get("worker") or _actor(event).get("kind") or "unknown"
            lines.append(f"[{event.get('at') or '?'}, {who}] {text}")
        more = len(notes) - len(lines)
        head = "Saved on this ticket since you last looked, for information only"
        if more:
            head += f" (latest {len(lines)} of {len(notes)})"
        return (f"\n\n{head}; `wt find {item.get('ref')}` has the full text:\n\n"
                + "\n\n".join(lines))
    except Exception:  # noqa: BLE001 - a notice must never stop a wake
        return ""


def recheck_needs_choice(ref: str, worker: str, session: str) -> bool:
    """Whether this caller is reporting a landing recheck of ``ref``.

    Most recheck reports only confirm that the wait stands, so the reviewer
    has to say whether the holder must act (``--wake``) or not (``--fyi``).
    """
    from . import landing_rechecks, queue as q
    try:
        rows = q._load_unlocked(readonly=True)["items"]
    except Exception:  # noqa: BLE001 - unsure means the comment goes through
        return False
    return any(
        row.get("project") == landing_rechecks._REVIEW_QUEUE
        and row.get("source") == landing_rechecks.SOURCE
        and row.get("status") == "in_progress"
        and str(row.get("title") or "").startswith(f"Recheck {ref} ")
        and bool((worker and row.get("claimed_by") == worker)
                 or (session and row.get("claimed_session_id") == session))
        for row in rows
    )
