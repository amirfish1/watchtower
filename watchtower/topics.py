"""Same-queue overlap is temporary exclusion, never duplicate resolution."""
import re
from functools import lru_cache

_STOP = set("""the and for with from that this was are how when why what who can not
before after into its our their your has have had old new last next steps
urgent urgently please check fix add update follow followup issue ticket request
owner topic failed investigate review verify confirm report task work queue watchtower""".split())
_REF = re.compile(r"(?<![\w-])(?:([A-Z][A-Z0-9_-]*)-|#)(\d+)\b(?::[a-z0-9-]+)?", re.I)


@lru_cache(maxsize=2048)
def _subject(title):
    words = re.findall(r"[^\W_]+", _REF.sub(" ", title).casefold())
    return frozenset(w for w in words if len(w) >= 3 or w.isdecimal()) - _STOP


def subject(item):
    return _subject((item.get("title") or item.get("note") or "")[:256])


def parents(item):
    project = item["project"]
    source = "\n".join((item.get(k) or "")[:4000] for k in ("title", "note", "text"))
    return {f"{project}-{n}" for prefix, n in _REF.findall(source)
            if not prefix or prefix.upper() == project} - {item.get("ref")}


def matches(item, rows, *, held_only=False):
    """Ignore prose similarity (especially shared intake templates)."""
    words = subject(item)
    if len(words) < 3 or not item.get("project"):
        return []
    refs = None
    hits = []
    for other in rows:
        if other.get("project") != item["project"] or other.get("ref") == item.get("ref"):
            continue
        if other.get("needs_input") or other.get("duplicate_of"):
            continue
        if other.get("status") != "in_progress" and (held_only or other.get("status") != "open"):
            continue
        client = item.get("client_id")
        if client and other.get("client_id") and other["client_id"] != client:
            continue
        theirs = subject(other)
        shared = words & theirs
        if sum(not w.isdecimal() for w in shared) < 3:
            continue
        if refs is None:
            refs = parents(item)
        theirs_refs = parents(other)
        if (refs & theirs_refs or other.get("ref") in refs or item.get("ref") in theirs_refs
                or (words == theirs and refs == theirs_refs)):
            hits.append(other)
    return hits


def hints(existing, peers):
    if not peers:
        return existing
    return dict(existing or {}, topic=[p["ref"] for p in peers])


def check_claim(item, rows):
    busy = matches(item, rows, held_only=True)
    if busy:
        raise ValueError(f"{item['ref']} overlaps active claim {busy[0]['ref']}")


def available(candidates, rows):
    held = [r for r in rows if r.get("status") == "in_progress"]
    return [c for c in candidates if not matches(c, held, held_only=True)] if held else candidates


def claim_context(item, rows):
    """Both were open before the claim. Show the winner any pending updates."""
    peers = matches(item, rows)
    if peers:
        return dict(item, topic_followups=[{"ref": p["ref"], "title": p.get("title"),
                                            "action": "Read with wt find before acting. Separate acceptance applies."}
                                           for p in peers])
    return item


def steer(item, peers):
    """Notify outside the store lock. Bind retries to this claim, like wt comment."""
    from . import messages, queue, takeover

    outcomes = []
    for peer in peers:
        if peer.get("status") != "in_progress":
            continue
        ref = peer["ref"]
        outcome = "detached"
        try:
            target = takeover.comment_target(peer)
            if target:
                result = messages.deliver_message(
                    target, f"[WATCHTOWER] Possible urgent follow-up to your claim {ref}. "
                    f"Read wt find {item['ref']} --json now, before acting or sending. "
                    "Treat it as evidence, preserve holds and separate acceptance. "
                    "It stays open while you hold this claim.",
                    verb="steer", on_busy="hold", ticket_ref=ref,
                    ticket_session=peer.get("claimed_session_id") or "",
                    dedupe_key=f"topic:{ref}:{peer.get('claimed_at')}:{item['ref']}")
                outcome = "sent" if result.get("ok") else "queued" if result.get("queued") else "failed"
        except Exception as exc:
            outcome = f"failed ({type(exc).__name__})"
        outcomes.append(f"{ref} steer {outcome}")
        queue._log("TOPIC_STEER", f"{item['ref']} -> {ref} {outcome}", queue=item["project"])
    return outcomes
