"""Select evidence for independent review of a blocked ticket.

The caller scopes records to the correct conversation and block generation.
A selection is never proof of delivery or authorization to answer.
"""
import re


def shortlist(ticket, records):
    """Return chronological (time, kind, id, text) tuples for a bounded review."""
    def words(text):
        return set(re.findall(r"[a-z0-9]{5,}", text.lower()))

    target = words(ticket["title"] + " " + ticket["block_question"][:450])
    rows = sorted(records)
    # A short withdrawal or direct owner reply may have no vocabulary in
    # common with the question. Keep those alongside high-overlap messages.
    chosen = set(rows[-3:])
    for kind in ("owner", "comment", "sent", "conversation"):
        recent = [row for row in rows if row[1] == kind]
        chosen.update(recent[-2:])
    ranked = sorted(rows, key=lambda r: (len(target & words(r[3])), r[0]), reverse=True)
    chosen.update(ranked[:12])
    return sorted(chosen)


def can_recheck(previous, episode, evidence):
    """Permit a new verification after a reblock only on new evidence.

    Preserve ambiguous attempts and legacy receipts without evidence identity.
    The authoritative conditional-answer write still checks the source lock.
    """
    if not previous:
        return True
    if previous.get("state") != "completed" or not previous.get("key"):
        return False
    if not episode or episode == previous["key"] or not evidence:
        return False
    seen = previous.get("evidence_ids")
    return bool(isinstance(seen, list) and seen and evidence not in seen)
