"""Check escalation explanations. Never infer authority from ticket text."""
import re
from pathlib import Path

_LABEL = re.compile(
    r"^[ \t]*(Owner decision required|Reason for escalation|Why it needs you):[ \t]*(.*)$",
    re.I | re.M,
)
# Ignore procedural boilerplate when counting the substance of a reason.
_FILLER = set("""
a an and are as ask asking at authorization authorize authorized approval approve
be because before by can cannot could decision decide do don't explicit explicitly
for from get go have human i input is it it's judgment me must my need needed needs
of ok on only or our owner owners permission please policy proceed requires required
review rule say should signoff the this ticket to us want we what whether will with
you your amir amirs that still make call here agent worker continue
""".split())


def review_hook():
    """The review an operator may install to run before any owner wait."""
    return Path.home() / ".config" / "watchtower" / "before-owner-block"


def explanation(question, supplied=""):
    if supplied.strip():
        return " ".join(supplied.split())
    lines = _LABEL.findall(question.replace("\\n", "\n"))
    # A generic rationale appended by a worker must not be masked by a long
    # background paragraph from the desk.
    for label in ("Owner decision required", "Reason for escalation", "Why it needs you"):
        for key, value in reversed(lines):
            if key.lower() == label.lower():
                return value.strip()
    return ""


def needs_revision(reason):
    if "account consent, device key, production update or spend approval" in reason.lower():
        # Legacy migration placeholder listed every possible stop at once.
        return True
    words = re.findall(r"[\w']+", reason.lower())
    return len(words) < 6 or len(set(words) - _FILLER) < 2
