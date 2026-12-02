"""Read-only Git evidence for branch disposition and pre-block review."""

from __future__ import annotations

import os
import re
import subprocess


_REF = re.compile(r"(?<![A-Z0-9])[A-Z][A-Z0-9]*(?:-[A-Z][A-Z0-9]*)*-\d+")
_MAX_COMMITS = 20


def _git(*args: str) -> str:
    result = subprocess.run(
        ["git", "--no-pager", *args],
        capture_output=True, text=True, timeout=30, check=True,
        env={**os.environ, "GIT_NO_LAZY_FETCH": "1"},
    )
    return result.stdout.strip()


def inspect(base: str, head: str, ticket: str = "") -> str:
    """Summarize landing evidence without treating a similar patch as merged."""
    upstream, tip = (
        _git("rev-parse", "--verify", "--end-of-options", f"{ref}^{{commit}}")
        for ref in (base, head)
    )
    if not _git("rev-list", "-1", f"{upstream}..{tip}"):
        return "Tip is on the target branch"

    cherry = _git("cherry", upstream, tip)
    unmatched = [line.split()[1] for line in cherry.splitlines() if line.startswith("+ ")]
    has_merges = bool(_git("rev-list", "--merges", "-1", f"{upstream}..{tip}"))
    if cherry and not unmatched and not has_merges:
        return "Git patch IDs match work on the target branch"

    branch_refs = _REF.findall(f"{head} {ticket}")
    paired = []
    for sha in unmatched[:_MAX_COMMITS]:
        subject = _git("show", "-s", "--format=%s", sha)
        terms = dict.fromkeys([*branch_refs, *_REF.findall(subject), subject])
        patterns = [f"--grep={term}" for term in terms if term]
        if not patterns:
            continue
        candidates = _git("log", "--format=%H", "-n", "8", "--min-parents=1",
                          "--no-merges", "--fixed-strings", *patterns, upstream)
        for candidate in candidates.splitlines():
            comparison = _git("range-diff", "--no-color", "--no-ext-diff",
                              f"{sha}^!", f"{candidate}^!")
            if re.match(r"^1:\s+\S+\s+[!=]\s+1:", comparison):
                paired.append(f"{sha[:12]} / {candidate[:12]}")
                break

    notes = []
    if paired:
        notes.append("Possible rewritten landing (review range-diff source / target): " +
                     ", ".join(paired[:3]) + (" and more" if len(paired) > 3 else ""))
    unchecked = max(0, len(unmatched) - _MAX_COMMITS)
    unpaired = len(unmatched) - unchecked - len(paired)
    if unpaired:
        notes.append(f"{unpaired} unmatched commit(s)")
    if unchecked:
        notes.append(f"{unchecked} more commit(s) need a manual rewrite check")
    if has_merges:
        notes.append("Merge commits need separate review")
    return ". ".join(notes) or "Tip is outside target ancestry; no landing confirmed"
