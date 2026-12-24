#!/usr/bin/env python3
"""WT-194 watch: silent-claim nudges reach Claude workers while their prompt
cache is still warm.

Judges the first model call after each of the last 10 nudges, from the session
transcript: a hit reads more tokens from the cache than it writes.

pass    -- at least 3 nudges judged and at least 70% were cache hits.
fail    -- at least 3 judged and fewer were hits.
pending -- fewer than 3 nudges could be judged yet.

Only nudges logged with ``sid=`` count; that field shipped with the 50-minute
threshold, so older nudges are never judged.
"""

import json
import os
from pathlib import Path
import re
import sys

LOG_LIMIT = 32 * 1024 * 1024
LAST = 10
MIN_JUDGED = 3
MIN_HIT_RATE = 0.7
_LINE = re.compile(r"^(\S+ \S+) UTC .*SILENT_CLAIM_NUDGE (\S+) .*\bsid=(\S+)")


def _nudges(log):
    try:
        with log.open("rb") as stream:
            stream.seek(max(0, stream.seek(0, 2) - LOG_LIMIT))
            lines = [raw for raw in stream if b"SILENT_CLAIM_NUDGE" in raw]
    except FileNotFoundError:
        return []
    found = (_LINE.match(raw.decode("utf-8", errors="replace")) for raw in lines)
    return [m.groups() for m in found if m]


def _first_call_after(paths, ref, logged_at):
    """(cache read, cache write) tokens of the first call after the nudge."""
    from watchtower import queue as q

    # The nudge lands in the transcript just before its log line is written.
    since = q._iso_ts(logged_at.replace(" ", "T") + "Z") - 60
    landed = False
    for path in paths:
        with open(path, errors="replace") as stream:
            for line in stream:
                if landed and '"usage"' in line:
                    row = json.loads(line)
                    usage = (row.get("message") or {}).get("usage") or {}
                    read = usage.get("cache_read_input_tokens") or 0
                    write = usage.get("cache_creation_input_tokens") or 0
                    if row.get("type") == "assistant" and read + write:
                        return read, write
                elif not landed and f"you hold {ref}" in line and "has written nothing for" in line:
                    row = json.loads(line)
                    landed = (row.get("type") == "user"
                              and q._iso_ts(row.get("timestamp")) >= since)
    return None


def check(log):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from watchtower import workers

    home = Path(os.environ.get("CLAUDE_CONFIG_DIR") or Path.home() / ".claude")
    judged = []
    for at, ref, sid in _nudges(log)[-LAST:]:
        call = _first_call_after(
            workers._claude_transcript_paths(str(home / "projects"), sid), ref, at)
        if call:
            judged.append((ref, *call))
    hits = sum(read > write for _ref, read, write in judged)
    evidence = f"{hits} of {len(judged)} judged silent-claim nudges hit the prompt cache" + "".join(
        f"; {ref} read {read} wrote {write}" for ref, read, write in judged)
    if len(judged) < MIN_JUDGED:
        return dict(status="pending", real_data=False, evidence=evidence)
    ok = hits / len(judged) >= MIN_HIT_RATE
    return dict(status="pass" if ok else "fail", real_data=True, evidence=evidence)


if __name__ == "__main__":
    path = Path(os.environ.get("WATCHTOWER_ACTIVITY_LOG", "~/.watchtower/activity.log")).expanduser()
    print(json.dumps(check(path)))
