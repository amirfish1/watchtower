#!/usr/bin/env python3
"""WT-179 watch: a Mac in DarkWake defers GitHub writes instead of stranding
the cross-host lock.

Runs on hermes. Read-only: it reads this host's activity log for lock waits
and, over ssh, the Mac's GH_LOCK_DEFERRED lines. Emits the registered-check
JSON (status/real_data/evidence).

fail:    after SINCE, one lock taken by the Mac blocked this host for at
         least STRANDED_SECONDS.
pass:    no such lock, and the Mac deferred at least one real DarkWake write.
pending: no such lock, but no real deferral yet, or the Mac is unreachable.
"""
import json
import re
import subprocess
import sys
from datetime import datetime
from pathlib import Path

STRANDED_SECONDS = 300
TAIL_BYTES = 64 * 1024 * 1024
BUSY = re.compile(r"^(\S+ \S+) UTC .*?(\S+) write lock busy \((ami/[0-9a-f]{32}) \d+ [0-9a-f]{16} ([0-9a-f]{32})\)")


def stranded(lines, since):
    """Nonces of Mac-held locks seen busy across STRANDED_SECONDS."""
    seen = {}
    for line in lines:
        match = BUSY.match(line)
        if match and match[1] >= since:
            seen.setdefault((match[2], match[4]), []).append(match[1])
    found = []
    for (repo, nonce), times in seen.items():
        first, last = (datetime.strptime(t, "%Y-%m-%d %H:%M:%S") for t in (min(times), max(times)))
        if (last - first).total_seconds() >= STRANDED_SECONDS:
            found.append(f"{repo} nonce {nonce} busy {min(times)} to {max(times)} UTC")
    return found


def emit(status, real_data, evidence):
    print(json.dumps({"status": status, "real_data": real_data, "evidence": evidence}))
    return 0


def main(since, host="macbook", log=Path.home() / ".watchtower/activity.log"):
    with open(log, "rb") as stream:
        stream.seek(max(0, log.stat().st_size - TAIL_BYTES))
        found = stranded(stream.read().decode(errors="replace").splitlines(), since)
    if found:
        return emit("fail", True, "Mac stranded the GitHub write lock: " + "; ".join(found))
    try:
        proc = subprocess.run(
            ["ssh", "-o", "ConnectTimeout=8", "-o", "BatchMode=yes", host,
             "grep GH_LOCK_DEFERRED ~/.watchtower/activity.log | tail -n 200; true"],
            capture_output=True, text=True, timeout=20)
    except subprocess.TimeoutExpired:
        return emit("pending", False, f"no stranded lock since {since}; {host} timed out (asleep or offline)")
    if proc.returncode:
        return emit("pending", False, f"no stranded lock since {since}; {host} unreachable: {proc.stderr.strip()[-200:]}")
    deferred = [line for line in proc.stdout.splitlines() if line[:19] >= since and "DarkWake" in line]
    if not deferred:
        return emit("pending", False, f"no stranded lock since {since}; no DarkWake write deferred yet")
    return emit("pass", True, f"no stranded lock since {since}; {len(deferred)} deferral(s), last: {deferred[-1][:200]}")


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:3]))
