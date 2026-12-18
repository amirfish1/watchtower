#!/usr/bin/env python3
"""WT-153 watch: silent live claims held by queue workers get nudged/released.

fail    -- a WatchTower queue worker's claim reads alive but its session has
           been silent for longer than nudge + response + reaper allow
           (default 4 h), so the backstop did not move it on.
pass    -- a SILENT_CLAIM_NUDGE was observed in the activity log and no claim
           is over the limit.
pending -- no silent claim has happened yet.
"""

import json
import os
from pathlib import Path
import sys

LIMIT_S = float(os.environ.get("WT153_SILENT_LIMIT_S", 4 * 3600))
LOG_LIMIT = 2 * 1024 * 1024


def _nudges(log):
    try:
        with log.open("rb") as stream:
            stream.seek(max(0, stream.seek(0, 2) - LOG_LIMIT))
            text = stream.read().decode("utf-8", errors="replace")
    except FileNotFoundError:
        return []
    return [line for line in text.splitlines() if "SILENT_CLAIM_NUDGE" in line]


def check(log):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from watchtower import liveness

    stuck = [r for r in liveness.report()
             if r.get("verdict") == "alive" and "silent" in (r.get("evidence") or "")
             and "not a WatchTower queue worker" not in r["evidence"]
             and r.get("idle_s", 0) >= LIMIT_S]
    if stuck:
        return dict(status="fail", real_data=True, evidence="; ".join(
            f"{r['ref']} silent {r['idle_s'] // 60}m ({r['evidence'][:160]})" for r in stuck))
    nudges = _nudges(log)
    if nudges:
        return dict(status="pass", real_data=True, evidence=(
            f"{len(nudges)} silent-claim nudge(s) logged; latest: {nudges[-1].strip()[:200]}. "
            f"No queue-worker claim is silent past {int(LIMIT_S // 60)}m."))
    return dict(status="pending", real_data=False,
                evidence="No silent queue-worker claim has occurred since WT-153 shipped.")


if __name__ == "__main__":
    path = Path(os.environ.get("WATCHTOWER_ACTIVITY_LOG", "~/.watchtower/activity.log")).expanduser()
    print(json.dumps(check(path)))
