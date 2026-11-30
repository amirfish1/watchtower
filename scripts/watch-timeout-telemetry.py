#!/usr/bin/env python3
"""Watch for host and timing samples on the next multi-check timeout batch."""

from collections import defaultdict
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sys


LOG_LIMIT = 512 * 1024
MARKER = "  WATCH_TIMEOUT "


def check(log, since):
    try:
        with log.open("rb") as stream:
            offset = max(0, stream.seek(0, 2) - LOG_LIMIT)
            stream.seek(offset)
            if offset:
                stream.readline()
            lines = stream.read(LOG_LIMIT).decode("utf-8", errors="replace").splitlines()
    except FileNotFoundError:
        lines = []

    batches = defaultdict(dict)
    decoder = json.JSONDecoder()
    for line in lines:
        _, marker, payload = line.partition(MARKER)
        if not marker:
            continue
        try:
            event, _ = decoder.raw_decode(payload)
            if event["batch_at"] < since or not event["logical_cpus"]:
                continue
            if any(event[key]["load_1m"] is None for key in ("started", "ended")):
                continue
            batches[event["batch_at"]][event["check"]] = event
        except (ValueError, KeyError, TypeError):
            continue

    for when, checks in sorted(batches.items(), reverse=True):
        if len(checks) < 2:
            continue
        loads = [event[key]["load_1m"] for event in checks.values() for key in ("started", "ended")]
        stamp = datetime.fromtimestamp(when, timezone.utc).isoformat()
        return dict(status="pass", real_data=True, evidence=(
            f"WatchTower captured per-check timing and host load for {len(checks)} "
            f"distinct runner timeouts in the {stamp} batch. "
            f"Observed one-minute load was {min(loads):g}–{max(loads):g}."
        ))
    return dict(status="pending", real_data=False,
                evidence="No multi-check runner timeout batch with host samples has been observed yet.")


if __name__ == "__main__":
    path = Path(os.environ.get("WATCHTOWER_ACTIVITY_LOG", "~/.watchtower/activity.log")).expanduser()
    print(json.dumps(check(path, float(sys.argv[1]))))
