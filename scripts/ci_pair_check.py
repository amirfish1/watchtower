#!/usr/bin/env python3
"""Watch receipt: a failed BookYourMat CI run gets one ticket (WT-191). Read-only.

Fails when an OPS alert was filed for a run a BYMOPS guard ticket already
covered. Passes once a real failure was recorded on the guard's ticket.
"""
import json
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from watchtower import watches  # noqa: E402

GRACE_S = 600  # GitHub list cache age plus one slow watch pass


def at(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def receipt(items, bindings, since, observations=None):
    observations = observations or {}
    covers = [i for i in items if i.get("next_ci")]
    split = []
    for item in items:
        evidence = watches._alert_ci_evidence(item)
        if not evidence or at(item["created_at"]) < since or item.get("duplicate_of"):
            continue
        # A persisted report predating this alert proves a split even when
        # GitHub no longer lists the issue or the grace window is still open.
        prior = observations.get(item["dedupe_key"])
        if prior and prior["at"] <= at(item["created_at"]):
            split.append(f"{item['ref']}/{prior['ref']}")
            continue
        cover = watches._next_ci_cover(covers, evidence)
        if cover and at(item["created_at"]) - at(cover["created_at"]) > GRACE_S:
            split.append(f"{item['ref']}/{cover['ref']}")
    refs = {i["ref"] for i in covers}
    recorded = {o["ref"] for o in observations.values() if o["at"] >= since}
    joined = sorted(recorded | {
        b["failure_ref"] for b in bindings.values()
        if b.get("failure_ref") in refs and b.get("last", {}).get("at", 0) >= since
    })
    status = "fail" if split else "pass" if joined else "pending"
    return dict(status=status, real_data=True, evidence=dict(filed_twice=sorted(split), recorded_on=joined))


if __name__ == "__main__":
    registry = watches._load()
    print(json.dumps(receipt(watches.inventory()[0], registry["bindings"], at(sys.argv[1]),
                             registry.get("ci_observations"))))
