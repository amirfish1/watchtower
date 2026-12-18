#!/usr/bin/env python3
"""WT-160 watch: the Mac's installed WatchTower holds an idle-sleep assertion
while it owns the GitHub write lock.

Runs on hermes. Over ssh it locates the Mac's installed checkout with
``wt deploy --json``, enters ``github_write_lock._stay_awake()`` from that
checkout and reads ``pmset -g assertions`` while the helper is held, then
confirms the helper is gone afterwards. Read-only: no label, issue or lock is
touched. Emits the registered-check JSON (status/real_data/evidence).

pending: Mac unreachable (asleep/offline) or the installed checkout does not
         contain the change yet.
fail:    the change is installed but macOS shows no assertion, or it outlives
         the transaction.
"""
import json
import shlex
import subprocess
import sys

HOST = sys.argv[1] if len(sys.argv) > 1 else "macbook"

PROBE = r'''
import json, subprocess, sys
from watchtower import github_write_lock as lock
out = {"module": lock.__file__}
if not hasattr(lock, "_stay_awake"):
    out["installed"] = False
else:
    out["installed"] = True
    with lock._stay_awake() as proc:
        out["pid"] = proc.pid if proc else None
        out["held"] = subprocess.run(["pmset", "-g", "assertions"], capture_output=True, text=True, check=True).stdout
    out["after"] = subprocess.run(["pmset", "-g", "assertions"], capture_output=True, text=True, check=True).stdout
print(json.dumps(out))
'''

REMOTE = (
    # In zsh, assigning to path replaces PATH and hides python3 and pmset.
    "checkout_dir=$(zsh -lc 'wt deploy --json' | python3 -c 'import json,sys; print(json.load(sys.stdin)[\"path\"])') "
    "&& cd \"$checkout_dir\" && python3 -c \"$WT160_PROBE\""
)


def emit(status, real_data, evidence):
    print(json.dumps({"status": status, "real_data": real_data, "evidence": evidence}))
    return 0


def main():
    try:
        proc = subprocess.run(
            ["ssh", "-o", "ConnectTimeout=10", "-o", "BatchMode=yes", HOST,
             f"WT160_PROBE={shlex.quote(PROBE)}; export WT160_PROBE; {REMOTE}"],
            capture_output=True, text=True, timeout=90)
    except subprocess.TimeoutExpired:
        return emit("pending", False, f"{HOST}: ssh timed out (asleep or offline)")
    if proc.returncode == 255:
        return emit("pending", False, f"{HOST} unreachable: {proc.stderr.strip()[-200:]}")
    if proc.returncode:
        return emit("fail", False, f"probe failed rc={proc.returncode}: {(proc.stderr or proc.stdout).strip()[-400:]}")
    try:
        out = json.loads(proc.stdout.strip().splitlines()[-1])
    except (ValueError, IndexError):
        return emit("fail", False, f"unparsable probe output: {proc.stdout[-400:]}")
    if not out.get("installed"):
        return emit("pending", False, f"{out.get('module')} predates WT-160 (no _stay_awake); awaiting deploy sync")
    pid = out.get("pid")
    if not pid:
        return emit("fail", True, "installed WT-160 code started no caffeinate helper on the Mac")
    marker = f"pid {pid}(caffeinate)"
    held = [line.strip() for line in out.get("held", "").splitlines() if marker in line]
    if not any("PreventUserIdleSystemSleep" in line for line in held):
        return emit("fail", True, f"pmset showed no PreventUserIdleSystemSleep for {marker} during the hold")
    if marker in out.get("after", ""):
        return emit("fail", True, f"{marker} assertion outlived the transaction")
    return emit("pass", True, f"{HOST} {out.get('module')}: {held[0][:160]}; released after the hold")


if __name__ == "__main__":
    sys.exit(main())
