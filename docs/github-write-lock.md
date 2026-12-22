# Cross-host GitHub write exclusion (OPS-463)

GitHub issue edits have no compare-and-swap. A local flock and an ownership
readback cannot exclude a later writer on another host. The isolated-host
reproduction returned two successful claims and lost the earlier claim history.

## Mechanism and tradeoffs

The backend retains its per-repository, reentrant critical section. Inside the
local flock it acquires the unique repository label `watchtower:body-lock:v1` by
REST POST (never `label create --force`). A uniqueness conflict waits up to 30s;
GitHub server errors (5xx, an empty body that gh reports as "unexpected end of
JSON input", GraphQL "Something went wrong") wait the same way, because they say
nothing about the lock: GitHub has answered a taken name with 500/502 instead of
422 (OPS-1037). If a read then shows a foreign holder, it is waited for or
recovered exactly like a 422. Permission, quota and validation errors fail closed.
Cleanup retries transient `deleteLabel` failures (4 attempts) and treats a read
showing the captured node gone as success, since a lost response can hide a
completed deletion. Every existing serialized body writer participates,
including claim, close, release, heartbeat, comment, answer and gate metadata.
The lock stays held through the last issue side effect, including reopen/close.
It is an unattached repository label, not a label applied to user issues.

Cleanup uses GraphQL `deleteLabel` with the captured immutable node ID. Deleting
by the reusable name would let delayed cleanup erase a replacement lock. Both
successful deletion and the absence of GraphQL errors must be confirmed. The
credentials need Issues-write access and usable REST **and GraphQL** quota.
There is no contents permission, code-branch write, or new credential grant.

Alternatives considered:

| Option | Benefit | Cost / reason not selected |
|---|---|---|
| Extra readback or delay | Small patch | Already present; cannot exclude a later stale write |
| Git ref CAS and authoritative state | Atomic state transitions | Contents-write permission and a separate claim-state/projection protocol |
| Shared service | Can serialize transactions | Adds a new authority and availability/security dependency |
| Pin each queue to one host | Simpler coordination | Changes fleet placement policy and removes cross-host failover |
| Atomic repository-label mutex | Preserves current writer contract and host placement | Two extra API writes, bounded remote contention, owning-host crash recovery |

This is internal writer serialization. It does not change queue policy, model
routing, gates, customer actions or who may operate on a ticket.

## Crash recovery and failure handling

The description contains `<host/store-id> <pid> <UTC-start-hash> <nonce>` (under
GitHub's 100-character limit). The store identity is the existing pipeline owner
UUID; a short machine tag alone is insufficient. Never copy a live store's owner
identity to another host.

A POSIX flock on `<store-dir>/gh-write-fences/<nonce>` is inherited by every gh
request process, including the single-issue REST transport. If the parent dies
while gh is still writing, that child retains the fence. A later writer on the
**owning store/host** may recover only when a nonblocking exclusive fence lock
proves inherited request processes have drained, AND either the PID is absent/
provably reused or the local fence explicitly records `ended`. The writer records
`ended` only after leaving its transaction, including when cleanup failed; this
lets a still-running daemon retry cleanup safely after an API outage. Missing
identity/fence, an active/unproven transaction or a foreign store never authorizes
recovery. Recovered fence files are kept so
concurrent recoverers cannot lock different inodes for the same acquisition.

There is no time-based stealing: issue API side effects have no server-enforced
fencing token. The 30s wait limit ends a caller's attempt, not the holder's lock.
A failed cleanup reports an error and retains its ended-transaction fence and a
local repository receipt. The owning daemon scans for existing locks at startup
and retries pending cleanup on each reconcile tick, on a CLI wake signal, and
when its background wait detects system resume. Cleanup runs independently of
reconciliation and records successful recovery as `GH_LOCK_RECOVERED`. It
requires an explicit `ended` fence and exclusive descriptor access. A normal
owning-host write can also recover a dead transaction after its children drain.
Do not restart a daemon merely because another host is busy. An asleep or
unavailable owner cannot run recovery. Preserve its lock until it is awake and
GitHub is reachable.

On macOS each transaction also runs `caffeinate -i -w <pid>` from before label
creation until after its deletion (WT-160), so idle sleep cannot strand the
label (OPS-1398, OPS-1977). The helper exits on its own if the writer dies,
never inherits the recovery fence, and a missing binary does not block the
write. It cannot prevent lid-close or forced sleep on battery.
`scripts/watch-mac-lock-awake.py` checks the Mac's installed checkout with
`pmset -g assertions`.

A sleeping Mac also wakes for seconds at a time in DarkWake, and on battery it is
then forced back down whatever assertions exist. A daemon that started a write in
that window stranded the label (OPS-1974, OPS-2138..2153). So before taking the
lock a Mac reads the kernel's wake type from `ioreg` (`IOPMrootDomain`, WT-179):

- `System Capabilities` with the CPU bit (1) but no graphics bit (2) is DarkWake.
  A full wake keeps graphics even while the display is off.
- Lid closed while `AppleClamshellCausesSleep` is yes means sleep is imminent.

Either one defers the write: it logs `GH_LOCK_DEFERRED`, waits up to 30s of awake
time (the clock stops during sleep, so a suspended writer usually just continues
after the lid opens), then fails with "write deferred: this Mac is not fully awake"
and no issue written. Later writes in that process fail at once until the next
full wake, so a sweep does not wait per ticket. The state is read again after
acquisition; if it changed, the label is deleted before anything is written. A
write nested in another repository's transaction is not deferred, because
finishing is what frees the outer label. An unreadable state never blocks a
write, and cleanup of ended locks still runs in DarkWake.

The rule is the same for the daemon and for commands: a person using the Mac
means a full wake, so foreground commands are unaffected. Commands sent over SSH
to a Mac in DarkWake are deferred.

Remaining gap: a lid closed on battery in the middle of a transaction can still
strand the label until the Mac wakes. The no-steal rule covers it.
`scripts/watch-mac-lock-darkwake.py` reports a Mac-held lock that stays stranded.

Never manually delete the reserved label **by name**, expire it, clear a
foreign/unproven holder, or fall back to a local-only lock. A failed or ambiguous
write is not a verified resolution: re-read the ticket before retrying a close.
Normal host restarts preserve enough on-disk identity/fence evidence to recover;
a lost store/fence requires investigation, not automatic stealing.

Daemon self-updates also drain in-process GitHub transactions before re-exec,
holding new writers out until exec. Re-exec preserves PID/start identity but
discards other threads, so executing in the middle of a write would strand an
empty fence under a still-live identity. A 30s drain timeout postpones adoption
to the next update tick; it never expires or steals the repository lock. A
returning/failed exec reopens writer admission. For an incident already stranded
by an older daemon's re-exec, a controlled owning-host daemon restart changes
the PID identity; ordinary recovery still requires the inherited fence to drain.

A worker-attributed release also refuses a foreign claimant and carries its
original claim snapshot into the locked write. A replacement claim arriving
while it waits cannot be released. Explicit `--force` recovery remains deliberate;
it still cannot overwrite a claim that changed after its snapshot. Closed
resolutions reject stale worker closes rather than overwriting attribution.

## Rollout and rollback

All processes that write this repository's issue bodies must run this version.
An older binary ignores the repository mutex; a rolling mix is **not** protected.
Keep the incident open until each claiming/writing host has synced the exact
commit and its daemon has adopted it. CLI source sync alone does not reload an
already-running daemon. Do not change fleet placement or weaken gates to hide a
host that has not adopted. `wt deploy --json` locates each installed source;
`wt deploy --sync` is the guarded update path. Coordinate one restart per host,
preserve workers, and prove adoption with private-fixture contention.

Rollback: revert all OPS-463 source commits, newest first, then push and
sync/restart the same hosts. Reverting only the cleanup-recovery follow-up does
not remove cross-host exclusion.
First let current mutex holders and their request children finish. Do not erase
an active lock to accelerate a rollback. Rollback restores the original
cross-host race; it is not a resolution of OPS-463.

Tests: `python3 -m pytest tests/test_github_write_lock.py` uses separate client
processes, independent homes/stores and local locks, and a shared fake GitHub
server whose label creation is atomic. It covers one winning claim, foreign
and stale release/close refusal, crash recovery, an orphan request fence,
immutable-ID cleanup, daemon recovery without a new owning-host write (including
pre-upgrade fences and resume scheduling), and API permission failure without an
issue write.
