# Permanent watch execution (WT-90)

The scheduler executes each locally registered revision once per cadence, then
fans the receipt out to all closed originals using it. Duplicate closes may
inherit a snapshot with the parent's origin: origin is normalized to the closing
ref, while every executable field must exactly match a locally authorized spec.
External ticket bodies cannot introduce or change a command. A later duplicate
inherits the most recent receipt immediately. One execution failure creates one
failure ticket, without reopening the originals.

A check that passes and then fails again returns to its previous failure ticket
while that ticket is unclosed, and adds the new evidence as a comment (once per
materially distinct diagnostic). After the ticket closes, a pass followed by a
failure files a new one. Hosted CI incidents follow the run-attempt rule below.

Within a queue, full and partial hosted CI reports for the same repository,
run and attempt share one investigation. Check all failed jobs on the run even
when the first report covers a subset. A rerun gets a separate investigation.
Each contributing watch still records its receipt and its origin in the alert.
To confirm a recurrence automatically, a hosted CI receipt can carry
`evidence.failure_fingerprints`, a mapping from failed check names to lists of
stable diagnostic identifiers. Use identifiers specific to the failure, such
as a test case and assertion or a source file and compiler diagnostic. WatchTower
requires a match in a failed check from the same repository on a distinct real
attempt, using the evidence filed with the closed watch alert. When only job
conclusions are available, a worker can compare the detailed CI evidence and
confirm the recurrence with `wt related --confirm`. Historical automatic hosted
CI links based on watch observations remain in the ticket history and are
excluded from confirmed related work and the fragile-job view.

Hosted next CI checks (`bym_hosted_next_test_watch.py [--full-ci] --commit SHA`)
share one execution once their commit has passed (WT-192). Every later next run
contains that commit, so they all report on the same newest run. The shared check
uses the commit that passed first and the shortest cadence in the group, and its
receipt goes to every binding, so existing and new registrations need no change.
Until its first pass a check runs on its own. Full and partial reports are shared
separately; `--run-id`, `--startup` and `--sync-dispatch-only` are never shared.

`wt owner-view` marks a never-run check OVERDUE after two registered intervals
(legacy registrations fall back to attachment time). Failed/error receipts are
visible even after a prior real pass. Missing entrypoint or working directory
produces an error receipt and deduplicated failure ticket.

Registration and `close --watch` reject fixed-calendar pass rules such as
`pass after 2026-11-18T15:45:47Z` and `original 24h window`. Cadence, rolling
observation durations, sample minima and evidence cutoffs remain legitimate;
the check must decide from evidence rather than a calendar deadline.

To repair a command without abandoning its original bindings:

```
wt monitor --register NAME --cmd 'NEW COMMAND' --cwd /stable/repo \
  --where HOST --schedule 'hourly; evidence-based natural acceptance' \
  --every 3600 -q OPS --replace --reason 'why the original spec was unsafe'
```

Without explicit replacement and a reason, registrations remain immutable.
Replacement archives the old authorized spec and receipts, updates existing
bindings, and clears old acceptance. Historical issue snapshots of that exact
old spec resolve to the new locally authorized revision on future syncs; modified
or unknown specs still cannot execute. Roll back by replacing with the old spec
from `watches.json`'s `revisions` audit list using another explicit reason.

WT-90 live repairs:

- `becky-3461-portal-identity`, `becky-3502-ended-session`, and
  `becky-3531-archive-guidance`: replace
  `/home/hermes/Apps/BYM-wt3502-a6426748/scripts/monitoring/` with the already
  committed `/home/hermes/Apps/BYM+Finie/scripts/monitoring/`. The cwd stays BYM+Finie.
- `ccc550-sidebar-gates`: shared by CCC-550 and CCC-551. Original snapshot's
  CCC-550 origin previously prevented binding CCC-551. The existing check keeps
  its measured rolling cohort/budgets; the snapshot is now attributed per ticket.
- Mac `becky-3041-babysit-window`: same command and evidence directory; replace
  schedule `hourly; pass after 2026-11-18T15:45:47Z` with ongoing evidence-based
  observation. BYM commit 5e255f750 removes the fixed END and pass deadline,
  continues bounded capture of the latest day using unchanged bucket filenames,
  and retains original inbox, phase/row, long-lived RSS and error acceptance.
  Raw prior captures remain intact. No synthetic production request or send.

This infrastructure repair does not assert that pending natural customer
acceptance passed. Those checks continue permanently and report actual gaps.

## Cross-host watch evidence (WT-92)

Issue close snapshots are historical evidence, not a cross-host registry. Opt in
to read another host's current registered revisions and receipts with:

```
wt monitor --add-source macbook --registry /Users/amirfish/.local/share/watchtower/watches.json
wt monitor --add-source hermes --source-user hermes \
  --registry /home/hermes/.local/share/watchtower/watches.json
```

The read uses the existing SSH identity (BatchMode, 3-second connection and
5-second total timeout). Optional `--source-user` uses existing passwordless
sudo access to read a private registry as its service account. Reads are
cached for 60 seconds. Owner views use exact current or audited prior specs to
associate inherited closes and share the latest receipt for an identical revision. Existing
empty duplicate bindings also inherit the receipt in the projection. Overdue
never-run detection uses the executing registry's registration or attachment time,
regardless of which host displays it. Local registrations retain priority.

Registrations with the same command, working directory and failure queue are one
check, whatever their name, `--where` text or cadence. They run once per interval
(the shortest registered) and file one ticket that lists every watch name.
Different failure queues still get a ticket each.

A close can attach an already running remote check with `--watch NAME`.
When the name is absent locally, the close requires one configured available
source with a run receipt for its current registered revision. An ambiguous
name or an unavailable sole source leaves the ticket open. The close records
the normal watch snapshot, and owner views use the source's ongoing receipts.

Remote checks and bindings remain in the source cache, never in the local
executable registry; viewing the metadata cannot start a check. A failed read
retains the last snapshot, labels it stale in rows and digest warnings, and keeps
cached passes visible until the source is readable again. Even an unreadable
source with no cache produces a warning. There is no recursive source discovery.
To remove a source, delete its entry from `watches.json`'s `sources` map under
the registry lock (or use `watches._lock()`, `_load()` and `_save()`).
