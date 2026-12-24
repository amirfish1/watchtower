# Event-driven release waits (WT-82)

`awaiting_release` means the fix is already integrated, with acceptance evidence
or an explicit live-check instruction. Timed ticket parking is retired by WT-87. The operational commands and targets are in
[the worker runbook](worker-runbook.md#code-complete-awaiting-release-wt-82).

## Event sources and completion

The existing BYM stamper (`scripts/deploy-stamper/{lib,wt}.mjs` in BYM-Finie)
adds deployment labels/comments. Its WT adapter only lists closed tickets and
subject-matched refs; it neither wakes nor closes tickets. Reusing those stamps
would miss an open wait whose commit subject did not name the ref. WatchTower
therefore observes GitHub deployment success directly. BYM currently reports
`Production – bookyourmat-app`. For `amirfish1/BYM-Finie` only, WatchTower
normalizes the old `Production` target when creating app waits and when
observing existing ones. Existing wait records retain their acceptance settings
and verification evidence. The marketing target is separate.

The daemon coalesces reads by target, at most once per minute, and compares the
observed SHA against the recorded patch. It refreshes remote refs first and
fetches a new deployment SHA if necessary. This reads release evidence; it
never deploys, promotes, or restarts a service. Service adoption uses a frozen
process revision, not the moving source checkout: CCC `/api/version` `code_rev`
(discovered through `CCC_SERVER` or its published `port.txt`, not a fixed port),
WatchTower daemon boot revision (also exposed at its `/api/version`), or an
explicit HTTP JSON build endpoint. An explicit `release-observe` report supports
other service reporters. CCC dashboard and execution-worker adoption are separate;
a dashboard report cannot prove the worker's revision.

Default completion reopens once, with a run request and the release evidence,
for the worker's live check. Pre-proven acceptance may opt into automatic close
with stored summary, commit and verification evidence. Required gates always
route through a worker and the ordinary close path. Status plus the complete
wait record fence an event against newer claims, closes and replacement waits.
GitHub writes also re-read the event before reopening/closing; GitHub has no
server-side compare-and-swap, so its existing cross-host write limitation remains.

That run request also beats the queue's `claim_types` restriction, so a
bugs-only queue still staffs and claims a built feature's live check. The same
holds for every explicit run request (`wt run`, ▶): `claim_types` limits what
workers pick up on their own, not a ticket someone asked to run. Features
without a run request stay in the backlog. Undo one request with
`wt run REF --cancel` (WT-193).

GitHub stores an explicit `release_wait` gate, without a synthetic expiry.
All active hosts must run WT-87 or later; older readers are unsupported.
A release event or a manual reopen removes the explicit gate.

## Migration and reversal

`release-migrate` previews typed release defers. Apply only after fetching their
release branch. It validates reachability and target, fences the old defer
reason, and keeps `previous_defer` for reversal. It never migrates integration
holds, untyped data waits, or active claims. Unknown paths/targets are reported
and accept explicit `--repo`/`--target` overrides. Legacy typed release defers can only be imported by the explicit migration
command; `wt defer` always refuses, including the former release spelling.

To reverse a migration, use `wt reopen REF --reason 'release wait correction'`
and record the genuine dependency/person gate or correct `wt await-release`.
The originals remain in `release_wait.previous_defer` and history for audit;
never restore a ticket timer.

Owner inventory is separate (`wt ls --status awaiting_release`, owner-view's
`awaiting_release`, health/queue counts). Default active lists omit it. Owner
attention surfaces waits after three days, missing branch reachability, or an
unknown branch check. It does not claim, close or manufacture an owner question.

## Measurement checkpoint

Before implementation, this host's activity log contained these DEFER counts
(UTC calendar days, not a cross-host total):

| UTC day | DEFER events |
| --- | ---: |
| 2026-11-14 | 73 |
| 2026-11-15 | 116 |
| 2026-11-16 | 87 as of the initial investigation |

The ticket's filing analysis counted 270 defers across 152 tickets since Nov14,
including 120 repeats; these are historical filing figures, not a new sample.
The live migration preview found ten currently open typed release waits: nine
BECKY waits with a BYM repo path and BYM-UX-78 without a stored path. All ten
commits resolved on fresh `origin/next` once the latter used an explicit BYM
checkout. Migration/adoption results and the post-change daily counts must be
recorded in ticket progress. A full after-day cannot be inferred from passing
tests or a partial-day counter; retain WT-82 for that bounded measurement.

## Dependency completion (WT-88)

An `awaiting_release` ticket counts as completed for `--after` dependents;
those tickets can proceed before the build ships. The release wait itself
remains unclaimable and keeps its build/adoption check. Declined or unresolved
completion records still hold dependents, and missing prerequisites fail closed.
Entering the wait dispatches dependent queues immediately through the ordinary
eligibility gates. Existing waits need no data migration: claim and display
projections use the same completion predicate.

Use `wt add --after-close REF` or `wt edit TICKET --after-close REF` when the
dependent needs the prerequisite's live acceptance. This edge waits through
`awaiting_release`, the reopened live check, and any required review. It
releases on successful closure and preserves an existing run request. Both
dependency flags are repeatable and may be used together for different refs.
Adding `--after-close` upgrades an existing edge. To replace its mode, use
`--clear-after` and specify the full set of dependencies again.

Update all hosts that claim or dispatch a shared queue before using
`--after-close`. Older readers handle these edges as ordinary `--after` edges.

Group integration uses the parked release commit as the child's commit proof;
it still requires the containing integration commit and the group's gates.
The dashboard completion fraction includes parked release work, while actual
closed-ticket history and release-wait inventory keep their distinct statuses.

## Rechecking waits after a commit lands (WT-132)

The WatchTower reconciler tracks changes to `origin/HEAD`, `origin/main`,
`origin/master`, and `origin/next` in locally configured queue checkouts.
The first successful read establishes a baseline. Existing repository sync
must fetch the remote refs. The observer reads local Git objects and saves
its branch positions in `landing-heads.json` in the WatchTower data directory.

A newly reachable commit's hash and message citations are matched against
current blocked tickets, including ticket-backed owner questions. A GitHub
ref must belong to the observed checkout's origin repository. A local ref
must identify an existing ticket in that repository on this ledger. Use
`hostname/QUEUE-123` to name the ledger explicitly, or a bare ref with an
`Agent-Machine` trailer that names this host. The worker label `watchtower`
is shared across hosts. A wait can still cite the commit SHA directly, and
a dependency can be rechecked from its own repository. Ticket refs on the
`After reviewing ...:`, `Owner decision required:` and `Reason for escalation:`
lines are past decisions the worker checked, so they do not count as
citations; a `DUP:` ref there still does (WT-187). On a wait for the owner,
the ref in a `Follow-up from REF` or `Follow-up to REF` phrase in the ticket
body only names the parent, so it does not count either. The same ref in
`blocked_by`, the question or elsewhere in the body does (WT-190). When a commit that was
already on `origin/main` or `origin/master` reaches another branch, as in a
hotfix merge-back, nothing new shipped. A SHA in the ticket's prose, often the
version a bug was reproduced on, then files no review unless the current
question or the verified block commit names it. Ticket refs still match, and
so does a commit moving from `next` to `main` (WT-188). GitHub issue comments,
including the observer's own assignment, are not searched for citations
(WT-189). Each observed branch
advance groups its newly reachable commits into one landing. The observer
files one `REPO-FIXER` review per matching ticket and live wait, with the new tip
and matching commits in the review. The same tip in another branch or checkout
of the same origin shares that review. Each assignment comment lists the
commits it covers for that wait and branch. If a scan replays after the branch
has moved on, covered commits are not reviewed again and only new matching
commits file another review. A new question, or the same commits reaching
another branch at a different tip, still gets its own review. Satisfied dependency-only waits are
skipped. The system comment assigns the landing review to one host before that
host enqueues it, and an assignment whose review was never filed is retried. The assignment survives retries and
keeps other hosts from filing the review again.
It reads GitHub's existing open-issue snapshots and retries when coverage is
missing or stale. The local `REPO-FIXER` queue must have auto-drain enabled.

The review checks the exact patch, current wait, and required live acceptance
before resolving the original via the normal commands. Git reachability
establishes integration. A live check supplies shipping evidence, and any
independent human decision or required gate remains in effect.
