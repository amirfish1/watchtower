# Changelog

## 2027-01-01 — agents in one session can each claim a ticket (WT-219)

- Agents started inside one session share its session ID, so one agent's claim
  refused all its siblings. `wt claim --agent NAME` claims as a named agent of the
  session. Each agent still holds one ticket, and its claim lasts as long as the
  parent session does. See
  [worker lifecycle](worker-lifecycle.md#agents-inside-one-session-wt-219).
- Plain `--worker` claims are unchanged: one ticket per session.

## 2026-12-27 — workers find `~/.local/bin` whoever starts them

- A worker started by a service with a narrow PATH (the EVE gateway filing a
  ticket) inherited that PATH, so `ccc`, `desk` and `q-next` were not found.
  Spawned and resumed sessions now get `~/.local/bin` last when it is missing.
  A PATH that already has it is unchanged. Running sessions keep their old PATH.
- Tests set `WT_USER_BIN` so they never reach the real CLIs there.

## 2026-12-26 — resumed sessions survive the script that woke them (WT-203)

- `wt answer`, `wt comment` and `wt reopen` from a systemd oneshot no longer lose
  the message when the unit finishes. A resume that dies before finishing is
  redelivered once, then marked failed on the ticket.
- Claude workers and resumed sessions ignore a caller's `ANTHROPIC_API_KEY` when
  Claude Code is signed in. It is kept with `ANTHROPIC_BASE_URL` or no login. See
  [worker lifecycle](worker-lifecycle.md#resumed-sessions-outlive-their-caller-wt-203).

## 2026-12-25 — forged ticket state in GitHub issues (WT-201)

- An issue's author can write its body, where WatchTower keeps ticket state. On
  an issue filed by someone outside the project, only state last written by
  another account counts. A forged block starts, wakes or reopens nothing, and
  the next write removes it. This applies with any `auto_drain_from` value.
- If GitHub cannot say who wrote the state, the read fails and is retried.
- Upgrade every host that works a public repo: an older version still believes
  a forged block and writes it back as its own.

## 2026-12-25 — auto-drain only for maintainers' issues (WT-200)

- `wt config -q Q --auto-drain-from maintainers` limits a GitHub queue's
  auto-drain to issues filed by an owner, member or collaborator, or given the
  queue's label by one. The default, `anyone`, is unchanged, and `wt run`
  ignores the setting. `wt config -q Q --json` reports it as `auto_drain_from`.
- On such a queue workers do not receive comments by people outside the project.

## 2026-12-25 — safe learnings folds (WT-198)

- `wt learnings fold|save|release` folds a queue's pending learnings under one
  lock per queue. Two workers folding at once, a line appended during a fold, or
  a worker dying mid-fold no longer loses lines. See the Idle Protocol in the
  [worker runbook](worker-runbook.md#idle-protocol).

## 2026-11-06 — bounded GitHub issue history (WT-47)

- Move the oldest history entries into hash-chained comment segments, so a long
  ticket's issue body stays bounded instead of refusing writes at GitHub's cap.
- Readers rebuild full history; an unverifiable chain is reported and each
  consumer fails closed.
- Off by default: `wt history-archive` turns it on per queue, with an attestation.
  See [history archive](github-history-archive.md).

## 2026-11-17 — GitHub input waits

- Keep open GitHub tickets awaiting input out of worker claims and staffing
  depth, including explicit run requests; answer the question before running.

## 2026-11-15 — external client primitives

- Preserve an opaque `client_id` on local and GitHub-backed tickets; add, edit,
  and filter it through the public CLI.
- Expose fenced stage retries and waiting-supervision resumes without inline
  spawning or delivery; include effective gates in JSON ticket snapshots.
  See [external clients](external-clients.md).

## 2026-11-10 — built-in hard-stop floor

- Auto-decisions now work on a fresh install: the hard-stop floor is bundled, and
  `WT_HARD_STOPS_FILE` can add rules from your own file. See
  [worker runbook](worker-runbook.md#minor-blocks-proposing-an-auto-decision-ccc-370).

## 2026-10-31 — same-session takeover

- Add `wt takeover`, status, cancellation, dry-run, native observations and
  fenced legacy imports for existing Claude/Codex sessions on local queues.
- Persist supervision and delivery intents atomically with ticket adoption;
  reconcile independently of automatic queue draining and CCC list requests.
- Retain same-session answers, bounded reminders and ordinary closure gates.
- Add explicitly scoped, disabled-by-default candidate enrollment and a
  versioned optional CCC integration boundary. See [takeover](takeover.md).
