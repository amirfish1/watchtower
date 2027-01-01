---
name: watchtower
description: Use when asked about a WatchTower ticket ref (e.g. WT-48, HERMES-20, any PROJECT-N), asked "is queue X stuck / drained", or asked to file/claim/close a ticket. WatchTower (`wt`) is a local CLI that tracks fleets of AI coding-agent workers across named queues.
---

# WatchTower

WatchTower is a local, stdlib-only CLI (`wt`) that tracks tickets in named
queues and the agent workers draining them. Tickets are refs like `WT-48` or
`HERMES-20` (`<PROJECT>-<N>`). If `wt` isn't on `$PATH`, WatchTower isn't
installed here — say so rather than guessing at ticket state.

Write named refs in prose: `WT-79:add-ticket-subscribe`. The numeric ref stays
the identity; any colon or hyphen suffix is accepted and ignored on input,
so stale names still work. A name is generated once from the filing title
(up to four whole words / 30 characters); change it with `wt edit REF --slug NAME`.
JSON keeps the bare `ref` plus a separate `slug` for joins and automation.

Status notices are **opt-in**. `wt add` without `--subscribe` sends no status notices;
add `--subscribe` when you want updates. For an existing ticket use
`wt subscribe REF [target]` (target defaults to your session), or
`wt edit REF --subscribe`. Stop updates with `wt unsubscribe REF [target]`
or `wt edit REF --no-subscribe`. Subscriptions follow continued sessions;
`wt find REF` shows ticket subscribers. `wt subscribe QUEUE target` still
subscribes to the whole queue.

## Scope: what WatchTower is (and isn't)

WatchTower is a **ticket + worker tracker**. It answers "what's in queue X",
"is a queue stuck", and files/claims/closes tickets. That's all `wt` does.

It does **not** message, ping, spawn, or inject into a running session. A bare
session UUID like `e1588ce4-…` is a CCC conversation, not a WatchTower object,
and `wt` has no command that reaches it. If asked to "ping / message / ask /
inject into session `<uuid>`", that's Claude Command Center — use the
`ccc-orchestration` skill instead, not this one.

## Look up a ticket by ref

You don't need to know which queue a ref belongs to:

```bash
wt find HERMES-20 --json     # searches every queue; exits 1 if not found
```

Use this whenever asked to "check", "look up", or "refer to" a specific ref,
even from a session working in an unrelated repo.

## Check queue health

```bash
wt status --json             # every queue: depth, oldest-open age, stuck flag
wt status -q WT --json       # one queue
```

A queue is "stuck" when it has open tickets and none has closed in the last
10 minutes.

## List / file / work tickets

```bash
wt ls -q WT --json                          # tickets in one queue (needs -q)
wt add -q WT --title "..." --type bug       # file a ticket
wt claim -q WT --worker <id> --type bug --json   # claim the next open one
wt claim -q WT <ref> --agent <name> --json        # you are a subagent: claim as yourself, then use claimed_by as --worker
wt close <ref> --worker <id> --commit <sha> --summary "..."  # code change
wt close <ref> --worker <id> --no-code --summary "..."       # no code changed
wt reopen <ref> --reason "..."               # reopen a closed ticket back to open
```

## Import a document as tickets

Preview extracted tasks first, then apply them to a queue:

```bash
wt import plan.md -q PLAN
wt import plan.md -q PLAN --apply --type feature
```

Preview is the default. The importer makes one tool-free Claude reasoning call
over the complete document, infers explicit and implicit work, and chooses
coherent one-worker-session ticket granularity. Structural Markdown is a hint,
not the extraction mechanism. Each filed ticket retains its source path and
line anchor, and dependencies become Watchtower refs in ticket bodies. Stable
source keys make repeat imports idempotent, so a later import files only newly
inferred tasks. If Claude is unavailable or returns a malformed ticket graph,
the command fails before filing anything.

`wt close` requires both resolution text and completion proof. Always supply
`--summary`, plus exactly one of `--commit <sha>` for code changes or
`--no-code` for work that changed no code. Missing either requirement is
rejected with exit code 1. The summary is the trust signal surfaced on the
dashboard; the proof keeps uncommitted or fabricated fixes from being closed.

Tickets can carry acceptance gates (`wt add/edit --gate cmd:<command> | verify |
review`, or `wt config <queue> --gate ...`). A ticket with gates lands in
`in_review` on `wt close`, not `closed`, until every gate passes. `wt claim` and
`wt find` print a "Checks after you close" block listing them; if it shows a
verify check, skip your own independent verifier -- WatchTower spawns one after
you close, and it files its verdict with `wt verdict`. `wt accept` / `wt reject
--reason` are the reviewer's verbs; a failed gate or rejection sends the ticket
back with the reason and resumes your session.

## Don't fabricate

If `wt find <ref>` returns "not found" or `wt` isn't installed, say so
plainly. Don't infer a ticket's status from memory or guess at a queue name.


## Duplicate incidents

For automated local-queue filing, `wt add ... --dedupe-key <stable-incident-key>`
atomically reuses an existing ticket. Include the project, deployment or incident
episode, and error signature in the key; append new evidence with `wt comment`.

When the same incident already has multiple tickets, use
`wt duplicate <duplicate-ref> --of <original-ref>` or, for your own claim,
`wt close <duplicate-ref> --duplicate-of <original-ref> --no-code`.
The follower waits for the original's required gates without another verifier.
Failures and reopenings keep the follower unresolved. A summary saying
“duplicate of” or a shared commit does not establish this relationship.
Use `wt duplicate <ref> --clear` to reopen it for independent work.
Links are local-queue only; chains, cycles, plan groups, and weaker original
gates are refused. Only link tickets whose acceptance criteria are covered by
the original, and include every affected route in its verification evidence.


## Future evidence (WT-87)

`wt defer` and timed ticket parking are retired. Work, close, use `--after` for
a ticket dependency, block on a named person, or await-release for integrated
code. Never replace a timer with an event-wait ticket. For future natural
evidence, install a permanent registered check and close with `--caveat` and
repeatable `--watch NAME`. Register with `wt monitor --register NAME --cmd CMD
--cwd PATH --where HOST --schedule TEXT --every SECONDS -q OPS`. Check receipts
need JSON status/pass|fail|pending, real_data and evidence; only a first real-data
pass clears the owner's watching list. A failure files a new deduplicated
ticket linked to the closed original. If no runnable check exists, record the
unverified part as an unresolved item under the owner's policy, preserving
genuine remaining actions and their tracking refs. See docs/worker-runbook.md.
