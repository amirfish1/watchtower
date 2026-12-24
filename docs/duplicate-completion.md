# Duplicate completion and terminal originals

`wt close FOLLOWER --duplicate-of PRIMARY --no-code` links the same incident;
it does not bypass either ticket's acceptance gates. A closed primary with
current passing gate evidence completes the follower immediately and supplies
its commit/result. An open or reviewing primary keeps its followers waiting.

A terminal primary that was force-closed without passing its required gates
cannot satisfy a duplicate wait. New links are rejected with an explanation;
the follower and its claim remain unchanged. Reopen and verify the primary to
follow it, or keep the report independent.

Local save-time synchronization and the stage-tick sweep repair old stranded
links. The GitHub duplicate sweep performs the same repair when this host can
read both pipelines and the link's generation is current. It releases the
follower for independent work, retains the union of required gates, and records
`duplicate_release` history plus a `duplicate_result` snapshot with
`released: true, complete: false`. This is not a successful resolution. Local
feedback retains the primary's closing summary; GitHub history still links the
original result. The primary remains closed, with its caveats unchanged.

Missing/foreign GitHub pipelines and stale generations still require their
existing reconciliation; no missing evidence is treated as proof. A released
follower no longer automatically follows a reopened original: explicitly relink
it if that is the right incident relationship.

WT-96 reproduced CCC-229/284/287/292 waiting on closed CCC-142. The primary had
three command gates and no passing results, with its close explicitly noting
failed performance acceptance. Releasing these waits preserves all three gates
rather than falsely marking the reports fixed.

## Local followers of GitHub originals (WT-191)

A ticket on a file-backed queue may follow one on a GitHub-backed queue, for
example `wt close OPS-1 --duplicate-of BYMOPS-2 --no-code`. The GitHub ticket
is read before the local store lock is taken. The stage tick completes, reopens
or releases the follower when the two states differ. Two local queues still
cannot be linked, nor can a GitHub ticket follow a local one.

BookYourMat's release guard files a BYMOPS ticket for a red `next` run (body
line `bymops-key: next-ci:<sha>`). The hosted CI watches recognise it by run id
or commit:

- Guard ticket exists: the watch comments there once per run attempt and files
  nothing on OPS. A closed guard ticket does not cover a later re-run attempt.
- Guard files second, OPS alert idle: the alert follows the guard's ticket.
- Guard files second, OPS alert already has a worker: the guard's ticket waits
  for it (`blocked_by`), then gets its closing summary as a comment.
- Both already have workers: each ticket gets one comment naming the other.
- GitHub unreadable: the alert is filed on OPS and paired on a later tick.

`WATCH_CI_PAIR` lines in the activity log record each step. A link that was
cleared or released is not restored.
