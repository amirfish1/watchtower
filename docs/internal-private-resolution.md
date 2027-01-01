# A cancelled internal coordinator task (WT-208)

Use this route only for a verified, resolved internal question with no customer
request or promised follow-up. Keep all outbound holds in place.

1. The holder runs `wt authorize-private GUT-408 --check` and reviews the
   original task, cancellation evidence, current state and later instructions.
   Eligibility alone gives no permission to close. A coordinator comment and
   worker verification leave the basis empty.
2. If the owner agrees the question lapsed, the owner runs
   `wt authorize-private GUT-408` in a personal terminal outside any agent
   session. Enter the evidence reviewed and type the exact displayed
   confirmation. Avoid customer details. Agents must never perform this step.
   The command records a timestamped human decision in ticket history. It
   sends nothing, leaves waits and claims alone and does not close the task.
3. The holder checks again for `internal-private`, then uses ordinary
   `wt close` with their worker ID, a summary of the verified resolution and
   `--no-code` for tracking alone. If approval is missing, use the normal
   owner decision workflow. Resolve any existing wait before approval or
   use the combined terminal flow below. A later answer, comment, block,
   edit or reopen requires review
   again. A new intake restores ordinary customer delivery checks.

This path requires the original local coordinator filing, the coordinator
ownership sentence, no dedupe key and no intake in the live or seeded data.
It excludes scheduled delivery jobs. The decision is bound to the ticket,
tenant and content. Comments, answer attribution flags and force closes cannot
grant it. Like other local decisions this trusts the host and store. Terminal
and agent environment checks prevent ordinary worker use and do not authenticate
someone with unrestricted access to the same operating system account.

## Review several parked owner questions

For internal tracking and private lookups, check the proposed set first.

```sh
wt authorize-private --answer-wait --check GUT-408 GUT-521 GUT-538
```

Only the owner in a personal terminal can repeat this without `--check`.
Include only tickets whose displayed owner question is about private
completion. Review each question and its evidence independently. Each
requires a new explanation and a ticket-specific typed confirmation. A
blank answer stops the review. Earlier confirmed tickets stay recorded.

For each confirmation the same store write answers that exact wait, records
private authorization and queues worker verification. The worker receives a
fixed no-outreach instruction. The evidence stays in local ticket history.
No ticket is closed by the command. Recheck the basis after routing, including
after a handoff that reopens a ticket. Linked builds still require the
separate workflow below because they depend on an earlier answer.

## Internal build after a confirmed reply (WT-210)

A later implementation ticket can use the same human review when the
original WhatsApp request was already answered. The earlier reply remains
credited only to the original request. A review never activates a feature.

For new local filings use a dedupe key like `test9-disabled-build` for
TEST-9 and put this declaration on its own line in the build brief.

    Internal build for TEST-9. Already answered. No customer outreach.

The latest audited answer must start with `Message <provider id> covers this ticket.`
and name the original ref and quote the result verbatim in double quotes.
Check the existing history first. An answer can restart a paused stage.
Never add one just to retry a held verifier.

Run `wt authorize-private REF --check`. The original intake, linked chat,
single-tag outbox post and confirmed final delivery must agree. The build
must have no intake. Review the quoted result against the actual request,
build evidence and later directions. Only the owner can run the interactive
approval in step 2. It records the original ref, request and message IDs
and a digest of the evidence. Changes invalidate the approval.

Recheck for `internal-private` before normal completion. Keep any separate
stage hold in force. Once released, use the ordinary stage workflow for
an in-review ticket. An escalated verifier can use `wt stages retry REF
--expected-cycle N` with the current retry cycle from `wt stages show REF
--json`. This preserves the audited answer. Never force acceptance.

## Private Eve record lookups (WT-211)

Run `wt authorize-private REF --check` for a machine-filed private lookup.
WatchTower checks the original filing, the unique native Eve request, its
live-check key, tenant, linked chat, question and private instructions.
Conflicting intake or an unfamiliar request format prevents this review.

Review the private findings, later instructions and outstanding commitments.
Generic delivery instructions do not authorize outreach. If the lookup alone
is complete and no customer reply is owed, the owner can use the interactive
command in step 2 and confirm the displayed request ID and private scope.
The holder must recheck for `internal-private` before ordinary closure.
Changes to the Eve record, route or ticket scope invalidate the decision.
This records no customer delivery and grants no permission to make changes.
