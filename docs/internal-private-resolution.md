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
   owner decision workflow. Resolve any existing wait separately before
   approval. A later answer, comment, block, edit or reopen requires review
   again. A new intake restores ordinary customer delivery checks.

This path requires the original local coordinator filing, the coordinator
ownership sentence, no dedupe key and no intake in the live or seeded data.
It excludes scheduled delivery jobs. The decision is bound to the ticket,
tenant and content. Comments, answer attribution flags and force closes cannot
grant it. Like other local decisions this trusts the host and store. Terminal
and agent environment checks prevent ordinary worker use and do not authenticate
someone with unrestricted access to the same operating system account.
