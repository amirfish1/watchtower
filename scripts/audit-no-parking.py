#!/usr/bin/env python3
"""Permanent WT-89 audit of current ticket metadata; no network or sends."""
import json
from pathlib import Path
import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from watchtower import config, liveness, queue as q, releases, watches

SWEEP_SLACK_S = 600


def foreign_claim_status(item, by_ref, ctx, stall):
    verdict, evidence, min_idle = liveness._foreign_claim(item, ctx.now, stall)
    if verdict == 'remote':
        return 'pass', evidence

    # Only the owning host parks expired GitHub claims on open questions.
    # Keep missing heartbeats visible without demanding a route nobody files.
    if item.get('github_repo') and item.get('needs_input'):
        return 'pending', f'{evidence}; open person decision, awaiting owning-host proof'

    routes = liveness._owner_routes(item, by_ref)
    due_at = liveness._store_activity(item) + min_idle
    if routes:
        last = routes[-1]
        if last.get('status') != 'closed':
            return 'pending', f'{evidence}; recovery routed to {last["ref"]}'
        if len(routes) >= liveness.OWNER_ROUTE_MAX:
            return 'fail', f'{evidence}; recovery routes exhausted (last {last["ref"]})'
        due_at = max(due_at, q._iso_ts(last.get('closed_at')) + stall)
        evidence += f'; last recovery request {last["ref"]} closed'

    # Give the backstop a sweep to file a due request. Missing host proof
    # stays visible while recovery is pending, without filing a second ticket.
    if ctx.now <= due_at + SWEEP_SLACK_S:
        return 'pending', f'{evidence}; within backstop recovery window'
    return 'fail', f'{evidence}; owning-host recovery request overdue'


def audit():
    items, coverage = watches.inventory()
    stale = [c for c in coverage if c['source'].endswith(':open') and (c['missing'] or c['stale'])]
    stale_repos = {c['source'].removesuffix(':open') for c in stale}
    active = [i for i in items if i.get('status') != 'closed' and not config.ticket_is_archived(i)]
    by_ref = q._refs_index(items)
    violations = []
    foreign_pending = []
    ctx = liveness.ResolverContext()
    stall = liveness.stall_s()
    for item in active:
        # The last snapshot can retain a claim or wait that GitHub already cleared.
        if item.get('github_repo') in stale_repos:
            continue
        ref = item['ref']
        wait = item.get('wait') or {}
        if item.get('needs_input'):
            try:
                q.validate_person_block(wait.get('on'), wait.get('actor',''), item.get('block_question'))
            except ValueError as exc:
                violations.append(dict(ref=ref, reason=str(exc)))
        release = item.get('release_wait')
        if release:
            try:
                # Observation retains this exact wait until the saved check runs.
                # Only a new generation is a repark. Keep reason validation active.
                observed = (item.get('release_event') or {}).get('wait')
                if releases._pending(item) and observed == release:
                    since = q._iso_ts(item['release_sweep'].get('since'))
                    if not 0 <= ctx.now - since < releases.SWEEP_FALLBACK_S:
                        raise ValueError('saved live check outside the release sweep window')
                    releases.validate_wait({}, release)
                else:
                    releases.validate_wait(item, release)
            except ValueError as exc:
                violations.append(dict(ref=ref, reason=str(exc)))
        # Backstop escalations also use in_progress, without claiming a worker.
        if (item.get('status') == 'in_progress'
                and (item.get('claimed_by') or item.get('claimed_session_id'))
                and ctx.now - liveness._store_activity(item) > stall):
            if liveness._foreign_host(item):
                status, reason = foreign_claim_status(item, by_ref, ctx, stall)
                if status == 'fail':
                    violations.append(dict(ref=ref, reason=reason))
                elif status == 'pending':
                    foreign_pending.append(dict(ref=ref, reason=reason))
            else:
                verdict = liveness.claim_owner(item, ctx)
                # The backstop retires a dead local claim only once its store AND
                # session files have been idle for stall_s (liveness.assess). Until
                # then, plus one sweep of slack, the claim is protected, not stale:
                # BECKY-3904 was flagged at 1509 s idle and parked at 1844 s (OPS-1098).
                idle = ctx.now - max(liveness._store_activity(item), liveness._file_activity(item, ctx))
                if verdict.verdict != 'alive' and idle > stall + SWEEP_SLACK_S:
                    violations.append(dict(ref=ref, reason='stale local claim: '+verdict.evidence))
    return dict(status='fail' if violations else 'pending' if stale or foreign_pending else 'pass', real_data=True,
                evidence=dict(active=len(active), violations=violations, stale_open_sources=stale,
                              foreign_claims_pending=foreign_pending))


if __name__ == '__main__':
    print(json.dumps(audit()))
