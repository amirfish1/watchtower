"""Durable answer delivery intents; acceptance never runs a transport.

The intent is saved in the same transaction/body edit as the answer. Only the
reconciler consumes it. A generation and claim identity fence stale snapshots;
expired attempts retry through the existing liveness delivery deduplication.
"""
from __future__ import annotations

import argparse
import copy
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

from . import queue as q

LEASE_S = 300
# Every state the helper waits on expires by itself; this only bounds a queue
# that cannot be read or written for hours.
UNSERVICED_MAX_S = 6 * 3600.0


def pending_options(pa, options):
    """Keep topic/engine options with the CAS-routed answer across crash recovery."""
    if pa.get('state') == 'routing':
        pa['tid'] = bool(options.get('tid'))
        if options.get('engine'):
            pa['prior_engine'] = options['engine']


def record(item, text, worker, by_kind, options):
    pending_options(item.get('pending_answer') or {}, options)
    item['answer_dispatch'] = dict(
        id=uuid.uuid4().hex, state='pending', at=time.time(), text=text, host=q.machine_tag(),
        worker=worker, by_kind=by_kind, engine=options.get('engine'),
        tid=bool(options.get('tid')), session=item.get('claimed_session_id'),
        claimant=item.get('claimed_by'), blocked_at=item.get('blocked_at'))


def _transition(ref, token, state, *, now):
    def change(item):
        job = item.get('answer_dispatch') or {}
        if job.get('id') != token:
            return False
        if state != 'dispatching':
            # Routing may itself hand off/release the claim. Settle only our
            # consumed intent, never a replacement answer or its ticket fields.
            if job.get('state') != 'dispatching':
                return False
            job.update(state=state, at=now)
            return True
        if (item.get('needs_input') or item.get('status') == 'closed'
                or item.get('blocked_at') != job.get('blocked_at')
                or item.get('claimed_session_id') != job.get('session')
                or item.get('claimed_by') != job.get('claimant')):
            job['state'] = 'cancelled'
            return False
        if state == 'dispatching' and not (
                job.get('state') == 'pending' or
                (job.get('state') == 'dispatching' and now - job.get('at', now) >= LEASE_S)):
            return False
        job.update(state=state, at=now)
        return True

    backend = q._github_backend_for_project(q._project_from_ident(ref))
    if backend is not None:
        with backend._body_lock():
            item = backend.get(ref)
            if not item:
                return None
            accepted = change(item)
            from .github_backend import _split_body
            body, meta = _split_body(item.get('_github_body') or item.get('text', ''))
            meta['answer_dispatch'] = item.get('answer_dispatch')
            backend._edit_body(item, body, meta)
            return item if accepted else None
    with q._FileLock(q._lock_path()):
        data = q._load_ticket_unlocked(ref)
        item = next((it for it in data['items'] if q._matches(it, ref)), None)
        if not item:
            return None
        accepted = change(item)
        q._save_unlocked(data)
        return copy.deepcopy(item) if accepted else None


def _text(item):
    """The full answer: GitHub keeps it in a comment, by reference and hash."""
    job = item['answer_dispatch']
    if not job.get('text_ref'):
        return job['text']
    from .github_backend import _comment_ref, _strip_entry_marker, _text_sha256
    comment = next((c for c in item.get('_github_comments', [])
                    if _comment_ref(c) == job['text_ref']), None)
    text = _strip_entry_marker(str((comment or {}).get('body') or ''))[0]
    if comment is None or _text_sha256(text) != job['text_sha256']:
        raise ValueError('durable answer comment missing or changed')
    return text


def reconcile(items=None, *, now=None):
    """Run from the daemon, outside the answer/store lock; recover after restart."""
    from . import cli, config
    now = time.time() if now is None else now
    acted = []
    for item in q.list_items() if items is None else items:
        job = item.get('answer_dispatch') or {}
        if job.get('host') != q.machine_tag() or job.get('state') not in ('pending', 'dispatching'):
            continue
        # Archived queues and foreign pipeline owners retain their authority fences.
        if config.ticket_is_archived(item) or item.get('pipeline_foreign') or item.get('pipeline_missing'):
            continue
        if job.get('state') == 'dispatching' and now - job.get('at', now) < LEASE_S:
            continue
        ref, token = item['ref'], job['id']
        try:
            current = _transition(ref, token, 'dispatching', now=now)
            if not current:
                continue
            job = current['answer_dispatch']
            text = _text(current)
            args = argparse.Namespace(ref=ref, text=text, worker=job['worker'],
                                      engine=job.get('engine'), tid=job.get('tid', False))
            code = cli._deliver_answer(args, current, job['by_kind'])
            _transition(ref, token, 'done' if code == 0 else 'pending', now=now)
            acted.append(ref)
        except Exception as exc:  # one unavailable backend must not stop the pass
            q._log('ANSWER_DISPATCH_ERROR', f'{ref}: {exc}', queue=item.get('project', ''))
    return acted


# ------------------------------------------------------- without a service
# Only the service's reconcile pass delivers answers. With none running, an
# answered agent waited for ever (WT-199), so `wt answer` then leaves a small
# detached helper that takes this one ticket through the same steps.
def needs_service(item):
    """Why only the service can act on this answer, or ''."""
    ss = item.get('stage_session') or {}
    if q.supervision_owns(item):
        return 'a supervised session'
    if (item.get('plan') or {}).get('status') == 'blocked' or (
            ss.get('retry_at') and ss.get('retry_at') == item.get('answered_at')):
        return 'a plan or review step'
    return ''


def deliver_without_service(ref):
    """Start the detached helper. False when it is disabled or cannot start."""
    if os.environ.get('WATCHTOWER_UNSERVICED_ANSWER', '').strip().lower() == 'off':
        return False
    try:
        subprocess.Popen(
            [sys.executable, '-I', '-c',
             'import sys; sys.path.insert(0, sys.argv.pop(1)); '
             'from watchtower.answer_dispatch import deliver_unserviced; '
             'deliver_unserviced(sys.argv[1])',
             str(Path(__file__).resolve().parent.parent), ref],
            start_new_session=True,  # outlive the `wt answer` that started it
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL)
    except OSError:
        return False
    return True


def _in_transit(item):
    """Something recorded for this answer has yet to land, expire or fail."""
    from . import liveness, messages
    ref = item['ref']
    return ((item.get('answer_dispatch') or {}).get('state') in ('pending', 'dispatching')
            or (item.get('pending_answer') or {}).get('state') in (
                'routing', 'delivering', 'queued', 'affinity')
            or messages.outbox_pending_for(ref)
            or any(row.get('ref') == ref and row.get('state') in ('sending', 'pending')
                   for row in liveness.deliveries()))


def _release_unreached(item):
    """A held claim (GitHub) whose session cannot get the answer: give the
    ticket and the answer to a fresh worker, unless something still runs it.

    Either the send was lost, or the session's transcript is gone, which the
    outbox would retry for hours. Parked tickets settle both in route_answer.
    Only this machine's sessions can be judged from here."""
    from . import answers, cli, liveness, workers
    ref, sid = item['ref'], str(item.get('claimed_session_id') or '')
    if (item.get('status') != 'in_progress' or not sid or item.get('pending_answer')
            or item.get('claimed_machine') != q.machine_tag()):
        return False
    rows = [r for r in liveness.deliveries(purpose='resume') if r.get('ref') == ref]
    lost = bool(rows) and rows[-1].get('state') in ('lost', 'failed')
    if not lost and answers._resumable(cli._answer_engine(item, None), sid):
        return False
    live = [w for w in workers.list_workers(prune=False) if w.get('alive')]
    wid = str(item.get('claimed_by') or '')
    # A queued message is not a sign of life when its session is gone.
    if workers._builder_held(item if lost else dict(item, resume=None), wid,
                             {str(w.get('worker_id') or '') for w in live},
                             {str(w['session_id']) for w in live if w.get('session_id')},
                             time.time()):
        return False
    why = str(rows[-1].get('reason') or 'answer lost') if lost else 'session is gone'
    cli._hand_off_blocked_claim(item, _text(item), sid, wid, True, '' if lost else 'failed',
                                why, 'could not be resumed')
    return True


def deliver_unserviced(ref, poll_s=5.0, slow_poll_s=30.0, max_s=UNSERVICED_MAX_S):
    """Carry one answer to its agent, then return why it stopped: ``service``
    (one started and owns it now), ``reached``, ``reblocked``/``closed``,
    ``dispatched`` (the session could not take it, so the ticket went back to
    the queue and was offered to a worker like `wt run` does), or ``timeout``.

    Uses the service's own passes limited to this ticket, whose leases and
    compare-and-swap steps already make a second runner harmless."""
    from . import answers, liveness, messages, stages, workers
    started, result = time.time(), 'timeout'
    while time.time() - started < max_s:
        if stages.daemon_running():
            result = 'service'
            break
        try:
            answers.route_pending_answers(only=ref)
            messages.drain_outbox(ref=ref)
            liveness.sweep_deliveries(ref=ref)
            item = q.get(ref)
            if not item or item.get('status') in ('closed', 'awaiting_release'):
                result = 'closed'
                break
            if item.get('needs_input'):
                result = 'reblocked'
                break
            waiting = _in_transit(item)
            if _release_unreached(item) or (item.get('status') == 'open' and not waiting):
                workers.dispatch_after_enqueue(item.get('project', ''), ref)
                result = 'dispatched'
                break
            if not waiting:
                result = 'reached'
                break
        except Exception as exc:  # GitHub unreachable, a busy store: try again
            q._log('ANSWER_DISPATCH_ERROR', f'{ref}: {exc}', queue=q._project_from_ident(ref))
        time.sleep(poll_s if time.time() - started < 60 else slow_poll_s)
    q._log('ANSWER_UNSERVICED', f'{ref} — no service running; {result}',
           queue=q._project_from_ident(ref))
    return result
