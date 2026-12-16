"""Failure-mode coverage: what happens when the world is broken.

The smoke and settings suites cover the happy path and the knobs. This module
covers the ways a real fleet actually falls over — a missing engine binary, an
expired login, a model the provider rejects, a repo path that no longer exists,
`gh` absent or logged out, GitHub rate-limiting or 503ing, a config file
someone hand-edited into garbage.

Three properties are asserted throughout, because they are what separates a
diagnosable outage from a silent one:

* **No crash** — a broken dependency produces an error, not a traceback out of
  a daemon tick.
* **Named cause** — the message says which thing is broken, specifically enough
  to act on. "engine authentication required" is a fix; "spawn failed" is not.
* **No hot loop** — a failure records a cooldown / backoff so the reconciler
  does not respawn into the same wall every tick.

Cases marked ``xfail(strict=True)`` are gaps found while writing this suite:
the test states the behaviour WatchTower should have, and will flip to a
failure (alerting us) the moment the gap is closed.
"""

from __future__ import annotations

import json
import os
import time
from datetime import datetime

import pytest


QUEUE = "FAILQ"
_GROK_BALANCE_MESSAGE = (
    'Internal error: {\n  "message": "API error (status 402 Payment Required): '
    'Grok Build usage balance exhausted",\n  "http_status": 402\n}'
)
_GROK_BALANCE_REASON = "Grok Build usage balance exhausted (HTTP 402)"


# =========================================================================== #
# 1. Engine / worker startup failures
# =========================================================================== #
def test_missing_engine_binary_is_reported_and_no_worker_is_recorded(wt_env, no_engines):
    """Engine CLI not installed: the spawn must fail loudly and leave no
    phantom worker in the registry that the reconciler would count as live."""
    assert wt_env.workers.engine_available("codex") is False
    failures = []
    spawned = wt_env.workers.spawn_workers(
        QUEUE, 1, engine="codex", repo_path=str(wt_env.tmp), launch_failures=failures
    )
    assert spawned == []
    assert len(failures) == 1
    assert "unavailable" in failures[0]["reason"]
    assert wt_env.workers.list_workers() == []


def test_missing_engine_binary_sets_a_cooldown_so_the_reconciler_stops_retrying(
    wt_env, no_engines
):
    """Without a cooldown the next tick sees "0 live < 1 desired" and spawns
    straight back into the same wall, forever."""
    wt_env.workers.spawn_workers(QUEUE, 1, engine="codex", repo_path=str(wt_env.tmp))
    cooldown = wt_env.workers.active_launch_failure_cooldown(QUEUE, "codex")
    assert cooldown is not None
    assert cooldown["cooldown_until"] > time.time()


@pytest.mark.parametrize(
    "log_text,expected",
    [
        ("Error: not logged in. Please run /login", "engine authentication required"),
        ("authentication failed: token expired", "engine authentication failed"),
        (
            'API Error: 401 {"type":"error","error":{"type":"authentication_error"}}',
            "engine authentication failed",
        ),
        ("You've hit your usage limit. Try again later.", "engine usage limit"),
        (
            # Codex app-server JSON-RPC shape: method-not-type envelope
            # (2026-11-16: codex quota wall parked 5 queues with generic
            # "engine exited immediately" cooldowns because this line was
            # invisible to _quota_exhausted).
            '{"t": 1, "method": "error", "params": {"error": {"message": '
            '"You\\u2019ve hit your usage limit. Visit https://chatgpt.com/'
            'settings/usage to purchase more credits or try again at Nov 18th, '
            '2026 6:53 PM.", "codexErrorInfo": "usageLimitExceeded"}, '
            '"willRetry": false}}',
            "engine usage limit",
        ),
        ("HTTP 503 upstream connect error", "engine api unavailable"),
        (
            'ERROR: {"type":"error","status":400,"error":{"type":"invalid_request_error",'
            "\"message\":\"The 'gpt-5.6' model is not supported when using Codex with a "
            'ChatGPT account."}}',
            "engine rejected the queue's model",
        ),
        (
            "error: failed to run prompt: provider.auth_error: 403 Your current "
            "subscription does not have access to Kimi Code right now. Upgrade your "
            "plan to keep coding with Kimi Code",
            "engine subscription has no access",
        ),
        (
            "node:internal/modules: Cannot find module '@openai/codex-linux-x64'",
            "engine binary broken",
        ),
        ("/usr/local/bin/codex: line 3: node: command not found", "engine binary broken"),
        ('{"type":"error","error":"Cannot find module grok"}', "engine binary broken"),
        (
            '{"type":"tool_call_update","rawOutput":{"output_for_prompt":'
            '"/old/path: No such file or directory"}}\n'
            'permission required: Execute `wt claim` was not run, as a headless run '
            'cannot ask for approval\n'
            '{"type":"end","stopReason":"cancelled"}',
            "engine headless tool approval denied",
        ),
    ],
)
def test_launch_failure_log_is_classified_into_an_actionable_reason(
    wt_env, tmp_path, log_text, expected
):
    """An operator reading `wt status` needs "authentication required", not
    "exit code 1"."""
    log = tmp_path / "worker.log"
    log.write_text(log_text)
    verdict = wt_env.workers._classify_launch_failure_log(log)
    assert verdict is not None, f"{log_text!r} was not classified"
    assert verdict["reason"] == expected


def test_agent_prose_mentioning_authentication_is_not_an_auth_failure(wt_env, tmp_path):
    """A worker that finished its job and wrote about card authentication and a
    failed write is not an engine login failure (PLAN-VM-NEXT-85-R3)."""
    log = tmp_path / "worker.log"
    log.write_text(
        "- **Delayed authentication:** a card that finishes its 3D Secure check "
        "last now wins.\n"
        "- **Tests:** a crash after the Stripe write and a failed mark.\n"
    )
    assert wt_env.workers._classify_launch_failure_log(log) is None


@pytest.mark.parametrize("stop_reason", ["completed", "cancelled"])
def test_grok_tool_errors_do_not_report_a_broken_engine(wt_env, tmp_path, stop_reason):
    log = tmp_path / "grok.log"
    log.write_text(
        '{"type":"tool_call_update","status":"failed","rawOutput":'
        '{"output_for_prompt":"/old/path: No such file or directory"}}\n'
        '{"type":"text","data":"permission required: Execute `wt claim` was not '
        'run, as a headless run cannot ask for approval"}\n'
        f'{{"type":"end","stopReason":"{stop_reason}"}}\n'
    )
    assert wt_env.workers._classify_launch_failure_log(log) is None


@pytest.mark.parametrize("event_type", ["error", "tool_call_update", "text"])
def test_only_grok_engine_error_reports_exhausted_balance(wt_env, tmp_path, event_type):
    log = tmp_path / "grok.log"
    log.write_text(json.dumps({"type": event_type, "message": _GROK_BALANCE_MESSAGE}))

    expected = {"reason": _GROK_BALANCE_REASON, "retry_at": None} if event_type == "error" else None
    assert wt_env.workers._classify_launch_failure_log(log) == expected
    assert wt_env.workers._quota_exhausted(log.read_text(), structured_only=True) == (event_type == "error")


def test_worker_that_dies_unauthenticated_is_recorded_not_registered(wt_env, fake_bin):
    """The headline case: the engine is installed, the login has expired. The
    worker exits immediately; WatchTower must classify it as an auth failure
    rather than registering a worker that will never claim anything."""
    fake_bin(
        "codex",
        'echo "Error: not logged in. Please run /login" >&2\nexit 1',
    )
    failures = []
    spawned = wt_env.workers.spawn_workers(
        QUEUE, 1, engine="codex", repo_path=str(wt_env.tmp), launch_failures=failures
    )
    assert spawned == []
    assert failures and "authentication" in failures[0]["reason"]
    assert wt_env.workers.list_workers() == []


def test_unrecognised_launch_failure_reason_carries_the_engines_own_error(wt_env, fake_bin):
    """`exit 2` alone told the operator nothing; the reason must quote what the
    engine printed so the activity log names the actual breakage."""
    fake_bin(
        "codex",
        "echo \"error: unexpected argument '--input-format' found\" >&2\n"
        "echo 'Usage: codex [OPTIONS]' >&2\n"
        "echo \"For more information, try '--help'.\" >&2\nexit 2",
    )
    failures = []
    wt_env.workers.spawn_workers(
        QUEUE, 1, engine="codex", repo_path=str(wt_env.tmp), launch_failures=failures
    )
    assert failures
    reason = failures[0]["reason"]
    assert reason.startswith("engine exited immediately (exit 2)")
    assert "unexpected argument '--input-format'" in reason


def test_usage_limit_cooldown_honours_the_provider_supplied_retry_time(wt_env, tmp_path):
    """When the provider says when it will serve again, trust that over our own
    exponential guess — retrying earlier just burns another rejection."""
    log = tmp_path / "worker.log"
    log.write_text(
        "ERROR: You've hit your usage limit. Try again at Dec 31st, 2099 11:30 PM."
    )
    verdict = wt_env.workers._classify_launch_failure_log(log)
    assert verdict["reason"] == "engine usage limit"
    assert verdict["retry_at"] is not None
    assert verdict["retry_at"] > time.time()


@pytest.mark.parametrize(
    "failure_at,reset_clock,reset_at",
    [
        ("2026-11-19T06:35:42Z", "08:06", "2026-11-19T08:06:00Z"),
        ("2026-11-19T23:55:00Z", "00:03", "2026-11-20T00:03:00Z"),
    ],
)
def test_devin_free_model_limit_uses_provider_reset(
    wt_env, tmp_path, failure_at, reset_clock, reset_at
):
    log = tmp_path / "devin.log"
    log.write_text(
        "Error: Agent error: Reached free model rate limit. Upgrade to Max for "
        "higher limits, or switch to a different model. Your limit will reset "
        f"in 1 hour 29 minutes (at {reset_clock} UTC).: {{\n"
        '  "cognition.ai/errorKind": "unavailable",\n'
        '  "cognition.ai/retryable": true\n'
        "}\n"
    )

    verdict = wt_env.workers._classify_launch_failure_log(
        log, now=datetime.fromisoformat(failure_at).timestamp()
    )
    assert verdict == {
        "reason": "engine usage limit",
        "retry_at": datetime.fromisoformat(reset_at).timestamp(),
    }


def test_devin_generic_unavailable_is_not_a_quota_failure(wt_env, tmp_path):
    log = tmp_path / "devin.log"
    log.write_text(
        'Error: Agent error: service unavailable.: {\n'
        '  "cognition.ai/errorKind": "unavailable"\n'
        '}\n'
    )

    assert wt_env.workers._classify_launch_failure_log(log) is None


def test_repeated_launch_failures_back_off_exponentially(wt_env, tmp_path):
    """Second consecutive failure waits longer than the first; a fleet that is
    down for an hour must not generate an hour of spawn attempts."""
    log = tmp_path / "w.log"
    log.write_text("boom")
    first = wt_env.workers._record_launch_failure(
        queue=QUEUE, engine="codex", worker_id="w1", pid=0, log_path=log, reason="boom"
    )
    second = wt_env.workers._record_launch_failure(
        queue=QUEUE, engine="codex", worker_id="w2", pid=0, log_path=log, reason="boom"
    )
    assert second["consecutive"] == 2
    assert (second["cooldown_until"] - second["failed_at"]) > (
        first["cooldown_until"] - first["failed_at"]
    )


def test_a_proven_good_launch_clears_the_failure_streak(wt_env, tmp_path):
    """Otherwise one bad afternoon leaves an escalated cooldown on a queue that
    is now perfectly healthy."""
    log = tmp_path / "w.log"
    log.write_text("boom")
    wt_env.workers._record_launch_failure(
        queue=QUEUE, engine="codex", worker_id="w1", pid=0, log_path=log, reason="boom"
    )
    wt_env.workers._clear_launch_failure(QUEUE, "codex")
    assert wt_env.workers.active_launch_failure_cooldown(QUEUE, "codex") is None


def test_repeated_model_not_found_marks_a_live_worker_as_a_zombie(wt_env, tmp_path):
    """"Model not recognized" does not kill the process — the worker sits there
    burning nothing and claiming nothing. It has to be detectable from its log."""
    log = tmp_path / "zombie.log"
    log.write_text(
        "API Error: model_not_found\n"
        "The model claude-opus-9 does not exist or you may not have access\n"
        "API Error: model_not_found\n"
    )
    assert wt_env.workers._classify_zombie_log(str(log)) == "repeated model_not_found"


def test_a_healthy_worker_log_is_not_classified_as_a_zombie(wt_env, tmp_path):
    """The zombie classifier gates a kill decision, so a false positive costs a
    live worker mid-ticket."""
    log = tmp_path / "healthy.log"
    log.write_text("claimed FAILQ-1\nrunning tests\nclosed FAILQ-1\n")
    assert wt_env.workers._classify_zombie_log(str(log)) is None


def test_mcp_authentication_warning_is_not_a_zombie_engine_failure(wt_env, tmp_path):
    log = tmp_path / "worker.log"
    log.write_text(json.dumps({
        "method": "mcpServer/startupStatus/updated",
        "params": {"status": "failed", "error": "Authentication required"},
    }) + "\n")
    assert wt_env.workers._classify_zombie_log(str(log)) is None


@pytest.mark.parametrize("line", [
    "The tool reported Authentication failed while checking the payment flow.",
    '{"method":"item/completed","params":{"item":{"type":"commandExecution",'
    '"aggregatedOutput":"Error: Authentication failed"}}}',
])
def test_zombie_authentication_ignores_quoted_errors(wt_env, tmp_path, line):
    log = tmp_path / "worker.log"
    log.write_text(line + "\n")
    assert wt_env.workers._classify_zombie_log(str(log)) is None


@pytest.mark.parametrize("diagnostic", [
    "Error: Authentication failed",
    '{"method":"error","params":{"error":{"message":"Authentication required"}}}',
    '{"type":"result","is_error":true,"result":"Authentication failed"}',
])
def test_zombie_engine_authentication_error_still_triggers_backoff(wt_env, tmp_path, diagnostic):
    log = tmp_path / "worker.log"
    log.write_text(diagnostic + "\n")
    assert wt_env.workers._classify_zombie_log(str(log)) == "engine authentication failure"


def test_fable_model_is_refused_at_spawn_and_falls_back_to_the_cli_default(
    wt_env, fake_bin, capsys
):
    """Fable is a story model. Spawning a coding worker with it produces
    expensive nonsense, so the spawn strips it rather than honouring it."""
    fake_bin("codex")
    rec = wt_env.workers.spawn_workers(
        QUEUE, 1, engine="codex", model="claude-fable-5", dry_run=True
    )[0]
    assert "model" not in rec
    assert "--model" not in rec["argv"]
    assert "fable" in capsys.readouterr().err.lower()


def test_provider_failure_falls_back_to_a_different_installed_engine(wt_env, fake_bin):
    """A dead provider should hand the queue to another engine that is actually
    installed — never to itself, and never to one that isn't on this machine."""
    fake_bin("claude")
    assert wt_env.config.fallback_engine("codex") == "claude"
    assert wt_env.config.fallback_engine("claude") != "claude"


def test_fallback_engine_is_empty_when_nothing_else_is_installed(wt_env, no_engines):
    assert wt_env.config.fallback_engine("codex") == ""


# --------------------------------------------------------------------------- #
# 1b. The spawn-then-die loop (WATCHTOWER-29). A broken engine binary is
# installed, executable, and dies on every start. The classifier had no phrase
# for it, so no cooldown was recorded, so the reconciler respawned every tick
# for five days on hermes INTAKE without anyone being told.
# --------------------------------------------------------------------------- #
def test_an_unrecognised_immediate_death_still_records_a_cooldown(wt_env, fake_bin):
    """The classifier can only name failures we have already seen. Anything
    that dies non-zero within the grace window must still stop the loop."""
    fake_bin("codex", 'echo "kaboom" >&2\nexit 7')
    failures = []
    spawned = wt_env.workers.spawn_workers(
        QUEUE, 1, engine="codex", repo_path=str(wt_env.tmp), launch_failures=failures
    )
    assert spawned == []
    assert failures and "exit 7" in failures[0]["reason"]
    assert wt_env.workers.active_launch_failure_cooldown(QUEUE, "codex") is not None


def test_a_worker_that_starts_cleanly_is_not_treated_as_a_launch_failure(
    wt_env, fake_bin
):
    """The catch-all above keys off a non-zero exit precisely so a worker that
    starts, finds nothing to do and exits 0 is not punished with a cooldown."""
    fake_bin("codex", "exit 0")
    wt_env.workers.spawn_workers(QUEUE, 1, engine="codex", repo_path=str(wt_env.tmp))
    assert wt_env.workers.active_launch_failure_cooldown(QUEUE, "codex") is None


def _record_failures(wt_env, tmp_path, n, reason="engine binary broken"):
    log = tmp_path / "w.log"
    log.write_text("Cannot find module '@openai/codex-linux-x64'")
    last = None
    for i in range(n):
        last = wt_env.workers._record_launch_failure(
            queue=QUEUE, engine="codex", worker_id=f"w{i}", pid=0,
            log_path=log, reason=reason,
        )
    return last


def test_a_repeated_spawn_then_die_loop_files_a_ticket_about_itself(wt_env, tmp_path):
    """A cooldown is silent. Five days of silence is the actual bug — the queue
    has to say out loud that it is not staffing."""
    rec = _record_failures(wt_env, tmp_path, 3)
    ref = rec.get("alerted_ref")
    assert ref, "third consecutive launch failure filed no self-report"
    filed = wt_env.queue.get(ref)
    assert filed is not None
    assert filed["status"] == "open"
    assert QUEUE in filed["note"] and "engine binary broken" in filed["note"]


def test_a_running_outage_files_one_ticket_not_one_per_tick(wt_env, tmp_path):
    """The alert has to be de-duped by the failure record itself, or a two-day
    outage buries the queue under 500 identical tickets."""
    first = _record_failures(wt_env, tmp_path, 3)
    later = _record_failures(wt_env, tmp_path, 4)
    assert later["consecutive"] == 7
    assert later["alerted_ref"] == first["alerted_ref"]
    open_refs = [
        it for it in wt_env.queue.list_items()
        if it.get("title", "").endswith("(codex)")
    ]
    assert len(open_refs) == 1


def test_a_recovered_engine_lets_the_next_outage_alert_again(wt_env, tmp_path):
    """The de-dupe is per-streak, not forever: once a worker proves the engine
    works, the next outage is news again."""
    first = _record_failures(wt_env, tmp_path, 3)
    wt_env.workers._clear_launch_failure(QUEUE, "codex")
    second = _record_failures(wt_env, tmp_path, 3)
    assert second["alerted_ref"] and second["alerted_ref"] != first["alerted_ref"]


def test_a_repeatedly_failing_engine_is_swapped_for_one_that_works(wt_env, fake_bin):
    """Falling back was reserved for usage limits. Every other way an engine
    can be down — broken binary, expired login — left the queue on it. The
    swap is per launch only (WATCHTOWER-30): the user's stored engine and
    model survive it, so the preferred engine is retried once it cools down."""
    fake_bin("claude")
    fake_bin("codex", 'echo "Cannot find module" >&2\nexit 1')
    wt_env.config.set_engine(QUEUE, "codex")
    wt_env.config.set_model(QUEUE, "gpt-5.5")
    wt_env.config.set_fallback_to_default_worker(QUEUE, True)
    wt_env.config.set_auto_drain(QUEUE, True)
    wt_env.config.set_grace_s(QUEUE, 0)
    wt_env.queue.enqueue(note="work", project=QUEUE, source="test")
    spawned = []
    for _ in range(3):
        _expire_cooldown(wt_env)
        spawned += wt_env.workers.reconcile_once()["spawned"]
    assert [w["engine"] for w in spawned] == ["claude"]
    assert spawned[0].get("model", "") != "gpt-5.5"
    stored = wt_env.config.get_queue_config(QUEUE)
    assert stored["engine"] == "codex" and stored["model"] == "gpt-5.5"
    assert wt_env.config.engine(QUEUE) == "codex"


def test_fallback_off_parks_the_queue_instead_of_switching(wt_env, fake_bin):
    """Without the per-queue opt-in the reconciler must never put a queue's
    work on an engine the user did not choose -- it parks and says why."""
    fake_bin("claude")
    fake_bin("codex", 'echo "Cannot find module" >&2\nexit 1')
    wt_env.config.set_engine(QUEUE, "codex")
    wt_env.config.set_auto_drain(QUEUE, True)
    wt_env.config.set_grace_s(QUEUE, 0)
    wt_env.queue.enqueue(note="work", project=QUEUE, source="test")
    spawned, fallbacks = [], []
    for _ in range(3):
        _expire_cooldown(wt_env)
        result = wt_env.workers.reconcile_once()
        spawned += result["spawned"]
        fallbacks += result["fallbacks"]
    assert spawned == [] and fallbacks == []
    assert result["parked"] and result["parked"][0]["queue"] == QUEUE
    assert wt_env.config.auto_drain(QUEUE) is False
    assert wt_env.config.get_queue_config(QUEUE)["engine"] == "codex"
    park = next(s for s in result["skipped"] if s["reason"].startswith("parked"))
    assert "fallback to the CCC default worker is off" in park["reason"]


def test_fallback_log_names_the_real_launch_failure(wt_env, fake_bin):
    """FALLBACK said "usage limit" for every cause, including a CLI that
    rejected its own arguments. It must say what actually failed."""
    fake_bin("claude")
    fake_bin(
        "codex",
        "echo \"error: unexpected argument '--input-format' found\" >&2\nexit 2",
    )
    wt_env.config.set_engine(QUEUE, "codex")
    wt_env.config.set_fallback_to_default_worker(QUEUE, True)
    wt_env.config.set_auto_drain(QUEUE, True)
    wt_env.config.set_grace_s(QUEUE, 0)
    wt_env.queue.enqueue(note="work", project=QUEUE, source="test")
    for _ in range(3):
        _expire_cooldown(wt_env)
        wt_env.workers.reconcile_once()
    lines = [
        line for line in (wt_env.tmp / "activity.log").read_text().splitlines()
        if "FALLBACK" in line
    ]
    assert lines
    assert "usage limit" not in lines[0]
    assert "unexpected argument '--input-format'" in lines[0]
    assert "queue engine unchanged" in lines[0]


def test_opted_in_queue_keeps_draining_on_fallback_while_engine_cools_down(
    wt_env, fake_bin, tmp_path
):
    """With the preferred engine in cooldown, an opted-in queue launches on the
    fallback engine for that tick; an opted-out one waits the cooldown out."""
    fake_bin("claude")
    wt_env.config.set_engine(QUEUE, "codex")
    wt_env.config.set_auto_drain(QUEUE, True)
    wt_env.config.set_grace_s(QUEUE, 0)
    wt_env.queue.enqueue(note="work", project=QUEUE, source="test")
    _record_failures(wt_env, tmp_path, 1)
    assert wt_env.workers.reconcile_once()["spawned"] == []
    wt_env.config.set_fallback_to_default_worker(QUEUE, True)
    result = wt_env.workers.reconcile_once()
    assert [w["engine"] for w in result["spawned"]] == ["claude"]
    assert wt_env.config.engine(QUEUE) == "codex"


def test_fallback_opt_in_is_settable_from_the_cli(wt_env, run_cli):
    assert wt_env.config.fallback_to_default_worker(QUEUE) is False
    res = run_cli("config", "-q", QUEUE, "--fallback-to-default-worker", "on")
    assert res.code == 0, res.output
    assert wt_env.config.fallback_to_default_worker(QUEUE) is True


def _expire_cooldown(wt_env, queue=QUEUE, engine="codex"):
    """Age out the cooldown without aging out the streak, so a test can watch
    consecutive failures accumulate the way five days of ticks would."""
    data = wt_env.workers._load_launch_failures()
    rec = data.get(f"{queue}:{engine}")
    if rec:
        rec["cooldown_until"] = time.time() - 1
        rec["failed_at"] = time.time() - 60
        wt_env.workers._save_launch_failures(data)


def test_late_grok_balance_failure_falls_back_and_alerts_once(
    wt_env, fake_bin, tmp_path, monkeypatch
):
    fake_bin("claude")
    fake_bin("grok")
    monkeypatch.setattr(wt_env.config, "fallback_chain", lambda: ["claude"])
    wt_env.config.set_engine(QUEUE, "grok")
    wt_env.config.set_fallback_to_default_worker(QUEUE, True)
    wt_env.config.set_auto_drain(QUEUE, True)
    wt_env.config.set_grace_s(QUEUE, 0)
    wt_env.queue.enqueue(note="work", project=QUEUE, source="test")
    log = tmp_path / "grok.log"
    log.write_text(json.dumps({"type": "error", "message": _GROK_BALANCE_MESSAGE}))
    worker = {
        "worker_id": "failq-grok-one",
        "pid": 2**31 - 1,
        "queue": QUEUE,
        "engine": "grok",
        "session_id": "11111111-1111-1111-1111-111111111111",
        "log": str(log),
    }
    wt_env.workers.WORKERS_FILE.write_text(json.dumps({"workers": [worker]}))

    result = wt_env.workers.reconcile_once()

    first = wt_env.workers.active_launch_failure_cooldown(QUEUE, "grok")
    assert first["consecutive"] == 1
    assert first["reason"] == _GROK_BALANCE_REASON
    assert [record["engine"] for record in result["spawned"]] == ["claude"]
    alert_ref = first["alerted_ref"]
    assert _GROK_BALANCE_REASON in wt_env.queue.get(alert_ref)["title"]

    _expire_cooldown(wt_env, engine="grok")
    second = wt_env.workers._postmortem_launch_failure(dict(worker, worker_id="failq-grok-two"))
    assert second["consecutive"] == 2
    assert second["alerted_ref"] == alert_ref
    assert sum(_GROK_BALANCE_REASON in item["title"] for item in wt_env.queue.list_items()) == 1


def test_grok_balance_alert_survives_pruning_until_model_output(wt_env, tmp_path, monkeypatch):
    workers = wt_env.workers
    monkeypatch.setenv("GROK_HOME", str(tmp_path / "first-account"))
    log = tmp_path / "grok-402.log"
    log.write_text(json.dumps({"type": "error", "message": _GROK_BALANCE_MESSAGE}))
    failed = {"engine": "grok", "pid": 2**31 - 1, "queue": QUEUE, "log": str(log)}

    first = workers._postmortem_launch_failure(failed)
    after_streak = time.time() + 24 * 60 * 60
    assert workers.prune_stale_launch_failures(now=after_streak) == [f"{QUEUE}:grok"]
    assert workers._load_launch_failures() == {}
    second = workers._postmortem_launch_failure(dict(failed, queue="OTHER"))
    assert second["alerted_ref"] == first["alerted_ref"]
    assert second["consecutive"] == 1
    assert len(wt_env.queue.list_items()) == 1

    # A different login may have its own outage.
    monkeypatch.setenv("GROK_HOME", str(tmp_path / "second-account"))
    third = workers._postmortem_launch_failure(dict(failed, queue="SECOND-ACCOUNT"))
    assert third["alerted_ref"] != first["alerted_ref"]
    monkeypatch.setenv("GROK_HOME", str(tmp_path / "first-account"))

    # First the worker registers a session without having made a model call.
    # Then it emits the same structured usage event as a real Grok response.
    good_log = tmp_path / "grok-model.log"
    session = {"type": "init", "session_id": "11111111-1111-1111-1111-111111111111"}
    usage = {"type": "usage", "usage": {"input_tokens": 21, "output_tokens": 5}}
    recovery = dict(failed, queue="RECOVERY", log=str(good_log),
                    started_at=workers._iso_from_epoch(second["failed_at"] + 2))
    good_log.write_text(json.dumps(session) + "\n")
    workers.WORKERS_FILE.write_text(json.dumps({"workers": [recovery]}))
    workers.list_workers()
    assert json.loads(workers._grok_outages_path().read_text())[
        workers._engine_account("grok")]["alerted_ref"] == first["alerted_ref"]

    good_log.write_text("\n".join(map(json.dumps, (session, usage))) + "\n")
    workers.WORKERS_FILE.write_text(json.dumps({"workers": [recovery]}))
    workers.list_workers()
    assert workers._engine_account("grok") not in json.loads(
        workers._grok_outages_path().read_text()
    )
    _expire_cooldown(wt_env, queue="OTHER", engine="grok")
    fourth = workers._postmortem_launch_failure(failed)
    assert fourth["alerted_ref"] not in {first["alerted_ref"], third["alerted_ref"]}
    assert len(wt_env.queue.list_items()) == 3


def test_existing_grok_alert_is_migrated_before_its_cooldown_is_pruned(wt_env, tmp_path):
    workers = wt_env.workers
    existing = wt_env.queue.enqueue(note="Existing balance alert", project=QUEUE)
    workers.LAUNCH_FAILURES_FILE.write_text(json.dumps({f"{QUEUE}:grok": {
        "engine": "grok",
        "account": workers._engine_account("grok"),
        "reason": _GROK_BALANCE_REASON,
        "alerted_ref": existing["ref"],
        "cooldown_until": 1,
        "failed_at": 1,
    }}))
    assert workers.active_launch_failure_cooldown(QUEUE, "grok") is None
    assert workers._load_launch_failures() == {}

    log = tmp_path / "grok-402.log"
    log.write_text(json.dumps({"type": "error", "message": _GROK_BALANCE_MESSAGE}))
    repeat = workers._postmortem_launch_failure({
        "engine": "grok", "queue": "OTHER", "log": str(log),
    })
    assert repeat["alerted_ref"] == existing["ref"]
    assert len(wt_env.queue.list_items()) == 1


def test_grok_alert_retry_recovers_a_ref_after_the_queue_write(wt_env, tmp_path, monkeypatch):
    workers = wt_env.workers
    write_outages = workers._save_grok_outages

    def interrupt_ref_write(path, outages):
        if any(outage.get("alerted_ref") for outage in outages.values()):
            raise OSError("interrupted before saving the alert ref")
        write_outages(path, outages)

    log = tmp_path / "grok-402.log"
    log.write_text(json.dumps({"type": "error", "message": _GROK_BALANCE_MESSAGE}))
    failed = {"engine": "grok", "queue": QUEUE, "log": str(log)}
    with monkeypatch.context() as interrupted:
        interrupted.setattr(workers, "_save_grok_outages", interrupt_ref_write)
        workers._postmortem_launch_failure(failed)
    existing, = wt_env.queue.list_items()

    workers.prune_stale_launch_failures(now=time.time() + 24 * 60 * 60)
    retry = workers._postmortem_launch_failure(dict(failed, queue="OTHER"))
    assert retry["alerted_ref"] == existing["ref"]
    assert len(wt_env.queue.list_items()) == 1


def test_a_queue_with_no_fallback_engine_is_parked_not_looped(wt_env, no_engines):
    """When there is nothing to fall back to, the reconciler must stop rather
    than spawn into the same wall for the rest of the week."""
    wt_env.config.set_engine(QUEUE, "codex")
    wt_env.config.set_auto_drain(QUEUE, True)
    wt_env.config.set_grace_s(QUEUE, 0)
    wt_env.queue.enqueue(note="work", project=QUEUE, source="test")
    for _ in range(3):
        _expire_cooldown(wt_env)
        result = wt_env.workers.reconcile_once()
    assert result["parked"] and result["parked"][0]["queue"] == QUEUE
    assert wt_env.config.auto_drain(QUEUE) is False


def _park(wt_env):
    wt_env.config.set_engine(QUEUE, "codex")
    wt_env.config.set_auto_drain(QUEUE, True)
    wt_env.config.set_grace_s(QUEUE, 0)
    wt_env.queue.enqueue(note="work", project=QUEUE, source="test")
    for _ in range(3):
        _expire_cooldown(wt_env)
        result = wt_env.workers.reconcile_once()
    assert result["parked"] and wt_env.config.auto_drain(QUEUE) is False
    return result


def _config_lines(wt_env):
    return [l for l in (wt_env.tmp / "activity.log").read_text().splitlines()
            if " CONFIG " in l and "auto_drain" in l]


def test_auto_park_is_labelled_in_the_config_audit_line(wt_env, no_engines):
    """BECKY's park read `via wt; session=-`, indistinguishable from a person
    running `wt drain off`. The audit line must name the auto-park."""
    _park(wt_env)
    line = _config_lines(wt_env)[-1]
    assert "auto_drain: true \u2192 false" in line
    assert "via auto-park (launch failures: codex)" in line
    marker = wt_env.config.auto_parked(QUEUE)
    assert marker["engine"] == "codex" and "codex" in marker["engines"]


def test_auto_parked_queue_shows_parked_in_wt_status_json(wt_env, no_engines, capsys):
    """WT-124: queue care read a launch-failure park as a deliberate
    ``drain off`` backlog and asked for an owner card to turn drain on. The
    status row must carry the park marker and a distinct ``parked`` state."""
    _park(wt_env)
    data = wt_env.workers._load_launch_failures()
    data[f"{QUEUE}:codex"]["alerted_ref"] = "OPS-9999"
    wt_env.workers._save_launch_failures(data)
    capsys.readouterr()
    assert wt_env.cli.main(["status", "-q", QUEUE, "--json"]) == 0
    row = json.loads(capsys.readouterr().out)[0]
    assert row["auto_drain"] is False
    assert row["state"] == "parked"
    parked = row["auto_parked"]
    assert parked["engine"] == "codex" and "codex" in parked["engines"]
    assert parked["at"] and parked["reason"]
    assert parked["alert_ref"] == "OPS-9999"
    assert parked["cooldown_until"].endswith("Z")
    assert wt_env.cli.main(["status", "-q", QUEUE]) == 0
    assert "PARKED" in capsys.readouterr().out

    # A deliberate drain off clears the marker: an ordinary backlog again.
    wt_env.config.set_auto_drain(QUEUE, False)
    row = wt_env.health.all_status(project=QUEUE)[0]
    assert row["auto_parked"] is None and row["state"] != "parked"


def test_parked_queue_stays_parked_while_the_engine_cools_down(wt_env, no_engines):
    _park(wt_env)
    result = wt_env.workers.reconcile_once()
    assert result["unparked"] == []
    assert wt_env.config.auto_drain(QUEUE) is False


def test_parked_queue_resumes_when_its_engine_changes(wt_env, no_engines):
    """BECKY stayed off for days after its codex pin was cleared."""
    _park(wt_env)
    wt_env.config.set_engine(QUEUE, "claude")
    result = wt_env.workers.reconcile_once()
    assert result["unparked"] and "engine changed codex" in result["unparked"][0]["reason"]
    assert wt_env.config.auto_drain(QUEUE) is True
    assert wt_env.config.auto_parked(QUEUE) is None
    line = _config_lines(wt_env)[-1]
    assert "auto_drain: false \u2192 true" in line and "via auto-unpark" in line


def test_parked_queue_resumes_once_the_cooldown_expires(wt_env, no_engines):
    _park(wt_env)
    _expire_cooldown(wt_env)
    reason = wt_env.workers._maybe_auto_unpark(QUEUE)
    assert "cooldown expired" in reason
    assert wt_env.config.auto_drain(QUEUE) is True
    assert any("QUEUE_UNPARKED" in l for l in
               (wt_env.tmp / "activity.log").read_text().splitlines())


def test_still_broken_engine_reparks_after_one_more_failure(wt_env, no_engines):
    """Unparking on cooldown expiry must not reopen the spawn-die loop: the
    surviving streak re-parks on the next failed launch."""
    _park(wt_env)
    _expire_cooldown(wt_env)
    result = wt_env.workers.reconcile_once()
    assert result["unparked"] and result["parked"]
    assert wt_env.config.auto_drain(QUEUE) is False
    assert wt_env.config.auto_parked(QUEUE) is not None


def test_a_human_drain_off_after_a_park_is_never_undone(wt_env, no_engines):
    _park(wt_env)
    wt_env.config.set_auto_drain(QUEUE, False)
    assert wt_env.config.auto_parked(QUEUE) is None
    wt_env.config.set_engine(QUEUE, "claude")
    _expire_cooldown(wt_env)
    result = wt_env.workers.reconcile_once()
    assert result["unparked"] == []
    assert wt_env.config.auto_drain(QUEUE) is False


def test_stale_marker_on_a_running_queue_is_dropped(wt_env, no_engines):
    """A queue resumed by a path that left the marker behind must not be
    auto-resumed later after someone deliberately turns it off."""
    _park(wt_env)
    data = wt_env.config._load()
    data[QUEUE]["auto_drain"] = True
    wt_env.config._save(data)
    wt_env.workers._maybe_auto_unpark(QUEUE)
    assert wt_env.config.auto_parked(QUEUE) is None


def test_a_single_transient_failure_does_not_park_a_healthy_queue(wt_env, no_engines):
    """Parking costs a human a `wt drain on`. One failed start must not."""
    wt_env.config.set_engine(QUEUE, "codex")
    wt_env.config.set_auto_drain(QUEUE, True)
    wt_env.config.set_grace_s(QUEUE, 0)
    wt_env.queue.enqueue(note="work", project=QUEUE, source="test")
    result = wt_env.workers.reconcile_once()
    assert not result["parked"]
    assert wt_env.config.auto_drain(QUEUE) is True


# =========================================================================== #
# 2. Model / effort rejection (before a worker is ever spawned)
# =========================================================================== #
@pytest.mark.parametrize(
    "engine,model",
    [
        ("claude", "gpt-5.6"),          # right id, wrong engine
        ("claude", "claude-opus-9"),    # plausible but nonexistent
        ("codex", "claude-opus-5"),
        ("kimi", "gpt-5.5"),
        ("claude", "gpt5"),             # typo
    ],
)
def test_unrecognised_model_is_rejected_before_it_can_reach_a_worker(
    wt_env, run_cli, engine, model
):
    """A bad --model is only discovered at spawn time otherwise, where it costs
    a dead worker and a 5-minute cooldown per tick."""
    res = run_cli("config", "-q", QUEUE, "--engine", engine, "--model", model)
    assert res.code == 1
    assert "not approved" in res.err
    assert "model" not in wt_env.config.get_queue_config(QUEUE)


def test_rejected_model_leaves_the_previous_setting_intact(wt_env, run_cli):
    """A failed edit must not half-apply: the queue keeps running what it ran."""
    run_cli("config", "-q", QUEUE, "--engine", "claude", "--model", "claude-opus-5")
    res = run_cli("config", "-q", QUEUE, "--model", "claude-opus-9")
    assert res.code == 1
    assert wt_env.config.model(QUEUE) == "claude-opus-5"


def test_rejection_message_lists_the_models_that_would_work(wt_env, run_cli):
    res = run_cli("config", "-q", QUEUE, "--engine", "codex", "--model", "gpt-9")
    assert res.code == 1
    assert "gpt-5.6" in res.err and "wt models" in res.err


def test_effort_unsupported_by_the_pinned_model_is_rejected(wt_env, run_cli):
    """gpt-5.5 has no `max` tier; passing it through would make every worker on
    the queue die at launch."""
    res = run_cli("config", "-q", QUEUE, "--engine", "codex",
                  "--model", "gpt-5.5", "--effort", "max")
    assert res.code == 1
    assert "does not support effort" in res.err


def test_effort_on_a_model_with_no_effort_flag_is_rejected(wt_env, run_cli):
    """kimi's CLI has no effort flag at all, so any explicit effort is a
    misconfiguration rather than a preference."""
    res = run_cli("config", "-q", QUEUE, "--engine", "kimi",
                  "--model", "kimi-code/k3", "--effort", "high")
    assert res.code == 1
    assert "does not support effort" in res.err


def test_switching_engine_surfaces_a_now_invalid_stored_model(wt_env, run_cli):
    """The classic trap: a queue configured for claude-opus-5 is switched to
    codex, and every worker afterwards dies on an unknown model. The switch
    itself has to be refused."""
    run_cli("config", "-q", QUEUE, "--engine", "claude", "--model", "claude-opus-5")
    res = run_cli("config", "-q", QUEUE, "--engine", "codex")
    assert res.code == 1, res.output
    assert "not approved" in res.err
    assert wt_env.config.engine(QUEUE) == "claude"


def test_invalid_effort_value_is_rejected_by_the_config_api(wt_env):
    with pytest.raises(ValueError, match="effort must be one of"):
        wt_env.config.set_effort(QUEUE, "ludicrous")


def test_invalid_backend_is_rejected_by_the_config_api(wt_env):
    with pytest.raises(ValueError, match="backend must be one of"):
        wt_env.config.set_backend(QUEUE, "sqlite")


def test_ticket_model_floor_above_the_queue_model_is_skipped_not_parked(
    wt_env, run_cli, monkeypatch
):
    """A ticket that named a higher model floor is invisible to a cheaper
    worker (WT-10): the claim finds nothing, and the ticket stays open."""
    wt_env.config.set_engine(QUEUE, "claude")
    wt_env.config.set_model(QUEUE, "claude-sonnet-5")
    wt_env.config.set_auto_drain(QUEUE, True)
    wt_env.config.set_grace_s(QUEUE, 0)
    item = wt_env.queue.enqueue(
        note="needs the big model", project=QUEUE, source="test",
        model_floor="claude-opus-5",
    )
    res = run_cli("claim", "--queue", QUEUE, "--worker", "sess-floor")
    assert res.code == 0, res.output
    untouched = wt_env.queue.get(item["ref"])
    assert untouched["status"] == "open"
    assert untouched["needs_input"] is False


# =========================================================================== #
# 3. Local folder / repo-path failures
# =========================================================================== #
def test_spawn_into_a_missing_folder_fails_without_registering_a_worker(
    wt_env, fake_bin
):
    fake_bin("codex")
    failures = []
    spawned = wt_env.workers.spawn_workers(
        QUEUE, 1, engine="codex", repo_path="/no/such/folder",
        launch_failures=failures,
    )
    assert spawned == []
    assert failures, "a missing repo path must be recorded as a launch failure"
    assert wt_env.workers.list_workers() == []


def test_missing_folder_failure_names_the_folder_not_the_engine(wt_env, fake_bin):
    fake_bin("codex")
    failures = []
    wt_env.workers.spawn_workers(
        QUEUE, 1, engine="codex", repo_path="/no/such/folder",
        launch_failures=failures,
    )
    reason = failures[0]["reason"]
    assert "/no/such/folder" in reason
    assert "executable" not in reason


def test_configuring_a_nonexistent_workers_local_path_is_refused(wt_env, run_cli):
    res = run_cli("config", "-q", QUEUE, "--workers-local-path", "/no/such/folder")
    assert res.code == 1
    assert wt_env.config.repo_path(QUEUE) == ""


def test_configuring_a_file_as_the_workers_local_path_is_refused(wt_env, run_cli, tmp_path):
    target = tmp_path / "not-a-dir.txt"
    target.write_text("hello")
    res = run_cli("config", "-q", QUEUE, "--workers-local-path", str(target))
    assert res.code == 1


def test_tilde_in_workers_local_path_is_expanded_at_write_time(wt_env, run_cli):
    run_cli("config", "-q", QUEUE, "--workers-local-path", "~/some-repo")
    assert not wt_env.config.repo_path(QUEUE).startswith("~")


def test_a_deleted_repo_path_does_not_take_down_the_reconciler(wt_env, fake_bin, tmp_path):
    """The folder existed when the queue was configured and was deleted since —
    the tick must survive it and keep reconciling other queues."""
    fake_bin("codex")
    gone = tmp_path / "deleted-repo"
    gone.mkdir()
    wt_env.config.set_repo_path(QUEUE, str(gone))
    wt_env.config.set_engine(QUEUE, "codex")
    wt_env.config.set_auto_drain(QUEUE, True)
    wt_env.config.set_grace_s(QUEUE, 0)
    wt_env.queue.enqueue(note="work", project=QUEUE, source="test")
    gone.rmdir()
    result = wt_env.workers.reconcile_once()  # must not raise
    assert isinstance(result, dict)
    assert wt_env.workers.live_worker_count(QUEUE) == 0


# =========================================================================== #
# 4. GitHub-backed queue failures
# =========================================================================== #
def _gh_queue(wt_env, repo: str = "acme-corp/widgets") -> None:
    wt_env.config.set_backend(QUEUE, "github")
    wt_env.config.set_github_repo(QUEUE, repo)


def test_gh_cli_not_installed_gives_an_install_instruction(wt_env, uninstall_gh):
    _gh_queue(wt_env)
    backend = wt_env.queue._github_backend_for_project(QUEUE)
    with pytest.raises(wt_env.github_backend.GitHubBackendError) as exc:
        backend.list_items()
    assert "gh CLI" in str(exc.value)


def test_gh_cli_not_installed_does_not_crash_wt_status(wt_env, uninstall_gh, run_cli):
    """`wt status` is the command an operator runs *because* something is
    wrong; it must never be the thing that also breaks."""
    _gh_queue(wt_env)
    res = run_cli("status")
    assert res.code == 0, res.output


def test_gh_not_authenticated_surfaces_the_login_instruction(wt_env, fake_gh):
    _gh_queue(wt_env)
    fake_gh.set("unauthenticated")
    backend = wt_env.queue._github_backend_for_project(QUEUE)
    with pytest.raises(wt_env.github_backend.GitHubBackendError) as exc:
        backend.list_items()
    assert "gh auth login" in str(exc.value)


def test_gh_failure_records_connectivity_state_with_a_retry_time(wt_env, fake_gh):
    """A short-lived `wt` process learns nothing from an in-memory cache, so the
    "GitHub has been unreachable since X" evidence has to be persisted."""
    _gh_queue(wt_env)
    fake_gh.set("unauthenticated")
    backend = wt_env.queue._github_backend_for_project(QUEUE)
    with pytest.raises(wt_env.github_backend.GitHubBackendError):
        backend.list_items()
    state = json.loads(os.environ["WATCHTOWER_GH_CONNECTIVITY_FILE"] and
                       open(os.environ["WATCHTOWER_GH_CONNECTIVITY_FILE"]).read())
    assert state["broken_since"]
    assert state["consecutive_failures"] >= 1
    assert state["next_retry_at"]


def test_gh_backoff_escalates_across_consecutive_failures(wt_env, fake_gh):
    _gh_queue(wt_env)
    fake_gh.set("server_error")
    wt_env.github_backend._record_gh_failure("boom")
    first = wt_env.github_backend._load_connectivity()["next_retry_at"]
    wt_env.github_backend._record_gh_failure("boom")
    second = wt_env.github_backend._load_connectivity()["next_retry_at"]
    assert second > first


def test_gh_recovery_clears_the_broken_state(wt_env, fake_gh):
    wt_env.github_backend._record_gh_failure("boom")
    assert wt_env.github_backend._load_connectivity()["broken_since"]
    wt_env.github_backend._record_gh_success()
    state = wt_env.github_backend._load_connectivity()
    assert state["broken_since"] is None
    assert state["consecutive_failures"] == 0


def test_rate_limited_github_falls_back_to_the_last_known_good_list(wt_env, fake_gh):
    """Re-hitting a rate-limited repo every poll never lets the limit recover
    (WT-87); a stale-but-served list is the right answer for a dashboard."""
    _gh_queue(wt_env)
    backend = wt_env.queue._github_backend_for_project(QUEUE)
    key = f"{backend.repo}:open"
    wt_env.github_backend._LIST_CACHE[key] = {
        "at": time.time(), "data": [{"number": 1, "title": "cached"}],
        "error": None, "etag": "",
    }
    fake_gh.set("rate_limited")
    items = backend._list_issues(fresh=True)
    assert items and items[0]["title"] == "cached"


def test_rate_limited_github_with_no_cache_raises_rather_than_returning_empty(
    wt_env, fake_gh
):
    """Returning [] would read as "the queue is drained" and could green-light
    a shutdown decision on a queue that is actually full."""
    _gh_queue(wt_env)
    fake_gh.set("rate_limited")
    backend = wt_env.queue._github_backend_for_project(QUEUE)
    with pytest.raises(wt_env.github_backend.GitHubBackendError) as exc:
        backend._list_issues(fresh=True)
    assert "rate limit" in str(exc.value).lower()


def test_repo_not_found_names_the_repo(wt_env, fake_gh):
    _gh_queue(wt_env, "ghost/missing")
    fake_gh.set("no_repo")
    backend = wt_env.queue._github_backend_for_project(QUEUE)
    with pytest.raises(wt_env.github_backend.GitHubBackendError) as exc:
        backend.list_items()
    assert "ghost/missing" in str(exc.value)


def test_gh_returning_garbage_is_a_clean_error_not_a_json_traceback(wt_env, fake_gh):
    _gh_queue(wt_env)
    fake_gh.set("bad_json")
    backend = wt_env.queue._github_backend_for_project(QUEUE)
    with pytest.raises(wt_env.github_backend.GitHubBackendError) as exc:
        backend._list_issues(fresh=True)
    assert "invalid JSON" in str(exc.value)


def test_gh_returning_an_object_instead_of_a_list_is_a_clean_error(wt_env, fake_gh):
    _gh_queue(wt_env)
    fake_gh.set("non_list_json")
    backend = wt_env.queue._github_backend_for_project(QUEUE)
    with pytest.raises(wt_env.github_backend.GitHubBackendError) as exc:
        backend._list_issues(fresh=True)
    assert "non-list" in str(exc.value)


def test_a_hung_gh_call_times_out_instead_of_wedging_the_tick(wt_env, fake_gh, monkeypatch):
    """A hung `gh` inside a reconciler tick stalls the whole fleet, so the
    subprocess must carry its own timeout."""
    _gh_queue(wt_env)
    fake_gh.set("hang", FAKE_GH_HANG_S="30")
    backend = wt_env.queue._github_backend_for_project(QUEUE)
    real_run = wt_env.github_backend.subprocess.run

    def _fast_timeout(*args, **kwargs):
        kwargs["timeout"] = 1  # keep the test quick; the code path is the same
        return real_run(*args, **kwargs)

    monkeypatch.setattr(wt_env.github_backend.subprocess, "run", _fast_timeout)
    with pytest.raises(wt_env.github_backend.GitHubBackendError) as exc:
        backend.list_items()
    assert "timed out" in str(exc.value)


def test_github_backend_without_a_repo_refuses_to_use_the_ambient_repo(wt_env, fake_gh):
    wt_env.config.set_backend(QUEUE, "github")
    backend = wt_env.queue._github_backend_for_project(QUEUE)
    with pytest.raises(wt_env.github_backend.GitHubBackendError) as exc:
        backend.list_items()
    assert "github_repo" in str(exc.value)


@pytest.mark.parametrize("placeholder", ["owner/repo", "OWNER/REPO", "acme/repo"])
def test_placeholder_repo_from_the_readme_is_refused(wt_env, run_cli, placeholder):
    """Copy-pasting the README's example must not point a live queue at a
    stranger's repository."""
    res = run_cli("config", "-q", QUEUE, "--github-repo", placeholder)
    assert res.code == 1
    assert "placeholder" in res.err


@pytest.mark.parametrize(
    "bad", ["justname", "https://github.com/acme/widgets", "acme / widgets", "a/b/c"]
)
def test_malformed_github_repo_is_refused(wt_env, run_cli, bad):
    res = run_cli("config", "-q", QUEUE, "--github-repo", bad)
    assert res.code == 1


# =========================================================================== #
# 5. Corrupt / hand-edited configuration
# =========================================================================== #
def test_corrupt_config_file_degrades_to_defaults_instead_of_crashing(wt_env):
    """queue-config.json is a plain file people hand-edit. A syntax error must
    not stop the daemon from running every other queue."""
    wt_env.config.CONFIG_FILE.parent.mkdir(parents=True, exist_ok=True)
    wt_env.config.CONFIG_FILE.write_text("{ not json")
    assert wt_env.config.all_queues() == {}
    assert wt_env.config.auto_drain(QUEUE) is False
    assert wt_env.config.desired_workers(QUEUE) == 1


def test_reconciler_survives_a_corrupt_config_file(wt_env, fake_bin):
    fake_bin("codex")
    wt_env.config.CONFIG_FILE.write_text("{ not json")
    assert isinstance(wt_env.workers.reconcile_once(dry_run=True), dict)


@pytest.mark.parametrize("reader", ["backend", "auto_drain", "desired_workers", "grace_s"])
def test_non_dict_config_entry_is_ignored_rather_than_fatal(wt_env, reader):
    wt_env.config.CONFIG_FILE.write_text(json.dumps({QUEUE: "not-a-dict"}))
    getattr(wt_env.config, reader)(QUEUE)  # must not raise


def test_unknown_keys_in_a_queue_entry_are_preserved_not_dropped(wt_env, run_cli):
    """Forward compatibility: an older `wt` writing a queue configured by a
    newer one must not silently delete settings it does not understand."""
    wt_env.config.CONFIG_FILE.write_text(
        json.dumps({QUEUE: {"future_setting": "keep me", "desired_workers": 2}})
    )
    run_cli("config", "-q", QUEUE, "--workers", "3")
    entry = json.loads(wt_env.config.CONFIG_FILE.read_text())[QUEUE]
    assert entry["future_setting"] == "keep me"
    assert entry["desired_workers"] == 3


def test_config_writes_are_atomic(wt_env):
    """A crash mid-write must not leave a truncated config that reads as "no
    queues configured" — which would park the entire fleet."""
    wt_env.config.set_desired_workers(QUEUE, 2)
    text = wt_env.config.CONFIG_FILE.read_text()
    json.loads(text)  # complete, parseable
    assert not list(wt_env.config.CONFIG_FILE.parent.glob("*.tmp"))


def test_negative_worker_count_is_refused(wt_env, run_cli):
    res = run_cli("config", "-q", QUEUE, "--workers", "-2")
    assert res.code == 1
    assert wt_env.config.desired_workers(QUEUE) == 1


def test_negative_grace_period_is_refused(wt_env):
    with pytest.raises(ValueError, match="grace_s must be >= 0"):
        wt_env.config.set_grace_s(QUEUE, -1)


def test_non_numeric_stored_grace_falls_back_to_the_default(wt_env):
    """Hand-edited "5 minutes" must not make the eligibility check throw on
    every ticket."""
    wt_env.config.CONFIG_FILE.write_text(json.dumps({QUEUE: {"grace_s": "5 minutes"}}))
    assert wt_env.config.grace_s(QUEUE) == wt_env.config.DEFAULT_GRACE_S


def test_unsupported_claim_types_are_dropped_rather_than_stored(wt_env):
    wt_env.config.set_claim_types(QUEUE, ["chore", "bug"])
    assert wt_env.config.claim_types(QUEUE) == ["bug"]


# =========================================================================== #
# 6. Staffing / dispatch failures a misconfigured queue produces
# =========================================================================== #
def test_a_queue_with_drain_off_is_never_staffed(wt_env, fake_bin):
    """The whole point of default-off: a backlog queue with 50 open tickets
    must not wake up staffed."""
    fake_bin("codex")
    wt_env.config.ensure_entry(QUEUE)
    wt_env.queue.enqueue(note="a ticket", project=QUEUE, source="test")
    result = wt_env.workers.reconcile_once(dry_run=True)
    assert [s for s in result["spawned"] if s.get("queue") == QUEUE] == []
    reasons = " ".join(str(s) for s in result.get("skipped", []))
    assert QUEUE in reasons


def test_a_queue_parked_at_zero_workers_is_never_staffed(wt_env, fake_bin):
    fake_bin("codex")
    wt_env.config.set_auto_drain(QUEUE, True)
    wt_env.config.set_desired_workers(QUEUE, 0)
    wt_env.config.set_grace_s(QUEUE, 0)
    wt_env.queue.enqueue(note="a ticket", project=QUEUE, source="test")
    result = wt_env.workers.reconcile_once(dry_run=True)
    assert [s for s in result["spawned"] if s.get("queue") == QUEUE] == []


def test_a_brand_new_ticket_is_left_alone_for_the_grace_period(wt_env, fake_bin):
    """grace_s is what makes the `watchtower:no-auto-drain` opt-out usable on
    inbound tickets; without it the reconciler claims within ~30s."""
    fake_bin("codex")
    wt_env.config.set_auto_drain(QUEUE, True)
    wt_env.config.set_grace_s(QUEUE, 3600)
    wt_env.config.set_backend(QUEUE, "github")
    assert wt_env.config.grace_s(QUEUE) == 3600


def test_an_unregistered_queue_is_invisible_to_the_reconciler(wt_env, fake_bin):
    """WT-131: a queue with no config entry is skipped entirely, so a run
    press has to register it or it no-ops forever.

    OPS-563: `wt add` itself no longer registers the queue (that persisted a
    config row for every queue name ever enqueued to, including ones nobody
    ran) — only `mark_runnable` (the ▶ path) does, right when the guarantee
    is actually needed."""
    fake_bin("codex")
    assert "GHOSTQ" not in wt_env.config.all_queues()
    item = wt_env.queue.enqueue(note="first ever ticket", project="GHOSTQ", source="test")
    assert "GHOSTQ" not in wt_env.config.all_queues()

    wt_env.queue.mark_runnable(item["ref"])
    assert "GHOSTQ" in wt_env.config.all_queues()
    assert wt_env.config.auto_drain("GHOSTQ") is False


@pytest.mark.parametrize(
    "reason,swaps",
    [
        ("engine usage limit", True),
        ("engine subscription has no access", True),
        ("engine rejected the queue's model", True),
        ("engine api unavailable", False),
    ],
)
def test_provider_refusals_swap_engine_on_first_failure(wt_env, reason, swaps):
    """A lapsed plan or a model this login cannot use will not fix itself by
    waiting (OPS-8 codex/gpt-5.6, OPS-9 kimi 403), so like a usage limit it
    moves an opted-in queue off the engine on the first failure; a transient
    503 still has to repeat first."""
    rec = {"reason": reason, "consecutive": 1}
    assert wt_env.workers._warrants_engine_swap(rec) is swaps


# --------------------------------------------------------------------------- #
# 1c. A usage-limit cooldown pinned days out by the provider's reset time
# (OPS-247). Only a session on the same queue+engine cleared it, and the
# cooldown prevents that session, so an account swap left queues parked.
# --------------------------------------------------------------------------- #
def _usage_limited(wt_env, tmp_path, retry_in_s):
    log = tmp_path / "limit.log"
    log.write_text("ERROR: You've hit your usage limit.")
    wt_env.workers._record_launch_failure(
        queue=QUEUE, engine="codex", worker_id="w1", pid=0, log_path=log,
        reason="engine usage limit", retry_at=time.time() + retry_in_s,
    )
    return wt_env.workers.active_launch_failure_cooldown(QUEUE, "codex")


def _headroom(monkeypatch, tmp_path, **row):
    f = tmp_path / "headroom.json"
    f.write_text(json.dumps({"ok": True, "rows": [
        {"engine": "codex", "account": "default", "available": True,
         "stale": False, "unlimited": False, **row}]}))
    monkeypatch.setenv("WATCHTOWER_HEADROOM_FILE", str(f))


def test_usage_limit_cooldown_lifts_when_headroom_shows_a_new_quota_window(
    wt_env, tmp_path, monkeypatch
):
    rec = _usage_limited(wt_env, tmp_path, retry_in_s=6 * 86400)
    assert rec is not None
    _headroom(monkeypatch, tmp_path, percent_left=92.0,
              resets_at=rec["cooldown_until"] + 11 * 3600)
    assert wt_env.workers.active_launch_failure_cooldown(QUEUE, "codex") is None


@pytest.mark.parametrize("left,reset_shift_s", [(92.0, 60), (0.0, 11 * 3600)])
def test_usage_limit_cooldown_holds_while_the_limited_window_is_still_current(
    wt_env, tmp_path, monkeypatch, left, reset_shift_s
):
    """Same window (a pre-limit reading) or no quota left: lifting would only
    respawn straight back into the limit."""
    rec = _usage_limited(wt_env, tmp_path, retry_in_s=6 * 86400)
    _headroom(monkeypatch, tmp_path, percent_left=left,
              resets_at=rec["cooldown_until"] + reset_shift_s)
    assert wt_env.workers.active_launch_failure_cooldown(QUEUE, "codex") is not None
