# Copyright (c) 2026 Amir Fish. All rights reserved.
# SPDX-License-Identifier: LicenseRef-WatchTower-Software-License
"""Evidence for resuming a claimed Claude worker after a provider failure."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import datetime
from functools import lru_cache
from itertools import chain
from pathlib import Path


_TAIL_BYTES = 64 * 1024
_TURN_BYTES = 4 * 1024 * 1024
_TRANSIENT_STATUS = {500, 502, 503, 504, 529}
_QUOTA_WINDOW_SECONDS = {"five_hour": 5 * 3600, "seven_day": 7 * 86400}


def _stamp(st):
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


@dataclass(frozen=True)
class Failure:
    turn: str
    written_at: float
    status: int
    stamp: tuple[int, ...]
    reset_at: int | None = None

    def unchanged(self, log: str) -> bool:
        try:
            return _stamp(Path(log).stat()) == self.stamp
        except OSError:
            return False


def _protected(events, denials):
    """Unsettled tools, background tasks and permission requests veto recovery."""
    tools = set()
    tasks = set()
    denied = set()
    denied_results = set()
    for ev in events:
        kind, subtype = ev.get("type"), ev.get("subtype")
        if kind == "control_request" or (
            kind == "system" and subtype in {"permission_request", "permission_prompt"}
        ):
            return True
        if kind == "system" and subtype == "permission_denied":
            denied.add(ev.get("tool_use_id"))
        if kind == "system" and subtype == "task_started":
            tasks.add(ev.get("task_id"))
        if kind == "system" and subtype == "task_notification":
            if ev.get("status") in {"completed", "failed", "stopped"}:
                tasks.discard(ev.get("task_id"))
        message = ev.get("message")
        blocks = message.get("content") if isinstance(message, dict) else None
        if not isinstance(blocks, list):
            continue
        for block in blocks:
            if not isinstance(block, dict):
                continue
            if kind == "assistant" and block.get("type") == "tool_use":
                tools.add(block.get("id"))
            if kind == "user" and block.get("type") == "tool_result":
                tool_id = block.get("tool_use_id")
                tools.discard(tool_id)
                if tool_id and tool_id in denied and block.get("is_error") is True:
                    denied_results.add(tool_id)
    # The recorded incident includes a settled denial. Preserve it as a denial
    # and require a matching error result before treating the turn as finished.
    return bool(tools or tasks or (denied | denials) - denied_results)


def _event_time(event):
    time = datetime.fromisoformat(event["written_at"].replace("Z", "+00:00"))
    if time.tzinfo is None:
        raise ValueError("Claude stream timestamp has no timezone")
    return time.timestamp()


def _quota_reset(turn, failed_at):
    """Use the latest native quota state within the failed turn."""
    event = next((ev for ev in turn if ev.get("type") == "rate_limit_event"
                  and not ev.get("parent_tool_use_id")), None)
    if not event:
        return None
    info = event["rate_limit_info"]
    if info["status"] != "rejected":
        return None
    observed_at = _event_time(event)
    if observed_at > failed_at:
        return None
    limit = info["rateLimitType"]
    reset = info["resetsAt"]
    windows = info.get("unifiedWindows", {})
    primary = windows.get(limit)
    if primary is not None and (primary.get("status"), primary.get("resetsAt")) != ("rejected", reset):
        return None
    rejected = {key: window["resetsAt"] for key, window in windows.items()
                if window.get("status") == "rejected"}
    rejected[limit] = reset
    if any(key not in _QUOTA_WINDOW_SECONDS or type(at) is not int
           or not failed_at < at <= observed_at + _QUOTA_WINDOW_SECONDS[key]
           for key, at in rejected.items()):
        return None
    return max(rejected.values())


def _quota_background_pending(turn, earlier, session_id):
    # Background tasks can outlive the turn that started them. Claude reports
    # the whole active set, including on completion before a new turn starts.
    for event in chain(turn, map(json.loads, earlier)):
        if (event.get("session_id") == session_id and event.get("type") == "system"
                and event.get("subtype") == "background_tasks_changed"
                and not event.get("parent_tool_use_id")):
            return event.get("tasks") != []
    return False


def terminal_failure(log: str, session_id: str) -> Failure | None:
    """Return proof for the last complete record and its bounded turn.

    Log text, tool output, retry notices and incomplete records are never
    terminal evidence. A newer record invalidates the observation.
    """
    if not log or not session_id:
        return None
    try:
        stamp = _stamp(Path(log).stat())
    except OSError:
        return None
    return _terminal_failure(log, session_id, stamp)


@lru_cache(maxsize=128)
def _terminal_failure(log: str, session_id: str, stamp: tuple[int, ...]) -> Failure | None:
    # An unchanged terminal log can be observed on every reconcile until reset.
    try:
        with open(log, "rb") as f:
            st = os.fstat(f.fileno())
            if _stamp(st) != stamp:
                return None
            f.seek(max(0, st.st_size - _TAIL_BYTES))
            tail = f.read(_TAIL_BYTES)
            if not tail.endswith(b"\n"):
                return None
            result = json.loads(tail.strip().rsplit(b"\n", 1)[-1])
            if not isinstance(result, dict) or not (
                result.get("type") == "result"
                and result.get("session_id") == session_id
                and not result.get("parent_tool_use_id")
                and result.get("is_error") is True
                and result.get("terminal_reason") == "api_error"
                and result.get("api_error_status") in _TRANSIENT_STATUS | {429}
                and result.get("queued_turn_count") == 0
                and result.get("safety_stops") == 0
                and isinstance(result.get("uuid"), str) and result["uuid"]
            ):
                return None
            written_at = _event_time(result)
            denials = {denial["tool_use_id"] for denial in result["permission_denials"]}
            offset = max(0, st.st_size - _TURN_BYTES)
            f.seek(offset)
            if offset:
                f.readline(_TURN_BYTES)
            lines = f.read(_TURN_BYTES).splitlines()
            if _stamp(os.fstat(f.fileno())) != stamp:
                return None
        if not lines or json.loads(lines.pop()) != result:
            return None
        turn = []
        earlier = reversed(lines)
        for raw in earlier:
            ev = json.loads(raw)
            if not isinstance(ev, dict) or ev.get("session_id") != session_id:
                return None
            if not ev.get("parent_tool_use_id") and (
                ev.get("type") == "result"
                or (ev.get("type") == "system" and ev.get("subtype") == "init")
            ):
                if _protected(reversed(turn), denials):
                    return None
                status = result["api_error_status"]
                reset_at = None
                if status == 429:
                    reset_at = _quota_reset(turn, written_at)
                    if reset_at is None or _quota_background_pending(turn, earlier, session_id):
                        return None
                return Failure(result["uuid"], written_at, status, stamp, reset_at)
            turn.append(ev)
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        pass
    return None
