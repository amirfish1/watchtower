# Copyright (c) 2026 Amir Fish. All rights reserved.
# SPDX-License-Identifier: LicenseRef-WatchTower-Software-License

"""Authenticated revalidation and quota accounting for exact GitHub reads."""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import subprocess
import threading
from collections import OrderedDict
from datetime import datetime, timezone
from pathlib import Path

_CACHE_ENTRIES = 32
_CACHE_BODY_LIMIT = 128 * 1024
COMMENTS_PAGE_SIZE = 100
_LOG_LIMIT = 1024 * 1024
_CACHE_LOCK = threading.Lock()
_CACHE: OrderedDict[tuple, tuple[str, str]] = OrderedDict()
_HTTP_STATUS = re.compile(r"^HTTP/[\d.]+ (\d{3})(?: [^\n]*)?$", re.M)
_ETAG = re.compile(r'(?:W/)?"[\x21\x23-\x7e]{1,200}"')


def lookup(path: str, cwd: str | None, env: dict[str, str]):
    # Keep the cache in memory, scoped to the gh auth/config context. GitHub
    # still has to validate the representation for this request and credential.
    auth_env = ("GH_HOST", "GH_CONFIG_DIR", "HOME", "GH_TOKEN", "GITHUB_TOKEN",
                "GH_ENTERPRISE_TOKEN", "GITHUB_ENTERPRISE_TOKEN")
    scope = hashlib.sha256(json.dumps([env.get(k) for k in auth_env]).encode()).digest()
    key = (cwd, scope, path)
    with _CACHE_LOCK:
        cached = _CACHE.get(key)
        if cached is not None:
            _CACHE.move_to_end(key)
    return key, cached


def _log_response(route: str, page: int, status: int, headers: dict[str, str],
                  conditional: bool) -> None:
    row = dict(ts=datetime.now(timezone.utc).isoformat(), route=route, page=page,
               http_status=status, conditional=conditional)
    if headers.get("x-ratelimit-resource") == "core":
        for key in ("used", "remaining", "reset"):
            value = headers.get(f"x-ratelimit-{key}", "")
            if re.fullmatch(r"[0-9]{1,12}", value):
                row[f"core_{key}"] = int(value)
        if status in (200, 304):
            row["primary_cost"] = int(status == 200)
    # Separate from the GraphQL quota log. A stable lock guards rotation
    # across workers. Drop a sample on contention or I/O failure.
    try:
        path = Path(os.environ.get("WATCHTOWER_GH_REST_READ_LOG")
                    or "~/.watchtower/gh-rest-reads.jsonl").expanduser()
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.with_suffix(path.suffix + ".lock").open("a") as lock:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            line = json.dumps(row) + "\n"
            if path.exists() and path.stat().st_size + len(line) > _LOG_LIMIT:
                path.replace(path.with_suffix(path.suffix + ".1"))
            with path.open("a") as output:
                output.write(line)
    except (OSError, RuntimeError):
        pass


def finish(proc: subprocess.CompletedProcess[str], route: str, key: tuple,
           cached: tuple[str, str] | None) -> tuple[subprocess.CompletedProcess[str], bool]:
    """Strip gh's included headers and ask for a full retry if a later page hit 304."""
    raw = proc.stdout or ""
    matches = list(_HTTP_STATUS.finditer(raw))
    if not matches or matches[0].start() != 0:
        # A body without headers has no validator or observed HTTP status.
        return proc, False
    bodies = []
    for i, match in enumerate(matches):
        end = matches[i + 1].start() if i + 1 < len(matches) else len(raw)
        raw_headers, _, body = raw[match.end():end].partition("\n\n")
        headers = {}
        for line in raw_headers.splitlines():
            name, sep, value = line.partition(":")
            if sep:
                headers[name.lower()] = value.strip()
        status = int(match[1])
        _log_response(route, i + 1, status, headers, cached is not None)
        bodies.append(body)

    if len(matches) == 1 and status == 304 and cached is not None:
        # gh exits 1 on HTTP 304. Only the exact body paired with the
        # validator sent on this call may stand in for that response.
        return subprocess.CompletedProcess(proc.args, 0, cached[1], ""), False

    # gh applies headers to every page. If a once-single-page collection
    # grows, a 304 on a later page cannot validate the whole collection.
    retry = len(matches) > 1 and status == 304 and cached is not None
    etag = headers.get("etag", "")
    body = bodies[0]
    keep = (not proc.returncode and len(matches) == 1 and status == 200
            and "link" not in headers and _ETAG.fullmatch(etag)
            and len(body.encode("utf-8")) <= _CACHE_BODY_LIMIT)
    if keep:
        try:
            data = json.loads(body)
            # At exactly one full page a new last page can appear without
            # changing the first page's body or ETag.
            keep = (isinstance(data, dict) if route == "issue" else
                    isinstance(data, list) and len(data) < COMMENTS_PAGE_SIZE)
        except ValueError:
            keep = False
    with _CACHE_LOCK:
        if keep:
            _CACHE[key] = (etag, body)
            _CACHE.move_to_end(key)
            if len(_CACHE) > _CACHE_ENTRIES:
                _CACHE.popitem(last=False)
        elif not proc.returncode or retry:
            _CACHE.pop(key, None)
    return subprocess.CompletedProcess(proc.args, proc.returncode, "\n".join(bodies), proc.stderr), retry
