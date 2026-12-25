"""Fold a queue's pending learnings without losing a line (WT-198).

Workers append to ``{queue}.pending.md`` at any time. Folding those lines into
``{queue}.md`` takes a model minutes and spans several commands, so the lock is
a lease stored in a file, not a lock held by a process:

``fold``     take the queue's lease, rename pending.md to merging.md (new lines
             then land in a fresh pending.md) and hand out a private draft.
``save``     publish the draft as ``{queue}.md``, then remove merging.md.
``release``  give the lease up; merging.md stays for the next fold.

A holder that dies leaves merging.md behind. Its lease ends when its process is
gone, or after ``LEASE_S``, and the next fold starts with that file. A crash
between publishing and removing merging.md can repeat a line, never drop one.
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Dict

from . import storage

LEASE_S = 30 * 60


class FoldError(Exception):
    """The request was refused and no learnings file was changed."""


def learnings_dir() -> Path:
    return Path(os.environ.get("WATCHTOWER_LEARNINGS_DIR")
                or (Path.home() / ".watchtower" / "learnings"))


class _Files:
    def __init__(self, queue: str):
        from . import queue as q
        name = q._norm_project(queue)
        if not name:
            raise FoldError("a queue name is required")
        home = learnings_dir()
        self.queue, self.home = name, home
        # A symlinked learnings file is updated at its target.
        self.main = (home / f"{name}.md").resolve()
        self.pending = home / f"{name}.pending.md"
        self.merging = home / f"{name}.merging.md"
        self.lock = home / f".{name}.fold.lock"

    def draft(self, token: str) -> Path:
        return self.home / f".{self.queue}.draft-{token}.md"


@contextmanager
def _lease(files: _Files):
    """The lease record, read and written back under a short flock."""
    files.home.mkdir(parents=True, exist_ok=True)
    with files.lock.open("a+", encoding="utf-8") as fh:
        fcntl.flock(fh, fcntl.LOCK_EX)
        fh.seek(0)
        try:
            lease = json.loads(fh.read() or "{}")
        except ValueError:
            lease = {}  # torn write: merging.md still holds the lines
        if not isinstance(lease, dict):
            lease = {}
        before = dict(lease)
        yield lease
        if lease != before:
            fh.seek(0)
            fh.truncate()
            fh.write(json.dumps(lease))
            fh.flush()


def _read(path: Path) -> bytes:
    try:
        return path.read_bytes()
    except FileNotFoundError:
        return b""


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _held(lease: Dict[str, Any]) -> bool:
    if not lease.get("token") or time.time() >= float(lease.get("expires") or 0):
        return False
    proc = lease.get("proc") or {}
    if proc.get("bound") == "record":  # else no process to check: wait for expiry
        from . import workers
        return workers.record_liveness(proc)[0] == "alive"
    return True


def _own(lease: Dict[str, Any], token: str) -> None:
    if not token or lease.get("token") != token:
        raise FoldError("this fold is no longer yours (saved, released or taken over); "
                        "nothing was changed. Append any line of your own to the pending "
                        "file, or run `wt learnings fold` again")


def fold(queue: str, worker: str) -> Dict[str, Any]:
    """Start a fold, or continue ``worker``'s own. ``status`` is ``busy`` when
    another live worker holds it; nothing is moved in that case."""
    from . import queue as q
    worker = str(worker or "").strip()
    if not worker:
        raise FoldError("a worker or session id is required (--worker)")
    files = _Files(queue)
    proc = q._claim_proc_for(worker)  # may read other stores: not under the lock
    with _lease(files) as lease:
        held = _held(lease)
        if held and lease.get("worker") != worker:
            return {"status": "busy", "queue": files.queue, "holder": lease.get("worker"),
                    "expires_in_s": int(float(lease["expires"]) - time.time())}
        main = _read(files.main)
        mine = held and files.draft(lease["token"]).exists()
        recovered = not mine and files.merging.exists()
        main_changed = mine and lease.get("base") != _sha(main)
        if not mine:
            if lease.get("token"):
                files.draft(lease["token"]).unlink(missing_ok=True)
            lease.clear()
            lease["token"] = uuid.uuid4().hex[:12]
            files.draft(lease["token"]).write_bytes(main)
        if not files.merging.exists() and _read(files.pending).strip():
            os.rename(files.pending, files.merging)
        lines = _read(files.merging)
        lease.update(worker=worker, proc=proc, expires=time.time() + LEASE_S,
                     base=_sha(main), size=len(lines), lines=_sha(lines))
        return {"status": "folding", "queue": files.queue, "token": lease["token"],
                "main": str(files.main), "draft": str(files.draft(lease["token"])),
                "lines": lines.decode("utf-8", "replace"), "recovered": recovered,
                "continued": bool(mine), "main_changed": bool(main_changed),
                "expires_in_s": LEASE_S}


def save(queue: str, token: str, unchanged_ok: bool = False) -> Dict[str, Any]:
    """Publish the draft, then drop the folded lines."""
    files = _Files(queue)
    with _lease(files) as lease:
        _own(lease, token)
        draft = files.draft(token)
        text, lines = _read(draft), _read(files.merging)
        size = int(lease.get("size") or 0)
        if not text.strip():
            raise FoldError(f"the draft {draft} is missing or empty; nothing was changed")
        if _sha(_read(files.main)) != lease.get("base"):
            raise FoldError(f"{files.main} was edited during this fold; nothing was changed. "
                            "Run `wt learnings fold` again (your draft is kept), bring that "
                            "edit into the draft, then save")
        if _sha(lines[:size]) != lease.get("lines"):
            raise FoldError(f"{files.merging} was rewritten during this fold; nothing was "
                            "changed. Run `wt learnings fold` again and check its lines")
        if size and _sha(text) == lease.get("base") and not unchanged_ok:
            raise FoldError(f"the draft {draft} has no edits, so the pending lines would be "
                            "dropped. Fold them in, or pass --unchanged-ok if none is worth "
                            "keeping")
        mode = files.main.stat().st_mode & 0o777 if files.main.exists() else 0o644
        with storage.atomic_destination(files.main) as temporary:
            temporary.write_bytes(text)
            temporary.chmod(mode)
        # An append that opened pending.md before the rename landed here after
        # the worker was shown the lines: give it back to the next fold.
        late = lines[size:]
        if late.strip():
            old = _read(files.pending)
            with files.pending.open("ab") as fh:
                fh.write((b"\n" if old and not old.endswith(b"\n") else b"")
                         + late + (b"" if late.endswith(b"\n") else b"\n"))
                fh.flush()
                os.fsync(fh.fileno())
        files.merging.unlink(missing_ok=True)
        draft.unlink(missing_ok=True)
        lease.clear()
        return {"status": "saved", "queue": files.queue, "main": str(files.main),
                "total_lines": len(text.splitlines()),
                "pending_lines": len(_read(files.pending).splitlines())}


def release(queue: str, token: str) -> Dict[str, Any]:
    """Stop without saving. merging.md stays and is folded first next time."""
    files = _Files(queue)
    with _lease(files) as lease:
        _own(lease, token)
        files.draft(token).unlink(missing_ok=True)
        lease.clear()
        return {"status": "released", "queue": files.queue}
