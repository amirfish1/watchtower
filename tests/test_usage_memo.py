"""Usage memos must keep hitting when a pass outgrows their bound."""

from __future__ import annotations

from watchtower import usage


def test_cyclic_scan_larger_than_the_bound_keeps_hitting(tmp_path, monkeypatch):
    monkeypatch.setattr(usage, "MEMO_LIMIT", 8)
    monkeypatch.setattr(usage, "_PARSE_MEMO", {})
    paths = []
    for n in range(10):
        path = tmp_path / f"{n}.jsonl"
        path.write_text('{"type":"result"}\n')
        paths.append(str(path))
    parsed = []
    real = usage._parse
    monkeypatch.setattr(usage, "_parse", lambda p, e: parsed.append(p) or real(p, e))

    for _ in range(2):
        parsed.clear()
        for path in paths:
            assert usage.parse(path, "claude")["terminal"]

    assert len(parsed) <= 3  # only the overflow is re-read
    assert len(usage._PARSE_MEMO) == 8


def test_a_recorded_exit_is_read_once_and_a_live_worker_is_rechecked(tmp_path, monkeypatch):
    """WT-196: every settled attempt re-read its final exit file each tick."""
    from watchtower import usage, workers
    monkeypatch.setattr(usage, "_EXITED", {})
    reads = []
    real = workers.read_exit_file
    monkeypatch.setattr(workers, "read_exit_file", lambda path: reads.append(path) or real(path))
    path = tmp_path / "w1.exit.json"
    assert not usage._has_exited(str(path))
    path.write_text('{"started_at": "2026-12-25T00:00:00Z"}')
    assert not usage._has_exited(str(path))
    path.write_text('{"ended_at": "2026-12-25T00:01:00Z", "rc": 0}')
    assert usage._has_exited(str(path)) and usage._has_exited(str(path))
    assert len(reads) == 3


def test_settle_pass_honours_the_daemon_interval(monkeypatch):
    from watchtower import usage
    passes = []
    monkeypatch.setattr(usage, "_reconcile", lambda: passes.append(1))
    monkeypatch.setattr(usage, "_settled_at", None)
    monkeypatch.setattr(usage, "SETTLE_INTERVAL_S", 300.0)
    usage.reconcile()
    usage.reconcile()
    assert len(passes) == 1
    monkeypatch.setattr(usage, "_settled_at", usage.time.monotonic() - 301)
    usage.reconcile()
    assert len(passes) == 2
