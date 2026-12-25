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
