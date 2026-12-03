"""`wt find` resolves an outside system's id (e.g. a chat assistant's
REQ-93cccf) that the filer wrote into the ticket text or a comment. Ref-shaped
misses stay misses."""

from __future__ import annotations

import argparse

from test_messages import wt  # noqa: F401  (shared isolated-sandbox fixture)


def _find(wt, ref, capsys):
    import watchtower.cli as cli
    rc = cli.cmd_find(argparse.Namespace(ref=ref, json=False, worker=None, queue=None))
    out = capsys.readouterr()
    return rc, out.out, out.err


def test_find_by_id_in_text_or_comment(wt, capsys):
    a = wt.q.enqueue(project="EXT", note="a", text="Do it.\n\nRequest: REQ-93cccf")
    b = wt.q.enqueue(project="EXT", note="b", text="older")
    wt.q.comment(b["ref"], "Follow-up.\n\nRequest: REQ-0a0b0c")

    rc, out, _ = _find(wt, "REQ-93cccf", capsys)
    assert rc == 0 and a["ref"] in out
    rc, out, _ = _find(wt, "REQ-0a0b0c", capsys)
    assert rc == 0 and b["ref"] in out


def test_find_external_id_is_whole_word_and_unambiguous(wt, capsys):
    wt.q.enqueue(project="EXT", note="a", text="Request: REQ-93cccf9")
    rc, _, err = _find(wt, "REQ-93cccf", capsys)
    assert rc == 1 and "not found" in err

    wt.q.enqueue(project="EXT", note="b", text="REQ-77 and REQ-abc")
    wt.q.enqueue(project="EXT", note="c", text="see REQ-abc")
    rc, _, err = _find(wt, "REQ-abc", capsys)
    assert rc == 1 and "named in 2 tickets" in err


def test_ref_shaped_miss_never_matches_text(wt, capsys):
    wt.q.enqueue(project="EXT", note="a", text="blocked on EXT-999")
    rc, _, err = _find(wt, "EXT-999", capsys)
    assert rc == 1 and "not found" in err
