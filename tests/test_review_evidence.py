from watchtower.review_evidence import can_recheck, shortlist


def test_busy_thread_keeps_direct_reply_receipt_and_late_withdrawal():
    question = dict(title="Inventory", block_question="Confirm warehouse inventory")
    thread = [(t, "conversation", str(t), "warehouse inventory") for t in range(1, 101)]
    important = [(0, "owner", "r", "Handled."), (0, "sent", "s", "Done."),
                 (101, "conversation", "c", "Cancel this.")]
    result = shortlist(question, reversed(thread + important))
    assert all(row in result for row in important)
    assert result == sorted(set(result))
    assert len(result) <= 23
    assert thread[-1] in result


def test_empty_evidence():
    assert shortlist(dict(title="", block_question=""), []) == []


def test_reblock_needs_new_evidence_and_confirmed_previous_route():
    old = dict(key="a", state="completed", evidence_ids=["receipt1", "receipt2"])
    assert can_recheck(None, "a", None)
    assert can_recheck(old, "b", "receipt3")
    assert not can_recheck(old, "b", "receipt1")
    assert not can_recheck(old, "a", "receipt3")
    assert not can_recheck(old, "b", None)
    assert not can_recheck(dict(old, state="attempting"), "b", "receipt3")
    assert not can_recheck(dict(old, evidence_ids=[]), "b", "receipt3")
