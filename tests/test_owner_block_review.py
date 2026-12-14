import pytest


@pytest.fixture
def review_hook(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    hook = tmp_path / ".config/watchtower/before-owner-block"
    hook.parent.mkdir(parents=True)
    hook.write_text("""#!/usr/bin/env python3
import json, sys
request = json.load(sys.stdin)
if 'test login' in request['question'] and not request['still_needs_owner']:
    sys.exit('check the fixture first')
""")
    hook.chmod(0o700)
    return hook


@pytest.mark.parametrize("flags", [(), ("--wait-on", "owner"), ("--force",)])
def test_review_precedes_write(run_cli, review_hook, flags, monkeypatch):
    from watchtower import queue
    monkeypatch.setattr(queue, "block", lambda *a, **kw: pytest.fail("wrote a block"))
    result = run_cli("block", "QA-1", "--question", "test login", *flags)
    assert result.code == 1 and "check the fixture first" in result.err


@pytest.mark.parametrize("flags", [
    ("--wait-on", "external", "--wait-actor", "tester"),
    ("--kind", "awaiting-client"),
    ("--still-needs-owner", "only the owner can confirm the account"),
])
def test_review_allows_scoped_retry_and_external_waits(run_cli, review_hook, flags, monkeypatch):
    from watchtower import queue
    writes = []
    monkeypatch.setattr(queue, "block", lambda *a, **kw: writes.append(kw))
    run_cli("block", "QA-1", "--question", "test login", *flags)
    assert len(writes) == 1
    if flags[0] == "--still-needs-owner":
        assert flags[1] in writes[0]["question"]


def test_broken_hook_stops_before_write(run_cli, review_hook):
    review_hook.chmod(0o600)
    result = run_cli("block", "QA-1", "--question", "test login")
    assert result.code == 1 and "review unavailable" in result.err
