"""WT-192: hosted next CI checks whose commit has passed share one execution."""
import json

import pytest

from tests.test_github_backend import restore_watchtower_modules  # noqa: F401  (autouse fixture)
from tests.test_github_pipeline_sidecar import _setup
from watchtower import watches

SCRIPT = "/opt/scripts/bym_hosted_next_test_watch.py"
RUN = "https://github.com/owner/repo/actions/runs/"


def _command(pin, args="--full-ci --commit "):
    return f"python3 {SCRIPT} {args}{pin * 40}"


@pytest.fixture
def ci(tmp_path, monkeypatch):
    _state, _config, q, _unrelated = _setup(tmp_path, monkeypatch)
    monkeypatch.setattr(watches, "_path", lambda: tmp_path / "watches.json")

    class CI:
        ran, answers, origins, at, run = [], {}, {}, 1_000_000, 1

        def add(self, name, command, every=900):
            watches.register(name, command=command, cwd=str(tmp_path), where=f"host of {name}",
                             schedule="test", queue="ALERTS", every=every)
            ref = self.origins[name] = q.enqueue(project="WORK", note=f"fix {name}", source="test")["ref"]
            assert q.claim_by_ref(ref, "w1")
            q.close(ref, "w1", resolution=dict(summary="fixed", watches=watches.snapshots([name], ref)))

        def tick(self, status="pass", name="", after=3600):
            """One scheduler pass; returns the names executed."""
            self.at += after
            self.ran.clear()
            self.status = status
            self.results = watches.run(name, items=q.list_items(), now=self.at, limit=None)
            return sorted(self.ran)

        def execute(self, spec):
            self.ran.append(spec["name"])
            status = self.answers.get(spec["name"], self.status)
            real = status in ("pass", "fail")
            state = "success" if status == "pass" else "failure"
            return dict(status=status, real_data=real, evidence=dict(
                url=f"{RUN}{self.run}", sha="f" * 40, attempt=1, conclusion=state,
                checks={"unit-tests": state}) if real else "nothing yet")

        def bound(self, name):
            return watches._load()["bindings"][f"{self.origins[name]}:{name}"]

        def alerts(self):
            return q.list_items(project="ALERTS")

    ci = CI()
    ci.ran, ci.answers, ci.origins = [], {}, {}
    monkeypatch.setattr(watches, "_execute", ci.execute)
    return ci


def test_passed_commits_share_one_execution_and_one_red_ticket(ci):
    names = [f"pin-{pin}" for pin in "abcde"]
    for name in names:
        ci.add(name, _command(name[-1]))
    ci.answers["pin-e"] = "pending"  # its commit is not in a finished run yet
    assert ci.tick() == names
    first_pass = {name: ci.bound(name)["first_real_pass"] for name in names}
    assert ci.tick() == ["pin-a", "pin-e"]
    assert {r["check"]: r["status"] for r in ci.results} == dict.fromkeys(names[:4], "pass") | {"pin-e": "pending"}

    # A red run reaches every ticket's receipt but files once, evidence intact.
    ci.run = 2
    assert ci.tick("fail") == ["pin-a", "pin-e"]
    ci.tick("fail")
    [alert] = ci.alerts()
    assert f"{RUN}2" in alert["note"] and "and 3 other closed tickets" in alert["note"]
    assert {ci.bound(name)["failure_ref"] for name in names[:4]} == {alert["ref"]}
    ci.run = 3
    ci.tick("fail")
    assert len(ci.alerts()) == 2

    # The last commit passes, then stops running on its own too.
    del ci.answers["pin-e"]
    assert ci.tick() == ["pin-a", "pin-e"]
    assert ci.tick() == ["pin-a"]
    assert {name: ci.bound(name)["first_real_pass"] for name in names[:4]} == {
        name: first_pass[name] for name in names[:4]}
    assert len(ci.alerts()) == 2


def test_shared_check_keeps_the_fastest_cadence(ci):
    ci.add("slow", _command("a"), every=3600)
    ci.add("fast", _command("b", "--commit "), every=600)  # narrower report: a different question
    ci.add("fast-full", _command("c"), every=600)
    ci.tick()
    assert len(ci.tick(after=600)) == 2
    assert ci.tick(after=300) == []


def test_a_manual_run_executes_the_named_check(ci):
    for pin in "ab":
        ci.add(f"pin-{pin}", _command(pin))
    ci.tick()
    assert ci.tick(name="pin-b", after=1) == ["pin-b"]
    assert {r["check"] for r in ci.results} == {"pin-a", "pin-b"}


def test_only_the_plain_newest_run_report_is_shared():
    def key(command):
        return watches._next_ci_key(dict(command=command, queue="OPS"))
    pin = "a" * 40
    full = key(f"python3 {SCRIPT} --full-ci --commit {pin}")
    assert full and full == key(f"python3 -I {SCRIPT} --commit {'b' * 40} --full-ci")
    assert full == key(f"env -u CLICOLOR_FORCE -u FORCE_COLOR python3 {SCRIPT} --full-ci --commit {pin}")
    assert key(f"python3 {SCRIPT} --commit {pin}") not in (None, full)
    for other in (f"{SCRIPT} --full-ci --commit {pin} --run-id 5", f"{SCRIPT} --startup --commit {pin}",
                  f"{SCRIPT} --commit {pin} --sync-dispatch-only", f"{SCRIPT} --full-ci --commit {pin}; true",
                  f"{SCRIPT} --full-ci", f"/opt/other.py --full-ci --commit {pin}"):
        assert key(f"python3 {other}") is None
