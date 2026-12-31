"""WT-191: one failed BookYourMat CI run is one investigation across OPS and BYMOPS."""
import json
import shlex

import pytest

from tests.test_github_backend import restore_watchtower_modules  # noqa: F401  (autouse fixture)
from tests.test_github_pipeline_sidecar import _setup
from watchtower import watches

SHA = "c7ffddeb761be95f8aa0b74011482373ed88add4"
RUN = "51507598734"
URL = "https://github.com/test-owner/test-repo/actions/runs/"
EVIDENCE = dict(url=URL + RUN, sha=SHA, attempt=1, conclusion="failure",
                checks={"unit-tests": "failure", "build": "failure", "lint": "success"})


@pytest.fixture
def ci(tmp_path, monkeypatch):
    _state, config, q, unrelated = _setup(tmp_path, monkeypatch)
    monkeypatch.setattr(watches, "_path", lambda: tmp_path / "watches.json")
    receipt = tmp_path / "receipt.json"
    watches.register("next-ci", command=shlex.join(["cat", str(receipt)]), cwd=str(tmp_path),
                     where="test host", schedule="every minute", queue="ALERTS", every=60)
    origin = q.enqueue(project="WORK", note="fix", source="test")["ref"]
    assert q.claim_by_ref(origin, "w1")
    q.close(origin, "w1", resolution=dict(summary="fixed", watches=watches.snapshots(["next-ci"], origin)))

    class CI:
        def __init__(self):
            self.q, self.at = q, 1000

        def guard(self, sha=SHA, run=RUN):
            return q.enqueue(project="GHI", note="", title="next CI", source="test",
                             text=f"bymops-key: next-ci:{sha}\n\nFull next CI failed.\n"
                                  f"- GitHub run: {URL}{run}\n")["ref"]

        def inventory(self):
            """The poller-cache shape for GitHub plus the raw local store."""
            items = []
            for item in q.list_items():
                item = dict(item)
                if report := watches._next_ci_report(item.get("text") or ""):
                    if item["project"] == "GHI":
                        item.update(next_ci=report, github_repo="test-owner/test-repo")
                items.append(item)
            return items

        def watch(self, scheduled=True, status="fail", **changed):
            receipt.write_text(json.dumps(dict(status=status, real_data=True, evidence=dict(EVIDENCE, **changed))))
            self.at += 100
            [result] = watches.run("" if scheduled else "next-ci", items=self.inventory(),
                                   now=self.at, limit=None)
            return result.get("failure_ref", "")

        def alerts(self):
            return [i for i in q.list_items(project="ALERTS")]
    return CI()


def _comments(q, ref):
    return [e.get("text", "") for e in q.get(ref)["history"] if e.get("event") == "comment"]


def test_failure_without_a_guard_ticket_is_filed(ci):
    ci.guard(sha="a" * 40, run="1")
    ref = ci.watch()
    assert [i["ref"] for i in ci.alerts()] == [ref]


@pytest.mark.parametrize("match", [dict(sha="a" * 40), dict(run="1")])  # by run id, by commit
def test_guard_ticket_takes_the_observation_once(ci, match):
    guard = ci.guard(**match)
    assert ci.watch() == ci.watch() == guard
    assert ci.alerts() == []
    [comment] = _comments(ci.q, guard)
    assert URL + RUN in comment and "build=failure, unit-tests=failure" in comment and "lint" not in comment


def test_closed_guard_ticket_covers_its_run_but_not_a_rerun_or_new_commit(ci):
    guard = ci.guard()
    assert ci.q.claim_by_ref(guard, "g1")
    ci.q.close(guard, "g1", resolution=dict(summary="Fixed on next"))
    assert ci.watch() == guard and ci.alerts() == []
    rerun = ci.watch(attempt=2)
    other = ci.watch(url=URL + "9", sha="b" * 40)
    assert len({guard, rerun, other}) == 3 and len(ci.alerts()) == 2


def test_github_failure_files_the_alert_instead_of_losing_it(ci, monkeypatch):
    ci.guard()
    monkeypatch.setattr(watches, "_record_ci_observation",
                        lambda *a: (_ for _ in ()).throw(RuntimeError("GitHub is down")))
    assert [i["ref"] for i in ci.alerts()] == [] and ci.watch() == ci.alerts()[0]["ref"]


def test_guard_filing_second_adopts_an_idle_alert(ci):
    q = ci.q
    alert = ci.watch()
    guard = ci.guard()
    assert ci.watch() in (alert, guard)
    follower = q.get(alert)
    assert follower["duplicate_of"] == guard and follower["status"] == "open"
    assert q.claim_next("w2", project="ALERTS") is None
    assert ci.watch() == guard and len(ci.alerts()) == 1

    from watchtower import github_duplicates
    assert github_duplicates.sweep_local(q.list_items()) == []
    assert q.claim_by_ref(guard, "g1")
    q.close(guard, "g1", resolution=dict(summary="Fixed", commit="abc123"))
    assert github_duplicates.sweep_local(q.list_items()) == [alert]
    done = q.get(alert)
    assert done["status"] == "closed" and done["resolution"]["commit"] == "abc123"
    q.update_status(guard, "open", reason="redo")
    assert github_duplicates.sweep_local(q.list_items()) == [alert]
    assert q.get(alert)["status"] == "open" and q.get(alert)["duplicate_of"] == guard


def test_a_cleared_link_is_not_restored(ci):
    alert = ci.watch()
    ci.guard()
    ci.watch()
    ci.q.link_duplicate(alert, "")
    ci.watch()
    assert not ci.q.get(alert).get("duplicate_of")


def test_guard_ticket_waits_for_an_alert_that_already_has_a_worker(ci):
    q = ci.q
    alert = ci.watch()
    assert q.claim_by_ref(alert, "w2")
    guard = ci.guard()
    assert ci.watch() == ci.watch() == alert
    assert q.get(alert)["claimed_by"] == "w2" and not q.get(alert).get("duplicate_of")
    assert [edge.rpartition("/")[2] for edge in q.get(guard)["blocked_by"]] == [alert]
    with pytest.raises(ValueError, match=f"waiting on .*{alert}"):
        q.claim_by_ref(guard, "g1")
    assert len(_comments(q, guard)) == 1
    q.close(alert, "w2", resolution=dict(summary="The runner was out of disk"))
    ci.watch()
    ci.watch()
    assert "out of disk" in _comments(q, guard)[-1] and len(_comments(q, guard)) == 2
    assert q.claim_by_ref(guard, "g1")


def test_both_already_worked_are_told_about_each_other_once(ci):
    q = ci.q
    alert = ci.watch()
    guard = ci.guard()
    assert q.claim_by_ref(alert, "w2") and q.claim_by_ref(guard, "g1")
    ci.watch()
    ci.watch()
    assert sum(guard in text for text in _comments(q, alert)) == 1
    assert sum(alert in text for text in _comments(q, guard)) == 1
    assert not q.get(guard).get("blocked_by")


def test_raw_inventory_exposes_the_guard_report(ci, monkeypatch):
    guard = ci.guard()
    ci.q._github_backend_for_project("GHI").list_items(None, fresh=True)
    row = next((i for i in watches.inventory()[0] if i["ref"] == guard), None)
    assert row and row["next_ci"] == dict(sha=SHA, run=RUN)
    assert row["github_repo"] == "test-owner/test-repo"


@pytest.mark.parametrize("closed", [False, True])
def test_cli_close_as_duplicate_of_a_github_ticket(ci, closed):
    from watchtower import cli
    q = ci.q
    guard = ci.guard()
    alert = q.enqueue(project="ALERTS", note="same failure", source="test")["ref"]
    assert q.claim_by_ref(alert, "w2")
    if closed:
        assert q.claim_by_ref(guard, "g1")
        q.close(guard, "g1", resolution=dict(summary="Fixed", commit="abc123"))
    assert cli.main(["close", alert, "--worker", "w2", "--duplicate-of", guard, "--no-code"]) == 0
    saved = q.get(alert)
    assert saved["duplicate_of"] == guard and saved["status"] == ("closed" if closed else "open")
    q.comment(alert, "a later local write must not undo the link")
    q.sync_duplicates()
    assert q.get(alert)["status"] == saved["status"]


def test_duplicate_of_a_github_ticket_keeps_the_existing_refusals(ci):
    q = ci.q
    guard = ci.guard()
    alert = q.enqueue(project="ALERTS", note="same failure", source="test")["ref"]
    q.update(alert, gates=["verify"])
    with pytest.raises(ValueError, match="cover every gate"):
        q.link_duplicate(alert, guard)
    other = q.enqueue(project="WORK", note="elsewhere", source="test")["ref"]
    with pytest.raises(ValueError, match="same queue"):
        q.link_duplicate(alert, other)
    assert not q.get(alert).get("duplicate_of")


def test_live_check_reports_split_and_joined_runs(ci):
    from scripts.ci_pair_check import at, receipt
    since = at("2026-12-24T06:10:00Z")
    guard = dict(ref="GHI-9", number=9, status="open", github_repo="test-owner/test-repo",
                 created_at="2026-12-24T07:00:00Z", next_ci=dict(sha=SHA, run=RUN))
    alert = dict(ref="ALERTS-1", source="wt-watch", dedupe_key="watch-ci:run:x", status="open",
                 created_at="2026-12-24T08:00:00Z", note=f"Check: c\nEvidence: {EVIDENCE}")
    assert receipt([guard], {}, since)["status"] == "pending"
    assert receipt([guard, alert], {}, since)["evidence"]["filed_twice"] == ["ALERTS-1/GHI-9"]
    assert receipt([guard, dict(alert, duplicate_of="GHI-9")], {}, since)["status"] == "pending"
    bound = {"k": dict(failure_ref="GHI-9", last=dict(at=since + 1))}
    assert receipt([guard], bound, since)["status"] == "pass"
    observed = {alert["dedupe_key"]: dict(at=since + 1, ref=guard["ref"])}
    assert receipt([], {}, since, observed)["status"] == "pass"
    assert receipt([alert], {}, since, observed)["status"] == "fail"
    assert receipt([], {}, since + 2, observed)["status"] == "pending"


def test_recorded_attempt_survives_guard_cache_gap(ci, monkeypatch):
    guard = ci.guard()
    assert ci.watch() == guard
    assert ci.q.claim_by_ref(guard, "g1")
    ci.q.close(guard, "g1", resolution=dict(summary="Fixed on next"))
    inventory = ci.inventory
    monkeypatch.setattr(ci, "inventory", lambda: [i for i in inventory() if i["ref"] != guard])
    # The previous receipt can already have been cleared or replaced.
    assert not ci.watch(status="pass")
    assert ci.watch() == guard
    assert not ci.alerts()
    assert ci.watch(attempt=2) != guard
    assert ci.watch(url=URL + "42") != guard
    assert ci.watch(url=EVIDENCE["url"].replace("test-owner", "other")) != guard
    assert len(ci.alerts()) == 3
    assert len(_comments(ci.q, guard)) == 1
